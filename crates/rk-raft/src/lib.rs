use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Debug;
use std::fs::{File, OpenOptions};
use std::io::{Cursor, Write};
use std::net::SocketAddr;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{BasicNode, Entry, EntryPayload, LogId, OptionalSend, Raft, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote};
use parking_lot::{Mutex, RwLock};
use rk_common::{ErrorCode, NodeId, RkError, RkResult};
use rk_metadata::{BrokerInfo, ClusterMetadata, MetadataApplyResult, MetadataCache, MetadataCommand};
use rk_security::{constant_time_token_eq, resolve_tls_server_name};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, oneshot};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const MAX_CLUSTER_RPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_CLUSTER_RPC_CONNS: usize = 256;
const CLUSTER_RPC_IO_TIMEOUT: Duration = Duration::from_secs(10);
const CLUSTER_RPC_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Optional TLS/mTLS and shared-secret authentication settings for Control Plane Raft RPCs.
#[derive(Clone, Default)]
pub struct ClusterTransportSecurity {
    pub acceptor: Option<TlsAcceptor>,
    pub connector: Option<TlsConnector>,
    pub server_name_override: Option<String>,
    pub auth_token: Option<String>,
}

pub type RaftNodeId = u64;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = MetadataCommand,
        R = MetadataApplyResult,
        NodeId = RaftNodeId,
        Node = BasicNode,
        Entry = Entry<TypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
);

/// Wire RPC protocol exchanged between cluster nodes on `cluster_addr` (default `:9093`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterRpcRequest {
    Vote(VoteRequest<RaftNodeId>),
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    InstallSnapshot(InstallSnapshotRequest<TypeConfig>),
    ForwardProposal(MetadataCommand),
    JoinCluster {
        node_id: NodeId,
        cluster_addr: String,
        broker: BrokerInfo,
        max_voters: usize,
    },
    GetClusterLeader,
    Authenticated {
        token: String,
        inner: Box<ClusterRpcRequest>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ClusterRpcResponse {
    Vote(Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>>),
    AppendEntries(Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>>),
    InstallSnapshot(
        Result<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>,
    ),
    Proposal(Result<MetadataApplyResult, String>),
    Joined {
        cluster_id: String,
        leader_id: Option<NodeId>,
        promoted_to_voter: bool,
    },
    ClusterLeader {
        leader_id: Option<NodeId>,
        leader_addr: Option<String>,
        cluster_id: String,
    },
    Error(String),
}

async fn read_bounded_rpc_payload<S: AsyncRead + Unpin>(
    stream: &mut S,
    expected_len: usize,
) -> RkResult<Vec<u8>> {
    if expected_len > MAX_CLUSTER_RPC_FRAME_BYTES {
        return Err(RkError::Consensus(format!(
            "cluster rpc frame too large: {expected_len}"
        )));
    }
    // Incrementally grow buffer so a 4-byte length prefix cannot pre-allocate 64 MiB before
    // any payload bytes actually arrive on the socket.
    let mut out = Vec::with_capacity(expected_len.min(64 * 1024));
    let mut remaining = expected_len;
    let mut chunk = [0u8; 16 * 1024];
    while remaining > 0 {
        let to_read = remaining.min(chunk.len());
        let n = stream.read(&mut chunk[..to_read]).await?;
        if n == 0 {
            return Err(RkError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated cluster rpc payload",
            )));
        }
        out.extend_from_slice(&chunk[..n]);
        remaining -= n;
    }
    Ok(out)
}

async fn exchange_cluster_rpc_on_stream<S>(
    stream: &mut S,
    req: &ClusterRpcRequest,
) -> RkResult<ClusterRpcResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let payload = serde_json::to_vec(req)
        .map_err(|e| RkError::Consensus(format!("serialize cluster rpc: {e}")))?;
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| RkError::Consensus("cluster rpc request exceeds u32::MAX".into()))?;
    stream.write_all(&payload_len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let resp_buf = read_bounded_rpc_payload(stream, resp_len).await?;
    serde_json::from_slice(&resp_buf)
        .map_err(|e| RkError::Consensus(format!("decode cluster rpc response: {e}")))
}

enum PersistentClusterStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl PersistentClusterStream {
    async fn connect(addr: &str, security: &ClusterTransportSecurity) -> RkResult<Self> {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|e| RkError::Consensus(format!("connect cluster peer {addr}: {e}")))?;
        let _ = tcp.set_nodelay(true);
        if let Some(connector) = &security.connector {
            let server_name =
                resolve_tls_server_name(addr, security.server_name_override.as_deref())?;
            let tls = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| RkError::Consensus(format!("TLS handshake with cluster peer {addr}: {e}")))?;
            Ok(Self::Tls(Box::new(tls)))
        } else {
            Ok(Self::Plain(tcp))
        }
    }

    async fn exchange(&mut self, req: &ClusterRpcRequest) -> RkResult<ClusterRpcResponse> {
        match self {
            Self::Plain(s) => exchange_cluster_rpc_on_stream(s, req).await,
            Self::Tls(s) => exchange_cluster_rpc_on_stream(s.as_mut(), req).await,
        }
    }
}

async fn send_cluster_rpc(
    addr: &str,
    req: &ClusterRpcRequest,
    security: &ClusterTransportSecurity,
) -> RkResult<ClusterRpcResponse> {
    let wrapped_req;
    let outbound = if let Some(tok) = &security.auth_token {
        wrapped_req = ClusterRpcRequest::Authenticated {
            token: tok.clone(),
            inner: Box::new(req.clone()),
        };
        &wrapped_req
    } else {
        req
    };
    let io_future = async {
        let mut conn = PersistentClusterStream::connect(addr, security).await?;
        conn.exchange(outbound).await
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), io_future)
        .await
        .map_err(|_| RkError::Timeout(format!("cluster rpc to {addr} timed out")))?
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let dir = File::open(parent)?;
        dir.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn atomic_write_fsync(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut tmp_name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    tmp_name.push(".tmp");
    let tmp = path.with_file_name(tmp_name);
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    sync_parent_dir(path)?;
    Ok(())
}

fn encode_wal_frame(entry: &Entry<TypeConfig>) -> std::io::Result<Vec<u8>> {
    let payload = serde_json::to_vec(entry).map_err(std::io::Error::other)?;
    let crc = crc32c::crc32c(&payload);
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(8 + payload.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

fn read_wal_entries(
    wal_path: &Path,
    min_required_committed: Option<u64>,
) -> RkResult<BTreeMap<u64, Entry<TypeConfig>>> {
    let raw = std::fs::read(wal_path)?;
    let mut logs = BTreeMap::new();
    let mut cursor = 0usize;
    let mut valid_len = 0usize;

    while cursor < raw.len() {
        if cursor + 8 > raw.len() {
            // Torn trailing header from an interrupted append
            break;
        }
        let len = u32::from_be_bytes([
            raw[cursor],
            raw[cursor + 1],
            raw[cursor + 2],
            raw[cursor + 3],
        ]) as usize;
        let expected_crc = u32::from_be_bytes([
            raw[cursor + 4],
            raw[cursor + 5],
            raw[cursor + 6],
            raw[cursor + 7],
        ]);
        let frame_end = cursor.saturating_add(8).saturating_add(len);
        if frame_end > raw.len() {
            // Torn trailing payload (or corrupted length field — verified against committed below)
            break;
        }
        let payload = &raw[cursor + 8..frame_end];
        let actual_crc = crc32c::crc32c(payload);
        if actual_crc != expected_crc {
            if frame_end < raw.len() {
                return Err(RkError::CorruptData(format!(
                    "corrupt mid-WAL frame in {} at byte {cursor}",
                    wal_path.display()
                )));
            }
            break;
        }
        let entry: Entry<TypeConfig> = serde_json::from_slice(payload)
            .map_err(|e| RkError::CorruptData(format!("corrupt WAL entry json: {e}")))?;
        logs.insert(entry.log_id.index, entry);
        cursor = frame_end;
        valid_len = cursor;
    }

    // Never silently truncate committed Raft entries if a mid-WAL length/header corruption
    // stopped scanning early before the persisted committed index!
    if let Some(req_committed) = min_required_committed {
        let last_recovered = logs.keys().next_back().copied().unwrap_or(0);
        if last_recovered < req_committed {
            return Err(RkError::CorruptData(format!(
                "raft_log.wal {} missing committed entries: recovered up to {last_recovered}, committed={req_committed}",
                wal_path.display()
            )));
        }
    }

    if valid_len < raw.len() {
        tracing::warn!(
            path = %wal_path.display(),
            old_len = raw.len(),
            new_len = valid_len,
            "truncated torn trailing bytes from raft_log.wal"
        );
        let file = OpenOptions::new().write(true).open(wal_path)?;
        file.set_len(valid_len as u64)?;
        file.sync_all()?;
    }

    Ok(logs)
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedLogMeta {
    vote: Option<Vote<RaftNodeId>>,
    committed: Option<LogId<RaftNodeId>>,
    last_purged: Option<LogId<RaftNodeId>>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedLogData {
    vote: Option<Vote<RaftNodeId>>,
    committed: Option<LogId<RaftNodeId>>,
    last_purged: Option<LogId<RaftNodeId>>,
    logs: BTreeMap<u64, Entry<TypeConfig>>,
}

/// Persistent power-loss-safe OpenRaft v2 log store backed by an append-only CRC32C WAL
/// (`raft_log.wal`) and fsynced metadata file (`raft_meta.json`).
#[derive(Debug, Clone)]
pub struct FileRaftLogStore {
    meta_path: Option<PathBuf>,
    wal_path: Option<PathBuf>,
    /// Guards on-disk writes AND tracks the highest persisted metadata sequence number so
    /// out-of-order async tasks can never regress `vote`, `committed`, or `last_purged`.
    io_state: Arc<Mutex<u64>>,
    meta_seq: Arc<AtomicU64>,
    inner: Arc<RwLock<PersistedLogData>>,
}

impl FileRaftLogStore {
    pub fn open(dir: Option<&Path>) -> RkResult<Self> {
        let (meta_path, wal_path, data) = match dir {
            Some(d) => {
                std::fs::create_dir_all(d)?;
                let meta_p = d.join("raft_meta.json");
                let wal_p = d.join("raft_log.wal");
                let legacy_p = d.join("raft_log.json");

                // Treat `raft_meta.json` as the atomic migration commit point.
                // If an earlier upgrade crashed after writing `raft_log.wal` but before
                // committing `raft_meta.json`, `legacy_p` is still intact and we re-migrate
                // cleanly instead of loading empty default consensus metadata.
                let data = if meta_p.exists() {
                    let raw = std::fs::read(&meta_p)?;
                    let meta: PersistedLogMeta = serde_json::from_slice(&raw)
                        .map_err(|e| RkError::CorruptData(format!("corrupt raft_meta: {e}")))?;
                    let min_required_committed = meta.committed.and_then(|c| {
                        let purged_idx = meta.last_purged.map(|p| p.index).unwrap_or(0);
                        if c.index > purged_idx {
                            Some(c.index)
                        } else {
                            None
                        }
                    });
                    let mut logs = if wal_p.exists() {
                        read_wal_entries(&wal_p, min_required_committed)?
                    } else if let Some(req) = min_required_committed {
                        return Err(RkError::CorruptData(format!(
                            "raft_log.wal missing while raft_meta.json reports committed={req}"
                        )));
                    } else {
                        BTreeMap::new()
                    };
                    if let Some(purged) = meta.last_purged {
                        logs.retain(|&idx, _| idx > purged.index);
                    }
                    PersistedLogData {
                        vote: meta.vote,
                        committed: meta.committed,
                        last_purged: meta.last_purged,
                        logs,
                    }
                } else if legacy_p.exists() {
                    // Transparent, crash-safe migration from pre-WAL `raft_log.json`:
                    // 1. Write & fsync `raft_log.wal`
                    // 2. Atomically write & fsync `raft_meta.json` (commit point)
                    // 3. Remove `raft_log.json` and sync parent dir
                    let raw = std::fs::read(&legacy_p)?;
                    let loaded: PersistedLogData = serde_json::from_slice(&raw)
                        .map_err(|e| RkError::CorruptData(format!("corrupt raft_log: {e}")))?;
                    let meta = PersistedLogMeta {
                        vote: loaded.vote,
                        committed: loaded.committed,
                        last_purged: loaded.last_purged,
                    };
                    let meta_bytes = serde_json::to_vec(&meta)
                        .map_err(|e| RkError::Internal(format!("serialize raft_meta: {e}")))?;
                    let mut wal_bytes = Vec::new();
                    for entry in loaded.logs.values() {
                        wal_bytes.extend_from_slice(&encode_wal_frame(entry)?);
                    }
                    atomic_write_fsync(&wal_p, &wal_bytes)?;
                    atomic_write_fsync(&meta_p, &meta_bytes)?;
                    let _ = std::fs::remove_file(&legacy_p);
                    let _ = sync_parent_dir(&legacy_p);
                    loaded
                } else if wal_p.exists() {
                    // Fresh WAL-only recovery when no legacy file ever existed.
                    let logs = read_wal_entries(&wal_p, None)?;
                    PersistedLogData {
                        vote: None,
                        committed: None,
                        last_purged: None,
                        logs,
                    }
                } else {
                    PersistedLogData::default()
                };
                (Some(meta_p), Some(wal_p), data)
            }
            None => (None, None, PersistedLogData::default()),
        };
        Ok(Self {
            meta_path,
            wal_path,
            io_state: Arc::new(Mutex::new(0)),
            meta_seq: Arc::new(AtomicU64::new(0)),
            inner: Arc::new(RwLock::new(data)),
        })
    }

    async fn persist_meta_async(&self, seq: u64, meta: PersistedLogMeta) -> std::io::Result<()> {
        let Some(meta_path) = self.meta_path.clone() else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let mut last_written = io_state.lock();
            if seq <= *last_written {
                return Ok(());
            }
            let bytes = serde_json::to_vec(&meta).map_err(std::io::Error::other)?;
            atomic_write_fsync(&meta_path, &bytes)?;
            *last_written = seq;
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    async fn append_wal_async(&self, entries: Vec<Entry<TypeConfig>>) -> std::io::Result<()> {
        let Some(wal_path) = self.wal_path.clone() else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let _guard = io_state.lock();
            let mut framed = Vec::new();
            for e in &entries {
                let frame = encode_wal_frame(e)?;
                framed.extend_from_slice(&frame);
            }
            let created = !wal_path.exists();
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&wal_path)?;
            file.write_all(&framed)?;
            file.sync_all()?;
            drop(file);
            if created {
                sync_parent_dir(&wal_path)?;
            }
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Rewrites `raft_log.wal` BEFORE `raft_meta.json` (crash-safe order for `truncate`).
    async fn rewrite_wal_then_meta_async(
        &self,
        seq: u64,
        meta: PersistedLogMeta,
        entries: Vec<Entry<TypeConfig>>,
    ) -> std::io::Result<()> {
        let (Some(meta_path), Some(wal_path)) = (self.meta_path.clone(), self.wal_path.clone()) else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let mut last_written = io_state.lock();
            let mut wal_bytes = Vec::new();
            for e in &entries {
                let frame = encode_wal_frame(e)?;
                wal_bytes.extend_from_slice(&frame);
            }
            atomic_write_fsync(&wal_path, &wal_bytes)?;
            if seq > *last_written {
                let meta_bytes = serde_json::to_vec(&meta).map_err(std::io::Error::other)?;
                atomic_write_fsync(&meta_path, &meta_bytes)?;
                *last_written = seq;
            }
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Persists `raft_meta.json` (`last_purged`) FIRST, then compacts `raft_log.wal`
    /// (crash-safe order for `purge`: a crash between the two steps recovers cleanly because
    /// `open()` drops entries `<= last_purged`, whereas the reverse order leaves a fatal log gap).
    async fn persist_meta_then_compact_wal_async(
        &self,
        seq: u64,
        meta: PersistedLogMeta,
        entries: Vec<Entry<TypeConfig>>,
    ) -> std::io::Result<()> {
        let (Some(meta_path), Some(wal_path)) = (self.meta_path.clone(), self.wal_path.clone()) else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let mut last_written = io_state.lock();
            if seq > *last_written {
                let meta_bytes = serde_json::to_vec(&meta).map_err(std::io::Error::other)?;
                atomic_write_fsync(&meta_path, &meta_bytes)?;
                *last_written = seq;
            }
            let mut wal_bytes = Vec::new();
            for e in &entries {
                let frame = encode_wal_frame(e)?;
                wal_bytes.extend_from_slice(&frame);
            }
            atomic_write_fsync(&wal_path, &wal_bytes)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Returns committed entries strictly after `after_index` for crash-safe state machine catch-up.
    fn committed_entries_after(&self, after_index: u64) -> Vec<Entry<TypeConfig>> {
        let data = self.inner.read();
        let Some(committed) = data.committed else {
            return Vec::new();
        };
        if after_index >= committed.index {
            return Vec::new();
        }
        data.logs
            .range((after_index + 1)..=committed.index)
            .map(|(_, e)| e.clone())
            .collect()
    }
}

impl RaftLogReader<TypeConfig> for FileRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<RaftNodeId>> {
        let data = self.inner.read();
        Ok(data.logs.range(range).map(|(_, v)| v.clone()).collect())
    }
}

impl RaftLogStorage<TypeConfig> for FileRaftLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<RaftNodeId>> {
        let data = self.inner.read();
        let last = data.logs.iter().next_back().map(|(_, e)| e.log_id);
        let last_purged = data.last_purged;
        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last.or(last_purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<RaftNodeId>) -> Result<(), StorageError<RaftNodeId>> {
        let (seq, meta) = {
            let mut data = self.inner.write();
            data.vote = Some(*vote);
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (
                seq,
                PersistedLogMeta {
                    vote: data.vote,
                    committed: data.committed,
                    last_purged: data.last_purged,
                },
            )
        };
        self.persist_meta_async(seq, meta)
            .await
            .map_err(|e| StorageIOError::write_logs(&e).into())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<RaftNodeId>>, StorageError<RaftNodeId>> {
        Ok(self.inner.read().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<RaftNodeId>>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let (seq, meta) = {
            let mut data = self.inner.write();
            data.committed = committed;
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (
                seq,
                PersistedLogMeta {
                    vote: data.vote,
                    committed: data.committed,
                    last_purged: data.last_purged,
                },
            )
        };
        self.persist_meta_async(seq, meta)
            .await
            .map_err(|e| StorageIOError::write_logs(&e).into())
    }

    async fn read_committed(
        &mut self,
    ) -> Result<Option<LogId<RaftNodeId>>, StorageError<RaftNodeId>> {
        Ok(self.inner.read().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<RaftNodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let batch: Vec<Entry<TypeConfig>> = entries.into_iter().collect();
        if let Err(err) = self.append_wal_async(batch.clone()).await {
            let stor_err: StorageError<RaftNodeId> = StorageIOError::write_logs(&err).into();
            callback.log_io_completed(Err(err));
            return Err(stor_err);
        }
        {
            let mut data = self.inner.write();
            for entry in batch {
                data.logs.insert(entry.log_id.index, entry);
            }
        }
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(
        &mut self,
        log_id: LogId<RaftNodeId>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        // Persist truncated WAL on disk BEFORE mutating in-memory `logs` so an I/O failure
        // never leaves in-memory state diverged from `raft_log.wal`.
        let (seq, meta, remaining) = {
            let data = self.inner.read();
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (
                seq,
                PersistedLogMeta {
                    vote: data.vote,
                    committed: data.committed,
                    last_purged: data.last_purged,
                },
                data.logs
                    .iter()
                    .filter(|&(&idx, _)| idx < log_id.index)
                    .map(|(_, e)| e.clone())
                    .collect(),
            )
        };
        self.rewrite_wal_then_meta_async(seq, meta, remaining)
            .await
            .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))?;
        self.inner.write().logs.retain(|&idx, _| idx < log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<RaftNodeId>) -> Result<(), StorageError<RaftNodeId>> {
        let (seq, meta, remaining) = {
            let mut data = self.inner.write();
            data.last_purged = Some(log_id);
            data.logs.retain(|&idx, _| idx > log_id.index);
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (
                seq,
                PersistedLogMeta {
                    vote: data.vote,
                    committed: data.committed,
                    last_purged: data.last_purged,
                },
                data.logs.values().cloned().collect(),
            )
        };
        self.persist_meta_then_compact_wal_async(seq, meta, remaining)
            .await
            .map_err(|e| StorageIOError::write_logs(&e).into())
    }
}

const SM_CHECKPOINT_INTERVAL: u64 = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSmData {
    last_applied: Option<LogId<RaftNodeId>>,
    last_membership: StoredMembership<RaftNodeId, BasicNode>,
    metadata: ClusterMetadata,
    snapshot_seq: u64,
}

type CachedSnapshot = (SnapshotMeta<RaftNodeId, BasicNode>, Vec<u8>);

/// Control-plane Raft State Machine applying metadata commands and publishing snapshots to `MetadataCache`.
/// Durability is guaranteed by `FileRaftLogStore` WAL + periodic/snapshot fsynced checkpoints.
#[derive(Debug, Clone)]
pub struct MetadataStateMachine {
    path: Option<PathBuf>,
    cache: Arc<MetadataCache>,
    /// Guards on-disk `raft_sm.json` writes AND records the highest written checkpoint sequence
    /// so an older concurrent `apply()` checkpoint can never overwrite a newer `build_snapshot()`.
    io_state: Arc<Mutex<u64>>,
    sm_seq: Arc<AtomicU64>,
    applies_since_checkpoint: Arc<AtomicU64>,
    /// Immutable last built or installed snapshot returned consistently by `get_current_snapshot`.
    last_snapshot: Arc<RwLock<Option<CachedSnapshot>>>,
    inner: Arc<RwLock<PersistedSmData>>,
}

impl MetadataStateMachine {
    pub fn open(dir: Option<&Path>, cache: Arc<MetadataCache>) -> RkResult<Self> {
        let (path, data) = match dir {
            Some(d) => {
                std::fs::create_dir_all(d)?;
                let p = d.join("raft_sm.json");
                let data = if p.exists() {
                    let raw = std::fs::read(&p)?;
                    serde_json::from_slice(&raw)
                        .map_err(|e| RkError::CorruptData(format!("corrupt raft_sm: {e}")))?
                } else {
                    PersistedSmData {
                        last_applied: None,
                        last_membership: StoredMembership::default(),
                        metadata: (*cache.load()).clone(),
                        snapshot_seq: 0,
                    }
                };
                (Some(p), data)
            }
            None => (
                None,
                PersistedSmData {
                    last_applied: None,
                    last_membership: StoredMembership::default(),
                    metadata: (*cache.load()).clone(),
                    snapshot_seq: 0,
                },
            ),
        };
        let initial_snapshot = if data.last_applied.is_some() {
            let payload = serde_json::to_vec(&data.metadata)
                .map_err(|e| RkError::Internal(format!("serialize initial snapshot: {e}")))?;
            Some((
                SnapshotMeta {
                    last_log_id: data.last_applied,
                    last_membership: data.last_membership.clone(),
                    snapshot_id: format!("snap-{}", data.snapshot_seq),
                },
                payload,
            ))
        } else {
            None
        };
        cache.publish(data.metadata.clone());
        Ok(Self {
            path,
            cache,
            io_state: Arc::new(Mutex::new(0)),
            sm_seq: Arc::new(AtomicU64::new(0)),
            applies_since_checkpoint: Arc::new(AtomicU64::new(0)),
            last_snapshot: Arc::new(RwLock::new(initial_snapshot)),
            inner: Arc::new(RwLock::new(data)),
        })
    }

    /// Replays any committed WAL entries applied after the last `raft_sm.json` checkpoint
    /// so `MetadataCache` is immediately current on crash recovery.
    fn catch_up_from_log_store(&self, log_store: &FileRaftLogStore) -> RkResult<()> {
        let start_idx = self
            .inner
            .read()
            .last_applied
            .map(|id| id.index)
            .unwrap_or(0);
        let entries = log_store.committed_entries_after(start_idx);
        if entries.is_empty() {
            return Ok(());
        }
        let snapshot_to_persist = {
            let mut data = self.inner.write();
            for entry in entries {
                data.last_applied = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => {}
                    EntryPayload::Normal(cmd) => {
                        let _ = data.metadata.apply(cmd);
                    }
                    EntryPayload::Membership(mem) => {
                        data.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                    }
                }
            }
            self.cache.publish(data.metadata.clone());
            data.clone()
        };
        if let Some(p) = &self.path {
            let mut last_seq = self.io_state.lock();
            let seq = self.sm_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let bytes = serde_json::to_vec(&snapshot_to_persist)
                .map_err(|e| RkError::Internal(format!("serialize raft_sm: {e}")))?;
            atomic_write_fsync(p, &bytes)?;
            *last_seq = seq;
        }
        Ok(())
    }

    async fn persist_async(&self, seq: u64, snapshot: PersistedSmData) -> std::io::Result<()> {
        let Some(p) = self.path.clone() else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let mut last_written = io_state.lock();
            if seq <= *last_written {
                return Ok(());
            }
            let bytes = serde_json::to_vec(&snapshot).map_err(std::io::Error::other)?;
            atomic_write_fsync(&p, &bytes)?;
            *last_written = seq;
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    async fn flush_checkpoint(&self) {
        let (seq, snap) = {
            let data = self.inner.read();
            let seq = self.sm_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (seq, data.clone())
        };
        if let Err(err) = self.persist_async(seq, snap).await {
            tracing::warn!(%err, "failed to flush raft_sm checkpoint on shutdown");
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MetadataStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<RaftNodeId>> {
        let (seq, snap_data, payload, meta) = {
            let mut data = self.inner.write();
            data.snapshot_seq += 1;
            let payload = serde_json::to_vec(&data.metadata)
                .map_err(|e| StorageIOError::read_state_machine(&e))?;
            let meta = SnapshotMeta {
                last_log_id: data.last_applied,
                last_membership: data.last_membership.clone(),
                snapshot_id: format!("snap-{}", data.snapshot_seq),
            };
            let seq = self.sm_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (seq, data.clone(), payload, meta)
        };
        self.persist_async(seq, snap_data)
            .await
            .map_err(|e| StorageIOError::write_state_machine(&e))?;
        *self.last_snapshot.write() = Some((meta.clone(), payload.clone()));
        self.applies_since_checkpoint
            .store(0, Ordering::Release);
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(payload)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for MetadataStateMachine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<RaftNodeId>>, StoredMembership<RaftNodeId, BasicNode>), StorageError<RaftNodeId>> {
        let data = self.inner.read();
        Ok((data.last_applied, data.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<MetadataApplyResult>, StorageError<RaftNodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut results = Vec::new();
        let mut count = 0u64;
        let mut force_checkpoint = false;
        let maybe_checkpoint = {
            let mut data = self.inner.write();
            for entry in entries {
                count += 1;
                data.last_applied = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => results.push(MetadataApplyResult::Ok),
                    EntryPayload::Normal(cmd) => {
                        if matches!(cmd, MetadataCommand::SetClusterId(_)) {
                            force_checkpoint = true;
                        }
                        results.push(data.metadata.apply(cmd));
                    }
                    EntryPayload::Membership(mem) => {
                        force_checkpoint = true;
                        data.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                        results.push(MetadataApplyResult::Ok);
                    }
                }
            }
            self.cache.publish(data.metadata.clone());
            let total = self
                .applies_since_checkpoint
                .fetch_add(count, Ordering::AcqRel)
                + count;
            if force_checkpoint || total >= SM_CHECKPOINT_INTERVAL {
                self.applies_since_checkpoint
                    .store(0, Ordering::Release);
                let seq = self.sm_seq.fetch_add(1, Ordering::AcqRel) + 1;
                Some((seq, data.clone()))
            } else {
                None
            }
        };
        if let Some((seq, snap)) = maybe_checkpoint {
            self.persist_async(seq, snap)
                .await
                .map_err(|e| StorageIOError::write_state_machine(&e))?;
        }
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<RaftNodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<RaftNodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let payload = snapshot.into_inner();
        let metadata: ClusterMetadata = serde_json::from_slice(&payload)
            .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
        let (seq, snap_data) = {
            let mut data = self.inner.write();
            data.last_applied = meta.last_log_id;
            data.last_membership = meta.last_membership.clone();
            data.metadata = metadata.clone();
            self.cache.publish(metadata);
            let seq = self.sm_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (seq, data.clone())
        };
        self.persist_async(seq, snap_data)
            .await
            .map_err(|e| StorageIOError::write_state_machine(&e))?;
        *self.last_snapshot.write() = Some((meta.clone(), payload));
        self.applies_since_checkpoint
            .store(0, Ordering::Release);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<RaftNodeId>> {
        let guard = self.last_snapshot.read();
        Ok(guard.as_ref().map(|(meta, payload)| Snapshot {
            meta: meta.clone(),
            snapshot: Box::new(Cursor::new(payload.clone())),
        }))
    }
}

/// Programmable Chaos Network Fault Injector for deterministic split-brain / network partition
/// testing. Disabled (`None`) in production with zero runtime overhead.
#[derive(Debug, Default)]
pub struct ChaosNetworkController {
    blocked_links: RwLock<HashSet<(NodeId, NodeId)>>,
}

impl ChaosNetworkController {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn block_link(&self, from: NodeId, to: NodeId) {
        self.blocked_links.write().insert((from, to));
    }

    /// Creates a symmetric network partition between `group_a` and `group_b`.
    pub fn partition(&self, group_a: &[NodeId], group_b: &[NodeId]) {
        let mut g = self.blocked_links.write();
        for &a in group_a {
            for &b in group_b {
                g.insert((a, b));
                g.insert((b, a));
            }
        }
    }

    /// Isolates a single node from all specified peers symmetrically.
    pub fn isolate_node(&self, node: NodeId, peers: &[NodeId]) {
        self.partition(&[node], peers);
    }

    /// Completely severs communication between every pair of nodes (1-1-1 total split).
    pub fn partition_all(&self, nodes: &[NodeId]) {
        let mut g = self.blocked_links.write();
        for &a in nodes {
            for &b in nodes {
                if a != b {
                    g.insert((a, b));
                }
            }
        }
    }

    pub fn heal_all(&self) {
        self.blocked_links.write().clear();
    }

    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked_links.read().contains(&(from, to))
    }
}

#[derive(Clone)]
struct TcpNetworkFactory {
    from_node: NodeId,
    chaos: Option<Arc<ChaosNetworkController>>,
    peer_ack_ms: Arc<RwLock<BTreeMap<NodeId, i64>>>,
    security: Arc<ClusterTransportSecurity>,
}

struct TcpNetworkClient {
    from_node: NodeId,
    target: RaftNodeId,
    addr: String,
    chaos: Option<Arc<ChaosNetworkController>>,
    peer_ack_ms: Arc<RwLock<BTreeMap<NodeId, i64>>>,
    security: Arc<ClusterTransportSecurity>,
    /// Persistent keep-alive connection reused across Raft heartbeats & AppendEntries RPCs
    /// to eliminate per-heartbeat TCP+mTLS handshake storms and TIME_WAIT port exhaustion.
    conn: Option<PersistentClusterStream>,
}

impl RaftNetworkFactory<TypeConfig> for TcpNetworkFactory {
    type Network = TcpNetworkClient;

    async fn new_client(&mut self, target: RaftNodeId, node: &BasicNode) -> Self::Network {
        TcpNetworkClient {
            from_node: self.from_node,
            target,
            addr: node.addr.clone(),
            chaos: self.chaos.clone(),
            peer_ack_ms: Arc::clone(&self.peer_ack_ms),
            security: Arc::clone(&self.security),
            conn: None,
        }
    }
}

impl TcpNetworkClient {
    fn check_partition(&self) -> Result<(), RkError> {
        if let Some(c) = &self.chaos
            && c.is_blocked(self.from_node, self.target as NodeId)
        {
            return Err(RkError::Consensus(format!(
                "network partition drops Raft RPC {} -> {}",
                self.from_node, self.target
            )));
        }
        Ok(())
    }

    async fn send_persistent(
        &mut self,
        req: &ClusterRpcRequest,
        timeout: Duration,
    ) -> RkResult<ClusterRpcResponse> {
        let wrapped_req;
        let outbound = if let Some(tok) = &self.security.auth_token {
            wrapped_req = ClusterRpcRequest::Authenticated {
                token: tok.clone(),
                inner: Box::new(req.clone()),
            };
            &wrapped_req
        } else {
            req
        };

        // Try existing persistent stream once; transparently reconnect on stale/closed socket.
        if let Some(stream) = self.conn.as_mut() {
            match tokio::time::timeout(timeout, stream.exchange(outbound)).await {
                Ok(Ok(resp)) => return Ok(resp),
                _ => {
                    self.conn = None;
                }
            }
        }

        let mut fresh = tokio::time::timeout(
            timeout,
            PersistentClusterStream::connect(&self.addr, &self.security),
        )
        .await
        .map_err(|_| RkError::Timeout(format!("cluster connect to {} timed out", self.addr)))??;

        let resp = tokio::time::timeout(timeout, fresh.exchange(outbound))
            .await
            .map_err(|_| RkError::Timeout(format!("cluster rpc to {} timed out", self.addr)))??;
        self.conn = Some(fresh);
        Ok(resp)
    }
}

impl RaftNetwork<TypeConfig> for TcpNetworkClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>> {
        if let Err(e) = self.check_partition() {
            self.conn = None;
            return Err(RPCError::Unreachable(Unreachable::new(&e)));
        }
        match self
            .send_persistent(&ClusterRpcRequest::AppendEntries(rpc), Duration::from_secs(3))
            .await
        {
            Ok(ClusterRpcResponse::AppendEntries(Ok(r))) => {
                self.peer_ack_ms
                    .write()
                    .insert(self.target as NodeId, now_epoch_ms());
                Ok(r)
            }
            Ok(ClusterRpcResponse::AppendEntries(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(other) => {
                self.conn = None;
                Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                    format!("unexpected append_entries response: {other:?}"),
                ))))
            }
            Err(e) => {
                self.conn = None;
                Err(RPCError::Unreachable(Unreachable::new(&e)))
            }
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId, InstallSnapshotError>>,
    > {
        if let Err(e) = self.check_partition() {
            self.conn = None;
            return Err(RPCError::Unreachable(Unreachable::new(&e)));
        }
        match self
            .send_persistent(
                &ClusterRpcRequest::InstallSnapshot(rpc),
                Duration::from_secs(15),
            )
            .await
        {
            Ok(ClusterRpcResponse::InstallSnapshot(Ok(r))) => Ok(r),
            Ok(ClusterRpcResponse::InstallSnapshot(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(other) => {
                self.conn = None;
                Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                    format!("unexpected install_snapshot response: {other:?}"),
                ))))
            }
            Err(e) => {
                self.conn = None;
                Err(RPCError::Unreachable(Unreachable::new(&e)))
            }
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RaftNodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>> {
        if let Err(e) = self.check_partition() {
            self.conn = None;
            return Err(RPCError::Unreachable(Unreachable::new(&e)));
        }
        match self
            .send_persistent(&ClusterRpcRequest::Vote(rpc), Duration::from_secs(3))
            .await
        {
            Ok(ClusterRpcResponse::Vote(Ok(r))) => Ok(r),
            Ok(ClusterRpcResponse::Vote(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(other) => {
                self.conn = None;
                Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                    format!("unexpected vote response: {other:?}"),
                ))))
            }
            Err(e) => {
                self.conn = None;
                Err(RPCError::Unreachable(Unreachable::new(&e)))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumVoterStatus {
    pub node_id: NodeId,
    pub log_end_offset: i64,
    pub last_fetch_timestamp_ms: i64,
    pub last_caught_up_timestamp_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumStatus {
    pub leader_id: Option<NodeId>,
    pub leader_epoch: i32,
    pub high_watermark: i64,
    pub voters: Vec<QuorumVoterStatus>,
}

/// Complete Control-Plane Raft node with built-in TCP RPC listener, transparent leader forwarding,
/// and seamless 1-node -> multi-node online cluster join.
pub struct ControllerRaftNode {
    node_id: NodeId,
    raft: Raft<TypeConfig>,
    state_machine: MetadataStateMachine,
    cache: Arc<MetadataCache>,
    local_rpc_addr: SocketAddr,
    chaos: Option<Arc<ChaosNetworkController>>,
    security: Arc<ClusterTransportSecurity>,
    peer_ack_ms: Arc<RwLock<BTreeMap<NodeId, i64>>>,
    /// Serializes dynamic voter/membership changes (`AddRaftVoter`, `RemoveRaftVoter`, `JoinCluster`)
    /// so concurrent calls can never overwrite each other's voter sets.
    membership_lock: tokio::sync::Mutex<()>,
    shutdown_tx: RwLock<Option<oneshot::Sender<()>>>,
}

impl std::fmt::Debug for ControllerRaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControllerRaftNode")
            .field("node_id", &self.node_id)
            .field("local_rpc_addr", &self.local_rpc_addr)
            .finish()
    }
}

impl ControllerRaftNode {
    pub async fn start(
        node_id: NodeId,
        bind_cluster_addr: &str,
        storage_dir: Option<&Path>,
        cache: Arc<MetadataCache>,
    ) -> RkResult<Arc<Self>> {
        Self::start_with_chaos(node_id, bind_cluster_addr, storage_dir, cache, None).await
    }

    pub async fn start_with_chaos(
        node_id: NodeId,
        bind_cluster_addr: &str,
        storage_dir: Option<&Path>,
        cache: Arc<MetadataCache>,
        chaos: Option<Arc<ChaosNetworkController>>,
    ) -> RkResult<Arc<Self>> {
        Self::start_with_security(
            node_id,
            bind_cluster_addr,
            storage_dir,
            cache,
            chaos,
            ClusterTransportSecurity::default(),
        )
        .await
    }

    pub async fn start_with_security(
        node_id: NodeId,
        bind_cluster_addr: &str,
        storage_dir: Option<&Path>,
        cache: Arc<MetadataCache>,
        chaos: Option<Arc<ChaosNetworkController>>,
        security: ClusterTransportSecurity,
    ) -> RkResult<Arc<Self>> {
        let raft_cfg = openraft::Config {
            cluster_name: "rustkafka-controller".into(),
            heartbeat_interval: 150,
            election_timeout_min: 450,
            election_timeout_max: 900,
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(2000),
            ..Default::default()
        }
        .validate()
        .map_err(|e| RkError::Consensus(format!("invalid raft config: {e}")))?;

        let log_store = FileRaftLogStore::open(storage_dir)?;
        let sm = MetadataStateMachine::open(storage_dir, Arc::clone(&cache))?;
        sm.catch_up_from_log_store(&log_store)?;
        let peer_ack_ms = Arc::new(RwLock::new(BTreeMap::new()));
        let security = Arc::new(security);
        let network = TcpNetworkFactory {
            from_node: node_id,
            chaos: chaos.clone(),
            peer_ack_ms: Arc::clone(&peer_ack_ms),
            security: Arc::clone(&security),
        };
        let raft = Raft::new(
            node_id as RaftNodeId,
            Arc::new(raft_cfg),
            network,
            log_store,
            sm.clone(),
        )
        .await
        .map_err(|e| RkError::Consensus(format!("failed to start openraft: {e}")))?;

        let listener = TcpListener::bind(bind_cluster_addr).await?;
        let local_rpc_addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let node = Arc::new(Self {
            node_id,
            raft,
            state_machine: sm,
            cache,
            local_rpc_addr,
            chaos,
            security,
            peer_ack_ms,
            membership_lock: tokio::sync::Mutex::new(()),
            shutdown_tx: RwLock::new(Some(shutdown_tx)),
        });

        let conn_sem = Arc::new(Semaphore::new(MAX_CLUSTER_RPC_CONNS));
        let server_node = Arc::clone(&node);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accept_res = listener.accept() => {
                        match accept_res {
                            Ok((stream, _)) => {
                                let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                                    tracing::warn!("cluster RPC connection limit reached; rejecting peer");
                                    drop(stream);
                                    continue;
                                };
                                let _ = stream.set_nodelay(true);
                                let n = Arc::clone(&server_node);
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    if let Some(acceptor) = &n.security.acceptor {
                                        match tokio::time::timeout(
                                            Duration::from_secs(5),
                                            acceptor.accept(stream),
                                        )
                                        .await
                                        {
                                            Ok(Ok(tls_stream)) => {
                                                let _ = n.handle_rpc_conn(tls_stream).await;
                                            }
                                            Ok(Err(err)) => {
                                                tracing::warn!(%err, "cluster RPC TLS accept failed");
                                            }
                                            Err(_) => {
                                                tracing::warn!("cluster RPC TLS accept timed out");
                                            }
                                        }
                                    } else {
                                        let _ = n.handle_rpc_conn(stream).await;
                                    }
                                });
                            }
                            Err(err) => {
                                tracing::warn!(%err, "Cluster Raft TCP accept error; backing off briefly");
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(node)
    }

    pub fn local_rpc_addr(&self) -> SocketAddr {
        self.local_rpc_addr
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn metadata_cache(&self) -> &Arc<MetadataCache> {
        &self.cache
    }

    /// Initializes a 1-node voter quorum (used by Standalone mode and first Cluster bootstrap node).
    pub async fn bootstrap_single_node(&self, advertise_cluster_addr: String) -> RkResult<()> {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            self.node_id as RaftNodeId,
            BasicNode {
                addr: advertise_cluster_addr,
            },
        );
        if !self.raft.is_initialized().await.unwrap_or(false) {
            match self.raft.initialize(nodes).await {
                Ok(()) => {}
                Err(e) => {
                    let msg = e.to_string().to_lowercase();
                    if !msg.contains("not allowed")
                        && !msg.contains("notallowed")
                        && !msg.contains("already")
                    {
                        return Err(RkError::Consensus(format!("raft initialize failed: {e}")));
                    }
                }
            }
        }
        self.wait_for_leader(std::time::Duration::from_secs(5)).await
    }

    /// Joins an existing cluster by contacting a seed peer's `cluster_addr`.
    pub async fn join_cluster(
        &self,
        seed_addr: &str,
        advertise_cluster_addr: String,
        broker: BrokerInfo,
        max_voters: usize,
    ) -> RkResult<String> {
        let resp = send_cluster_rpc(
            seed_addr,
            &ClusterRpcRequest::JoinCluster {
                node_id: self.node_id,
                cluster_addr: advertise_cluster_addr,
                broker,
                max_voters,
            },
            &self.security,
        )
        .await?;
        match resp {
            ClusterRpcResponse::Joined { cluster_id, .. } => {
                self.wait_for_leader(std::time::Duration::from_secs(5)).await?;
                Ok(cluster_id)
            }
            ClusterRpcResponse::Error(e) => Err(RkError::Consensus(e)),
            other => Err(RkError::Consensus(format!("unexpected join response: {other:?}"))),
        }
    }

    pub async fn wait_for_leader(&self, timeout: std::time::Duration) -> RkResult<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.raft.current_leader().await.is_some() {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RkError::Timeout("timed out waiting for Raft controller leader".into()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }

    pub async fn current_leader_id(&self) -> Option<NodeId> {
        self.raft.current_leader().await.map(|id| id as NodeId)
    }

    pub fn current_leader_addr(&self) -> Option<String> {
        let metrics = self.raft.metrics().borrow().clone();
        let lid = metrics.current_leader?;
        metrics
            .membership_config
            .membership()
            .get_node(&lid)
            .map(|n| n.addr.clone())
    }

    pub fn voter_ids(&self) -> Vec<NodeId> {
        let metrics = self.raft.metrics().borrow().clone();
        metrics
            .membership_config
            .membership()
            .voter_ids()
            .map(|id| id as NodeId)
            .collect()
    }

    /// Returns true if this Raft node already has persisted or initialized quorum state.
    pub async fn is_initialized(&self) -> bool {
        self.raft.is_initialized().await.unwrap_or(false)
    }

    /// Returns the current OpenRaft term as an `i32` coordinator epoch (>= 1).
    pub fn current_term_epoch(&self) -> i32 {
        let term = self.raft.metrics().borrow().current_term;
        i32::try_from(term.max(1)).unwrap_or(i32::MAX)
    }

    /// Dynamically adds a voter to the OpenRaft controller quorum (`AddRaftVoter`, API 80).
    pub async fn add_raft_voter(&self, node_id: NodeId, addr: String) -> RkResult<()> {
        if node_id < 0 || addr.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "voter_id must be non-negative and listener address non-empty",
            ));
        }
        let _mem_guard = self.membership_lock.lock().await;
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.current_leader != Some(self.node_id as RaftNodeId) {
            return Err(RkError::kafka(
                ErrorCode::NotController,
                "AddRaftVoter must be handled by the active controller",
            ));
        }
        let rid = node_id as RaftNodeId;
        let current_voters: BTreeSet<RaftNodeId> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        if current_voters.contains(&rid) {
            return Err(RkError::kafka(
                ErrorCode::DuplicateVoter,
                format!("voter {node_id} is already in the controller quorum"),
            ));
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            self.raft.add_learner(rid, BasicNode { addr }, true),
        )
        .await
        .map_err(|_| RkError::kafka(ErrorCode::RequestTimedOut, format!("add_learner({node_id}) timed out")))?
        .map_err(|e| {
            RkError::kafka(
                ErrorCode::InconsistentVoterSet,
                format!("add_learner({node_id}) failed: {e}"),
            )
        })?;
        let mut next_voters = current_voters;
        next_voters.insert(rid);
        tokio::time::timeout(
            Duration::from_secs(10),
            self.raft.change_membership(next_voters, true),
        )
        .await
        .map_err(|_| RkError::kafka(ErrorCode::RequestTimedOut, format!("change_membership add({node_id}) timed out")))?
        .map_err(|e| {
            RkError::kafka(
                ErrorCode::InconsistentVoterSet,
                format!("change_membership add({node_id}) failed: {e}"),
            )
        })?;
        Ok(())
    }

    /// Dynamically removes a voter from the OpenRaft controller quorum (`RemoveRaftVoter`, API 81).
    pub async fn remove_raft_voter(&self, node_id: NodeId) -> RkResult<()> {
        let _mem_guard = self.membership_lock.lock().await;
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.current_leader != Some(self.node_id as RaftNodeId) {
            return Err(RkError::kafka(
                ErrorCode::NotController,
                "RemoveRaftVoter must be handled by the active controller",
            ));
        }
        let rid = node_id as RaftNodeId;
        let mut voters: BTreeSet<RaftNodeId> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        if !voters.contains(&rid) {
            return Err(RkError::kafka(
                ErrorCode::VoterNotFound,
                format!("voter {node_id} is not part of the controller quorum"),
            ));
        }
        if voters.len() <= 1 {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "cannot remove the last remaining controller voter",
            ));
        }
        voters.remove(&rid);
        tokio::time::timeout(
            Duration::from_secs(10),
            self.raft.change_membership(voters, false),
        )
        .await
        .map_err(|_| RkError::kafka(ErrorCode::RequestTimedOut, format!("change_membership remove({node_id}) timed out")))?
        .map_err(|e| {
            RkError::kafka(
                ErrorCode::InconsistentVoterSet,
                format!("change_membership remove({node_id}) failed: {e}"),
            )
        })?;
        Ok(())
    }

    /// Returns real OpenRaft term, committed log index, and per-voter replication progress.
    pub fn quorum_status(&self) -> QuorumStatus {
        let metrics = self.raft.metrics().borrow().clone();
        let leader_id = metrics.current_leader.map(|id| id as NodeId);
        let leader_epoch = i32::try_from(metrics.current_term).unwrap_or(i32::MAX);
        let last_log = metrics.last_log_index.unwrap_or(0) as i64;
        let high_watermark = metrics
            .last_applied
            .or_else(|| self.state_machine.inner.read().last_applied)
            .map(|id| id.index as i64)
            .unwrap_or(0);
        let now = now_epoch_ms();
        let acks = self.peer_ack_ms.read();

        let voters = metrics
            .membership_config
            .membership()
            .voter_ids()
            .map(|rid| {
                let nid = rid as NodeId;
                if nid == self.node_id {
                    QuorumVoterStatus {
                        node_id: nid,
                        log_end_offset: last_log,
                        last_fetch_timestamp_ms: now,
                        last_caught_up_timestamp_ms: now,
                    }
                } else if let Some(ref repl) = metrics.replication {
                    let matched = repl
                        .get(&rid)
                        .and_then(|opt| opt.map(|id| id.index as i64))
                        .unwrap_or(-1);
                    let last_ack = acks.get(&nid).copied().unwrap_or(-1);
                    let caught_up = if matched >= high_watermark && last_ack > 0 {
                        last_ack
                    } else {
                        -1
                    };
                    QuorumVoterStatus {
                        node_id: nid,
                        log_end_offset: matched,
                        last_fetch_timestamp_ms: last_ack,
                        last_caught_up_timestamp_ms: caught_up,
                    }
                } else {
                    // Follower view does not have leader replication table; report unknown (-1)
                    QuorumVoterStatus {
                        node_id: nid,
                        log_end_offset: -1,
                        last_fetch_timestamp_ms: -1,
                        last_caught_up_timestamp_ms: -1,
                    }
                }
            })
            .collect();

        QuorumStatus {
            leader_id,
            leader_epoch,
            high_watermark,
            voters,
        }
    }

    /// Proposes a `MetadataCommand` through Raft; automatically forwards to leader if called on follower.
    pub async fn propose(&self, cmd: MetadataCommand) -> RkResult<MetadataApplyResult> {
        let write_fut = self.raft.client_write(cmd.clone());
        match tokio::time::timeout(std::time::Duration::from_secs(4), write_fut).await {
            Err(_) => Err(RkError::Timeout("raft client_write timed out (possible network partition)".into())),
            Ok(Ok(resp)) => Ok(resp.data),
            Ok(Err(RaftError::APIError(openraft::error::ClientWriteError::ForwardToLeader(fwd)))) => {
                if let Some(lid) = fwd.leader_id
                    && let Some(c) = &self.chaos
                    && c.is_blocked(self.node_id, lid as NodeId)
                {
                    return Err(RkError::Consensus(format!(
                        "network partition blocks proposal forward {} -> {lid}",
                        self.node_id
                    )));
                }
                let target_addr = fwd
                    .leader_node
                    .map(|n| n.addr)
                    .or_else(|| self.current_leader_addr())
                    .ok_or_else(|| RkError::Consensus("no controller leader available".into()))?;
                match send_cluster_rpc(
                    &target_addr,
                    &ClusterRpcRequest::ForwardProposal(cmd),
                    &self.security,
                )
                .await?
                {
                    ClusterRpcResponse::Proposal(Ok(res)) => Ok(res),
                    ClusterRpcResponse::Proposal(Err(e)) => Err(RkError::Consensus(e)),
                    ClusterRpcResponse::Error(e) => Err(RkError::Consensus(e)),
                    other => Err(RkError::Consensus(format!("unexpected forward resp: {other:?}"))),
                }
            }
            Ok(Err(e)) => Err(RkError::Consensus(format!("raft client_write failed: {e}"))),
        }
    }

    /// Proposes a command ONLY if this node is currently the active Raft Leader, NEVER forwarding
    /// to another node. Essential for `FenceBroker` so a deposed minority leader cannot forward
    /// stale peer-failure suspicions to a newly elected majority leader after partition heal.
    pub async fn propose_if_leader(&self, cmd: MetadataCommand) -> RkResult<MetadataApplyResult> {
        let write_fut = self.raft.client_write(cmd);
        match tokio::time::timeout(std::time::Duration::from_secs(3), write_fut).await {
            Err(_) => Err(RkError::Timeout("raft leader-only write timed out".into())),
            Ok(Ok(resp)) => Ok(resp.data),
            Ok(Err(e)) => Err(RkError::Consensus(format!("not active leader for local write: {e}"))),
        }
    }

    async fn handle_join_on_leader(
        &self,
        node_id: NodeId,
        cluster_addr: String,
        broker: BrokerInfo,
        max_voters: usize,
    ) -> ClusterRpcResponse {
        // Forward to actual leader if this seed node is a follower
        if self.raft.current_leader().await != Some(self.node_id as RaftNodeId) {
            if let Some(leader_addr) = self.current_leader_addr() {
                return match send_cluster_rpc(
                    &leader_addr,
                    &ClusterRpcRequest::JoinCluster {
                        node_id,
                        cluster_addr,
                        broker,
                        max_voters,
                    },
                    &self.security,
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => ClusterRpcResponse::Error(e.to_string()),
                };
            }
            return ClusterRpcResponse::Error("controller leader not yet elected".into());
        }

        let _mem_guard = self.membership_lock.lock().await;
        let rid = node_id as RaftNodeId;
        let basic = BasicNode { addr: cluster_addr };
        let mut voters: BTreeSet<RaftNodeId> = self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        let already_member = self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .get_node(&rid)
            .is_some();

        let mut promoted = false;
        if !already_member {
            match tokio::time::timeout(
                Duration::from_secs(10),
                self.raft.add_learner(rid, basic, true),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    return ClusterRpcResponse::Error(format!("add_learner failed: {e}"));
                }
                Err(_) => {
                    return ClusterRpcResponse::Error("add_learner timed out".into());
                }
            }
        }
        if voters.len() < max_voters && !voters.contains(&rid) {
            voters.insert(rid);
            match tokio::time::timeout(
                Duration::from_secs(10),
                self.raft.change_membership(voters, true),
            )
            .await
            {
                Ok(Ok(_)) => promoted = true,
                Ok(Err(e)) => {
                    return ClusterRpcResponse::Error(format!("change_membership failed: {e}"));
                }
                Err(_) => {
                    return ClusterRpcResponse::Error("change_membership timed out".into());
                }
            }
        }

        if let Err(e) = self.propose(MetadataCommand::RegisterBroker(broker)).await {
            return ClusterRpcResponse::Error(format!("register joined broker failed: {e}"));
        }

        ClusterRpcResponse::Joined {
            cluster_id: self.cache.load().cluster_id.clone(),
            leader_id: Some(self.node_id),
            promoted_to_voter: promoted,
        }
    }

    async fn handle_rpc_conn<S>(&self, mut stream: S) -> RkResult<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        loop {
            let mut len_buf = [0u8; 4];
            match tokio::time::timeout(CLUSTER_RPC_IDLE_TIMEOUT, stream.read_exact(&mut len_buf))
                .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => return Ok(()), // idle keep-alive timeout
            }
            let req_len = u32::from_be_bytes(len_buf) as usize;
            let buf = tokio::time::timeout(
                CLUSTER_RPC_IO_TIMEOUT,
                read_bounded_rpc_payload(&mut stream, req_len),
            )
            .await
            .map_err(|_| RkError::Timeout("cluster rpc payload read timed out".into()))??;
            let raw_req: ClusterRpcRequest = serde_json::from_slice(&buf)
                .map_err(|e| RkError::Consensus(format!("invalid cluster rpc json: {e}")))?;

            let req = match (&self.security.auth_token, raw_req) {
                (Some(expected), ClusterRpcRequest::Authenticated { token, inner }) => {
                    if !constant_time_token_eq(token.as_bytes(), expected.as_bytes()) {
                        let out = serde_json::to_vec(&ClusterRpcResponse::Error(
                            "unauthorized cluster RPC token".into(),
                        ))
                        .map_err(|e| RkError::Consensus(format!("serialize cluster resp: {e}")))?;
                        let _ = tokio::time::timeout(CLUSTER_RPC_IO_TIMEOUT, async {
                            stream.write_all(&(out.len() as u32).to_be_bytes()).await?;
                            stream.write_all(&out).await?;
                            stream.flush().await
                        })
                        .await;
                        return Ok(());
                    }
                    *inner
                }
                (Some(_), _) => {
                    let out = serde_json::to_vec(&ClusterRpcResponse::Error(
                        "cluster RPC requires authentication token".into(),
                    ))
                    .map_err(|e| RkError::Consensus(format!("serialize cluster resp: {e}")))?;
                    let _ = tokio::time::timeout(CLUSTER_RPC_IO_TIMEOUT, async {
                        stream.write_all(&(out.len() as u32).to_be_bytes()).await?;
                        stream.write_all(&out).await?;
                        stream.flush().await
                    })
                    .await;
                    return Ok(());
                }
                (None, ClusterRpcRequest::Authenticated { inner, .. }) => *inner,
                (None, other) => other,
            };

            let resp = match req {
                ClusterRpcRequest::Vote(v) => ClusterRpcResponse::Vote(self.raft.vote(v).await),
                ClusterRpcRequest::AppendEntries(a) => {
                    ClusterRpcResponse::AppendEntries(self.raft.append_entries(a).await)
                }
                ClusterRpcRequest::InstallSnapshot(s) => {
                    ClusterRpcResponse::InstallSnapshot(self.raft.install_snapshot(s).await)
                }
                // Use leader-only local proposal to prevent forwarding ping-pong loops on step-down.
                ClusterRpcRequest::ForwardProposal(cmd) => match self.propose_if_leader(cmd).await {
                    Ok(res) => ClusterRpcResponse::Proposal(Ok(res)),
                    Err(e) => ClusterRpcResponse::Proposal(Err(e.to_string())),
                },
                ClusterRpcRequest::JoinCluster {
                    node_id,
                    cluster_addr,
                    broker,
                    max_voters,
                } => {
                    self.handle_join_on_leader(node_id, cluster_addr, broker, max_voters)
                        .await
                }
                ClusterRpcRequest::GetClusterLeader => ClusterRpcResponse::ClusterLeader {
                    leader_id: self.current_leader_id().await,
                    leader_addr: self.current_leader_addr(),
                    cluster_id: self.cache.load().cluster_id.clone(),
                },
                ClusterRpcRequest::Authenticated { .. } => {
                    ClusterRpcResponse::Error("nested authenticated cluster RPC not allowed".into())
                }
            };

            let out = serde_json::to_vec(&resp)
                .map_err(|e| RkError::Consensus(format!("serialize cluster resp: {e}")))?;
            tokio::time::timeout(CLUSTER_RPC_IO_TIMEOUT, async {
                stream.write_all(&(out.len() as u32).to_be_bytes()).await?;
                stream.write_all(&out).await?;
                stream.flush().await
            })
            .await
            .map_err(|_| RkError::Timeout("cluster rpc response write timed out".into()))??;
        }
    }

    pub async fn shutdown(&self) {
        if let Some(tx) = self.shutdown_tx.write().take() {
            let _ = tx.send(());
        }
        let _ = self.raft.shutdown().await;
        self.state_machine.flush_checkpoint().await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use uuid::Uuid;

    use super::*;

    fn mk_broker(id: NodeId, cluster_addr: String) -> BrokerInfo {
        BrokerInfo {
            node_id: id,
            host: "127.0.0.1".into(),
            port: 9090 + id,
            cluster_addr,
            rack: Some(format!("az-{id}")),
            epoch: 1,
            fenced: false,
            last_heartbeat_ms: 1000,
        }
    }

    #[tokio::test]
    async fn single_node_bootstrap_expands_seamlessly_to_three_node_raft_cluster() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let d3 = tempfile::tempdir().unwrap();

        let c1 = MetadataCache::new(ClusterMetadata::new("rk-cluster-1"));
        let n1 = ControllerRaftNode::start(1, "127.0.0.1:0", Some(d1.path()), Arc::clone(&c1))
            .await
            .unwrap();
        let addr1 = n1.local_rpc_addr().to_string();
        n1.bootstrap_single_node(addr1.clone()).await.unwrap();
        n1.propose(MetadataCommand::RegisterBroker(mk_broker(1, addr1.clone())))
            .await
            .unwrap();

        // Dynamically join Node 2 and Node 3 online!
        let c2 = MetadataCache::new(ClusterMetadata::new("pending"));
        let n2 = ControllerRaftNode::start(2, "127.0.0.1:0", Some(d2.path()), Arc::clone(&c2))
            .await
            .unwrap();
        let addr2 = n2.local_rpc_addr().to_string();
        let cid2 = n2
            .join_cluster(&addr1, addr2.clone(), mk_broker(2, addr2.clone()), 3)
            .await
            .unwrap();
        assert_eq!(cid2, "rk-cluster-1");

        let c3 = MetadataCache::new(ClusterMetadata::new("pending"));
        let n3 = ControllerRaftNode::start(3, "127.0.0.1:0", Some(d3.path()), Arc::clone(&c3))
            .await
            .unwrap();
        let addr3 = n3.local_rpc_addr().to_string();
        n3.join_cluster(&addr1, addr3.clone(), mk_broker(3, addr3.clone()), 3)
            .await
            .unwrap();

        // Propose topic creation on Follower (Node 3) -> transparently forwards to Leader (Node 1)
        let tid = Uuid::new_v4();
        let res = n3
            .propose(MetadataCommand::CreateTopic {
                name: "payments".into(),
                topic_id: tid,
                num_partitions: 3,
                replication_factor: 3,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            })
            .await
            .unwrap();
        assert_eq!(res, MetadataApplyResult::TopicCreated(tid));

        // Wait briefly for replication to all 3 metadata caches
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(c1.load().topics.contains_key("payments"));
        assert!(c2.load().topics.contains_key("payments"));
        assert!(c3.load().topics.contains_key("payments"));
        assert_eq!(n1.voter_ids().len(), 3);

        n3.shutdown().await;
        n2.shutdown().await;
        n1.shutdown().await;
    }

    #[tokio::test]
    async fn chaos_network_partition_minority_isolated_no_split_brain_and_total_split_cp_safety() {
        let chaos = ChaosNetworkController::new();
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let d3 = tempfile::tempdir().unwrap();

        let c1 = MetadataCache::new(ClusterMetadata::new("rk-chaos-split"));
        let n1 = ControllerRaftNode::start_with_chaos(
            1,
            "127.0.0.1:0",
            Some(d1.path()),
            Arc::clone(&c1),
            Some(Arc::clone(&chaos)),
        )
        .await
        .unwrap();
        let addr1 = n1.local_rpc_addr().to_string();
        n1.bootstrap_single_node(addr1.clone()).await.unwrap();
        n1.propose(MetadataCommand::RegisterBroker(mk_broker(1, addr1.clone())))
            .await
            .unwrap();

        let c2 = MetadataCache::new(ClusterMetadata::new("pending"));
        let n2 = ControllerRaftNode::start_with_chaos(
            2,
            "127.0.0.1:0",
            Some(d2.path()),
            Arc::clone(&c2),
            Some(Arc::clone(&chaos)),
        )
        .await
        .unwrap();
        let addr2 = n2.local_rpc_addr().to_string();
        n2.join_cluster(&addr1, addr2.clone(), mk_broker(2, addr2.clone()), 3)
            .await
            .unwrap();

        let c3 = MetadataCache::new(ClusterMetadata::new("pending"));
        let n3 = ControllerRaftNode::start_with_chaos(
            3,
            "127.0.0.1:0",
            Some(d3.path()),
            Arc::clone(&c3),
            Some(Arc::clone(&chaos)),
        )
        .await
        .unwrap();
        let addr3 = n3.local_rpc_addr().to_string();
        n3.join_cluster(&addr1, addr3.clone(), mk_broker(3, addr3.clone()), 3)
            .await
            .unwrap();

        assert_eq!(n1.current_leader_id().await, Some(1));

        // Phase A: Network Partition [Node 1 (old leader)] | [Node 2, Node 3 (majority)]
        chaos.isolate_node(1, &[2, 3]);

        // Wait for majority [2, 3] to elect a new leader
        let mut majority_leader = None;
        for _ in 0..60 {
            if let Some(lid) = n2.current_leader_id().await
                && (lid == 2 || lid == 3)
            {
                majority_leader = Some(lid);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let ml = majority_leader.expect("majority [2, 3] must elect a new Raft leader");

        // Majority continues committing proposals cleanly
        let maj_node = if ml == 2 { &n2 } else { &n3 };
        let tid_maj = Uuid::new_v4();
        maj_node
            .propose(MetadataCommand::CreateTopic {
                name: "majority-committed".into(),
                topic_id: tid_maj,
                num_partitions: 1,
                replication_factor: 2,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            })
            .await
            .expect("majority partition must commit proposals");

        // Isolated minority Node 1 MUST NOT commit any split-brain proposal!
        let stale_res = n1
            .propose(MetadataCommand::CreateTopic {
                name: "split-brain-forbidden".into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 1,
                replication_factor: 1,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            })
            .await;
        assert!(
            stale_res.is_err(),
            "isolated minority leader MUST NOT commit proposals (split-brain guard)"
        );

        // Heal partition -> Node 1 steps down & catches up with majority cleanly
        chaos.heal_all();
        for _ in 0..50 {
            if c1.load().topics.contains_key("majority-committed") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(c1.load().topics.contains_key("majority-committed"));
        assert!(!c1.load().topics.contains_key("split-brain-forbidden"));
        assert!(!c2.load().topics.contains_key("split-brain-forbidden"));
        assert!(!c3.load().topics.contains_key("split-brain-forbidden"));

        // Phase B: Total 1-1-1 network isolation -> ZERO nodes may commit (CP safety)
        chaos.partition_all(&[1, 2, 3]);
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let cmd_cp = || MetadataCommand::UpdateBrokerConfigs {
            node_id: 1,
            updates: BTreeMap::from([("k".into(), "forbidden".into())]),
            deletes: vec![],
        };
        let (r1, r2, r3) = tokio::join!(n1.propose(cmd_cp()), n2.propose(cmd_cp()), n3.propose(cmd_cp()));
        assert!(r1.is_err() && r2.is_err() && r3.is_err(), "1-1-1 total split must reject all writes");

        // Heal all -> cluster re-converges and accepts proposals again
        chaos.heal_all();
        let mut healed = false;
        for _ in 0..60 {
            if n2.propose(MetadataCommand::UpdateBrokerConfigs {
                node_id: 2,
                updates: BTreeMap::from([("healed".into(), "true".into())]),
                deletes: vec![],
            })
            .await
            .is_ok()
            {
                healed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(healed, "cluster must recover after 1-1-1 network partition heals");

        n3.shutdown().await;
        n2.shutdown().await;
        n1.shutdown().await;
    }

    #[tokio::test]
    async fn wal_crash_recovery_and_authenticated_tls_cluster_rpc() {
        // 1. WAL crash recovery without calling shutdown() (verifies fsynced WAL catch-up)
        let dir = tempfile::tempdir().unwrap();
        let c1 = MetadataCache::new(ClusterMetadata::new("wal-cluster"));
        {
            let n1 = ControllerRaftNode::start(1, "127.0.0.1:0", Some(dir.path()), c1.clone())
                .await
                .unwrap();
            n1.bootstrap_single_node(n1.local_rpc_addr().to_string())
                .await
                .unwrap();
            n1.propose(MetadataCommand::RegisterBroker(mk_broker(
                1,
                n1.local_rpc_addr().to_string(),
            )))
            .await
            .unwrap();
            n1.propose(MetadataCommand::CreateTopic {
                name: "wal-durable-topic".into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 2,
                replication_factor: 1,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            })
            .await
            .unwrap();
            // Abrupt drop without shutdown()
        }
        assert!(dir.path().join("raft_log.wal").exists());
        assert!(dir.path().join("raft_meta.json").exists());

        let c_recovered = MetadataCache::new(ClusterMetadata::new("fresh-placeholder"));
        let n_rec = ControllerRaftNode::start(1, "127.0.0.1:0", Some(dir.path()), c_recovered.clone())
            .await
            .unwrap();
        // MetadataCache must ALREADY contain committed WAL state right after open
        assert!(c_recovered.load().topics.contains_key("wal-durable-topic"));
        let q = n_rec.quorum_status();
        assert!(q.high_watermark >= 1);
        n_rec.shutdown().await;

        // 2. TLS + cluster auth token enforcement on Control Plane Raft RPCs
        let cert_dir = tempfile::tempdir().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(vec!["rustkafka-ca".into()]).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let mut leaf_params =
            rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
        leaf_params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();

        let ca_p = cert_dir.path().join("ca.crt");
        let cert_p = cert_dir.path().join("node.crt");
        let key_p = cert_dir.path().join("node.key");
        std::fs::write(&ca_p, ca_cert.pem()).unwrap();
        std::fs::write(&cert_p, leaf_cert.pem()).unwrap();
        std::fs::write(&key_p, leaf_key.serialize_pem()).unwrap();

        let mk_sec = |token: &str| ClusterTransportSecurity {
            acceptor: Some(rk_security::build_tls_acceptor(&cert_p, &key_p, Some(&ca_p), true).unwrap()),
            connector: Some(rk_security::build_tls_connector(Some(&ca_p), Some(&cert_p), Some(&key_p)).unwrap()),
            server_name_override: Some("localhost".into()),
            auth_token: Some(token.to_string()),
        };

        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let mc1 = MetadataCache::new(ClusterMetadata::new("tls-raft"));
        let mc2 = MetadataCache::new(ClusterMetadata::new("tls-raft"));
        let rn1 = ControllerRaftNode::start_with_security(
            1,
            "127.0.0.1:0",
            Some(d1.path()),
            mc1.clone(),
            None,
            mk_sec("cluster-secret-42"),
        )
        .await
        .unwrap();
        let addr1 = rn1.local_rpc_addr().to_string();
        rn1.bootstrap_single_node(addr1.clone()).await.unwrap();
        rn1.propose(MetadataCommand::RegisterBroker(mk_broker(1, addr1.clone())))
            .await
            .unwrap();

        // Wrong token must be rejected
        let bad_resp = send_cluster_rpc(
            &addr1,
            &ClusterRpcRequest::GetClusterLeader,
            &mk_sec("wrong-token"),
        )
        .await
        .unwrap();
        assert!(matches!(bad_resp, ClusterRpcResponse::Error(_)));

        // Matching mTLS + token joins cleanly
        let rn2 = ControllerRaftNode::start_with_security(
            2,
            "127.0.0.1:0",
            Some(d2.path()),
            mc2.clone(),
            None,
            mk_sec("cluster-secret-42"),
        )
        .await
        .unwrap();
        let addr2 = rn2.local_rpc_addr().to_string();
        rn2.join_cluster(&addr1, addr2.clone(), mk_broker(2, addr2), 5)
            .await
            .unwrap();
        assert_eq!(rn1.voter_ids(), vec![1, 2]);

        rn2.shutdown().await;
        rn1.shutdown().await;
    }

    #[test]
    fn wal_migration_crash_after_wal_before_meta_preserves_vote_and_committed() {
        let dir = tempfile::tempdir().unwrap();
        let legacy_path = dir.path().join("raft_log.json");
        let wal_path = dir.path().join("raft_log.wal");
        let meta_path = dir.path().join("raft_meta.json");

        let committed_id = LogId::new(openraft::CommittedLeaderId::new(7, 2), 5);
        let purged_id = LogId::new(openraft::CommittedLeaderId::new(4, 1), 2);
        let vote = Vote::new(7, 2);
        let mut logs = BTreeMap::new();
        for idx in 3..=5u64 {
            logs.insert(
                idx,
                Entry::<TypeConfig> {
                    log_id: LogId::new(openraft::CommittedLeaderId::new(7, 2), idx),
                    payload: EntryPayload::Blank,
                },
            );
        }
        let legacy = PersistedLogData {
            vote: Some(vote),
            committed: Some(committed_id),
            last_purged: Some(purged_id),
            logs,
        };
        std::fs::write(&legacy_path, serde_json::to_vec(&legacy).unwrap()).unwrap();
        // Simulate crash right after writing `raft_log.wal` and BEFORE committing `raft_meta.json`.
        std::fs::write(&wal_path, b"partial-or-prior-wal").unwrap();
        assert!(!meta_path.exists());

        let store = FileRaftLogStore::open(Some(dir.path())).unwrap();
        let inner = store.inner.read();
        assert_eq!(inner.vote, Some(vote));
        assert_eq!(inner.committed, Some(committed_id));
        assert_eq!(inner.last_purged, Some(purged_id));
        assert_eq!(inner.logs.len(), 3);
        assert!(meta_path.exists());
        assert!(!legacy_path.exists());
    }

    #[test]
    fn wal_committed_corruption_errors_instead_of_silent_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let meta_path = dir.path().join("raft_meta.json");
        let wal_path = dir.path().join("raft_log.wal");

        let committed_id = LogId::new(openraft::CommittedLeaderId::new(1, 1), 3);
        let meta = PersistedLogMeta {
            vote: Some(Vote::new(1, 1)),
            committed: Some(committed_id),
            last_purged: None,
        };
        std::fs::write(&meta_path, serde_json::to_vec(&meta).unwrap()).unwrap();

        // Write entry 1 cleanly, then corrupt frame 2 header with huge bogus length.
        let e1 = Entry::<TypeConfig> {
            log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), 1),
            payload: EntryPayload::Blank,
        };
        let mut wal_bytes = encode_wal_frame(&e1).unwrap();
        wal_bytes.extend_from_slice(&0x00FF_FFFFu32.to_be_bytes());
        wal_bytes.extend_from_slice(&0xDEAD_BEEFu32.to_be_bytes());
        wal_bytes.extend_from_slice(b"corrupt");
        std::fs::write(&wal_path, &wal_bytes).unwrap();

        let err = FileRaftLogStore::open(Some(dir.path())).unwrap_err();
        assert!(
            matches!(err, RkError::CorruptData(_)),
            "missing committed WAL entries must fail-fast instead of silent truncation, got {err:?}"
        );
    }

    #[tokio::test]
    async fn snapshot_immutability_and_meta_first_purge() {
        use openraft::storage::{RaftLogStorage, RaftStateMachine};
        let dir = tempfile::tempdir().unwrap();
        let mut store = FileRaftLogStore::open(Some(dir.path())).unwrap();
        let entries: Vec<Entry<TypeConfig>> = (1..=3u64)
            .map(|i| Entry::<TypeConfig> {
                log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), i),
                payload: EntryPayload::Blank,
            })
            .collect();
        {
            let mut guard = store.inner.write();
            for e in &entries {
                guard.logs.insert(e.log_id.index, e.clone());
            }
            guard.committed = Some(entries[2].log_id);
        }
        let mut wal_bytes = Vec::new();
        for e in &entries {
            wal_bytes.extend_from_slice(&encode_wal_frame(e).unwrap());
        }
        std::fs::write(store.wal_path.as_ref().unwrap(), &wal_bytes).unwrap();

        // Purge through index 2 and verify reopen preserves last_purged=2 and entry 3
        store.purge(entries[1].log_id).await.unwrap();
        let reopened = FileRaftLogStore::open(Some(dir.path())).unwrap();
        {
            let inner = reopened.inner.read();
            assert_eq!(inner.last_purged, Some(entries[1].log_id));
            assert_eq!(inner.logs.keys().copied().collect::<Vec<_>>(), vec![3]);
        }

        // Verify get_current_snapshot returns immutable bytes even after subsequent mutations
        let cache = MetadataCache::new(ClusterMetadata::new("snap-c"));
        let mut sm = MetadataStateMachine::open(Some(dir.path()), cache).unwrap();
        let mut builder = sm.get_snapshot_builder().await;
        let snap1 = builder.build_snapshot().await.unwrap();
        let snap1_bytes = snap1.snapshot.into_inner();
        {
            let mut g = sm.inner.write();
            g.metadata.cluster_id = "mutated-after-snapshot".into();
        }
        let snap2 = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(
            snap2.snapshot.into_inner(),
            snap1_bytes,
            "get_current_snapshot must return immutable snapshot bytes"
        );
    }
}
