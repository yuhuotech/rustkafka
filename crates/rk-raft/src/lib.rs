use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Debug;
use std::io::Cursor;
use std::net::SocketAddr;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{BasicNode, Entry, EntryPayload, LogId, OptionalSend, Raft, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote};
use parking_lot::RwLock;
use rk_common::{NodeId, RkError, RkResult};
use rk_metadata::{BrokerInfo, ClusterMetadata, MetadataApplyResult, MetadataCache, MetadataCommand};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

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

async fn send_cluster_rpc(addr: &str, req: &ClusterRpcRequest) -> RkResult<ClusterRpcResponse> {
    let io_future = async {
        let mut stream = TcpStream::connect(addr)
            .await
            .map_err(|e| RkError::Consensus(format!("connect cluster peer {addr}: {e}")))?;
        let payload = serde_json::to_vec(req)
            .map_err(|e| RkError::Consensus(format!("serialize cluster rpc: {e}")))?;
        stream.write_all(&(payload.len() as u32).to_be_bytes()).await?;
        stream.write_all(&payload).await?;
        stream.flush().await?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        if resp_len > 64 * 1024 * 1024 {
            return Err(RkError::Consensus(format!(
                "cluster rpc response too large: {resp_len}"
            )));
        }
        let mut resp_buf = vec![0u8; resp_len];
        stream.read_exact(&mut resp_buf).await?;
        serde_json::from_slice(&resp_buf)
            .map_err(|e| RkError::Consensus(format!("decode cluster rpc response: {e}")))
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), io_future)
        .await
        .map_err(|_| RkError::Timeout(format!("cluster rpc to {addr} timed out")))?
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedLogData {
    vote: Option<Vote<RaftNodeId>>,
    committed: Option<LogId<RaftNodeId>>,
    last_purged: Option<LogId<RaftNodeId>>,
    logs: BTreeMap<u64, Entry<TypeConfig>>,
}

/// Persistent file-backed OpenRaft v2 log store.
#[derive(Debug, Clone)]
pub struct FileRaftLogStore {
    path: Option<PathBuf>,
    inner: Arc<RwLock<PersistedLogData>>,
}

impl FileRaftLogStore {
    pub fn open(dir: Option<&Path>) -> RkResult<Self> {
        let (path, data) = match dir {
            Some(d) => {
                std::fs::create_dir_all(d)?;
                let p = d.join("raft_log.json");
                let data = if p.exists() {
                    let raw = std::fs::read(&p)?;
                    serde_json::from_slice(&raw)
                        .map_err(|e| RkError::CorruptData(format!("corrupt raft_log: {e}")))?
                } else {
                    PersistedLogData::default()
                };
                (Some(p), data)
            }
            None => (None, PersistedLogData::default()),
        };
        Ok(Self {
            path,
            inner: Arc::new(RwLock::new(data)),
        })
    }

    #[allow(clippy::result_large_err)]
    fn persist(&self, data: &PersistedLogData) -> Result<(), StorageError<RaftNodeId>> {
        if let Some(p) = &self.path {
            let bytes = serde_json::to_vec(data)
                .map_err(|e| StorageIOError::write_logs(&e))?;
            let tmp = p.with_extension("json.tmp");
            std::fs::write(&tmp, &bytes).map_err(|e| StorageIOError::write_logs(&e))?;
            std::fs::rename(&tmp, p).map_err(|e| StorageIOError::write_logs(&e))?;
        }
        Ok(())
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
        let mut data = self.inner.write();
        data.vote = Some(*vote);
        self.persist(&data)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<RaftNodeId>>, StorageError<RaftNodeId>> {
        Ok(self.inner.read().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<RaftNodeId>>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let mut data = self.inner.write();
        data.committed = committed;
        self.persist(&data)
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
        {
            let mut data = self.inner.write();
            for entry in entries {
                data.logs.insert(entry.log_id.index, entry);
            }
            self.persist(&data)?;
        }
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(
        &mut self,
        log_id: LogId<RaftNodeId>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let mut data = self.inner.write();
        data.logs.retain(|&idx, _| idx < log_id.index);
        self.persist(&data)
    }

    async fn purge(&mut self, log_id: LogId<RaftNodeId>) -> Result<(), StorageError<RaftNodeId>> {
        let mut data = self.inner.write();
        data.last_purged = Some(log_id);
        data.logs.retain(|&idx, _| idx > log_id.index);
        self.persist(&data)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSmData {
    last_applied: Option<LogId<RaftNodeId>>,
    last_membership: StoredMembership<RaftNodeId, BasicNode>,
    metadata: ClusterMetadata,
    snapshot_seq: u64,
}

/// Control-plane Raft State Machine applying metadata commands and publishing snapshots to `MetadataCache`.
#[derive(Debug, Clone)]
pub struct MetadataStateMachine {
    path: Option<PathBuf>,
    cache: Arc<MetadataCache>,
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
        cache.publish(data.metadata.clone());
        Ok(Self {
            path,
            cache,
            inner: Arc::new(RwLock::new(data)),
        })
    }

    #[allow(clippy::result_large_err)]
    fn persist(&self, data: &PersistedSmData) -> Result<(), StorageError<RaftNodeId>> {
        if let Some(p) = &self.path {
            let bytes = serde_json::to_vec(data)
                .map_err(|e| StorageIOError::write_state_machine(&e))?;
            let tmp = p.with_extension("json.tmp");
            std::fs::write(&tmp, &bytes).map_err(|e| StorageIOError::write_state_machine(&e))?;
            std::fs::rename(&tmp, p).map_err(|e| StorageIOError::write_state_machine(&e))?;
        }
        Ok(())
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MetadataStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<RaftNodeId>> {
        let mut data = self.inner.write();
        data.snapshot_seq += 1;
        let payload = serde_json::to_vec(&data.metadata)
            .map_err(|e| StorageIOError::read_state_machine(&e))?;
        let meta = SnapshotMeta {
            last_log_id: data.last_applied,
            last_membership: data.last_membership.clone(),
            snapshot_id: format!("snap-{}", data.snapshot_seq),
        };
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
        let mut data = self.inner.write();
        for entry in entries {
            data.last_applied = Some(entry.log_id);
            match entry.payload {
                EntryPayload::Blank => results.push(MetadataApplyResult::Ok),
                EntryPayload::Normal(cmd) => {
                    results.push(data.metadata.apply(cmd));
                }
                EntryPayload::Membership(mem) => {
                    data.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                    results.push(MetadataApplyResult::Ok);
                }
            }
        }
        self.persist(&data)?;
        self.cache.publish(data.metadata.clone());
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
        let metadata: ClusterMetadata = serde_json::from_slice(snapshot.get_ref())
            .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
        let mut data = self.inner.write();
        data.last_applied = meta.last_log_id;
        data.last_membership = meta.last_membership.clone();
        data.metadata = metadata.clone();
        self.persist(&data)?;
        self.cache.publish(metadata);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<RaftNodeId>> {
        let data = self.inner.read();
        if data.last_applied.is_none() {
            return Ok(None);
        }
        let payload = serde_json::to_vec(&data.metadata)
            .map_err(|e| StorageIOError::read_state_machine(&e))?;
        Ok(Some(Snapshot {
            meta: SnapshotMeta {
                last_log_id: data.last_applied,
                last_membership: data.last_membership.clone(),
                snapshot_id: format!("snap-{}", data.snapshot_seq),
            },
            snapshot: Box::new(Cursor::new(payload)),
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

#[derive(Debug, Clone)]
struct TcpNetworkFactory {
    from_node: NodeId,
    chaos: Option<Arc<ChaosNetworkController>>,
}

struct TcpNetworkClient {
    from_node: NodeId,
    target: RaftNodeId,
    addr: String,
    chaos: Option<Arc<ChaosNetworkController>>,
}

impl RaftNetworkFactory<TypeConfig> for TcpNetworkFactory {
    type Network = TcpNetworkClient;

    async fn new_client(&mut self, target: RaftNodeId, node: &BasicNode) -> Self::Network {
        TcpNetworkClient {
            from_node: self.from_node,
            target,
            addr: node.addr.clone(),
            chaos: self.chaos.clone(),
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
}

impl RaftNetwork<TypeConfig> for TcpNetworkClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>> {
        if let Err(e) = self.check_partition() {
            return Err(RPCError::Unreachable(Unreachable::new(&e)));
        }
        match send_cluster_rpc(&self.addr, &ClusterRpcRequest::AppendEntries(rpc)).await {
            Ok(ClusterRpcResponse::AppendEntries(Ok(r))) => Ok(r),
            Ok(ClusterRpcResponse::AppendEntries(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(other) => Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                format!("unexpected append_entries response: {other:?}"),
            )))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(&e))),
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
            return Err(RPCError::Unreachable(Unreachable::new(&e)));
        }
        match send_cluster_rpc(&self.addr, &ClusterRpcRequest::InstallSnapshot(rpc)).await {
            Ok(ClusterRpcResponse::InstallSnapshot(Ok(r))) => Ok(r),
            Ok(ClusterRpcResponse::InstallSnapshot(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(other) => Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                format!("unexpected install_snapshot response: {other:?}"),
            )))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(&e))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RaftNodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>> {
        if let Err(e) = self.check_partition() {
            return Err(RPCError::Unreachable(Unreachable::new(&e)));
        }
        match send_cluster_rpc(&self.addr, &ClusterRpcRequest::Vote(rpc)).await {
            Ok(ClusterRpcResponse::Vote(Ok(r))) => Ok(r),
            Ok(ClusterRpcResponse::Vote(Err(e))) => {
                Err(RPCError::RemoteError(RemoteError::new(self.target, e)))
            }
            Ok(other) => Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                format!("unexpected vote response: {other:?}"),
            )))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(&e))),
        }
    }
}

/// Complete Control-Plane Raft node with built-in TCP RPC listener, transparent leader forwarding,
/// and seamless 1-node -> multi-node online cluster join.
pub struct ControllerRaftNode {
    node_id: NodeId,
    raft: Raft<TypeConfig>,
    cache: Arc<MetadataCache>,
    local_rpc_addr: SocketAddr,
    chaos: Option<Arc<ChaosNetworkController>>,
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
        let network = TcpNetworkFactory {
            from_node: node_id,
            chaos: chaos.clone(),
        };
        let raft = Raft::new(node_id as RaftNodeId, Arc::new(raft_cfg), network, log_store, sm)
            .await
            .map_err(|e| RkError::Consensus(format!("failed to start openraft: {e}")))?;

        let listener = TcpListener::bind(bind_cluster_addr).await?;
        let local_rpc_addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let node = Arc::new(Self {
            node_id,
            raft,
            cache,
            local_rpc_addr,
            chaos,
            shutdown_tx: RwLock::new(Some(shutdown_tx)),
        });

        let server_node = Arc::clone(&node);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accept_res = listener.accept() => {
                        match accept_res {
                            Ok((stream, _)) => {
                                let n = Arc::clone(&server_node);
                                tokio::spawn(async move {
                                    let _ = n.handle_rpc_conn(stream).await;
                                });
                            }
                            Err(_) => break,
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
                match send_cluster_rpc(&target_addr, &ClusterRpcRequest::ForwardProposal(cmd)).await? {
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
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => ClusterRpcResponse::Error(e.to_string()),
                };
            }
            return ClusterRpcResponse::Error("controller leader not yet elected".into());
        }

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
        if !already_member
            && let Err(e) = self.raft.add_learner(rid, basic, true).await
        {
            return ClusterRpcResponse::Error(format!("add_learner failed: {e}"));
        }
        if voters.len() < max_voters && !voters.contains(&rid) {
            voters.insert(rid);
            if let Err(e) = self.raft.change_membership(voters, true).await {
                return ClusterRpcResponse::Error(format!("change_membership failed: {e}"));
            }
            promoted = true;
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

    async fn handle_rpc_conn(&self, mut stream: TcpStream) -> RkResult<()> {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let req_len = u32::from_be_bytes(len_buf) as usize;
        if req_len > 64 * 1024 * 1024 {
            return Err(RkError::Consensus("oversized cluster RPC".into()));
        }
        let mut buf = vec![0u8; req_len];
        stream.read_exact(&mut buf).await?;
        let req: ClusterRpcRequest = serde_json::from_slice(&buf)
            .map_err(|e| RkError::Consensus(format!("invalid cluster rpc json: {e}")))?;

        let resp = match req {
            ClusterRpcRequest::Vote(v) => ClusterRpcResponse::Vote(self.raft.vote(v).await),
            ClusterRpcRequest::AppendEntries(a) => {
                ClusterRpcResponse::AppendEntries(self.raft.append_entries(a).await)
            }
            ClusterRpcRequest::InstallSnapshot(s) => {
                ClusterRpcResponse::InstallSnapshot(self.raft.install_snapshot(s).await)
            }
            ClusterRpcRequest::ForwardProposal(cmd) => match self.propose(cmd).await {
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
        };

        let out = serde_json::to_vec(&resp)
            .map_err(|e| RkError::Consensus(format!("serialize cluster resp: {e}")))?;
        stream.write_all(&(out.len() as u32).to_be_bytes()).await?;
        stream.write_all(&out).await?;
        stream.flush().await?;
        Ok(())
    }

    pub async fn shutdown(&self) {
        if let Some(tx) = self.shutdown_tx.write().take() {
            let _ = tx.send(());
        }
        let _ = self.raft.shutdown().await;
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
}
