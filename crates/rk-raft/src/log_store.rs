//! Crash-safe CRC32C WAL and atomic metadata persistence implementing OpenRaft `RaftLogStorage`.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::OpenOptions;
use std::io::Write;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{Entry, LogId, OptionalSend, StorageError, StorageIOError, Vote};
use parking_lot::{Mutex, RwLock};
use rk_common::{RkError, RkResult, sync_parent_dir, write_atomic_durable};
use serde::{Deserialize, Serialize};

use crate::types::{RaftNodeId, TypeConfig};

fn encode_wal_frame(entry: &Entry<TypeConfig>) -> std::io::Result<Vec<u8>> {
    let payload = serde_json::to_vec(entry).map_err(std::io::Error::other)?;
    let len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::other("WAL entry exceeds u32::MAX"))?;
    let crc = crc32c::crc32c(&payload);
    let mut out = Vec::with_capacity(8 + payload.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

fn encode_wal_entries<'a>(
    entries: impl IntoIterator<Item = &'a Entry<TypeConfig>>,
) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    for entry in entries {
        buf.extend_from_slice(&encode_wal_frame(entry)?);
    }
    Ok(buf)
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

impl PersistedLogData {
    fn meta_snapshot(&self) -> PersistedLogMeta {
        PersistedLogMeta {
            vote: self.vote,
            committed: self.committed,
            last_purged: self.last_purged,
        }
    }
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
                    // Transparent, crash-safe migration from pre-WAL `raft_log.json`
                    let raw = std::fs::read(&legacy_p)?;
                    let loaded: PersistedLogData = serde_json::from_slice(&raw)
                        .map_err(|e| RkError::CorruptData(format!("corrupt raft_log: {e}")))?;
                    let meta_bytes = serde_json::to_vec(&loaded.meta_snapshot())
                        .map_err(|e| RkError::Internal(format!("serialize raft_meta: {e}")))?;
                    let wal_bytes = encode_wal_entries(loaded.logs.values())?;
                    write_atomic_durable(&wal_p, &wal_bytes)?;
                    write_atomic_durable(&meta_p, &meta_bytes)?;
                    let _ = std::fs::remove_file(&legacy_p);
                    let _ = sync_parent_dir(&legacy_p);
                    loaded
                } else if wal_p.exists() {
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
            write_atomic_durable(&meta_path, &bytes)?;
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
            let framed = encode_wal_entries(&entries)?;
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
        let (Some(meta_path), Some(wal_path)) = (self.meta_path.clone(), self.wal_path.clone())
        else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let mut last_written = io_state.lock();
            let wal_bytes = encode_wal_entries(&entries)?;
            write_atomic_durable(&wal_path, &wal_bytes)?;
            if seq > *last_written {
                let meta_bytes = serde_json::to_vec(&meta).map_err(std::io::Error::other)?;
                write_atomic_durable(&meta_path, &meta_bytes)?;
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
        let (Some(meta_path), Some(wal_path)) = (self.meta_path.clone(), self.wal_path.clone())
        else {
            return Ok(());
        };
        let io_state = Arc::clone(&self.io_state);
        tokio::task::spawn_blocking(move || {
            let mut last_written = io_state.lock();
            if seq > *last_written {
                let meta_bytes = serde_json::to_vec(&meta).map_err(std::io::Error::other)?;
                write_atomic_durable(&meta_path, &meta_bytes)?;
                *last_written = seq;
            }
            let wal_bytes = encode_wal_entries(&entries)?;
            write_atomic_durable(&wal_path, &wal_bytes)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Returns committed entries strictly after `after_index` for crash-safe state machine catch-up.
    pub(crate) fn committed_entries_after(&self, after_index: u64) -> Vec<Entry<TypeConfig>> {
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
        // Persist to disk BEFORE mutating in-memory `vote` so disk failures cannot cause split-brain divergence.
        let (seq, meta) = {
            let data = self.inner.read();
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let mut meta = data.meta_snapshot();
            meta.vote = Some(*vote);
            (seq, meta)
        };
        self.persist_meta_async(seq, meta)
            .await
            .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))?;
        self.inner.write().vote = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<RaftNodeId>>, StorageError<RaftNodeId>> {
        Ok(self.inner.read().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<RaftNodeId>>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let (seq, meta) = {
            let data = self.inner.read();
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let mut meta = data.meta_snapshot();
            meta.committed = committed;
            (seq, meta)
        };
        self.persist_meta_async(seq, meta)
            .await
            .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))?;
        self.inner.write().committed = committed;
        Ok(())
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
        let (seq, meta, remaining) = {
            let data = self.inner.read();
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            (
                seq,
                data.meta_snapshot(),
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
            let data = self.inner.read();
            let seq = self.meta_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let mut meta = data.meta_snapshot();
            meta.last_purged = Some(log_id);
            let remaining = data
                .logs
                .iter()
                .filter(|&(&idx, _)| idx > log_id.index)
                .map(|(_, e)| e.clone())
                .collect();
            (seq, meta, remaining)
        };
        self.persist_meta_then_compact_wal_async(seq, meta, remaining)
            .await
            .map_err(|e| StorageError::from(StorageIOError::write_logs(&e)))?;
        {
            let mut data = self.inner.write();
            data.last_purged = Some(log_id);
            data.logs.retain(|&idx, _| idx > log_id.index);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use openraft::EntryPayload;

    use super::*;

    fn blank_entry(term: u64, index: u64) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(openraft::CommittedLeaderId::new(term, 1), index),
            payload: EntryPayload::Blank,
        }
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

        let e1 = blank_entry(1, 1);
        let mut wal_bytes = encode_wal_frame(&e1).unwrap();
        wal_bytes.extend_from_slice(&0x00FF_FFFFu32.to_be_bytes());
        wal_bytes.extend_from_slice(&0xDEAD_BEEFu32.to_be_bytes());
        wal_bytes.extend_from_slice(b"corrupt");
        std::fs::write(&wal_path, &wal_bytes).unwrap();

        let err = FileRaftLogStore::open(Some(dir.path())).unwrap_err();
        assert!(matches!(err, RkError::CorruptData(_)));
    }

    #[tokio::test]
    async fn wal_vote_committed_truncate_and_meta_first_purge_persist_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = FileRaftLogStore::open(Some(dir.path())).unwrap();
        let vote = Vote::new(3, 1);
        store.save_vote(&vote).await.unwrap();

        let entries: Vec<Entry<TypeConfig>> = (1..=4u64).map(|i| blank_entry(3, i)).collect();
        {
            let mut guard = store.inner.write();
            for e in &entries {
                guard.logs.insert(e.log_id.index, e.clone());
            }
        }
        let wal_bytes = encode_wal_entries(&entries).unwrap();
        std::fs::write(store.wal_path.as_ref().unwrap(), &wal_bytes).unwrap();
        store.save_committed(Some(entries[2].log_id)).await.unwrap();

        // Truncate uncommitted entry 4
        store.truncate(entries[3].log_id).await.unwrap();
        // Purge through index 2
        store.purge(entries[1].log_id).await.unwrap();

        let mut reopened = FileRaftLogStore::open(Some(dir.path())).unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
        assert_eq!(
            reopened.read_committed().await.unwrap(),
            Some(entries[2].log_id)
        );
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(entries[1].log_id));
        assert_eq!(state.last_log_id, Some(entries[2].log_id));
    }
}
