//! OpenRaft state machine applying `MetadataCommand` entries and managing immutable snapshots.

use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    BasicNode, Entry, EntryPayload, LogId, OptionalSend, Snapshot, SnapshotMeta, StorageError,
    StorageIOError, StoredMembership,
};
use parking_lot::{Mutex, RwLock};
use rk_common::{RkError, RkResult, write_atomic_durable};
use rk_metadata::{ClusterMetadata, MetadataApplyResult, MetadataCache, MetadataCommand};
use serde::{Deserialize, Serialize};

use crate::log_store::FileRaftLogStore;
use crate::types::{RaftNodeId, TypeConfig};

const SM_CHECKPOINT_INTERVAL: u64 = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSmData {
    last_applied: Option<LogId<RaftNodeId>>,
    last_membership: StoredMembership<RaftNodeId, BasicNode>,
    metadata: ClusterMetadata,
    snapshot_seq: u64,
}

type CachedSnapshot = (u64, SnapshotMeta<RaftNodeId, BasicNode>, Vec<u8>);

/// Control-plane Raft State Machine applying metadata commands and publishing snapshots to `MetadataCache`.
/// Durability is guaranteed by [`FileRaftLogStore`] WAL + periodic/snapshot fsynced checkpoints.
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
                0,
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

    pub(crate) fn last_applied_log_id(&self) -> Option<LogId<RaftNodeId>> {
        self.inner.read().last_applied
    }

    fn update_cached_snapshot(
        &self,
        seq: u64,
        meta: SnapshotMeta<RaftNodeId, BasicNode>,
        payload: Vec<u8>,
    ) {
        let mut guard = self.last_snapshot.write();
        if guard
            .as_ref()
            .is_none_or(|(prev_seq, _, _)| seq >= *prev_seq)
        {
            *guard = Some((seq, meta, payload));
        }
    }

    /// Replays any committed WAL entries applied after the last `raft_sm.json` checkpoint
    /// so `MetadataCache` is immediately current on crash recovery.
    pub(crate) fn catch_up_from_log_store(&self, log_store: &FileRaftLogStore) -> RkResult<()> {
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
            write_atomic_durable(p, &bytes)?;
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
            write_atomic_durable(&p, &bytes)?;
            *last_written = seq;
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    pub(crate) async fn flush_checkpoint(&self) {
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
        self.update_cached_snapshot(seq, meta.clone(), payload.clone());
        self.applies_since_checkpoint.store(0, Ordering::Release);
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
    ) -> Result<
        (
            Option<LogId<RaftNodeId>>,
            StoredMembership<RaftNodeId, BasicNode>,
        ),
        StorageError<RaftNodeId>,
    > {
        let data = self.inner.read();
        Ok((data.last_applied, data.last_membership.clone()))
    }

    async fn apply<I>(
        &mut self,
        entries: I,
    ) -> Result<Vec<MetadataApplyResult>, StorageError<RaftNodeId>>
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
                self.applies_since_checkpoint.store(0, Ordering::Release);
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
        self.update_cached_snapshot(seq, meta.clone(), payload);
        self.applies_since_checkpoint.store(0, Ordering::Release);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<RaftNodeId>> {
        let guard = self.last_snapshot.read();
        Ok(guard.as_ref().map(|(_, meta, payload)| Snapshot {
            meta: meta.clone(),
            snapshot: Box::new(Cursor::new(payload.clone())),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn snapshot_immutability_and_install_snapshot_updates_cache() {
        let dir = tempfile::tempdir().unwrap();
        let cache = MetadataCache::new(ClusterMetadata::new("snap-c"));
        let mut sm = MetadataStateMachine::open(Some(dir.path()), Arc::clone(&cache)).unwrap();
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

        // Installing a snapshot into a fresh follower state machine must update MetadataCache & get_current_snapshot
        let dir2 = tempfile::tempdir().unwrap();
        let follower_cache = MetadataCache::new(ClusterMetadata::new("pending"));
        let mut follower_sm =
            MetadataStateMachine::open(Some(dir2.path()), Arc::clone(&follower_cache)).unwrap();
        let installed_meta = SnapshotMeta {
            last_log_id: Some(LogId::new(openraft::CommittedLeaderId::new(2, 1), 10)),
            last_membership: StoredMembership::default(),
            snapshot_id: "snap-install-1".into(),
        };
        follower_sm
            .install_snapshot(&installed_meta, Box::new(Cursor::new(snap1_bytes.clone())))
            .await
            .unwrap();
        assert_eq!(follower_cache.load().cluster_id, "snap-c");
        let cur = follower_sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(cur.meta.snapshot_id, "snap-install-1");
        assert_eq!(cur.snapshot.into_inner(), snap1_bytes);
    }
}
