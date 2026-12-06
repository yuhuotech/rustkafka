use std::collections::BTreeMap;

use rk_common::{ErrorCode, Offset, PartitionId, TopicPartition};
use rk_metadata::ReplicatedSharePartitionState;

use super::partition::validate_offset_span;
use super::{
    MAX_SHARE_RECORD_LOCKS, ShareGroup, ShareGroupCoordinator, SharePartitionState,
    SharePartitionStateExport, ShareRecordState, ShareStateBatch,
};
use crate::next_positive_i32;

// Raft-replicated SharePartitionState compact record codes (internal persistence schema).
const RAFT_STATE_AVAILABLE: u8 = 0;
const RAFT_STATE_ACKNOWLEDGED: u8 = 2;
const RAFT_STATE_ARCHIVED: u8 = 3;

// KIP-932 `ReadShareGroupState`/`WriteShareGroupState` wire `StateBatch` delivery-state codes.
const WIRE_STATE_AVAILABLE: i8 = 0;
const WIRE_STATE_ACQUIRED: i8 = 1;
const WIRE_STATE_ACKNOWLEDGED: i8 = 2;
const WIRE_STATE_ARCHIVED: i8 = 4;

impl ShareGroupCoordinator {
    /// Exports a durable snapshot of a Share Partition's state for Control Plane Raft persistence.
    /// Ephemeral in-flight `Acquired` locks are encoded as `RAFT_STATE_AVAILABLE` so a new leader
    /// or restarted broker redelivers unacknowledged records while preserving `delivery_counts`,
    /// `start_offset`, `Acknowledged`, and `Archived` terminal states.
    pub fn export_partition_state(
        &self,
        group_id: &str,
        tp: &TopicPartition,
    ) -> Option<ReplicatedSharePartitionState> {
        let pstate = self.groups.get(group_id)?.partitions.get(tp)?;
        let record_states = pstate
            .records
            .iter()
            .map(|(&off, st)| {
                let code = match st {
                    ShareRecordState::Available | ShareRecordState::Acquired { .. } => {
                        RAFT_STATE_AVAILABLE
                    }
                    ShareRecordState::Acknowledged => RAFT_STATE_ACKNOWLEDGED,
                    ShareRecordState::Archived => RAFT_STATE_ARCHIVED,
                };
                (off, code)
            })
            .collect();
        Some(ReplicatedSharePartitionState {
            state_epoch: pstate.state_epoch,
            start_offset: pstate.start_offset,
            next_acquire_offset: pstate.next_acquire_offset,
            delivery_complete_count: pstate.delivery_complete_count,
            record_states,
            delivery_counts: pstate.delivery_counts.clone(),
            max_delivery_count: pstate.max_delivery_count,
            lock_duration_ms: pstate.lock_duration_ms,
        })
    }

    /// Hydrates durable Share Partition states replicated through Control Plane Raft on startup
    /// or Controller failover.
    pub fn import_replicated_states(
        &mut self,
        share_states: &BTreeMap<
            String,
            BTreeMap<String, BTreeMap<PartitionId, ReplicatedSharePartitionState>>,
        >,
    ) {
        for (group_id, topics) in share_states {
            let group = self
                .groups
                .entry(group_id.clone())
                .or_insert_with(|| ShareGroup::new(group_id.clone()));
            for (topic, parts) in topics {
                for (&pid, rep) in parts {
                    let tp = TopicPartition::new(topic, pid);
                    // Only overwrite local partition state if absent or behind the replicated state
                    // (avoid clobbering active in-memory acquisition locks during steady-state sync).
                    let should_apply = match group.partitions.get(&tp) {
                        None => true,
                        Some(existing) => {
                            let has_live_locks = existing
                                .records
                                .values()
                                .any(|st| matches!(st, ShareRecordState::Acquired { .. }));
                            !has_live_locks
                                && (rep.state_epoch > existing.state_epoch
                                    || rep.start_offset > existing.start_offset
                                    || rep.next_acquire_offset > existing.next_acquire_offset)
                        }
                    };
                    if should_apply {
                        let records = rep
                            .record_states
                            .iter()
                            .map(|(&off, &code)| {
                                let st = match code {
                                    RAFT_STATE_ACKNOWLEDGED => ShareRecordState::Acknowledged,
                                    RAFT_STATE_ARCHIVED => ShareRecordState::Archived,
                                    _ => ShareRecordState::Available,
                                };
                                (off, st)
                            })
                            .collect();
                        group.partitions.insert(
                            tp,
                            SharePartitionState {
                                state_epoch: rep.state_epoch,
                                start_offset: rep.start_offset,
                                next_acquire_offset: rep.next_acquire_offset,
                                delivery_complete_count: rep.delivery_complete_count,
                                records,
                                delivery_counts: rep.delivery_counts.clone(),
                                max_delivery_count: rep.max_delivery_count.max(1),
                                lock_duration_ms: rep.lock_duration_ms.max(10),
                            },
                        );
                    }
                }
            }
        }
        // Reconcile deletions replicated via Raft (without wiping active partitions with live locks)
        for (gid, group) in &mut self.groups {
            let rep_topics = share_states.get(gid);
            group.partitions.retain(|tp, st| {
                let exists_in_raft = rep_topics
                    .and_then(|t| t.get(&tp.topic))
                    .is_some_and(|p| p.contains_key(&tp.partition));
                if exists_in_raft {
                    return true;
                }
                st.records
                    .values()
                    .any(|r| matches!(r, ShareRecordState::Acquired { .. }))
            });
        }
        self.groups.retain(|gid, g| {
            !g.members.is_empty() || !g.partitions.is_empty() || share_states.contains_key(gid)
        });
    }

    /// Atomic KIP-932 `AlterShareGroupOffsets` helper verifying group is empty and bumping `state_epoch`
    /// under a single coordinator write lock (eliminating TOCTOU races).
    pub fn alter_partition_offset(
        &mut self,
        group_id: &str,
        tp: &TopicPartition,
        start_offset: Offset,
    ) -> ErrorCode {
        if !self.is_group_empty(group_id) {
            return ErrorCode::NonEmptyGroup;
        }
        let next_epoch = self
            .read_partition_state(group_id, tp)
            .map(|s| next_positive_i32(s.state_epoch))
            .unwrap_or(1);
        self.initialize_partition_state(group_id, tp, next_epoch, start_offset)
    }

    pub fn initialize_partition_state(
        &mut self,
        group_id: &str,
        tp: &TopicPartition,
        state_epoch: i32,
        start_offset: Offset,
    ) -> ErrorCode {
        let lock_ms = self.record_lock_duration_ms;
        let max_dc = self.max_delivery_count;
        let group = self
            .groups
            .entry(group_id.to_string())
            .or_insert_with(|| ShareGroup::new(group_id.to_string()));
        if let Some(existing) = group.partitions.get(tp)
            && state_epoch < existing.state_epoch
        {
            return ErrorCode::FencedStateEpoch;
        }
        let mut st = SharePartitionState::new(start_offset.max(0), lock_ms, max_dc);
        st.state_epoch = state_epoch;
        group.partitions.insert(tp.clone(), st);
        ErrorCode::None
    }

    pub fn write_partition_state(
        &mut self,
        group_id: &str,
        tp: &TopicPartition,
        state_epoch: i32,
        start_offset: Offset,
        delivery_complete_count: i32,
        batches: &[(Offset, Offset, i8, i16)],
    ) -> ErrorCode {
        // Validate all batches and enforce bounded spans BEFORE mutating state
        let mut total_ops = 0u64;
        for &(first, last, _, _) in batches {
            let Some(count) = validate_offset_span(first, last) else {
                return ErrorCode::InvalidRequest;
            };
            total_ops = total_ops.saturating_add(count);
            if total_ops > (MAX_SHARE_RECORD_LOCKS as u64) * 4 {
                return ErrorCode::InvalidRequest;
            }
        }

        let lock_ms = self.record_lock_duration_ms;
        let max_dc = self.max_delivery_count;
        let group = self
            .groups
            .entry(group_id.to_string())
            .or_insert_with(|| ShareGroup::new(group_id.to_string()));
        let entry = group
            .partitions
            .entry(tp.clone())
            .or_insert_with(|| SharePartitionState::new(start_offset.max(0), lock_ms, max_dc));
        if state_epoch < entry.state_epoch {
            return ErrorCode::FencedStateEpoch;
        }
        entry.state_epoch = state_epoch;
        if start_offset >= 0 {
            entry.start_offset = start_offset;
            if entry.next_acquire_offset < start_offset {
                entry.next_acquire_offset = start_offset;
            }
            entry.records.retain(|&o, _| o >= start_offset);
            entry.delivery_counts.retain(|&o, _| o >= start_offset);
        }
        if delivery_complete_count >= 0 {
            entry.delivery_complete_count = delivery_complete_count;
        }
        for &(first, last, state_code, dc) in batches {
            let st = match state_code {
                WIRE_STATE_AVAILABLE => ShareRecordState::Available,
                WIRE_STATE_ACKNOWLEDGED => ShareRecordState::Acknowledged,
                WIRE_STATE_ARCHIVED => ShareRecordState::Archived,
                _ => ShareRecordState::Available,
            };
            for off in first..=last {
                entry.records.insert(off, st.clone());
                if dc > 0 {
                    entry.delivery_counts.insert(off, dc);
                }
                if off.saturating_add(1) > entry.next_acquire_offset {
                    entry.next_acquire_offset = off.saturating_add(1);
                }
            }
        }
        entry.advance_start_offset();
        ErrorCode::None
    }

    /// Exports KIP-932 `StateBatch` tuples `(first_offset, last_offset, delivery_state, delivery_count)`
    /// for `ReadShareGroupState` (API 84).
    pub fn export_state_batches(
        &self,
        group_id: &str,
        tp: &TopicPartition,
    ) -> Option<SharePartitionStateExport> {
        let p = self.groups.get(group_id)?.partitions.get(tp)?;
        let mut batches: Vec<ShareStateBatch> = Vec::new();
        for (&off, st) in &p.records {
            let code: i8 = match st {
                ShareRecordState::Available => WIRE_STATE_AVAILABLE,
                ShareRecordState::Acquired { .. } => WIRE_STATE_ACQUIRED,
                ShareRecordState::Acknowledged => WIRE_STATE_ACKNOWLEDGED,
                ShareRecordState::Archived => WIRE_STATE_ARCHIVED,
            };
            let dc = p.delivery_counts.get(&off).copied().unwrap_or(0);
            if let Some(last) = batches.last_mut()
                && off == last.1 + 1
                && last.2 == code
                && last.3 == dc
            {
                last.1 = off;
            } else {
                batches.push((off, off, code, dc));
            }
        }
        Some((
            p.state_epoch,
            p.start_offset,
            p.delivery_complete_count,
            batches,
        ))
    }

    pub fn list_group_partitions(
        &self,
        group_id: &str,
    ) -> Vec<(TopicPartition, &SharePartitionState)> {
        let Some(g) = self.groups.get(group_id) else {
            return Vec::new();
        };
        g.partitions
            .iter()
            .map(|(tp, st)| (tp.clone(), st))
            .collect()
    }

    pub fn delete_topic_states(&mut self, group_id: &str, topic: &str) -> Vec<PartitionId> {
        let Some(g) = self.groups.get_mut(group_id) else {
            return Vec::new();
        };
        let keys: Vec<TopicPartition> = g
            .partitions
            .keys()
            .filter(|tp| tp.topic == topic)
            .cloned()
            .collect();
        let mut removed = Vec::with_capacity(keys.len());
        for tp in keys {
            g.partitions.remove(&tp);
            removed.push(tp.partition);
        }
        removed
    }

    pub fn read_partition_state(
        &self,
        group_id: &str,
        tp: &TopicPartition,
    ) -> Option<&SharePartitionState> {
        self.groups.get(group_id)?.partitions.get(tp)
    }

    pub fn delete_partition_state(&mut self, group_id: &str, tp: &TopicPartition) -> bool {
        if let Some(group) = self.groups.get_mut(group_id) {
            return group.partitions.remove(tp).is_some();
        }
        false
    }
}
