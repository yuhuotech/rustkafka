//! Replicated runtime state: PID block allocation, tiered segments, group offsets,
//! transactions, share partition states, streams groups, and TTL GC.

use rk_common::{ErrorCode, PartitionId, TimestampMs, TopicPartition};

use crate::command::MetadataApplyResult;
use crate::model::{
    ClusterMetadata, MAX_PRODUCER_ID_BLOCK, RemoteSegmentMetadata, ReplicatedOffsetRecord,
    ReplicatedSharePartitionState, ReplicatedTxnRecord, TXN_STATE_ONGOING, TXN_STATE_PREPARE_ABORT,
};

impl ClusterMetadata {
    pub(super) fn apply_allocate_pid_block(&mut self, block_size: i64) -> MetadataApplyResult {
        let first = self.next_producer_id;
        let size = block_size.clamp(1, MAX_PRODUCER_ID_BLOCK);
        let Some(next) = self.next_producer_id.checked_add(size) else {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidRequest,
                "producer id space exhausted".into(),
            );
        };
        self.next_producer_id = next;
        MetadataApplyResult::ProducerIdBlock {
            first_producer_id: first,
            block_size: size,
        }
    }

    pub(super) fn apply_add_remote_segment(
        &mut self,
        seg: RemoteSegmentMetadata,
    ) -> MetadataApplyResult {
        let list = self
            .remote_segments
            .entry(seg.topic.clone())
            .or_default()
            .entry(seg.partition)
            .or_default();
        if !list.iter().any(|s| s.base_offset == seg.base_offset) {
            list.push(seg);
            list.sort_by_key(|s| s.base_offset);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_delete_remote_segment(
        &mut self,
        topic: String,
        partition: PartitionId,
        segment_id: String,
    ) -> MetadataApplyResult {
        if let Some(parts) = self.remote_segments.get_mut(&topic) {
            if let Some(list) = parts.get_mut(&partition) {
                list.retain(|s| s.segment_id != segment_id);
                if list.is_empty() {
                    parts.remove(&partition);
                }
            }
            if parts.is_empty() {
                self.remote_segments.remove(&topic);
            }
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_commit_group_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<(TopicPartition, ReplicatedOffsetRecord)>,
    ) -> MetadataApplyResult {
        let group_map = self.group_offsets.entry(group_id).or_default();
        for (tp, rec) in offsets {
            group_map
                .entry(tp.topic)
                .or_default()
                .insert(tp.partition, rec);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_delete_group_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> MetadataApplyResult {
        if let Some(group_map) = self.group_offsets.get_mut(&group_id) {
            for tp in partitions {
                if let Some(pmap) = group_map.get_mut(&tp.topic) {
                    pmap.remove(&tp.partition);
                    if pmap.is_empty() {
                        group_map.remove(&tp.topic);
                    }
                }
            }
            if group_map.is_empty() {
                self.group_offsets.remove(&group_id);
            }
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_upsert_transaction(
        &mut self,
        txn: ReplicatedTxnRecord,
    ) -> MetadataApplyResult {
        if txn.producer_id >= self.next_producer_id {
            self.next_producer_id = txn.producer_id.saturating_add(1);
        }
        if let Some(cur) = self.transactions.get(&txn.transactional_id)
            && txn.state_version > 0
            && cur.state_version > txn.state_version
        {
            return MetadataApplyResult::Ok;
        }
        self.transactions.insert(txn.transactional_id.clone(), txn);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_upsert_share_state(
        &mut self,
        group_id: String,
        topic: String,
        partition: PartitionId,
        state: ReplicatedSharePartitionState,
    ) -> MetadataApplyResult {
        self.share_states
            .entry(group_id)
            .or_default()
            .entry(topic)
            .or_default()
            .insert(partition, state);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_delete_share_state(
        &mut self,
        group_id: String,
        topic: String,
        partition: PartitionId,
    ) -> MetadataApplyResult {
        if let Some(tmap) = self.share_states.get_mut(&group_id) {
            if let Some(pmap) = tmap.get_mut(&topic) {
                pmap.remove(&partition);
                if pmap.is_empty() {
                    tmap.remove(&topic);
                }
            }
            if tmap.is_empty() {
                self.share_states.remove(&group_id);
            }
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_expire_transactions(
        &mut self,
        cutoff_ms: TimestampMs,
    ) -> MetadataApplyResult {
        // Only prune terminal/empty transactions older than cutoff_ms; active Ongoing/Prepare*
        // transactions are handled by timeout abort / recovery loops.
        self.transactions.retain(|_, txn| {
            (TXN_STATE_ONGOING..=TXN_STATE_PREPARE_ABORT).contains(&txn.state_code)
                || txn.last_update_ms >= cutoff_ms
        });
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_expire_group_offsets(
        &mut self,
        cutoff_ms: TimestampMs,
    ) -> MetadataApplyResult {
        for gmap in self.group_offsets.values_mut() {
            for pmap in gmap.values_mut() {
                pmap.retain(|_, rec| rec.commit_timestamp_ms >= cutoff_ms);
            }
            gmap.retain(|_, pmap| !pmap.is_empty());
        }
        self.group_offsets.retain(|_, gmap| !gmap.is_empty());
        MetadataApplyResult::Ok
    }
}
