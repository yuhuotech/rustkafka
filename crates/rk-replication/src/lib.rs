use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, LeaderEpoch, NodeId, Offset, RkError, RkResult, TimestampMs, TopicPartition};
use rk_metadata::{ClusterMetadata, PartitionMetadata};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowerProgress {
    pub broker_id: NodeId,
    pub log_end_offset: Offset,
    pub log_start_offset: Offset,
    pub last_fetch_ms: TimestampMs,
    pub last_caught_up_ms: TimestampMs,
}

/// Leader-side replication state tracking follower LEOs, LogStartOffsets, High Watermark (HW),
/// and ISR shrink/expand.
#[derive(Debug, Clone)]
pub struct LeaderReplicaState {
    pub leader_id: NodeId,
    pub leader_epoch: LeaderEpoch,
    pub replicas: Vec<NodeId>,
    pub isr: BTreeSet<NodeId>,
    pub leader_leo: Offset,
    pub leader_log_start_offset: Offset,
    pub high_watermark: Offset,
    pub followers: BTreeMap<NodeId, FollowerProgress>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsrChangeDecision {
    pub new_isr: Vec<NodeId>,
    pub new_high_watermark: Offset,
}

impl LeaderReplicaState {
    pub fn from_metadata(part: &PartitionMetadata, leader_leo: Offset, now_ms: TimestampMs) -> Self {
        Self::from_metadata_with_hw(part, leader_leo, 0, now_ms)
    }

    /// Initializes leader replication state with a known durable `initial_hw` (from the
    /// partition's local checkpoint). Followers start at `0` (unconfirmed) rather than
    /// optimistically assuming `leader_leo`, so a newly elected leader never exposes an
    /// uncommitted local tail before ISR followers actually confirm their fetch offsets.
    pub fn from_metadata_with_hw(
        part: &PartitionMetadata,
        leader_leo: Offset,
        initial_hw: Offset,
        now_ms: TimestampMs,
    ) -> Self {
        let mut followers = BTreeMap::new();
        for &r in &part.replicas {
            if r != part.leader {
                followers.insert(
                    r,
                    FollowerProgress {
                        broker_id: r,
                        log_end_offset: 0,
                        log_start_offset: 0,
                        last_fetch_ms: now_ms,
                        last_caught_up_ms: now_ms,
                    },
                );
            }
        }
        let isr: BTreeSet<NodeId> = part.isr.iter().copied().collect();
        let computed_hw = Self::compute_hw_inner(part.leader, leader_leo, &isr, &followers);
        let hw = computed_hw.max(initial_hw.clamp(0, leader_leo));
        Self {
            leader_id: part.leader,
            leader_epoch: part.leader_epoch,
            replicas: part.replicas.clone(),
            isr,
            leader_leo,
            leader_log_start_offset: 0,
            high_watermark: hw,
            followers,
        }
    }

    /// Synchronizes replica set & ISR changes (e.g. during 3-phase partition reassignment)
    /// without resetting progress of existing followers.
    pub fn sync_metadata(&mut self, part: &PartitionMetadata, now_ms: TimestampMs) {
        self.replicas = part.replicas.clone();
        self.isr = part.isr.iter().copied().collect();
        for &r in &part.replicas {
            if r != self.leader_id {
                self.followers.entry(r).or_insert(FollowerProgress {
                    broker_id: r,
                    log_end_offset: 0,
                    log_start_offset: 0,
                    last_fetch_ms: now_ms,
                    last_caught_up_ms: now_ms,
                });
            }
        }
        self.followers.retain(|id, _| part.replicas.contains(id));
    }

    /// Updates leader's `log_start_offset` (e.g. after `DeleteRecords` or retention).
    pub fn update_leader_log_start_offset(&mut self, log_start_offset: Offset) {
        if log_start_offset > self.leader_log_start_offset {
            self.leader_log_start_offset = log_start_offset;
        }
    }

    /// Counts how many ISR replicas (including leader) have persisted `log_start_offset >= target`.
    pub fn isr_log_start_replicated_count(&self, target: Offset) -> usize {
        let mut count = usize::from(self.leader_log_start_offset >= target);
        for &member in &self.isr {
            if member == self.leader_id {
                continue;
            }
            if let Some(f) = self.followers.get(&member)
                && f.log_start_offset >= target
            {
                count += 1;
            }
        }
        count
    }

    /// Computes minimum `log_start_offset` across all active ISR replicas (safe durable delete watermark).
    pub fn low_watermark_across_isr(&self) -> Offset {
        let mut lwm = self.leader_log_start_offset;
        for &member in &self.isr {
            if member == self.leader_id {
                continue;
            }
            if let Some(f) = self.followers.get(&member) {
                lwm = lwm.min(f.log_start_offset);
            }
        }
        lwm
    }

    /// Counts how many replicas (including the leader) have replicated up to at least `offset`.
    pub fn replicated_count_at_least(&self, offset: Offset) -> usize {
        let mut count = usize::from(self.leader_leo >= offset);
        for f in self.followers.values() {
            if f.log_end_offset >= offset {
                count += 1;
            }
        }
        count
    }

    pub fn update_leader_leo(&mut self, new_leo: Offset) -> Offset {
        self.leader_leo = new_leo;
        self.recompute_hw()
    }

    /// Validates `min.insync.replicas` before accepting `acks=all` produce requests.
    pub fn check_min_insync_replicas(&self, min_isr: i16) -> RkResult<()> {
        if (self.isr.len() as i16) < min_isr {
            return Err(RkError::kafka(
                ErrorCode::NotEnoughReplicas,
                format!(
                    "ISR size {} is below min.insync.replicas {min_isr}",
                    self.isr.len()
                ),
            ));
        }
        Ok(())
    }

    /// Updates a follower's replicated LEO upon receiving a replica `FetchRequest`.
    /// Returns `Some(IsrChangeDecision)` if ISR should expand (follower caught up to HW/LEO).
    pub fn on_follower_fetch(
        &mut self,
        follower_id: NodeId,
        follower_leo: Offset,
        now_ms: TimestampMs,
    ) -> (Offset, Option<IsrChangeDecision>) {
        self.on_follower_fetch_with_start(follower_id, follower_leo, -1, now_ms)
    }

    /// Updates a follower's replicated LEO and `log_start_offset` upon receiving a replica `FetchRequest`.
    /// Per KIP-497, computes any ISR expansion decision WITHOUT prematurely mutating `self.isr`;
    /// callers should commit `AlterPartition` in Raft and then invoke `apply_committed_isr`.
    pub fn on_follower_fetch_with_start(
        &mut self,
        follower_id: NodeId,
        follower_leo: Offset,
        follower_log_start_offset: Offset,
        now_ms: TimestampMs,
    ) -> (Offset, Option<IsrChangeDecision>) {
        if let Some(entry) = self.followers.get_mut(&follower_id) {
            entry.log_end_offset = follower_leo.min(self.leader_leo);
            if follower_log_start_offset >= 0 {
                entry.log_start_offset = follower_log_start_offset.max(entry.log_start_offset);
            }
            entry.last_fetch_ms = now_ms;
            if follower_leo >= self.leader_leo {
                entry.last_caught_up_ms = now_ms;
            }
        }
        // Only propose admitting a follower to ISR once it has genuinely caught up to `leader_leo`
        // (never at HW == 0 while leader has uncommitted records!).
        let decision = if self.replicas.contains(&follower_id)
            && !self.isr.contains(&follower_id)
            && follower_leo >= self.leader_leo
        {
            let mut proposed_isr = self.isr.clone();
            proposed_isr.insert(follower_id);
            let candidate_hw = Self::compute_hw_inner(
                self.leader_id,
                self.leader_leo,
                &proposed_isr,
                &self.followers,
            )
            .max(self.high_watermark);
            Some(IsrChangeDecision {
                new_isr: proposed_isr.into_iter().collect(),
                new_high_watermark: candidate_hw,
            })
        } else {
            None
        };
        let new_hw = self.recompute_hw();
        (new_hw, decision)
    }

    /// Commits a Raft-confirmed ISR update locally and recomputes HW safely.
    pub fn apply_committed_isr(&mut self, committed_isr: &[NodeId]) -> Offset {
        self.isr = committed_isr.iter().copied().collect();
        self.recompute_hw()
    }

    /// Purely computes an ISR shrink proposal for followers lagging behind `leader_leo` OR
    /// silent beyond `replica_lag_time_max_ms`, WITHOUT mutating `self.isr` or `self.high_watermark`
    /// before Raft commits `AlterPartition` (KIP-497).
    pub fn plan_isr_shrink(
        &self,
        now_ms: TimestampMs,
        replica_lag_time_max_ms: i64,
    ) -> Option<IsrChangeDecision> {
        let mut out_of_sync = Vec::new();
        for (&fid, prog) in &self.followers {
            if self.isr.contains(&fid) {
                let lag_behind = prog.log_end_offset < self.leader_leo
                    && now_ms.saturating_sub(prog.last_caught_up_ms) > replica_lag_time_max_ms;
                let idle_silent =
                    now_ms.saturating_sub(prog.last_fetch_ms) > replica_lag_time_max_ms;
                if lag_behind || idle_silent {
                    out_of_sync.push(fid);
                }
            }
        }
        if out_of_sync.is_empty() {
            return None;
        }
        let mut proposed_isr = self.isr.clone();
        for fid in out_of_sync {
            proposed_isr.remove(&fid);
        }
        let new_hw = Self::compute_hw_inner(
            self.leader_id,
            self.leader_leo,
            &proposed_isr,
            &self.followers,
        )
        .max(self.high_watermark);
        Some(IsrChangeDecision {
            new_isr: proposed_isr.into_iter().collect(),
            new_high_watermark: new_hw,
        })
    }

    /// Detects lagging/silent followers exceeding `replica_lag_time_max_ms` and applies shrink locally.
    pub fn check_isr_shrink(
        &mut self,
        now_ms: TimestampMs,
        replica_lag_time_max_ms: i64,
    ) -> Option<IsrChangeDecision> {
        let dec = self.plan_isr_shrink(now_ms, replica_lag_time_max_ms)?;
        let hw = self.apply_committed_isr(&dec.new_isr);
        Some(IsrChangeDecision {
            new_isr: dec.new_isr,
            new_high_watermark: hw,
        })
    }

    fn recompute_hw(&mut self) -> Offset {
        let candidate =
            Self::compute_hw_inner(self.leader_id, self.leader_leo, &self.isr, &self.followers);
        if candidate > self.high_watermark {
            self.high_watermark = candidate;
        }
        self.high_watermark
    }

    fn compute_hw_inner(
        leader_id: NodeId,
        leader_leo: Offset,
        isr: &BTreeSet<NodeId>,
        followers: &BTreeMap<NodeId, FollowerProgress>,
    ) -> Offset {
        let mut hw = leader_leo;
        for &member in isr {
            if member == leader_id {
                continue;
            }
            if let Some(f) = followers.get(&member) {
                hw = hw.min(f.log_end_offset);
            }
        }
        hw
    }
}

/// Computes exact KIP-101 truncation target on a Follower after `OffsetsForLeaderEpoch`.
pub fn compute_follower_truncation(
    local_leo: Offset,
    local_last_epoch: LeaderEpoch,
    leader_response_epoch: LeaderEpoch,
    leader_end_offset: Offset,
) -> Option<Offset> {
    compute_follower_truncation_with_local_epoch_end(
        local_leo,
        local_last_epoch,
        leader_response_epoch,
        leader_end_offset,
        None,
    )
}

/// Full KIP-101 truncation calculation taking the follower's own end offset for
/// `leader_response_epoch` when `leader_response_epoch < local_last_epoch`, ensuring
/// divergent follower epochs are always truncated even when `local_leo <= leader_end_offset`.
pub fn compute_follower_truncation_with_local_epoch_end(
    local_leo: Offset,
    local_last_epoch: LeaderEpoch,
    leader_response_epoch: LeaderEpoch,
    leader_end_offset: Offset,
    local_end_for_resp_epoch: Option<Offset>,
) -> Option<Offset> {
    if leader_response_epoch < 0 || leader_end_offset < 0 {
        return None;
    }
    if leader_response_epoch < local_last_epoch {
        let bound = match local_end_for_resp_epoch {
            Some(local_end) if local_end >= 0 => leader_end_offset.min(local_end),
            _ => leader_end_offset,
        };
        let target = bound.min(local_leo);
        if target < local_leo {
            Some(target)
        } else {
            None
        }
    } else if leader_end_offset < local_leo {
        Some(leader_end_offset)
    } else {
        None
    }
}

/// Plans controlled leadership transfers away from a broker prior to graceful shutdown.
pub fn plan_controlled_shutdown_transfers(
    meta: &ClusterMetadata,
    shutting_down_node: NodeId,
) -> Vec<(TopicPartition, NodeId)> {
    let active_others: BTreeSet<NodeId> = meta
        .active_brokers()
        .into_iter()
        .map(|b| b.node_id)
        .filter(|&id| id != shutting_down_node)
        .collect();
    let mut plan = Vec::new();
    for topic in meta.topics.values() {
        for part in topic.partitions.values() {
            if part.leader == shutting_down_node {
                let next_leader = part
                    .isr
                    .iter()
                    .find(|id| active_others.contains(id))
                    .or_else(|| part.elr.iter().find(|id| active_others.contains(id)))
                    .copied();
                if let Some(target) = next_leader {
                    plan.push((TopicPartition::new(&topic.name, part.partition_id), target));
                }
            }
        }
    }
    plan
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rk_metadata::{BrokerInfo, MetadataCommand};
    use uuid::Uuid;

    use super::*;

    fn sample_part() -> PartitionMetadata {
        PartitionMetadata {
            partition_id: 0,
            leader: 1,
            leader_epoch: 2,
            replicas: vec![1, 2, 3],
            isr: vec![1, 2, 3],
            elr: vec![],
            last_known_elr: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
            offline_replicas: vec![],
        }
    }

    #[test]
    fn leader_hw_advances_with_isr_and_shrinks_then_expands() {
        let mut st = LeaderReplicaState::from_metadata(&sample_part(), 0, 1000);
        st.check_min_insync_replicas(2).unwrap();

        // Leader appends 10 records: HW stays 0 until followers fetch
        assert_eq!(st.update_leader_leo(10), 0);

        // Follower 2 catches up to 10 and keeps heartbeating; follower 3 still at 0 -> HW still 0
        let (hw, dec) = st.on_follower_fetch(2, 10, 2000);
        assert_eq!(hw, 0);
        assert!(dec.is_none());
        let (hw_hb, _) = st.on_follower_fetch(2, 10, 25_000);
        assert_eq!(hw_hb, 0);

        // Follower 3 lags past replica_lag_time_max_ms -> shrunk from ISR, HW jumps to 10!
        let shrink = st.check_isr_shrink(35_000, 30_000).unwrap();
        assert_eq!(shrink.new_isr, vec![1, 2]);
        assert_eq!(shrink.new_high_watermark, 10);
        st.check_min_insync_replicas(2).unwrap();

        // Even with no new writes, if follower 2 goes silent past replica_lag_time_max_ms -> ISR shrinks to [1]
        let shrink_idle = st.plan_isr_shrink(60_000, 30_000).unwrap();
        assert_eq!(shrink_idle.new_isr, vec![1]);

        // If leader writes to 20 and follower 2 also lags -> ISR becomes [1] -> min.insync.replicas=2 rejects produce
        assert_eq!(st.update_leader_leo(20), 10);
        let shrink2 = st.check_isr_shrink(70_000, 30_000).unwrap();
        assert_eq!(shrink2.new_isr, vec![1]);
        assert!(st.check_min_insync_replicas(2).is_err());

        // Follower 3 catches up to 20 -> proposes re-joining ISR (committed via apply_committed_isr)
        let (_hw2, expand) = st.on_follower_fetch(3, 20, 71_000);
        let expand_dec = expand.unwrap();
        assert_eq!(expand_dec.new_isr, vec![1, 3]);
        assert_eq!(st.apply_committed_isr(&expand_dec.new_isr), 20);
    }

    #[test]
    fn kip101_truncates_divergent_lower_epoch_and_new_leader_starts_hw_conservatively() {
        // Follower has epoch 1:[0..5), divergent epoch 2:[5..8) while leader has epoch 1:[0..10), epoch 3:[10..15)
        // Leader returns (epoch=1, end=10); follower's local end for epoch 1 is 5 -> MUST truncate to 5!
        assert_eq!(
            compute_follower_truncation_with_local_epoch_end(8, 2, 1, 10, Some(5)),
            Some(5)
        );
        // Newly elected leader with leader_leo=100, persisted_hw=80 MUST NOT immediately expose HW=100
        let st = LeaderReplicaState::from_metadata_with_hw(&sample_part(), 100, 80, 1000);
        assert_eq!(st.high_watermark, 80);
    }

    #[test]
    fn kip101_epoch_truncation_and_controlled_shutdown_plan() {
        // Divergent uncommitted tail at offset 15 when new leader ended old epoch at offset 12
        assert_eq!(compute_follower_truncation(15, 2, 2, 12), Some(12));
        // Completely synced -> no truncation
        assert_eq!(compute_follower_truncation(12, 2, 2, 12), None);
        // Unknown epoch -> no truncation
        assert_eq!(compute_follower_truncation(12, 2, -1, -1), None);

        let mut meta = ClusterMetadata::new("c1");
        for id in 1..=3 {
            meta.apply(MetadataCommand::RegisterBroker(BrokerInfo {
                node_id: id,
                host: "127.0.0.1".into(),
                port: 9090 + id,
                cluster_addr: format!("127.0.0.1:{}", 9190 + id),
                rack: None,
                epoch: 1,
                fenced: false,
                last_heartbeat_ms: 1000,
            }));
        }
        meta.apply(MetadataCommand::CreateTopic {
            name: "events".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 3,
            replication_factor: 3,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        });

        let transfers = plan_controlled_shutdown_transfers(&meta, 1);
        assert_eq!(transfers.len(), 1);
        assert_ne!(transfers[0].1, 1);
    }
}
