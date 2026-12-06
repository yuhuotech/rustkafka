//! Leader-side replica progress tracking, High Watermark (HW) computation, and KIP-497 ISR changes.

use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, LeaderEpoch, NodeId, Offset, RkError, RkResult, TimestampMs};
use rk_metadata::PartitionMetadata;

/// Per-follower replication watermark and catch-up timestamps tracked on the partition leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowerProgress {
    pub broker_id: NodeId,
    pub log_end_offset: Offset,
    pub log_start_offset: Offset,
    pub last_fetch_ms: TimestampMs,
    pub last_caught_up_ms: TimestampMs,
}

impl FollowerProgress {
    fn initial(broker_id: NodeId, now_ms: TimestampMs) -> Self {
        Self {
            broker_id,
            log_end_offset: 0,
            log_start_offset: 0,
            last_fetch_ms: now_ms,
            last_caught_up_ms: now_ms,
        }
    }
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

/// Proposed or committed ISR membership change together with its resulting High Watermark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsrChangeDecision {
    pub new_isr: Vec<NodeId>,
    pub new_high_watermark: Offset,
}

impl LeaderReplicaState {
    pub fn from_metadata(
        part: &PartitionMetadata,
        leader_leo: Offset,
        now_ms: TimestampMs,
    ) -> Self {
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
                followers.insert(r, FollowerProgress::initial(r, now_ms));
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

    /// Synchronizes replica set, leader epoch, and ISR changes (e.g. during 3-phase partition
    /// reassignment) without resetting progress of existing followers, then recomputes HW safely.
    pub fn sync_metadata(&mut self, part: &PartitionMetadata, now_ms: TimestampMs) {
        self.leader_epoch = part.leader_epoch;
        self.replicas = part.replicas.clone();
        self.isr = part.isr.iter().copied().collect();
        for &r in &part.replicas {
            if r != self.leader_id {
                self.followers
                    .entry(r)
                    .or_insert_with(|| FollowerProgress::initial(r, now_ms));
            }
        }
        self.followers.retain(|id, _| part.replicas.contains(id));
        self.recompute_hw();
    }

    fn isr_followers(&self) -> impl Iterator<Item = &FollowerProgress> {
        self.isr
            .iter()
            .filter(|&&id| id != self.leader_id)
            .filter_map(|id| self.followers.get(id))
    }

    /// Updates leader's `log_start_offset` (e.g. after `DeleteRecords` or retention).
    pub fn update_leader_log_start_offset(&mut self, log_start_offset: Offset) {
        if log_start_offset > self.leader_log_start_offset {
            self.leader_log_start_offset = log_start_offset;
        }
    }

    /// Counts how many ISR replicas (including leader) have persisted `log_start_offset >= target`.
    pub fn isr_log_start_replicated_count(&self, target: Offset) -> usize {
        usize::from(self.leader_log_start_offset >= target)
            + self
                .isr_followers()
                .filter(|f| f.log_start_offset >= target)
                .count()
    }

    /// Computes minimum `log_start_offset` across all active ISR replicas (safe durable delete watermark).
    pub fn low_watermark_across_isr(&self) -> Offset {
        self.isr_followers()
            .fold(self.leader_log_start_offset, |lwm, f| {
                lwm.min(f.log_start_offset)
            })
    }

    /// Counts how many replicas (including the leader) have replicated up to at least `offset`.
    pub fn replicated_count_at_least(&self, offset: Offset) -> usize {
        usize::from(self.leader_leo >= offset)
            + self
                .followers
                .values()
                .filter(|f| f.log_end_offset >= offset)
                .count()
    }

    pub fn update_leader_leo(&mut self, new_leo: Offset) -> Offset {
        self.leader_leo = new_leo;
        self.recompute_hw()
    }

    /// Validates `min.insync.replicas` before accepting `acks=all` produce requests.
    pub fn check_min_insync_replicas(&self, min_isr: i16) -> RkResult<()> {
        let min_required = usize::try_from(min_isr).unwrap_or(0);
        if self.isr.len() < min_required {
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
            // Conservatively treat an untracked ISR member as LEO=0 so HW is never overestimated.
            let follower_leo = followers.get(&member).map_or(0, |f| f.log_end_offset);
            hw = hw.min(follower_leo);
        }
        hw
    }
}
