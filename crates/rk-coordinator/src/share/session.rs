use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, Offset, PartitionId, TimestampMs, TopicId, TopicPartition};
use rk_metadata::ClusterMetadata;
use uuid::Uuid;

use super::{
    AcquiredRange, MAX_SHARE_SESSIONS, ShareAckBatch, ShareGroup, ShareGroupCoordinator,
    ShareGroupMember, ShareHeartbeatInput, ShareHeartbeatOutput, SharePartitionState, ShareSession,
};
use crate::next_positive_i32;

impl ShareHeartbeatOutput {
    fn err(code: ErrorCode, member_id: Option<String>, member_epoch: i32) -> Self {
        Self {
            error_code: code,
            member_id,
            member_epoch,
            heartbeat_interval_ms: 5000,
            assignment: None,
        }
    }
}

impl ShareGroupCoordinator {
    pub fn heartbeat(
        &mut self,
        input: ShareHeartbeatInput,
        meta: &ClusterMetadata,
    ) -> ShareHeartbeatOutput {
        if input.group_id.is_empty() {
            return ShareHeartbeatOutput::err(ErrorCode::InvalidGroupId, None, 0);
        }
        // Leave group (-1) without creating a ghost group if absent
        if input.member_epoch == -1 {
            if let Some(group) = self.groups.get_mut(&input.group_id)
                && group.members.remove(&input.member_id).is_some()
            {
                group.group_epoch = next_positive_i32(group.group_epoch);
                for pstate in group.partitions.values_mut() {
                    pstate.release_member_locks(&input.member_id);
                }
                self.sessions
                    .remove(&(input.group_id.clone(), input.member_id.clone()));
                group.recompute_assignments(meta);
            }
            return ShareHeartbeatOutput {
                error_code: ErrorCode::None,
                member_id: Some(input.member_id),
                member_epoch: -1,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }
        // Reject invalid negative epochs (< -1) before creating an empty ghost group
        if input.member_epoch < 0 {
            return ShareHeartbeatOutput::err(
                ErrorCode::FencedMemberEpoch,
                Some(input.member_id),
                input.member_epoch,
            );
        }

        let group = self
            .groups
            .entry(input.group_id.clone())
            .or_insert_with(|| ShareGroup::new(input.group_id.clone()));

        // Join (epoch == 0)
        if input.member_epoch == 0 {
            let member_id = if input.member_id.is_empty() {
                Uuid::new_v4().to_string()
            } else {
                input.member_id
            };
            group.group_epoch = next_positive_i32(group.group_epoch);
            let subs: BTreeSet<String> = input
                .subscribed_topic_names
                .unwrap_or_default()
                .into_iter()
                .collect();
            group.members.insert(
                member_id.clone(),
                ShareGroupMember {
                    member_id: member_id.clone(),
                    member_epoch: group.group_epoch,
                    rack_id: input.rack_id,
                    client_id: input.client_id,
                    client_host: input.client_host,
                    subscribed_topics: subs,
                    assigned: BTreeMap::new(),
                    last_heartbeat_ms: input.now_ms,
                },
            );
            group.recompute_assignments(meta);
            let m = &group.members[&member_id];
            return ShareHeartbeatOutput {
                error_code: ErrorCode::None,
                member_id: Some(member_id),
                member_epoch: m.member_epoch,
                heartbeat_interval_ms: 5000,
                assignment: Some(m.assigned.clone()),
            };
        }

        // Steady-state heartbeat
        let mut subs_changed = false;
        {
            let Some(member) = group.members.get_mut(&input.member_id) else {
                return ShareHeartbeatOutput::err(ErrorCode::UnknownMemberId, None, 0);
            };
            if input.member_epoch != member.member_epoch && input.member_epoch != group.group_epoch
            {
                return ShareHeartbeatOutput::err(
                    ErrorCode::FencedMemberEpoch,
                    Some(input.member_id),
                    member.member_epoch,
                );
            }
            member.last_heartbeat_ms = input.now_ms;
            if let Some(subs) = input.subscribed_topic_names {
                let new_subs: BTreeSet<String> = subs.into_iter().collect();
                if new_subs != member.subscribed_topics {
                    member.subscribed_topics = new_subs;
                    subs_changed = true;
                }
            }
        }
        if subs_changed {
            group.group_epoch = next_positive_i32(group.group_epoch);
            group.recompute_assignments(meta);
        }
        // Advance this member's tracked epoch to the group's current epoch upon its own heartbeat
        let target_epoch = group.group_epoch;
        let Some(m) = group.members.get_mut(&input.member_id) else {
            return ShareHeartbeatOutput::err(ErrorCode::UnknownMemberId, None, 0);
        };
        m.member_epoch = target_epoch;
        ShareHeartbeatOutput {
            error_code: ErrorCode::None,
            member_id: Some(m.member_id.clone()),
            member_epoch: m.member_epoch,
            heartbeat_interval_ms: 5000,
            assignment: Some(m.assigned.clone()),
        }
    }

    pub fn delete_group(&mut self, group_id: &str) -> ErrorCode {
        let Some(g) = self.groups.get(group_id) else {
            return ErrorCode::GroupIdNotFound;
        };
        if !g.members.is_empty() {
            return ErrorCode::NonEmptyGroup;
        }
        self.groups.remove(group_id);
        self.sessions.retain(|(gid, _), _| gid != group_id);
        ErrorCode::None
    }

    /// Background 24/7 sweep: expires timed-out share members, idle sessions, and expired acquisition locks.
    pub fn expire_timed_out_members_and_locks(
        &mut self,
        now_ms: TimestampMs,
        meta: &ClusterMetadata,
        session_timeout_ms: i64,
    ) -> usize {
        let timeout = session_timeout_ms.max(1_000);
        let mut total = 0usize;
        for (gid, group) in &mut self.groups {
            let dead: Vec<String> = group
                .members
                .iter()
                .filter(|(_, m)| now_ms.saturating_sub(m.last_heartbeat_ms) > timeout)
                .map(|(id, _)| id.clone())
                .collect();
            for mid in &dead {
                group.members.remove(mid);
                for pstate in group.partitions.values_mut() {
                    pstate.release_member_locks(mid);
                }
                self.sessions.remove(&(gid.clone(), mid.clone()));
            }
            if !dead.is_empty() {
                group.group_epoch = next_positive_i32(group.group_epoch);
                group.recompute_assignments(meta);
                total += dead.len();
            }
            for pstate in group.partitions.values_mut() {
                total += pstate.expire_locks(now_ms);
            }
        }
        // Evict stale share sessions whose member disappeared or went idle past 2x timeout
        let session_idle_limit = timeout.saturating_mul(2);
        let stale_sessions: Vec<(String, String)> = self
            .sessions
            .iter()
            .filter(|(_, s)| now_ms.saturating_sub(s.last_access_ms) > session_idle_limit)
            .map(|(k, _)| k.clone())
            .collect();
        for key in stale_sessions {
            self.sessions.remove(&key);
            if let Some(group) = self.groups.get_mut(&key.0) {
                for pstate in group.partitions.values_mut() {
                    pstate.release_member_locks(&key.1);
                }
            }
            total += 1;
        }
        total
    }

    /// Validates & advances a ShareSession epoch (`0` opens, `-1` closes, `>=1` increments).
    pub fn validate_session(
        &mut self,
        group_id: &str,
        member_id: &str,
        requested_epoch: i32,
        add_partitions: &[(TopicId, PartitionId)],
        forget_partitions: &[(TopicId, PartitionId)],
    ) -> Result<Vec<(TopicId, PartitionId)>, ErrorCode> {
        self.validate_session_at(
            group_id,
            member_id,
            requested_epoch,
            add_partitions,
            forget_partitions,
            0,
        )
    }

    pub fn validate_session_at(
        &mut self,
        group_id: &str,
        member_id: &str,
        requested_epoch: i32,
        add_partitions: &[(TopicId, PartitionId)],
        forget_partitions: &[(TopicId, PartitionId)],
        now_ms: TimestampMs,
    ) -> Result<Vec<(TopicId, PartitionId)>, ErrorCode> {
        let key = (group_id.to_string(), member_id.to_string());
        if requested_epoch == 0 {
            if !self.sessions.contains_key(&key) && self.sessions.len() >= MAX_SHARE_SESSIONS {
                return Err(ErrorCode::ShareSessionLimitReached);
            }
            let mut parts = BTreeSet::new();
            for &tp in add_partitions {
                parts.insert(tp);
            }
            for &tp in forget_partitions {
                parts.remove(&tp);
            }
            let out: Vec<_> = parts.iter().copied().collect();
            self.sessions.insert(
                key,
                ShareSession {
                    epoch: 1,
                    partitions: parts,
                    last_access_ms: now_ms,
                },
            );
            return Ok(out);
        }

        if requested_epoch == -1 {
            if let Some(group) = self.groups.get_mut(group_id) {
                for pstate in group.partitions.values_mut() {
                    pstate.release_member_locks(member_id);
                }
            }
            self.sessions.remove(&key);
            return Ok(Vec::new());
        }

        let Some(sess) = self.sessions.get_mut(&key) else {
            return Err(ErrorCode::ShareSessionNotFound);
        };
        if requested_epoch != sess.epoch {
            return Err(ErrorCode::InvalidShareSessionEpoch);
        }
        sess.epoch = next_positive_i32(sess.epoch);
        sess.last_access_ms = now_ms;
        for &tp in add_partitions {
            sess.partitions.insert(tp);
        }
        for &tp in forget_partitions {
            sess.partitions.remove(&tp);
        }
        Ok(sess.partitions.iter().copied().collect())
    }

    /// Releases all in-flight acquisition locks held by `member_id` in `group_id` on `tp`
    /// (e.g. if reading log records failed after acquiring locks).
    pub fn release_partition_member_locks(
        &mut self,
        group_id: &str,
        member_id: &str,
        tp: &TopicPartition,
    ) {
        if let Some(pstate) = self
            .groups
            .get_mut(group_id)
            .and_then(|g| g.partitions.get_mut(tp))
        {
            pstate.release_member_locks(member_id);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn acquire_records(
        &mut self,
        group_id: &str,
        member_id: &str,
        tp: &TopicPartition,
        log_start_offset: Offset,
        high_watermark: Offset,
        max_records: usize,
        now_ms: TimestampMs,
    ) -> Vec<AcquiredRange> {
        let lock_ms = self.record_lock_duration_ms;
        let max_dc = self.max_delivery_count;
        let group = self
            .groups
            .entry(group_id.to_string())
            .or_insert_with(|| ShareGroup::new(group_id.to_string()));
        let pstate = group
            .partitions
            .entry(tp.clone())
            .or_insert_with(|| SharePartitionState::new(log_start_offset, lock_ms, max_dc));
        pstate.acquire_records(
            member_id,
            log_start_offset,
            high_watermark,
            max_records,
            now_ms,
        )
    }

    pub fn acknowledge(
        &mut self,
        group_id: &str,
        member_id: &str,
        tp: &TopicPartition,
        batches: &[ShareAckBatch],
        now_ms: TimestampMs,
    ) -> ErrorCode {
        let Some(group) = self.groups.get_mut(group_id) else {
            return ErrorCode::GroupIdNotFound;
        };
        let Some(pstate) = group.partitions.get_mut(tp) else {
            return ErrorCode::InvalidRecordState;
        };
        pstate.acknowledge(member_id, batches, now_ms)
    }
}
