use bytes::Bytes;
use rk_common::{ErrorCode, RkError, RkResult, TimestampMs};
use uuid::Uuid;

use super::{
    ClassicGroup, ClassicMember, GroupCoordinator, GroupState, JoinBarrierAction, JoinGroupInput,
    JoinGroupOutput,
};
use crate::next_positive_i32;

const MAX_PENDING_MEMBER_IDS: usize = 4096;

impl GroupCoordinator {
    pub(super) fn join_err(code: ErrorCode, member_id: String) -> JoinGroupOutput {
        JoinGroupOutput {
            error_code: code,
            generation_id: -1,
            protocol_type: String::new(),
            protocol_name: String::new(),
            leader_id: String::new(),
            member_id,
            members: Vec::new(),
        }
    }

    /// Validates `JoinGroupInput`, enforces KIP-394 `MemberIdRequired`, optionally opens a
    /// rebalance barrier round, handles static membership replacement, and upserts the member.
    /// Returns `(group_id, resolved_member_id, is_static_rejoin)` on success.
    fn validate_and_upsert_classic_member(
        &mut self,
        input: JoinGroupInput,
        enter_barrier: bool,
    ) -> Result<(String, String, bool), (ErrorCode, String)> {
        if input.group_id.is_empty() {
            return Err((ErrorCode::InvalidGroupId, String::new()));
        }
        if input.session_timeout_ms < self.min_session_timeout_ms
            || input.session_timeout_ms > self.max_session_timeout_ms
        {
            return Err((ErrorCode::InvalidSessionTimeout, input.member_id));
        }
        if input.protocols.is_empty() {
            return Err((ErrorCode::InconsistentGroupProtocol, input.member_id));
        }

        // KIP-394: v4+ requires clients with empty member_id to receive a generated id first
        if input.member_id.is_empty()
            && input.group_instance_id.is_none()
            && input.require_known_member_id
        {
            let new_id = format!("{}-{}", input.client_id, Uuid::new_v4());
            let g = self
                .classic_groups
                .entry(input.group_id.clone())
                .or_insert_with(|| {
                    ClassicGroup::new(input.group_id.clone(), input.protocol_type.clone())
                });
            if g.pending_member_ids.len() >= MAX_PENDING_MEMBER_IDS {
                g.pending_member_ids.pop_first();
            }
            g.pending_member_ids.insert(new_id.clone());
            return Err((ErrorCode::MemberIdRequired, new_id));
        }

        let group_id = input.group_id.clone();
        let group = self
            .classic_groups
            .entry(group_id.clone())
            .or_insert_with(|| ClassicGroup::new(group_id.clone(), input.protocol_type.clone()));

        if input.require_known_member_id
            && !input.member_id.is_empty()
            && input.group_instance_id.is_none()
            && !group.members.contains_key(&input.member_id)
            && !group.pending_member_ids.remove(&input.member_id)
        {
            return Err((ErrorCode::UnknownMemberId, input.member_id));
        }

        if !group.members.is_empty()
            && !group.protocol_type.is_empty()
            && group.protocol_type != input.protocol_type
        {
            return Err((ErrorCode::InconsistentGroupProtocol, input.member_id));
        }
        group.protocol_type = input.protocol_type;

        let is_static_rejoin = input
            .group_instance_id
            .as_ref()
            .and_then(|inst| group.static_members.get(inst))
            .is_some();

        if enter_barrier
            && (group.state != GroupState::PreparingRebalance
                || group.rebalance_finalized_epoch == group.rebalance_epoch)
        {
            group.rebalance_epoch += 1;
            group.expected_members = group.members.keys().cloned().collect();
            group.joined_in_round.clear();
            group.state = GroupState::PreparingRebalance;
        }

        // Resolve member_id (supporting static membership replacement)
        let member_id = if let Some(inst) = &input.group_instance_id {
            if let Some(old_id) = group.static_members.get(inst).cloned()
                && old_id != input.member_id
            {
                group.members.remove(&old_id);
                group.expected_members.remove(&old_id);
            }
            let assigned = if input.member_id.is_empty() {
                format!("{inst}-{}", Uuid::new_v4())
            } else {
                input.member_id.clone()
            };
            group.static_members.insert(inst.clone(), assigned.clone());
            assigned
        } else if input.member_id.is_empty() {
            format!("{}-{}", input.client_id, Uuid::new_v4())
        } else {
            input.member_id.clone()
        };

        let existing_assignment = group
            .members
            .get(&member_id)
            .map(|m| m.assignment.clone())
            .unwrap_or_default();

        group.members.insert(
            member_id.clone(),
            ClassicMember {
                member_id: member_id.clone(),
                group_instance_id: input.group_instance_id,
                client_id: input.client_id,
                client_host: input.client_host,
                session_timeout_ms: input.session_timeout_ms,
                rebalance_timeout_ms: input.rebalance_timeout_ms,
                protocols: input.protocols,
                assignment: existing_assignment,
                last_heartbeat_ms: input.now_ms,
            },
        );
        Ok((group_id, member_id, is_static_rejoin))
    }

    pub fn join_group(&mut self, input: JoinGroupInput) -> JoinGroupOutput {
        let (group_id, member_id, _) = match self.validate_and_upsert_classic_member(input, false) {
            Ok(v) => v,
            Err((code, mid)) => return Self::join_err(code, mid),
        };
        let Some(group) = self.classic_groups.get_mut(&group_id) else {
            return Self::join_err(ErrorCode::UnknownMemberId, member_id);
        };
        let Some(chosen_protocol) = group.select_protocol() else {
            group.remove_member_and_rotate_leader(&member_id);
            return Self::join_err(ErrorCode::InconsistentGroupProtocol, member_id);
        };
        group.protocol_name = chosen_protocol;
        group.generation_id = next_positive_i32(group.generation_id);
        group.state = GroupState::CompletingRebalance;
        Self::ensure_valid_leader(group);
        Self::build_join_output(group, &member_id)
    }

    /// Two-phase barrier entry for async multi-consumer Classic JoinGroup.
    pub fn begin_rebalance_join(&mut self, input: JoinGroupInput) -> JoinBarrierAction {
        let (group_id, member_id, is_static_rejoin) =
            match self.validate_and_upsert_classic_member(input, true) {
                Ok(v) => v,
                Err((code, mid)) => {
                    return JoinBarrierAction::Immediate {
                        output: Self::join_err(code, mid),
                        notify_peers: false,
                    };
                }
            };
        let Some(group) = self.classic_groups.get_mut(&group_id) else {
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::UnknownMemberId, member_id),
                notify_peers: false,
            };
        };
        group.joined_in_round.insert(member_id.clone());

        let all_expected_joined = !group.expected_members.is_empty()
            && group
                .expected_members
                .iter()
                .all(|m| group.joined_in_round.contains(m));

        // If every pre-existing member has rejoined (or static member replaced itself in single-member group),
        // complete the rebalance round immediately and wake waiting peers!
        if all_expected_joined || (is_static_rejoin && group.expected_members.is_empty()) {
            let epoch = group.rebalance_epoch;
            let output = Self::finalize_group_round(group, epoch, &member_id, false);
            return JoinBarrierAction::Immediate {
                output,
                notify_peers: true,
            };
        }

        let wait_ms = if group.expected_members.is_empty() {
            150
        } else {
            let max_rebal = group
                .members
                .values()
                .map(|m| m.rebalance_timeout_ms)
                .max()
                .unwrap_or(10_000);
            (max_rebal.clamp(1_000, 300_000)) as u64
        };
        JoinBarrierAction::Wait {
            group_id: group.group_id.clone(),
            member_id,
            rebalance_epoch: group.rebalance_epoch,
            wait_ms,
        }
    }

    pub fn is_rebalance_round_ready(&self, group_id: &str, rebalance_epoch: u64) -> bool {
        self.classic_groups.get(group_id).is_none_or(|g| {
            g.rebalance_finalized_epoch >= rebalance_epoch || g.rebalance_epoch > rebalance_epoch
        })
    }

    pub fn finish_rebalance_join(
        &mut self,
        group_id: &str,
        rebalance_epoch: u64,
        member_id: &str,
        timed_out: bool,
    ) -> (JoinGroupOutput, bool) {
        let Some(group) = self.classic_groups.get_mut(group_id) else {
            return (
                Self::join_err(ErrorCode::UnknownMemberId, member_id.to_string()),
                false,
            );
        };
        let newly_finalized = group.rebalance_finalized_epoch < rebalance_epoch
            && group.rebalance_epoch == rebalance_epoch;
        let out = Self::finalize_group_round(group, rebalance_epoch, member_id, timed_out);
        (out, newly_finalized)
    }

    fn ensure_valid_leader(group: &mut ClassicGroup) {
        let valid = group
            .leader_id
            .as_ref()
            .is_some_and(|lid| group.members.contains_key(lid));
        if !valid {
            group.leader_id = group.members.keys().next().cloned();
        }
    }

    fn build_join_output(group: &ClassicGroup, member_id: &str) -> JoinGroupOutput {
        let leader_id = group.leader_id.clone().unwrap_or_default();
        let chosen_protocol = group.protocol_name.clone();
        let members_for_leader = if leader_id == member_id {
            group
                .members
                .values()
                .map(|m| {
                    (
                        m.member_id.clone(),
                        m.group_instance_id.clone(),
                        group.member_metadata_for(m, &chosen_protocol),
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        JoinGroupOutput {
            error_code: ErrorCode::None,
            generation_id: group.generation_id,
            protocol_type: group.protocol_type.clone(),
            protocol_name: chosen_protocol,
            leader_id,
            member_id: member_id.to_string(),
            members: members_for_leader,
        }
    }

    fn finalize_group_round(
        group: &mut ClassicGroup,
        rebalance_epoch: u64,
        member_id: &str,
        prune_missing: bool,
    ) -> JoinGroupOutput {
        if group.rebalance_finalized_epoch < rebalance_epoch
            && group.rebalance_epoch == rebalance_epoch
        {
            if prune_missing && !group.joined_in_round.is_empty() {
                let joined = group.joined_in_round.clone();
                group.members.retain(|mid, _| joined.contains(mid));
                group.static_members.retain(|_, mid| joined.contains(mid));
            }
            let Some(chosen) = group.select_protocol() else {
                // Evict the incompatible newcomer so existing members are not permanently poisoned.
                group.remove_member_and_rotate_leader(member_id);
                return Self::join_err(ErrorCode::InconsistentGroupProtocol, member_id.to_string());
            };
            group.protocol_name = chosen;
            group.generation_id = next_positive_i32(group.generation_id);
            group.state = GroupState::CompletingRebalance;
            group.rebalance_finalized_epoch = rebalance_epoch;
            Self::ensure_valid_leader(group);
        }

        if !group.members.contains_key(member_id) {
            return Self::join_err(ErrorCode::UnknownMemberId, member_id.to_string());
        }
        Self::build_join_output(group, member_id)
    }

    fn transition_classic_after_member_removal(group: &mut ClassicGroup) {
        if group.members.is_empty() {
            group.state = GroupState::Empty;
            group.leader_id = None;
            group.expected_members.clear();
            group.joined_in_round.clear();
        } else if group.state == GroupState::PreparingRebalance
            && group.rebalance_finalized_epoch < group.rebalance_epoch
            && !group.joined_in_round.is_empty()
            && group
                .expected_members
                .iter()
                .all(|m| group.joined_in_round.contains(m))
        {
            // All remaining expected members have already joined -> finalize immediately!
            let ep = group.rebalance_epoch;
            let any_joined = group
                .joined_in_round
                .iter()
                .next()
                .cloned()
                .unwrap_or_default();
            let _ = Self::finalize_group_round(group, ep, &any_joined, false);
        } else {
            group.state = GroupState::PreparingRebalance;
        }
    }

    /// Checks whether a follower's SyncGroup should briefly wait for the leader to upload assignments.
    pub fn should_wait_for_sync_leader(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
    ) -> bool {
        let Some(g) = self.classic_groups.get(group_id) else {
            return false;
        };
        g.state == GroupState::CompletingRebalance
            && g.generation_id == generation_id
            && g.members.contains_key(member_id)
            && g.leader_id.as_deref() != Some(member_id)
    }

    pub fn sync_group(
        &mut self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        assignments: Vec<(String, Bytes)>,
    ) -> RkResult<(String, String, Bytes)> {
        let group = self.classic_groups.get_mut(group_id).ok_or_else(|| {
            RkError::kafka(
                ErrorCode::UnknownMemberId,
                format!("unknown group '{group_id}'"),
            )
        })?;
        if group.state == GroupState::Dead {
            return Err(RkError::kafka(
                ErrorCode::UnknownMemberId,
                format!("group '{group_id}' is dead"),
            ));
        }
        if !group.members.contains_key(member_id) {
            return Err(RkError::kafka(
                ErrorCode::UnknownMemberId,
                format!("unknown member '{member_id}'"),
            ));
        }
        if group.state == GroupState::PreparingRebalance {
            return Err(RkError::kafka(
                ErrorCode::RebalanceInProgress,
                format!("group '{group_id}' is preparing rebalance"),
            ));
        }
        if group.generation_id != generation_id {
            return Err(RkError::kafka(
                ErrorCode::IllegalGeneration,
                format!(
                    "generation mismatch: got {generation_id}, expected {}",
                    group.generation_id
                ),
            ));
        }
        if group.leader_id.as_deref() == Some(member_id)
            && group.state == GroupState::CompletingRebalance
        {
            // Clear prior assignments before applying the new leader map so revoked members get empty bytes
            for m in group.members.values_mut() {
                m.assignment = Bytes::new();
            }
            for (mid, bytes) in assignments {
                if let Some(m) = group.members.get_mut(&mid) {
                    m.assignment = bytes;
                }
            }
            group.state = GroupState::Stable;
        } else if group.state == GroupState::CompletingRebalance {
            // Follower timed out waiting for leader assignment -> must rejoin
            return Err(RkError::kafka(
                ErrorCode::RebalanceInProgress,
                format!("leader did not complete SyncGroup for group '{group_id}'"),
            ));
        }
        let assigned = group
            .members
            .get(member_id)
            .map(|m| m.assignment.clone())
            .unwrap_or_default();
        Ok((
            group.protocol_type.clone(),
            group.protocol_name.clone(),
            assigned,
        ))
    }

    pub fn heartbeat(
        &mut self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        now_ms: TimestampMs,
    ) -> ErrorCode {
        let Some(group) = self.classic_groups.get_mut(group_id) else {
            return ErrorCode::UnknownMemberId;
        };
        if let Some(inst) = group_instance_id
            && group.static_members.get(inst).map(String::as_str) != Some(member_id)
        {
            return ErrorCode::FencedInstanceId;
        }
        let Some(member) = group.members.get_mut(member_id) else {
            return ErrorCode::UnknownMemberId;
        };
        if group.generation_id != generation_id {
            return ErrorCode::IllegalGeneration;
        }
        member.last_heartbeat_ms = now_ms;
        if group.state == GroupState::PreparingRebalance {
            return ErrorCode::RebalanceInProgress;
        }
        ErrorCode::None
    }

    pub fn leave_group(
        &mut self,
        group_id: &str,
        member_ids: &[String],
    ) -> Vec<(String, ErrorCode)> {
        let pairs: Vec<(String, Option<String>)> =
            member_ids.iter().map(|m| (m.clone(), None)).collect();
        self.leave_group_with_instances(group_id, &pairs)
    }

    pub fn leave_group_with_instances(
        &mut self,
        group_id: &str,
        members: &[(String, Option<String>)],
    ) -> Vec<(String, ErrorCode)> {
        let Some(group) = self.classic_groups.get_mut(group_id) else {
            return members
                .iter()
                .map(|(m, _)| (m.clone(), ErrorCode::UnknownMemberId))
                .collect();
        };
        let mut results = Vec::with_capacity(members.len());
        let mut removed_any = false;
        for (mid, inst_opt) in members {
            let resolved_mid = if !mid.is_empty() {
                Some(mid.clone())
            } else if let Some(inst) = inst_opt {
                group.static_members.get(inst).cloned()
            } else {
                None
            };
            if let Some(actual_mid) = resolved_mid
                && group.remove_member_and_rotate_leader(&actual_mid)
            {
                removed_any = true;
                results.push((mid.clone(), ErrorCode::None));
            } else {
                results.push((mid.clone(), ErrorCode::UnknownMemberId));
            }
        }
        if removed_any {
            Self::transition_classic_after_member_removal(group);
        }
        results
    }

    pub fn expire_timed_out_members(&mut self, now_ms: TimestampMs) -> usize {
        self.expire_classic_members(now_ms).0
    }

    pub(super) fn expire_classic_members(&mut self, now_ms: TimestampMs) -> (usize, Vec<String>) {
        let mut total_expired = 0usize;
        let mut affected = Vec::new();
        for (gid, group) in &mut self.classic_groups {
            let in_rebalance = group.state == GroupState::PreparingRebalance;
            let dead: Vec<String> = group
                .members
                .iter()
                .filter(|(_, m)| {
                    // During PreparingRebalance, allow up to rebalance_timeout_ms so slow revocations aren't evicted
                    let limit = if in_rebalance {
                        i64::from(m.rebalance_timeout_ms.max(m.session_timeout_ms))
                    } else {
                        i64::from(m.session_timeout_ms)
                    };
                    now_ms.saturating_sub(m.last_heartbeat_ms) > limit
                })
                .map(|(id, _)| id.clone())
                .collect();
            let mut group_expired = 0usize;
            for mid in dead {
                if group.remove_member_and_rotate_leader(&mid) {
                    group_expired += 1;
                }
            }
            if group_expired > 0 {
                Self::transition_classic_after_member_removal(group);
                affected.push(gid.clone());
                total_expired += group_expired;
            }
        }
        (total_expired, affected)
    }
}
