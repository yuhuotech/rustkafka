use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rk_common::{
    BoundedRegex, ErrorCode, LeaderEpoch, Offset, PartitionId, RkError, RkResult, TimestampMs,
    TopicId, TopicPartition,
};
use rk_metadata::{ClusterMetadata, ReplicatedOffsetRecord};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

fn next_positive_epoch(v: i32) -> i32 {
    if !(0..i32::MAX).contains(&v) { 1 } else { v + 1 }
}

const MAX_PENDING_MEMBER_IDS: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupState {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
    Dead,
}

impl GroupState {
    pub fn as_kafka_str(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
            Self::Dead => "Dead",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedOffset {
    pub offset: Offset,
    pub leader_epoch: LeaderEpoch,
    pub metadata: Option<String>,
    pub commit_timestamp_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct ClassicMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub protocols: Vec<(String, Bytes)>,
    pub assignment: Bytes,
    pub last_heartbeat_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct ClassicGroup {
    pub group_id: String,
    pub protocol_type: String,
    pub protocol_name: String,
    pub generation_id: i32,
    pub state: GroupState,
    pub leader_id: Option<String>,
    pub members: BTreeMap<String, ClassicMember>,
    pub static_members: BTreeMap<String, String>, // group_instance_id -> member_id
    pub offsets: BTreeMap<TopicPartition, CommittedOffset>,
    pub rebalance_epoch: u64,
    pub rebalance_finalized_epoch: u64,
    pub expected_members: BTreeSet<String>,
    pub joined_in_round: BTreeSet<String>,
    /// Member IDs recently generated via KIP-394 `MemberIdRequired` awaiting their rejoin.
    pub pending_member_ids: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub enum JoinBarrierAction {
    Immediate {
        output: JoinGroupOutput,
        notify_peers: bool,
    },
    Wait {
        group_id: String,
        member_id: String,
        rebalance_epoch: u64,
        wait_ms: u64,
    },
}

impl ClassicGroup {
    pub fn new(group_id: String, protocol_type: String) -> Self {
        Self {
            group_id,
            protocol_type,
            protocol_name: String::new(),
            generation_id: 0,
            state: GroupState::Empty,
            leader_id: None,
            members: BTreeMap::new(),
            static_members: BTreeMap::new(),
            offsets: BTreeMap::new(),
            rebalance_epoch: 0,
            rebalance_finalized_epoch: 0,
            expected_members: BTreeSet::new(),
            joined_in_round: BTreeSet::new(),
            pending_member_ids: BTreeSet::new(),
        }
    }

    fn select_protocol(&self) -> Option<String> {
        let first = self.members.values().next()?;
        for (name, _) in &first.protocols {
            if self
                .members
                .values()
                .all(|m| m.protocols.iter().any(|(n, _)| n == name))
            {
                return Some(name.clone());
            }
        }
        None
    }

    fn member_metadata_for(&self, member: &ClassicMember, protocol: &str) -> Bytes {
        member
            .protocols
            .iter()
            .find(|(n, _)| n == protocol)
            .map(|(_, b)| b.clone())
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct JoinGroupInput {
    pub group_id: String,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub protocol_type: String,
    pub protocols: Vec<(String, Bytes)>,
    pub require_known_member_id: bool,
    pub now_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct JoinGroupOutput {
    pub error_code: ErrorCode,
    pub generation_id: i32,
    pub protocol_type: String,
    pub protocol_name: String,
    pub leader_id: String,
    pub member_id: String,
    pub members: Vec<(String, Option<String>, Bytes)>,
}

/// KIP-848 next-generation server-side managed consumer group member.
#[derive(Debug, Clone)]
pub struct Kip848Member {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub member_epoch: i32,
    pub client_id: String,
    pub client_host: String,
    pub rack_id: Option<String>,
    pub rebalance_timeout_ms: i32,
    pub subscribed_topics: Vec<String>,
    pub subscribed_topic_regex: Option<String>,
    pub server_assignor: String,
    /// Currently granted assignment (respecting cooperative revocation when clients report owned partitions).
    pub assigned_partitions: BTreeMap<TopicId, Vec<PartitionId>>,
    /// Ideal target assignment computed by server-side assignor.
    pub target_assignment: BTreeMap<TopicId, Vec<PartitionId>>,
    /// Last partition set reported as owned by the client (`None` if client hasn't reported it).
    pub reported_owned_partitions: Option<BTreeSet<(TopicId, PartitionId)>>,
    pub last_heartbeat_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct Kip848Group {
    pub group_id: String,
    pub group_epoch: i32,
    pub target_assignment_epoch: i32,
    pub assignor: String,
    pub members: BTreeMap<String, Kip848Member>,
    pub static_members: BTreeMap<String, String>,
    pub offsets: BTreeMap<TopicPartition, CommittedOffset>,
    pub last_metadata_version: u64,
}

#[derive(Debug, Clone)]
pub struct Kip848HeartbeatInput {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub rebalance_timeout_ms: i32,
    pub subscribed_topic_names: Option<Vec<String>>,
    pub subscribed_topic_regex: Option<String>,
    pub owned_partitions: Option<BTreeMap<TopicId, Vec<PartitionId>>>,
    pub server_assignor: Option<String>,
    pub now_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct Kip848HeartbeatOutput {
    pub error_code: ErrorCode,
    pub error_message: Option<String>,
    pub member_id: String,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    pub assignment: Option<BTreeMap<TopicId, Vec<PartitionId>>>,
}

/// Complete Consumer Group Coordinator supporting both Classic and KIP-848 protocols.
#[derive(Debug)]
pub struct GroupCoordinator {
    min_session_timeout_ms: i32,
    max_session_timeout_ms: i32,
    classic_groups: BTreeMap<String, ClassicGroup>,
    kip848_groups: BTreeMap<String, Kip848Group>,
    /// Protocol-agnostic unified committed offsets shared across Classic, KIP-848, and standalone groups.
    group_offsets: BTreeMap<String, BTreeMap<TopicPartition, CommittedOffset>>,
}

impl GroupCoordinator {
    pub fn new(min_session_timeout_ms: i32, max_session_timeout_ms: i32) -> Self {
        Self {
            min_session_timeout_ms,
            max_session_timeout_ms,
            classic_groups: BTreeMap::new(),
            kip848_groups: BTreeMap::new(),
            group_offsets: BTreeMap::new(),
        }
    }

    pub fn join_group(&mut self, input: JoinGroupInput) -> JoinGroupOutput {
        if input.group_id.is_empty() {
            return Self::join_err(ErrorCode::InvalidGroupId, String::new());
        }
        if input.session_timeout_ms < self.min_session_timeout_ms
            || input.session_timeout_ms > self.max_session_timeout_ms
        {
            return Self::join_err(ErrorCode::InvalidSessionTimeout, input.member_id);
        }
        if input.protocols.is_empty() {
            return Self::join_err(ErrorCode::InconsistentGroupProtocol, input.member_id);
        }

        // KIP-394: v4+ requires clients with empty member_id to receive a generated id first
        if input.member_id.is_empty() && input.group_instance_id.is_none() && input.require_known_member_id {
            let new_id = format!("{}-{}", input.client_id, Uuid::new_v4());
            let g = self
                .classic_groups
                .entry(input.group_id.clone())
                .or_insert_with(|| ClassicGroup::new(input.group_id.clone(), input.protocol_type.clone()));
            if g.pending_member_ids.len() >= MAX_PENDING_MEMBER_IDS {
                g.pending_member_ids.pop_first();
            }
            g.pending_member_ids.insert(new_id.clone());
            return Self::join_err(ErrorCode::MemberIdRequired, new_id);
        }

        let group = self
            .classic_groups
            .entry(input.group_id.clone())
            .or_insert_with(|| ClassicGroup::new(input.group_id.clone(), input.protocol_type.clone()));

        if input.require_known_member_id
            && !input.member_id.is_empty()
            && input.group_instance_id.is_none()
            && !group.members.contains_key(&input.member_id)
            && !group.pending_member_ids.remove(&input.member_id)
        {
            return Self::join_err(ErrorCode::UnknownMemberId, input.member_id);
        }

        if !group.members.is_empty() && !group.protocol_type.is_empty() && group.protocol_type != input.protocol_type {
            return Self::join_err(ErrorCode::InconsistentGroupProtocol, input.member_id);
        }
        group.protocol_type = input.protocol_type.clone();

        // Resolve member_id (supporting static membership replacement)
        let member_id = if let Some(inst) = &input.group_instance_id {
            if let Some(old_id) = group.static_members.get(inst).cloned()
                && old_id != input.member_id
            {
                group.members.remove(&old_id);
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

        let Some(chosen_protocol) = group.select_protocol() else {
            group.members.remove(&member_id);
            return Self::join_err(ErrorCode::InconsistentGroupProtocol, member_id);
        };
        group.protocol_name = chosen_protocol.clone();
        group.generation_id = next_positive_epoch(group.generation_id);
        group.state = GroupState::CompletingRebalance;

        let leader_id = match &group.leader_id {
            Some(lid) if group.members.contains_key(lid) => lid.clone(),
            _ => {
                let first = group.members.keys().next().cloned().unwrap_or_default();
                group.leader_id = Some(first.clone());
                first
            }
        };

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
            member_id,
            members: members_for_leader,
        }
    }

    fn join_err(code: ErrorCode, member_id: String) -> JoinGroupOutput {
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

    /// Two-phase barrier entry for async multi-consumer Classic JoinGroup.
    pub fn begin_rebalance_join(&mut self, input: JoinGroupInput) -> JoinBarrierAction {
        if input.group_id.is_empty() {
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::InvalidGroupId, String::new()),
                notify_peers: false,
            };
        }
        if input.session_timeout_ms < self.min_session_timeout_ms
            || input.session_timeout_ms > self.max_session_timeout_ms
        {
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::InvalidSessionTimeout, input.member_id),
                notify_peers: false,
            };
        }
        if input.protocols.is_empty() {
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::InconsistentGroupProtocol, input.member_id),
                notify_peers: false,
            };
        }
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
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::MemberIdRequired, new_id),
                notify_peers: false,
            };
        }

        let group = self
            .classic_groups
            .entry(input.group_id.clone())
            .or_insert_with(|| {
                ClassicGroup::new(input.group_id.clone(), input.protocol_type.clone())
            });

        if input.require_known_member_id
            && !input.member_id.is_empty()
            && input.group_instance_id.is_none()
            && !group.members.contains_key(&input.member_id)
            && !group.pending_member_ids.remove(&input.member_id)
        {
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::UnknownMemberId, input.member_id),
                notify_peers: false,
            };
        }

        if !group.members.is_empty()
            && !group.protocol_type.is_empty()
            && group.protocol_type != input.protocol_type
        {
            return JoinBarrierAction::Immediate {
                output: Self::join_err(ErrorCode::InconsistentGroupProtocol, input.member_id),
                notify_peers: false,
            };
        }
        group.protocol_type = input.protocol_type.clone();

        // Start a fresh rebalance barrier round if not currently preparing rebalance
        let is_static_rejoin = input
            .group_instance_id
            .as_ref()
            .and_then(|inst| group.static_members.get(inst))
            .is_some();
        if group.state != GroupState::PreparingRebalance
            || group.rebalance_finalized_epoch == group.rebalance_epoch
        {
            group.rebalance_epoch += 1;
            group.expected_members = group.members.keys().cloned().collect();
            group.joined_in_round.clear();
            group.state = GroupState::PreparingRebalance;
        }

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
        self.classic_groups
            .get(group_id)
            .is_none_or(|g| g.rebalance_finalized_epoch >= rebalance_epoch || g.rebalance_epoch > rebalance_epoch)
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
        let mut newly_finalized = false;
        if group.rebalance_finalized_epoch < rebalance_epoch && group.rebalance_epoch == rebalance_epoch
        {
            newly_finalized = true;
        }
        let out = Self::finalize_group_round(group, rebalance_epoch, member_id, timed_out);
        (out, newly_finalized)
    }

    fn finalize_group_round(
        group: &mut ClassicGroup,
        rebalance_epoch: u64,
        member_id: &str,
        prune_missing: bool,
    ) -> JoinGroupOutput {
        if group.rebalance_finalized_epoch < rebalance_epoch && group.rebalance_epoch == rebalance_epoch
        {
            if prune_missing && !group.joined_in_round.is_empty() {
                let joined = group.joined_in_round.clone();
                group.members.retain(|mid, _| joined.contains(mid));
                group.static_members.retain(|_, mid| joined.contains(mid));
            }
            let Some(chosen) = group.select_protocol() else {
                // Evict the incompatible newcomer so existing members are not permanently poisoned.
                if let Some(removed) = group.members.remove(member_id)
                    && let Some(inst) = removed.group_instance_id
                {
                    group.static_members.remove(&inst);
                }
                group.joined_in_round.remove(member_id);
                group.expected_members.remove(member_id);
                return Self::join_err(ErrorCode::InconsistentGroupProtocol, member_id.to_string());
            };
            group.protocol_name = chosen;
            group.generation_id = next_positive_epoch(group.generation_id);
            group.state = GroupState::CompletingRebalance;
            group.rebalance_finalized_epoch = rebalance_epoch;

            let leader = match &group.leader_id {
                Some(lid) if group.members.contains_key(lid) => lid.clone(),
                _ => group.members.keys().next().cloned().unwrap_or_default(),
            };
            group.leader_id = Some(leader);
        }

        if !group.members.contains_key(member_id) {
            return Self::join_err(ErrorCode::UnknownMemberId, member_id.to_string());
        }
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
            RkError::kafka(ErrorCode::UnknownMemberId, format!("unknown group '{group_id}'"))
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
                format!("generation mismatch: got {generation_id}, expected {}", group.generation_id),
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
                && let Some(m) = group.members.remove(&actual_mid)
            {
                if let Some(inst) = m.group_instance_id {
                    group.static_members.remove(&inst);
                }
                group.expected_members.remove(&actual_mid);
                group.joined_in_round.remove(&actual_mid);
                if group.leader_id.as_deref() == Some(actual_mid.as_str()) {
                    group.leader_id = group.members.keys().next().cloned();
                }
                removed_any = true;
                results.push((mid.clone(), ErrorCode::None));
            } else {
                results.push((mid.clone(), ErrorCode::UnknownMemberId));
            }
        }
        if removed_any {
            if group.members.is_empty() {
                group.state = GroupState::Empty;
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
                let any_joined = group.joined_in_round.iter().next().cloned().unwrap_or_default();
                let _ = Self::finalize_group_round(group, ep, &any_joined, false);
            } else {
                group.state = GroupState::PreparingRebalance;
            }
        }
        results
    }

    /// Validates group generation / member epoch and membership before committing offsets.
    /// Allows standalone/admin offset commits when `generation_id < 0` and `member_id` is empty.
    pub fn validate_offset_commit(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> ErrorCode {
        if generation_id < 0 && member_id.is_empty() {
            return ErrorCode::None;
        }
        if let Some(g848) = self.kip848_groups.get(group_id) {
            let Some(member) = g848.members.get(member_id) else {
                return ErrorCode::UnknownMemberId;
            };
            if let Some(inst) = group_instance_id
                && member.instance_id.as_deref() != Some(inst)
            {
                return ErrorCode::FencedInstanceId;
            }
            if generation_id != member.member_epoch {
                return ErrorCode::StaleMemberEpoch;
            }
            return ErrorCode::None;
        }
        if let Some(group) = self.classic_groups.get(group_id) {
            if let Some(inst) = group_instance_id
                && let Some(expected_mid) = group.static_members.get(inst)
                && expected_mid != member_id
            {
                return ErrorCode::FencedInstanceId;
            }
            if member_id.is_empty() && generation_id <= 0 && group.members.is_empty() {
                return ErrorCode::None;
            }
            if !group.members.contains_key(member_id) {
                return ErrorCode::UnknownMemberId;
            }
            if generation_id != group.generation_id {
                return ErrorCode::IllegalGeneration;
            }
            return ErrorCode::None;
        }
        // Group not yet created: allow simple consumer commits (empty member_id), reject stale
        // member commits that claim an active membership/generation.
        if !member_id.is_empty() || generation_id > 0 {
            return ErrorCode::UnknownMemberId;
        }
        ErrorCode::None
    }

    pub fn commit_offsets(
        &mut self,
        group_id: &str,
        commits: Vec<(TopicPartition, CommittedOffset)>,
    ) {
        let entry = self.group_offsets.entry(group_id.to_string()).or_default();
        for (tp, co) in commits {
            entry.insert(tp, co);
        }
    }

    pub fn export_all_offsets(
        &self,
    ) -> BTreeMap<String, Vec<(String, PartitionId, CommittedOffset)>> {
        let mut out = BTreeMap::new();
        for (gid, map) in &self.group_offsets {
            if !map.is_empty() {
                out.insert(
                    gid.clone(),
                    map.iter()
                        .map(|(tp, co)| (tp.topic.clone(), tp.partition, co.clone()))
                        .collect(),
                );
            }
        }
        out
    }

    pub fn import_all_offsets(
        &mut self,
        data: BTreeMap<String, Vec<(String, PartitionId, CommittedOffset)>>,
    ) {
        for (gid, entries) in data {
            let commits: Vec<_> = entries
                .into_iter()
                .map(|(t, p, co)| (TopicPartition::new(t, p), co))
                .collect();
            self.commit_offsets(&gid, commits);
        }
    }

    /// Synchronizes locally cached group offsets from Raft-replicated `ClusterMetadata`
    /// into the protocol-agnostic offset store so Classic, KIP-848, and standalone groups
    /// never lose committed offsets across restarts or Controller failovers.
    pub fn sync_replicated_offsets(
        &mut self,
        replicated: &BTreeMap<String, BTreeMap<String, BTreeMap<PartitionId, ReplicatedOffsetRecord>>>,
    ) {
        let mut next: BTreeMap<String, BTreeMap<TopicPartition, CommittedOffset>> = BTreeMap::new();
        for (gid, topic_map) in replicated {
            let mut converted: BTreeMap<TopicPartition, CommittedOffset> = BTreeMap::new();
            for (topic, part_map) in topic_map {
                for (&partition, r) in part_map {
                    converted.insert(
                        TopicPartition::new(topic, partition),
                        CommittedOffset {
                            offset: r.offset,
                            leader_epoch: r.leader_epoch,
                            metadata: r.metadata.clone(),
                            commit_timestamp_ms: r.commit_timestamp_ms,
                        },
                    );
                }
            }
            if !converted.is_empty() {
                next.insert(gid.clone(), converted);
            }
        }
        self.group_offsets = next;
    }

    pub fn fetch_offsets(
        &self,
        group_id: &str,
        partitions: Option<&[TopicPartition]>,
    ) -> BTreeMap<TopicPartition, CommittedOffset> {
        let Some(map) = self.group_offsets.get(group_id) else {
            return BTreeMap::new();
        };
        match partitions {
            None => map.clone(),
            Some(wanted) => {
                let mut out = BTreeMap::new();
                for tp in wanted {
                    if let Some(v) = map.get(tp) {
                        out.insert(tp.clone(), v.clone());
                    }
                }
                out
            }
        }
    }

    /// Validates `OffsetFetch v9+` `member_id` and `member_epoch` when supplied.
    pub fn validate_offset_fetch_member(
        &self,
        group_id: &str,
        member_id: Option<&str>,
        member_epoch: i32,
    ) -> ErrorCode {
        let Some(mid) = member_id.filter(|s| !s.is_empty()) else {
            return ErrorCode::None;
        };
        if member_epoch < 0 {
            return ErrorCode::None;
        }
        if let Some(g848) = self.kip848_groups.get(group_id) {
            let Some(m) = g848.members.get(mid) else {
                return ErrorCode::UnknownMemberId;
            };
            if member_epoch != m.member_epoch {
                return ErrorCode::StaleMemberEpoch;
            }
            return ErrorCode::None;
        }
        if let Some(gc) = self.classic_groups.get(group_id) {
            if !gc.members.contains_key(mid) {
                return ErrorCode::UnknownMemberId;
            }
            if member_epoch != gc.generation_id {
                return ErrorCode::IllegalGeneration;
            }
            return ErrorCode::None;
        }
        ErrorCode::UnknownMemberId
    }

    pub fn delete_offsets(&mut self, group_id: &str, partitions: &[TopicPartition]) -> ErrorCode {
        if let Some(g) = self.classic_groups.get(group_id)
            && !g.members.is_empty()
        {
            return ErrorCode::NonEmptyGroup;
        }
        if let Some(g) = self.kip848_groups.get(group_id)
            && !g.members.is_empty()
        {
            return ErrorCode::NonEmptyGroup;
        }
        let exists = self.classic_groups.contains_key(group_id)
            || self.kip848_groups.contains_key(group_id)
            || self.group_offsets.contains_key(group_id);
        if !exists {
            return ErrorCode::GroupIdNotFound;
        }
        if let Some(map) = self.group_offsets.get_mut(group_id) {
            for tp in partitions {
                map.remove(tp);
            }
            if map.is_empty() {
                self.group_offsets.remove(group_id);
            }
        }
        ErrorCode::None
    }

    pub fn delete_group(&mut self, group_id: &str) -> ErrorCode {
        if let Some(g) = self.classic_groups.get(group_id)
            && !g.members.is_empty()
        {
            return ErrorCode::NonEmptyGroup;
        }
        if let Some(g) = self.kip848_groups.get(group_id)
            && !g.members.is_empty()
        {
            return ErrorCode::NonEmptyGroup;
        }
        let removed_classic = self.classic_groups.remove(group_id).is_some();
        let removed_848 = self.kip848_groups.remove(group_id).is_some();
        let removed_offsets = self.group_offsets.remove(group_id).is_some();
        if removed_classic || removed_848 || removed_offsets {
            ErrorCode::None
        } else {
            ErrorCode::GroupIdNotFound
        }
    }

    pub fn list_groups(&self) -> Vec<(String, String, String, String)> {
        let mut out = Vec::new();
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for g in self.kip848_groups.values() {
            let state = if g.members.is_empty() {
                "Empty"
            } else {
                "Stable"
            };
            seen.insert(g.group_id.as_str());
            out.push((
                g.group_id.clone(),
                "consumer".to_string(),
                state.to_string(),
                "consumer".to_string(),
            ));
        }
        for g in self.classic_groups.values() {
            if seen.insert(g.group_id.as_str()) {
                out.push((
                    g.group_id.clone(),
                    g.protocol_type.clone(),
                    g.state.as_kafka_str().to_string(),
                    "classic".to_string(),
                ));
            }
        }
        for (gid, offsets) in &self.group_offsets {
            if !offsets.is_empty() && seen.insert(gid.as_str()) {
                out.push((
                    gid.clone(),
                    "consumer".to_string(),
                    "Empty".to_string(),
                    "classic".to_string(),
                ));
            }
        }
        out
    }

    /// Expires empty idle groups and old committed offsets beyond `cutoff_ms` to prevent 24/7 RAM leaks.
    pub fn expire_idle_groups_and_offsets(&mut self, cutoff_ms: TimestampMs) -> usize {
        let mut pruned = 0usize;
        self.group_offsets.retain(|_, map| {
            let before = map.len();
            map.retain(|_, co| co.commit_timestamp_ms == 0 || co.commit_timestamp_ms >= cutoff_ms);
            pruned += before.saturating_sub(map.len());
            !map.is_empty()
        });
        let offsets_ref = &self.group_offsets;
        let before_c = self.classic_groups.len();
        self.classic_groups.retain(|gid, g| {
            !g.members.is_empty() || offsets_ref.contains_key(gid)
        });
        pruned += before_c.saturating_sub(self.classic_groups.len());

        let before_k = self.kip848_groups.len();
        self.kip848_groups.retain(|gid, g| {
            !g.members.is_empty() || offsets_ref.contains_key(gid)
        });
        pruned += before_k.saturating_sub(self.kip848_groups.len());
        pruned
    }

    pub fn describe_classic_group(&self, group_id: &str) -> Option<&ClassicGroup> {
        self.classic_groups.get(group_id)
    }

    pub fn describe_kip848_group(&self, group_id: &str) -> Option<&Kip848Group> {
        self.kip848_groups.get(group_id)
    }

    pub fn expire_timed_out_members(&mut self, now_ms: TimestampMs) -> usize {
        self.expire_classic_members(now_ms).0
    }

    /// Expires timed-out members across BOTH Classic groups (strictly isolated per group) and
    /// KIP-848 consumer groups (removing crashed members and recomputing partition assignments).
    /// Returns `(total_expired_members, affected_classic_group_ids)`.
    pub fn expire_timed_out_members_with_metadata_detailed(
        &mut self,
        now_ms: TimestampMs,
        metadata: &ClusterMetadata,
        kip848_session_timeout_ms: i64,
    ) -> (usize, Vec<String>) {
        let (mut total_expired, affected_classic) = self.expire_classic_members(now_ms);
        let default_timeout = kip848_session_timeout_ms.max(1000);
        for group in self.kip848_groups.values_mut() {
            let dead: Vec<String> = group
                .members
                .iter()
                .filter(|(_, m)| {
                    let limit = if m.rebalance_timeout_ms > 0 {
                        i64::from(m.rebalance_timeout_ms).clamp(1_000, default_timeout)
                    } else {
                        default_timeout
                    };
                    now_ms.saturating_sub(m.last_heartbeat_ms) > limit
                })
                .map(|(id, _)| id.clone())
                .collect();
            let mut group_expired = 0usize;
            for mid in dead {
                if let Some(m) = group.members.remove(&mid) {
                    if let Some(inst) = m.instance_id {
                        group.static_members.remove(&inst);
                    }
                    group_expired += 1;
                }
            }
            if group_expired > 0 {
                group.group_epoch = next_positive_epoch(group.group_epoch);
                recompute_kip848_assignments(group, metadata);
                total_expired += group_expired;
            }
        }
        (total_expired, affected_classic)
    }

    pub fn expire_timed_out_members_with_metadata(
        &mut self,
        now_ms: TimestampMs,
        metadata: &ClusterMetadata,
        kip848_session_timeout_ms: i64,
    ) -> usize {
        self.expire_timed_out_members_with_metadata_detailed(
            now_ms,
            metadata,
            kip848_session_timeout_ms,
        )
        .0
    }

    fn expire_classic_members(&mut self, now_ms: TimestampMs) -> (usize, Vec<String>) {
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
                if let Some(m) = group.members.remove(&mid) {
                    if let Some(inst) = m.group_instance_id {
                        group.static_members.remove(&inst);
                    }
                    group.expected_members.remove(&mid);
                    group.joined_in_round.remove(&mid);
                    group_expired += 1;
                }
            }
            if group_expired > 0 {
                if group.members.is_empty() {
                    group.state = GroupState::Empty;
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
                    let ep = group.rebalance_epoch;
                    let any_joined = group.joined_in_round.iter().next().cloned().unwrap_or_default();
                    let _ = Self::finalize_group_round(group, ep, &any_joined, false);
                } else {
                    group.state = GroupState::PreparingRebalance;
                }
                affected.push(gid.clone());
                total_expired += group_expired;
            }
        }
        (total_expired, affected)
    }

    /// KIP-848 Server-Side ConsumerGroupHeartbeat handler with Uniform & Range assignors,
    /// regex subscriptions, static membership fencing, cooperative handoff, and metadata-driven rebalance.
    pub fn kip848_heartbeat(
        &mut self,
        input: Kip848HeartbeatInput,
        metadata: &ClusterMetadata,
    ) -> Kip848HeartbeatOutput {
        if input.group_id.is_empty() {
            return Kip848HeartbeatOutput {
                error_code: ErrorCode::InvalidGroupId,
                error_message: Some("group_id cannot be empty".into()),
                member_id: input.member_id,
                member_epoch: -1,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }

        // Validate regex early before mutating any group state
        if let Some(ref pattern) = input.subscribed_topic_regex
            && !pattern.is_empty()
            && let Err(err) = BoundedRegex::compile(pattern)
        {
            return Kip848HeartbeatOutput {
                error_code: ErrorCode::InvalidRegularExpression,
                error_message: Some(format!("invalid subscribed_topic_regex: {err}")),
                member_id: input.member_id,
                member_epoch: -1,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }

        // Leave request (epoch == -1 or -2): do NOT create an empty ghost group if absent
        if input.member_epoch < 0 {
            if let Some(group) = self.kip848_groups.get_mut(&input.group_id)
                && let Some(m) = group.members.remove(&input.member_id)
            {
                if let Some(inst) = m.instance_id
                    && input.member_epoch == -1
                {
                    group.static_members.remove(&inst);
                }
                group.group_epoch = next_positive_epoch(group.group_epoch);
                recompute_kip848_assignments(group, metadata);
            }
            return Kip848HeartbeatOutput {
                error_code: ErrorCode::None,
                error_message: None,
                member_id: input.member_id,
                member_epoch: input.member_epoch,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }

        let assignor = input
            .server_assignor
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("uniform")
            .to_string();
        if assignor != "uniform" && assignor != "range" {
            return Kip848HeartbeatOutput {
                error_code: ErrorCode::UnsupportedAssignor,
                error_message: Some(format!("unsupported assignor '{assignor}'")),
                member_id: input.member_id,
                member_epoch: -1,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }

        // Remove any empty classic placeholder with same group_id when adopting KIP-848
        if self
            .classic_groups
            .get(&input.group_id)
            .is_some_and(|g| g.members.is_empty())
        {
            self.classic_groups.remove(&input.group_id);
        }

        let group = self
            .kip848_groups
            .entry(input.group_id.clone())
            .or_insert_with(|| Kip848Group {
                group_id: input.group_id.clone(),
                group_epoch: 0,
                target_assignment_epoch: 0,
                assignor: assignor.clone(),
                members: BTreeMap::new(),
                static_members: BTreeMap::new(),
                offsets: BTreeMap::new(),
                last_metadata_version: metadata.metadata_version,
            });

        let member_id = if input.member_id.is_empty() {
            format!("{}-{}", input.client_id, Uuid::new_v4())
        } else {
            input.member_id.clone()
        };

        let reported_owned_set: Option<BTreeSet<(TopicId, PartitionId)>> =
            input.owned_partitions.map(|map| {
                let mut set = BTreeSet::new();
                for (tid, pids) in map {
                    for p in pids {
                        set.insert((tid, p));
                    }
                }
                set
            });

        let mut changed = false;
        if input.member_epoch == 0 {
            // Static membership replacement
            if let Some(ref inst) = input.instance_id {
                if let Some(old_mid) = group.static_members.get(inst).cloned()
                    && old_mid != member_id
                {
                    group.members.remove(&old_mid);
                }
                group.static_members.insert(inst.clone(), member_id.clone());
            }
            let topics = input.subscribed_topic_names.unwrap_or_default();
            let regex = input.subscribed_topic_regex.filter(|s| !s.is_empty());
            group.group_epoch = next_positive_epoch(group.group_epoch);
            group.members.insert(
                member_id.clone(),
                Kip848Member {
                    member_id: member_id.clone(),
                    instance_id: input.instance_id,
                    member_epoch: group.group_epoch,
                    client_id: input.client_id,
                    client_host: input.client_host,
                    rack_id: input.rack_id,
                    rebalance_timeout_ms: input.rebalance_timeout_ms,
                    subscribed_topics: topics,
                    subscribed_topic_regex: regex,
                    server_assignor: assignor,
                    assigned_partitions: BTreeMap::new(),
                    target_assignment: BTreeMap::new(),
                    reported_owned_partitions: reported_owned_set,
                    last_heartbeat_ms: input.now_ms,
                },
            );
            changed = true;
        } else {
            if let Some(ref inst) = input.instance_id
                && let Some(expected_mid) = group.static_members.get(inst)
                && expected_mid != &member_id
            {
                return Kip848HeartbeatOutput {
                    error_code: ErrorCode::FencedInstanceId,
                    error_message: Some(format!("static instance '{inst}' fenced")),
                    member_id,
                    member_epoch: -1,
                    heartbeat_interval_ms: 5000,
                    assignment: None,
                };
            }
            let Some(member) = group.members.get_mut(&member_id) else {
                return Kip848HeartbeatOutput {
                    error_code: ErrorCode::UnknownMemberId,
                    error_message: Some("unknown KIP-848 member".into()),
                    member_id,
                    member_epoch: -1,
                    heartbeat_interval_ms: 5000,
                    assignment: None,
                };
            };
            if input.member_epoch != member.member_epoch {
                return Kip848HeartbeatOutput {
                    error_code: ErrorCode::FencedMemberEpoch,
                    error_message: Some(format!(
                        "fenced member epoch {}, expected {}",
                        input.member_epoch, member.member_epoch
                    )),
                    member_id,
                    member_epoch: member.member_epoch,
                    heartbeat_interval_ms: 5000,
                    assignment: None,
                };
            }
            member.last_heartbeat_ms = input.now_ms;
            if let Some(owned) = reported_owned_set {
                member.reported_owned_partitions = Some(owned);
            }
            if let Some(new_topics) = input.subscribed_topic_names
                && new_topics != member.subscribed_topics
            {
                member.subscribed_topics = new_topics;
                group.group_epoch = next_positive_epoch(group.group_epoch);
                changed = true;
            }
            if let Some(new_regex_raw) = input.subscribed_topic_regex {
                let new_regex = if new_regex_raw.is_empty() {
                    None
                } else {
                    Some(new_regex_raw)
                };
                if new_regex != member.subscribed_topic_regex {
                    member.subscribed_topic_regex = new_regex;
                    group.group_epoch = next_positive_epoch(group.group_epoch);
                    changed = true;
                }
            }
        }

        // Metadata-driven automatic rebalance (e.g., topic created/deleted or partitions added)
        if !changed && metadata.metadata_version != group.last_metadata_version {
            let old_targets: BTreeMap<String, BTreeMap<TopicId, Vec<PartitionId>>> = group
                .members
                .iter()
                .map(|(id, m)| (id.clone(), m.target_assignment.clone()))
                .collect();
            recompute_kip848_assignments(group, metadata);
            group.last_metadata_version = metadata.metadata_version;
            let targets_differ = group
                .members
                .iter()
                .any(|(id, m)| old_targets.get(id) != Some(&m.target_assignment));
            if targets_differ {
                group.group_epoch = next_positive_epoch(group.group_epoch);
                group.target_assignment_epoch = group.group_epoch;
            }
        } else if changed {
            recompute_kip848_assignments(group, metadata);
            group.last_metadata_version = metadata.metadata_version;
        }

        // Cooperative handoff: never grant a partition to `member_id` while another active
        // member still reports owning it in `reported_owned_partitions`.
        let held_by_others: BTreeSet<(TopicId, PartitionId)> = group
            .members
            .iter()
            .filter(|(mid, _)| mid.as_str() != member_id.as_str())
            .flat_map(|(_, m)| {
                m.reported_owned_partitions
                    .iter()
                    .flat_map(|s| s.iter().copied())
            })
            .collect();

        let (epoch, assignment) = group
            .members
            .get_mut(&member_id)
            .map(|m| {
                let mut granted: BTreeMap<TopicId, Vec<PartitionId>> = BTreeMap::new();
                let mut pending_handoff = false;
                for (&tid, pids) in &m.target_assignment {
                    let allowed: Vec<PartitionId> = pids
                        .iter()
                        .copied()
                        .filter(|&p| {
                            if held_by_others.contains(&(tid, p)) {
                                pending_handoff = true;
                                false
                            } else {
                                true
                            }
                        })
                        .collect();
                    if !allowed.is_empty() {
                        granted.insert(tid, allowed);
                    }
                }
                m.assigned_partitions = granted.clone();
                if !pending_handoff {
                    m.member_epoch = group.target_assignment_epoch;
                }
                (m.member_epoch, granted)
            })
            .unwrap_or((0, BTreeMap::new()));

        Kip848HeartbeatOutput {
            error_code: ErrorCode::None,
            error_message: None,
            member_id,
            member_epoch: epoch,
            heartbeat_interval_ms: 1000,
            assignment: Some(assignment),
        }
    }
}

fn recompute_kip848_assignments(group: &mut Kip848Group, metadata: &ClusterMetadata) {
    let member_ids: Vec<String> = group.members.keys().cloned().collect();
    for m in group.members.values_mut() {
        m.target_assignment.clear();
    }
    if member_ids.is_empty() {
        group.target_assignment_epoch = group.group_epoch;
        return;
    }

    // Resolve each member's effective topic set (explicit names UNION compiled regex matches)
    let mut member_effective_topics: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut all_topics: BTreeSet<String> = BTreeSet::new();
    for (mid, m) in &group.members {
        let mut set: BTreeSet<String> = m.subscribed_topics.iter().cloned().collect();
        if let Some(ref pat) = m.subscribed_topic_regex
            && let Ok(re) = BoundedRegex::compile(pat)
        {
            for tname in metadata.topics.keys() {
                if re.is_full_match(tname) {
                    set.insert(tname.clone());
                }
            }
        }
        for t in &set {
            all_topics.insert(t.clone());
        }
        member_effective_topics.insert(mid.clone(), set);
    }

    let mut rr_cursor = 0usize;
    for topic_name in all_topics {
        let Some(tmeta) = metadata.topics.get(&topic_name) else {
            continue;
        };
        let interested: Vec<String> = member_ids
            .iter()
            .filter(|mid| {
                member_effective_topics
                    .get(*mid)
                    .is_some_and(|s| s.contains(&topic_name))
            })
            .cloned()
            .collect();
        if interested.is_empty() {
            continue;
        }
        let pids: Vec<PartitionId> = tmeta.partitions.keys().copied().collect();
        if group.assignor == "range" {
            let per = pids.len() / interested.len();
            let extra = pids.len() % interested.len();
            let mut idx = 0usize;
            for (i, mid) in interested.iter().enumerate() {
                let count = per + usize::from(i < extra);
                let slice = &pids[idx..idx + count];
                if !slice.is_empty() {
                    group
                        .members
                        .get_mut(mid)
                        .unwrap()
                        .target_assignment
                        .entry(tmeta.topic_id)
                        .or_default()
                        .extend_from_slice(slice);
                }
                idx += count;
            }
        } else {
            // Uniform balanced assignor
            for pid in pids {
                let target = &interested[rr_cursor % interested.len()];
                rr_cursor += 1;
                group
                    .members
                    .get_mut(target)
                    .unwrap()
                    .target_assignment
                    .entry(tmeta.topic_id)
                    .or_default()
                    .push(pid);
            }
        }
    }
    // Keep `assigned_partitions` aligned for members that don't use cooperative owned_partitions tracking
    for m in group.members.values_mut() {
        if m.reported_owned_partitions.is_none() {
            m.assigned_partitions = m.target_assignment.clone();
        }
    }
    group.target_assignment_epoch = group.group_epoch;
}
