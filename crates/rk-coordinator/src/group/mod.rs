mod classic;
mod kip848;
mod offsets;

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rk_common::{
    ErrorCode, LeaderEpoch, Offset, PartitionId, TimestampMs, TopicId, TopicPartition,
};
use rk_metadata::ReplicatedOffsetRecord;
use serde::{Deserialize, Serialize};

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

impl From<&ReplicatedOffsetRecord> for CommittedOffset {
    fn from(r: &ReplicatedOffsetRecord) -> Self {
        Self {
            offset: r.offset,
            leader_epoch: r.leader_epoch,
            metadata: r.metadata.clone(),
            commit_timestamp_ms: r.commit_timestamp_ms,
        }
    }
}

impl From<&CommittedOffset> for ReplicatedOffsetRecord {
    fn from(co: &CommittedOffset) -> Self {
        Self {
            offset: co.offset,
            leader_epoch: co.leader_epoch,
            metadata: co.metadata.clone(),
            commit_timestamp_ms: co.commit_timestamp_ms,
        }
    }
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
            rebalance_epoch: 0,
            rebalance_finalized_epoch: 0,
            expected_members: BTreeSet::new(),
            joined_in_round: BTreeSet::new(),
            pending_member_ids: BTreeSet::new(),
        }
    }

    pub(super) fn select_protocol(&self) -> Option<String> {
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

    pub(super) fn member_metadata_for(&self, member: &ClassicMember, protocol: &str) -> Bytes {
        member
            .protocols
            .iter()
            .find(|(n, _)| n == protocol)
            .map(|(_, b)| b.clone())
            .unwrap_or_default()
    }

    /// Removes `member_id` and cleans static/round/leader references consistently.
    pub(super) fn remove_member_and_rotate_leader(&mut self, member_id: &str) -> bool {
        let Some(m) = self.members.remove(member_id) else {
            return false;
        };
        if let Some(inst) = m.group_instance_id {
            self.static_members.remove(&inst);
        }
        self.expected_members.remove(member_id);
        self.joined_in_round.remove(member_id);
        if self.leader_id.as_deref() == Some(member_id) {
            self.leader_id = self.members.keys().next().cloned();
        }
        true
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
    pub(super) min_session_timeout_ms: i32,
    pub(super) max_session_timeout_ms: i32,
    pub(super) classic_groups: BTreeMap<String, ClassicGroup>,
    pub(super) kip848_groups: BTreeMap<String, Kip848Group>,
    /// Protocol-agnostic unified committed offsets shared across Classic, KIP-848, and standalone groups.
    pub(super) group_offsets: BTreeMap<String, BTreeMap<TopicPartition, CommittedOffset>>,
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

    pub fn describe_classic_group(&self, group_id: &str) -> Option<&ClassicGroup> {
        self.classic_groups.get(group_id)
    }

    pub fn describe_kip848_group(&self, group_id: &str) -> Option<&Kip848Group> {
        self.kip848_groups.get(group_id)
    }
}
