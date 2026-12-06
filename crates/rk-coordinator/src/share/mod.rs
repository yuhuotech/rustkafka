mod partition;
mod persistence;
mod session;

use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, Offset, PartitionId, TimestampMs, TopicId, TopicPartition};
use rk_metadata::ClusterMetadata;
use serde::{Deserialize, Serialize};

/// `(first_offset, last_offset, delivery_state, delivery_count)` for KIP-932 `ReadShareGroupState`.
pub type ShareStateBatch = (Offset, Offset, i8, i16);

/// `(state_epoch, start_offset, delivery_complete_count, batches)` exported by `export_state_batches`.
pub type SharePartitionStateExport = (i32, Offset, i32, Vec<ShareStateBatch>);

/// Default acquisition lock timeout for KIP-932 Share Groups (30 seconds per spec).
pub const DEFAULT_SHARE_RECORD_LOCK_MS: i64 = 30_000;
/// Default maximum delivery attempts before a record transitions to Archived.
pub const DEFAULT_SHARE_MAX_DELIVERY_COUNT: i16 = 5;
/// Maximum concurrent in-flight acquired record locks per share partition (prevents OOM).
pub const MAX_SHARE_RECORD_LOCKS: usize = 2_000;
/// Maximum record offsets allowed in a single ACK or state write batch span.
pub const MAX_SHARE_BATCH_SPAN: u64 = 10_000;
/// Maximum concurrent ShareSessions tracked per broker.
pub const MAX_SHARE_SESSIONS: usize = 4_096;

/// KIP-932 / KIP-1222 record-level acknowledgement type codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShareAckType {
    Gap = 0,
    Accept = 1,
    Release = 2,
    Reject = 3,
    Renew = 4,
}

impl ShareAckType {
    pub fn from_i8(v: i8) -> Option<Self> {
        match v {
            0 => Some(Self::Gap),
            1 => Some(Self::Accept),
            2 => Some(Self::Release),
            3 => Some(Self::Reject),
            4 => Some(Self::Renew),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShareRecordState {
    Available,
    Acquired {
        member_id: String,
        lock_deadline_ms: TimestampMs,
        delivery_count: i16,
    },
    Acknowledged,
    Archived,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcquiredRange {
    pub first_offset: Offset,
    pub last_offset: Offset,
    pub delivery_count: i16,
}

#[derive(Debug, Clone)]
pub struct ShareAckBatch {
    pub first_offset: Offset,
    pub last_offset: Offset,
    pub ack_types: Vec<i8>,
}

/// Per-(ShareGroup, TopicPartition) record-level acquisition & acknowledgement state machine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharePartitionState {
    #[serde(default)]
    pub state_epoch: i32,
    /// Share Partition Start Offset (SPSO): all offsets < start_offset are permanently completed.
    pub start_offset: Offset,
    /// Next never-before-acquired offset in the partition log.
    pub next_acquire_offset: Offset,
    #[serde(default)]
    pub delivery_complete_count: i32,
    /// Active in-flight window `[start_offset, next_acquire_offset)`.
    pub records: BTreeMap<Offset, ShareRecordState>,
    /// Cumulative delivery count per offset within the active window.
    pub delivery_counts: BTreeMap<Offset, i16>,
    pub max_delivery_count: i16,
    pub lock_duration_ms: i64,
}

#[derive(Debug, Clone)]
pub struct ShareGroupMember {
    pub member_id: String,
    pub member_epoch: i32,
    pub rack_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub subscribed_topics: BTreeSet<String>,
    pub assigned: BTreeMap<TopicId, Vec<PartitionId>>,
    pub last_heartbeat_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct ShareGroup {
    pub group_id: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub members: BTreeMap<String, ShareGroupMember>,
    pub partitions: BTreeMap<TopicPartition, SharePartitionState>,
}

impl ShareGroup {
    pub fn new(group_id: String) -> Self {
        Self {
            group_id,
            group_epoch: 0,
            assignment_epoch: 0,
            members: BTreeMap::new(),
            partitions: BTreeMap::new(),
        }
    }

    pub fn state_str(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else {
            "Stable"
        }
    }

    /// Under KIP-932, all subscribed partitions are shared across members so multiple
    /// consumers can concurrently acquire records from the same partition.
    /// IMPORTANT: Never overwrite existing members' `member_epoch` here; each member advances
    /// its own `member_epoch` upon its next `ShareGroupHeartbeat` so joining/leaving one member
    /// never fences all other healthy members.
    pub(super) fn recompute_assignments(&mut self, meta: &ClusterMetadata) {
        self.assignment_epoch = self.group_epoch;
        for m in self.members.values_mut() {
            let mut assigned: BTreeMap<TopicId, Vec<PartitionId>> = BTreeMap::new();
            for tname in &m.subscribed_topics {
                if let Some(tmeta) = meta.topics.get(tname) {
                    let parts: Vec<PartitionId> = tmeta.partitions.keys().copied().collect();
                    if !parts.is_empty() {
                        assigned.insert(tmeta.topic_id, parts);
                    }
                }
            }
            m.assigned = assigned;
        }
    }
}

#[derive(Debug, Clone)]
pub struct ShareHeartbeatInput {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub rack_id: Option<String>,
    pub subscribed_topic_names: Option<Vec<String>>,
    pub client_id: String,
    pub client_host: String,
    pub now_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct ShareHeartbeatOutput {
    pub error_code: ErrorCode,
    pub member_id: Option<String>,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    pub assignment: Option<BTreeMap<TopicId, Vec<PartitionId>>>,
}

#[derive(Debug, Clone)]
pub(super) struct ShareSession {
    pub epoch: i32,
    pub partitions: BTreeSet<(TopicId, PartitionId)>,
    pub last_access_ms: TimestampMs,
}

/// Complete KIP-932 Share Group Coordinator & Share Partition State Manager.
#[derive(Debug)]
pub struct ShareGroupCoordinator {
    pub record_lock_duration_ms: i64,
    pub max_delivery_count: i16,
    pub(super) groups: BTreeMap<String, ShareGroup>,
    pub(super) sessions: BTreeMap<(String, String), ShareSession>,
}

impl Default for ShareGroupCoordinator {
    fn default() -> Self {
        Self::new(
            DEFAULT_SHARE_RECORD_LOCK_MS,
            DEFAULT_SHARE_MAX_DELIVERY_COUNT,
        )
    }
}

impl ShareGroupCoordinator {
    pub fn new(record_lock_duration_ms: i64, max_delivery_count: i16) -> Self {
        Self {
            record_lock_duration_ms: record_lock_duration_ms.max(10),
            max_delivery_count: max_delivery_count.max(1),
            groups: BTreeMap::new(),
            sessions: BTreeMap::new(),
        }
    }

    pub fn record_lock_duration_ms(&self) -> i64 {
        self.record_lock_duration_ms
    }

    pub fn max_delivery_count(&self) -> i16 {
        self.max_delivery_count
    }

    pub fn describe_group(&self, group_id: &str) -> Option<&ShareGroup> {
        self.groups.get(group_id)
    }

    pub fn list_group_ids(&self) -> Vec<String> {
        self.groups.keys().cloned().collect()
    }

    pub fn is_group_empty(&self, group_id: &str) -> bool {
        self.groups
            .get(group_id)
            .is_none_or(|g| g.members.is_empty())
    }
}
