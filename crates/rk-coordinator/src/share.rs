use std::collections::{BTreeMap, BTreeSet};

/// `(first_offset, last_offset, delivery_state, delivery_count)` for KIP-932 `ReadShareGroupState`.
pub type ShareStateBatch = (Offset, Offset, i8, i16);

/// `(state_epoch, start_offset, delivery_complete_count, batches)` exported by `export_state_batches`.
pub type SharePartitionStateExport = (i32, Offset, i32, Vec<ShareStateBatch>);

use rk_common::{ErrorCode, Offset, PartitionId, TimestampMs, TopicId, TopicPartition};
use rk_metadata::{ClusterMetadata, ReplicatedSharePartitionState};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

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

fn next_positive_i32(v: i32) -> i32 {
    if !(0..i32::MAX).contains(&v) { 1 } else { v + 1 }
}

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

impl Default for SharePartitionState {
    fn default() -> Self {
        Self::new(0, DEFAULT_SHARE_RECORD_LOCK_MS, DEFAULT_SHARE_MAX_DELIVERY_COUNT)
    }
}

impl SharePartitionState {
    pub fn new(start_offset: Offset, lock_duration_ms: i64, max_delivery_count: i16) -> Self {
        Self {
            state_epoch: 0,
            start_offset,
            next_acquire_offset: start_offset,
            delivery_complete_count: 0,
            records: BTreeMap::new(),
            delivery_counts: BTreeMap::new(),
            max_delivery_count: max_delivery_count.max(1),
            lock_duration_ms: lock_duration_ms.max(10),
        }
    }

    /// Expires any acquisition locks past `now_ms`, transitioning records back to Available
    /// (or Archived if max_delivery_count has been reached).
    pub fn expire_locks(&mut self, now_ms: TimestampMs) -> usize {
        let mut expired = 0;
        let max_dc = self.max_delivery_count;
        for (&offset, state) in &mut self.records {
            if let ShareRecordState::Acquired {
                lock_deadline_ms,
                delivery_count,
                ..
            } = state
                && now_ms >= *lock_deadline_ms
            {
                let dc = *delivery_count;
                if dc >= max_dc {
                    *state = ShareRecordState::Archived;
                    self.delivery_complete_count = self.delivery_complete_count.saturating_add(1);
                } else {
                    *state = ShareRecordState::Available;
                }
                self.delivery_counts.insert(offset, dc);
                expired += 1;
            }
        }
        self.advance_start_offset();
        expired
    }

    /// Releases all records currently locked by `member_id` (e.g. when member leaves or closes session).
    pub fn release_member_locks(&mut self, member_id: &str) -> usize {
        let mut released = 0;
        let max_dc = self.max_delivery_count;
        for state in self.records.values_mut() {
            if let ShareRecordState::Acquired {
                member_id: holder,
                delivery_count,
                ..
            } = state
                && holder == member_id
            {
                if *delivery_count >= max_dc {
                    *state = ShareRecordState::Archived;
                    self.delivery_complete_count = self.delivery_complete_count.saturating_add(1);
                } else {
                    *state = ShareRecordState::Available;
                }
                released += 1;
            }
        }
        self.advance_start_offset();
        released
    }

    /// Acquires up to `max_records` available or fresh offsets for `member_id`.
    /// Multiple consumers in the same Share Group concurrently acquire non-overlapping offsets.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_records(
        &mut self,
        member_id: &str,
        log_start_offset: Offset,
        high_watermark: Offset,
        max_records: usize,
        now_ms: TimestampMs,
    ) -> Vec<AcquiredRange> {
        if max_records == 0 || high_watermark <= log_start_offset {
            return Vec::new();
        }
        self.expire_locks(now_ms);
        if self.start_offset < log_start_offset {
            self.start_offset = log_start_offset;
            self.records.retain(|&off, _| off >= log_start_offset);
            self.delivery_counts.retain(|&off, _| off >= log_start_offset);
        }
        if self.next_acquire_offset < log_start_offset {
            self.next_acquire_offset = log_start_offset;
        }

        // Cap total active in-flight acquired locks per partition to prevent OOM
        let currently_acquired = self
            .records
            .values()
            .filter(|st| matches!(st, ShareRecordState::Acquired { .. }))
            .count();
        let remaining_lock_budget = MAX_SHARE_RECORD_LOCKS.saturating_sub(currently_acquired);
        let limit = max_records.min(remaining_lock_budget);
        if limit == 0 {
            return Vec::new();
        }

        let lock_deadline = now_ms.saturating_add(self.lock_duration_ms);
        let mut acquired_offsets: Vec<(Offset, i16)> = Vec::new();

        // 1. Re-acquire any Available records inside the active window (released or lock-expired)
        let available_keys: Vec<Offset> = self
            .records
            .iter()
            .filter_map(|(&off, st)| matches!(st, ShareRecordState::Available).then_some(off))
            .take(limit)
            .collect();

        for off in available_keys {
            let dc = self.delivery_counts.get(&off).copied().unwrap_or(0).saturating_add(1);
            self.delivery_counts.insert(off, dc);
            self.records.insert(
                off,
                ShareRecordState::Acquired {
                    member_id: member_id.to_string(),
                    lock_deadline_ms: lock_deadline,
                    delivery_count: dc,
                },
            );
            acquired_offsets.push((off, dc));
        }

        // 2. Acquire fresh never-delivered offsets up to high_watermark
        while acquired_offsets.len() < limit && self.next_acquire_offset < high_watermark {
            let off = self.next_acquire_offset;
            self.next_acquire_offset += 1;
            let dc = 1i16;
            self.delivery_counts.insert(off, dc);
            self.records.insert(
                off,
                ShareRecordState::Acquired {
                    member_id: member_id.to_string(),
                    lock_deadline_ms: lock_deadline,
                    delivery_count: dc,
                },
            );
            acquired_offsets.push((off, dc));
        }

        compress_acquired_ranges(acquired_offsets)
    }

    /// Applies record-level acknowledgements (`Accept`, `Release`, `Reject`, `Renew`, `Gap`)
    /// atomically (validates all batches and bounds BEFORE mutating any record state).
    pub fn acknowledge(
        &mut self,
        member_id: &str,
        batches: &[ShareAckBatch],
        now_ms: TimestampMs,
    ) -> ErrorCode {
        self.expire_locks(now_ms);
        let mut total_ops = 0u64;
        // Pass 1: strict bounded validation before mutating any state
        for batch in batches {
            if batch.first_offset < 0 || batch.last_offset < batch.first_offset || batch.ack_types.is_empty() {
                return ErrorCode::InvalidRequest;
            }
            let Some(diff) = batch.last_offset.checked_sub(batch.first_offset) else {
                return ErrorCode::InvalidRequest;
            };
            let Some(count_u64) = (diff as u64).checked_add(1) else {
                return ErrorCode::InvalidRequest;
            };
            if count_u64 > MAX_SHARE_BATCH_SPAN {
                return ErrorCode::InvalidRequest;
            }
            total_ops = total_ops.saturating_add(count_u64);
            if total_ops > (MAX_SHARE_RECORD_LOCKS as u64) * 2 {
                return ErrorCode::InvalidRequest;
            }
            let count = count_u64 as usize;
            let single_type = batch.ack_types.len() == 1;
            if !single_type && batch.ack_types.len() != count {
                return ErrorCode::InvalidRequest;
            }

            for idx in 0..count {
                let Some(off) = batch.first_offset.checked_add(idx as i64) else {
                    return ErrorCode::InvalidRequest;
                };
                let raw_ack = if single_type {
                    batch.ack_types[0]
                } else {
                    batch.ack_types[idx]
                };
                let Some(ack_type) = ShareAckType::from_i8(raw_ack) else {
                    return ErrorCode::InvalidRequest;
                };
                if ack_type == ShareAckType::Gap {
                    continue;
                }
                match self.records.get(&off) {
                    Some(ShareRecordState::Acquired {
                        member_id: holder, ..
                    }) if holder == member_id => {}
                    _ => return ErrorCode::InvalidRecordState,
                }
            }
        }

        // Pass 2: apply validated state transitions atomically
        for batch in batches {
            let count = (batch.last_offset - batch.first_offset + 1) as usize;
            let single_type = batch.ack_types.len() == 1;
            for idx in 0..count {
                let off = batch.first_offset + idx as i64;
                let raw_ack = if single_type {
                    batch.ack_types[0]
                } else {
                    batch.ack_types[idx]
                };
                let ack_type = ShareAckType::from_i8(raw_ack).unwrap();
                if ack_type == ShareAckType::Gap {
                    // Never resurrect compacted/completed offsets below start_offset
                    if off >= self.start_offset && off < self.next_acquire_offset {
                        let was_terminal = matches!(
                            self.records.get(&off),
                            Some(ShareRecordState::Acknowledged | ShareRecordState::Archived)
                        );
                        self.records.insert(off, ShareRecordState::Archived);
                        if !was_terminal {
                            self.delivery_complete_count =
                                self.delivery_complete_count.saturating_add(1);
                        }
                    }
                    continue;
                }
                if let Some(ShareRecordState::Acquired {
                    lock_deadline_ms,
                    delivery_count,
                    ..
                }) = self.records.get_mut(&off)
                {
                    let dc = *delivery_count;
                    match ack_type {
                        ShareAckType::Accept => {
                            self.records.insert(off, ShareRecordState::Acknowledged);
                            self.delivery_complete_count =
                                self.delivery_complete_count.saturating_add(1);
                        }
                        ShareAckType::Release => {
                            if dc >= self.max_delivery_count {
                                self.records.insert(off, ShareRecordState::Archived);
                                self.delivery_complete_count =
                                    self.delivery_complete_count.saturating_add(1);
                            } else {
                                self.records.insert(off, ShareRecordState::Available);
                            }
                        }
                        ShareAckType::Reject | ShareAckType::Gap => {
                            self.records.insert(off, ShareRecordState::Archived);
                            self.delivery_complete_count =
                                self.delivery_complete_count.saturating_add(1);
                        }
                        ShareAckType::Renew => {
                            *lock_deadline_ms = now_ms.saturating_add(self.lock_duration_ms);
                        }
                    }
                }
            }
        }
        self.advance_start_offset();
        ErrorCode::None
    }

    fn advance_start_offset(&mut self) {
        while let Some((&off, state)) = self.records.first_key_value() {
            if off < self.start_offset {
                self.records.pop_first();
                self.delivery_counts.remove(&off);
                continue;
            }
            if off > self.start_offset {
                self.start_offset = off;
            }
            match state {
                ShareRecordState::Acknowledged | ShareRecordState::Archived => {
                    self.records.pop_first();
                    self.delivery_counts.remove(&off);
                    self.start_offset = off.saturating_add(1);
                }
                ShareRecordState::Available | ShareRecordState::Acquired { .. } => break,
            }
        }
        if self.records.is_empty() {
            self.start_offset = self.next_acquire_offset;
        }
    }
}

fn compress_acquired_ranges(mut offsets: Vec<(Offset, i16)>) -> Vec<AcquiredRange> {
    if offsets.is_empty() {
        return Vec::new();
    }
    offsets.sort_by_key(|(o, _)| *o);
    let mut ranges: Vec<AcquiredRange> = Vec::new();
    for (off, dc) in offsets {
        if let Some(last) = ranges.last_mut()
            && off == last.last_offset + 1
            && dc == last.delivery_count
        {
            last.last_offset = off;
            continue;
        }
        ranges.push(AcquiredRange {
            first_offset: off,
            last_offset: off,
            delivery_count: dc,
        });
    }
    ranges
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
    fn recompute_assignments(&mut self, meta: &ClusterMetadata) {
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
struct ShareSession {
    epoch: i32,
    partitions: BTreeSet<(TopicId, PartitionId)>,
    last_access_ms: TimestampMs,
}

/// Complete KIP-932 Share Group Coordinator & Share Partition State Manager.
#[derive(Debug)]
pub struct ShareGroupCoordinator {
    pub record_lock_duration_ms: i64,
    pub max_delivery_count: i16,
    groups: BTreeMap<String, ShareGroup>,
    sessions: BTreeMap<(String, String), ShareSession>,
}

impl Default for ShareGroupCoordinator {
    fn default() -> Self {
        Self::new(DEFAULT_SHARE_RECORD_LOCK_MS, DEFAULT_SHARE_MAX_DELIVERY_COUNT)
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

    pub fn heartbeat(
        &mut self,
        input: ShareHeartbeatInput,
        meta: &ClusterMetadata,
    ) -> ShareHeartbeatOutput {
        if input.group_id.is_empty() {
            return ShareHeartbeatOutput {
                error_code: ErrorCode::InvalidGroupId,
                member_id: None,
                member_epoch: 0,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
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
        let Some(member) = group.members.get_mut(&input.member_id) else {
            return ShareHeartbeatOutput {
                error_code: ErrorCode::UnknownMemberId,
                member_id: None,
                member_epoch: 0,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        };
        if input.member_epoch != member.member_epoch && input.member_epoch != group.group_epoch {
            return ShareHeartbeatOutput {
                error_code: ErrorCode::FencedMemberEpoch,
                member_id: Some(input.member_id),
                member_epoch: member.member_epoch,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }
        member.last_heartbeat_ms = input.now_ms;
        if let Some(subs) = input.subscribed_topic_names {
            let new_subs: BTreeSet<String> = subs.into_iter().collect();
            if new_subs != member.subscribed_topics {
                member.subscribed_topics = new_subs;
                group.group_epoch = next_positive_i32(group.group_epoch);
                group.recompute_assignments(meta);
            }
        }
        // Advance this member's tracked epoch to the group's current epoch upon its own heartbeat
        let target_epoch = group.group_epoch;
        let m = group.members.get_mut(&input.member_id).unwrap();
        m.member_epoch = target_epoch;
        ShareHeartbeatOutput {
            error_code: ErrorCode::None,
            member_id: Some(m.member_id.clone()),
            member_epoch: m.member_epoch,
            heartbeat_interval_ms: 5000,
            assignment: Some(m.assigned.clone()),
        }
    }

    pub fn describe_group(&self, group_id: &str) -> Option<&ShareGroup> {
        self.groups.get(group_id)
    }

    pub fn list_group_ids(&self) -> Vec<String> {
        self.groups.keys().cloned().collect()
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
        pstate.acquire_records(member_id, log_start_offset, high_watermark, max_records, now_ms)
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

    /// Exports a durable snapshot of a Share Partition's state for Control Plane Raft persistence.
    /// Ephemeral in-flight `Acquired` locks are encoded as `Available` (0) so a new leader/restarted
    /// broker will redeliver unacknowledged records while preserving `delivery_counts`,
    /// `start_offset`, `Acknowledged` (2), and `Archived` (3) terminal states.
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
                    ShareRecordState::Available | ShareRecordState::Acquired { .. } => 0u8,
                    ShareRecordState::Acknowledged => 2u8,
                    ShareRecordState::Archived => 3u8,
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
                                    2 => ShareRecordState::Acknowledged,
                                    3 => ShareRecordState::Archived,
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
        self.groups
            .retain(|gid, g| !g.members.is_empty() || !g.partitions.is_empty() || share_states.contains_key(gid));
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
            if first < 0 || last < first {
                return ErrorCode::InvalidRequest;
            }
            let Some(diff) = last.checked_sub(first) else {
                return ErrorCode::InvalidRequest;
            };
            let Some(count) = (diff as u64).checked_add(1) else {
                return ErrorCode::InvalidRequest;
            };
            if count > MAX_SHARE_BATCH_SPAN {
                return ErrorCode::InvalidRequest;
            }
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
                0 => ShareRecordState::Available,
                2 => ShareRecordState::Acknowledged,
                4 => ShareRecordState::Archived,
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
                ShareRecordState::Available => 0,
                ShareRecordState::Acquired { .. } => 1,
                ShareRecordState::Acknowledged => 2,
                ShareRecordState::Archived => 4,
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
        Some((p.state_epoch, p.start_offset, p.delivery_complete_count, batches))
    }

    pub fn is_group_empty(&self, group_id: &str) -> bool {
        self.groups
            .get(group_id)
            .is_none_or(|g| g.members.is_empty())
    }

    pub fn list_group_partitions(&self, group_id: &str) -> Vec<(TopicPartition, &SharePartitionState)> {
        let Some(g) = self.groups.get(group_id) else {
            return Vec::new();
        };
        g.partitions.iter().map(|(tp, st)| (tp.clone(), st)).collect()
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
