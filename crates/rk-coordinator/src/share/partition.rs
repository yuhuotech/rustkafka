use std::collections::BTreeMap;

use rk_common::{ErrorCode, Offset, TimestampMs};

use super::{
    AcquiredRange, DEFAULT_SHARE_MAX_DELIVERY_COUNT, DEFAULT_SHARE_RECORD_LOCK_MS,
    MAX_SHARE_BATCH_SPAN, MAX_SHARE_RECORD_LOCKS, ShareAckBatch, ShareAckType, SharePartitionState,
    ShareRecordState,
};

/// Validates an inclusive `[first, last]` offset span against negative bounds, integer overflow,
/// and `MAX_SHARE_BATCH_SPAN`, returning the exact offset count.
pub(super) fn validate_offset_span(first: Offset, last: Offset) -> Option<u64> {
    if first < 0 || last < first {
        return None;
    }
    let diff = last.checked_sub(first)?;
    let count = (diff as u64).checked_add(1)?;
    (count <= MAX_SHARE_BATCH_SPAN).then_some(count)
}

/// Transitions a released/expired acquired record to `Archived` once it reaches
/// `max_delivery_count`, or back to `Available` otherwise.
fn release_or_archive_state(
    delivery_count: i16,
    max_delivery_count: i16,
    delivery_complete_count: &mut i32,
) -> ShareRecordState {
    if delivery_count >= max_delivery_count {
        *delivery_complete_count = delivery_complete_count.saturating_add(1);
        ShareRecordState::Archived
    } else {
        ShareRecordState::Available
    }
}

impl Default for SharePartitionState {
    fn default() -> Self {
        Self::new(
            0,
            DEFAULT_SHARE_RECORD_LOCK_MS,
            DEFAULT_SHARE_MAX_DELIVERY_COUNT,
        )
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
                *state = release_or_archive_state(dc, max_dc, &mut self.delivery_complete_count);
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
                let dc = *delivery_count;
                *state = release_or_archive_state(dc, max_dc, &mut self.delivery_complete_count);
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
            self.delivery_counts
                .retain(|&off, _| off >= log_start_offset);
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
            let dc = self
                .delivery_counts
                .get(&off)
                .copied()
                .unwrap_or(0)
                .saturating_add(1);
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
        let mut validated: Vec<(Offset, ShareAckType)> = Vec::new();
        // Pass 1: strict bounded validation before mutating any state
        for batch in batches {
            if batch.ack_types.is_empty() {
                return ErrorCode::InvalidRequest;
            }
            let Some(count_u64) = validate_offset_span(batch.first_offset, batch.last_offset)
            else {
                return ErrorCode::InvalidRequest;
            };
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
                if ack_type != ShareAckType::Gap {
                    match self.records.get(&off) {
                        Some(ShareRecordState::Acquired {
                            member_id: holder, ..
                        }) if holder == member_id => {}
                        _ => return ErrorCode::InvalidRecordState,
                    }
                }
                validated.push((off, ack_type));
            }
        }

        // Pass 2: apply validated state transitions atomically
        for (off, ack_type) in validated {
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
                        let next_state = release_or_archive_state(
                            dc,
                            self.max_delivery_count,
                            &mut self.delivery_complete_count,
                        );
                        self.records.insert(off, next_state);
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
        self.advance_start_offset();
        ErrorCode::None
    }

    pub(super) fn advance_start_offset(&mut self) {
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
