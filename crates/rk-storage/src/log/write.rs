use std::sync::atomic::Ordering;

use bytes::Bytes;
use rk_common::{ErrorCode, LeaderEpoch, Offset, RkError, RkResult, TimestampMs};
use rk_config::FlushPolicy;
use rk_protocol::{RecordBatchHeader, patch_validated_batch, split_raw_batches};

use super::{AppendResult, LEADER_EPOCH_FILE, PartitionLog};
use crate::segment::Segment;

impl PartitionLog {
    /// Rolls the active segment if needed (size cap, 32-bit position cap, or 32-bit relative
    /// offset cap) and appends `batches` to the active segment.
    fn roll_and_append_batches(
        &mut self,
        first_offset: Offset,
        end_offset: Offset,
        batches: &[(RecordBatchHeader, Bytes)],
    ) -> RkResult<()> {
        let incoming_bytes: u64 = batches.iter().map(|(_, b)| b.len() as u64).sum();
        let max_seg_bytes = self.config.segment_size_bytes.min(u32::MAX as u64);
        let need_roll = self.segments.values().next_back().is_some_and(|s| {
            s.size_bytes > 0
                && (s.size_bytes.saturating_add(incoming_bytes) > max_seg_bytes
                    || end_offset.saturating_sub(s.base_offset) >= i64::from(i32::MAX))
        });
        if need_roll {
            let was_dirty = self.dirty.swap(false, Ordering::AcqRel);
            if let Some(prev) = self.segments.values().next_back() {
                if was_dirty {
                    self.pending_sealed_flush.lock().push(prev.log_path.clone());
                }
                prev.release_write_handles(self.io.as_ref());
            }
            let new_seg = Segment::create(&self.dir, first_offset, self.io.as_ref())?;
            self.segments.insert(first_offset, new_seg);
        }

        let sync = matches!(self.config.flush_policy, FlushPolicy::StrictSync);
        let active = self
            .segments
            .values_mut()
            .next_back()
            .ok_or_else(|| RkError::Internal("no active segment".into()))?;
        active.append_batches(batches, self.io.as_ref(), sync)?;
        if !sync {
            self.dirty.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Appends one or more wire RecordBatch v2 frames as an atomic group commit,
    /// assigning monotonically increasing offsets and updating epoch & hot-tail cache.
    pub fn append_raw(
        &mut self,
        raw_payload: Bytes,
        leader_epoch: LeaderEpoch,
        now_ms: TimestampMs,
        advance_hw_immediately: bool,
    ) -> RkResult<AppendResult> {
        let incoming = split_raw_batches(raw_payload)?;
        self.append_validated_batches_with_ts_override(
            incoming,
            leader_epoch,
            now_ms,
            advance_hw_immediately,
            None,
        )
    }

    /// Fast-path append for batches whose CRC32C & headers were already validated by the caller.
    /// Mutates `base_offset` and `leader_epoch` in-place with zero copy when uniquely owned.
    pub fn append_validated_batches(
        &mut self,
        incoming: Vec<(RecordBatchHeader, Bytes)>,
        leader_epoch: LeaderEpoch,
        now_ms: TimestampMs,
        advance_hw_immediately: bool,
    ) -> RkResult<AppendResult> {
        self.append_validated_batches_with_ts_override(
            incoming,
            leader_epoch,
            now_ms,
            advance_hw_immediately,
            None,
        )
    }

    /// Append validated batches with an optional per-topic `LogAppendTime` override.
    pub fn append_validated_batches_with_ts_override(
        &mut self,
        incoming: Vec<(RecordBatchHeader, Bytes)>,
        leader_epoch: LeaderEpoch,
        now_ms: TimestampMs,
        advance_hw_immediately: bool,
        log_append_time_override: Option<bool>,
    ) -> RkResult<AppendResult> {
        if self.deleted {
            return Err(RkError::kafka(
                ErrorCode::UnknownTopicOrPartition,
                "partition log has been deleted",
            ));
        }
        if incoming.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::InvalidRecord,
                "empty record batch payload",
            ));
        }

        let first_offset = self.log_end_offset();
        let mut cursor_offset = first_offset;
        let mut total_records = 0i32;
        let mut patched = Vec::with_capacity(incoming.len());
        let use_log_append_time = log_append_time_override.unwrap_or(self.config.log_append_time);
        let log_ts = if use_log_append_time {
            Some(now_ms)
        } else {
            None
        };

        for (in_hdr, raw_frame) in incoming {
            let (hdr, frame) =
                patch_validated_batch(in_hdr, raw_frame, cursor_offset, leader_epoch, log_ts)?;
            cursor_offset = hdr
                .base_offset
                .checked_add(i64::from(hdr.last_offset_delta))
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| RkError::CorruptData("partition offset overflow".into()))?;
            total_records = total_records
                .checked_add(hdr.records_count)
                .ok_or_else(|| RkError::CorruptData("batch total records overflow".into()))?;
            patched.push((hdr, frame));
        }

        self.roll_and_append_batches(first_offset, cursor_offset, &patched)?;

        // Record & persist leader epoch AFTER batch append succeeds so failed appends never
        // pollute leader-epoch-checkpoint.
        if self.epoch_index.assign(leader_epoch, first_offset) {
            self.epoch_index
                .persist(&self.dir.join(LEADER_EPOCH_FILE), self.io.as_ref())?;
        }

        for (hdr, frame) in patched {
            self.hot_tail.push(hdr, frame);
        }

        if advance_hw_immediately {
            self.set_high_watermark(cursor_offset);
        }

        Ok(AppendResult {
            base_offset: first_offset,
            next_offset: cursor_offset,
            log_append_time: log_ts.unwrap_or(-1),
            records_appended: total_records,
        })
    }

    /// Appends already-offset-assigned batches from a Leader on a Follower replica.
    pub fn append_follower_batches(&mut self, raw_payload: Bytes) -> RkResult<Offset> {
        if self.deleted {
            return Err(RkError::kafka(
                ErrorCode::UnknownTopicOrPartition,
                "partition log has been deleted",
            ));
        }
        let batches = split_raw_batches(raw_payload)?;
        if batches.is_empty() {
            return Ok(self.log_end_offset());
        }
        let first_hdr = batches[0].0;
        let expected_leo = self.log_end_offset();
        // Allow `first_hdr.base_offset >= expected_leo` so followers replicating compacted
        // topics with offset gaps do not deadlock with OffsetOutOfRange.
        if first_hdr.base_offset < expected_leo {
            return Err(RkError::kafka(
                ErrorCode::OffsetOutOfRange,
                format!(
                    "follower append offset behind local LEO: got {}, expected >= {expected_leo}",
                    first_hdr.base_offset
                ),
            ));
        }
        // Validate strict monotonic non-overlapping offsets across all incoming batches.
        let mut prev_next = first_hdr.base_offset;
        for (hdr, _) in &batches {
            if hdr.base_offset < prev_next {
                return Err(RkError::CorruptData(format!(
                    "non-monotonic follower batch offsets: {} < {prev_next}",
                    hdr.base_offset
                )));
            }
            prev_next = hdr.next_offset();
        }

        self.roll_and_append_batches(first_hdr.base_offset, prev_next, &batches)?;

        let mut epoch_changed = false;
        for (hdr, _) in &batches {
            if self
                .epoch_index
                .assign(hdr.partition_leader_epoch, hdr.base_offset)
            {
                epoch_changed = true;
            }
        }
        if epoch_changed {
            self.epoch_index
                .persist(&self.dir.join(LEADER_EPOCH_FILE), self.io.as_ref())?;
        }
        for (hdr, frame) in &batches {
            self.hot_tail.push(*hdr, frame.clone());
        }
        Ok(self.log_end_offset())
    }
}
