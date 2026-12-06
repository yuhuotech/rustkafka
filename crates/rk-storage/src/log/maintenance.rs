use rk_common::{Offset, RkResult, TimestampMs};

use super::{LEADER_EPOCH_FILE, PartitionLog};
use crate::segment::Segment;

impl PartitionLog {
    fn delete_sealed_segments_up_to(&mut self, cutoff: Offset) -> RkResult<()> {
        let active_base = *self.segments.keys().next_back().unwrap_or(&0);
        let deletable: Vec<Offset> = self
            .segments
            .iter()
            .filter(|(base, seg)| **base < active_base && seg.next_offset <= cutoff)
            .map(|(base, _)| *base)
            .collect();
        for base in deletable {
            self.remove_segment_and_delete(base)?;
        }
        Ok(())
    }

    /// Truncates the log back to `target_offset` (used by follower epoch fencing on leader change).
    pub fn truncate_to(&mut self, target_offset: Offset) -> RkResult<()> {
        if target_offset >= self.log_end_offset() {
            return Ok(());
        }
        let target_offset = target_offset.max(self.log_start_offset);

        let to_remove: Vec<Offset> = self
            .segments
            .keys()
            .copied()
            .filter(|&base| {
                base > target_offset
                    || (base == target_offset
                        && self.segments.len() > 1
                        && base > self.log_start_offset)
            })
            .collect();
        for base in to_remove {
            self.remove_segment_and_delete(base)?;
        }
        if self.segments.is_empty() {
            // Re-seed an empty active segment at `target_offset` so future appends never fail
            // with "no active segment" (e.g., when tiered eviction left first_base > target_offset).
            let fresh = Segment::create(&self.dir, target_offset, self.io.as_ref())?;
            self.segments.insert(target_offset, fresh);
        } else if let Some((_, active)) = self.segments.iter_mut().next_back() {
            active.truncate_to(target_offset, self.io.as_ref())?;
        }
        self.generation = self.generation.saturating_add(1);
        self.hot_tail.truncate_from(target_offset);
        self.compacted_up_to_offset = self.compacted_up_to_offset.min(target_offset);
        self.earliest_compacted_tombstone_ts = None;
        self.compacted_aborted_count = 0;
        self.epoch_index.truncate_from_end(target_offset);
        self.epoch_index
            .persist(&self.dir.join(LEADER_EPOCH_FILE), self.io.as_ref())?;
        let leo = self.log_end_offset();
        self.high_watermark = self.high_watermark.min(leo);
        self.last_stable_offset = self.last_stable_offset.min(self.high_watermark);
        self.persist_high_watermark()?;
        Ok(())
    }

    /// Resets a lagging/new follower log directly to `new_base` when the leader's
    /// `log_start_offset` has moved ahead of this follower's `log_end_offset`, preventing
    /// infinite `OffsetOutOfRange` fetch loops.
    pub fn reset_to_offset(&mut self, new_base: Offset) -> RkResult<()> {
        let new_base = new_base.max(0);
        let bases: Vec<Offset> = self.segments.keys().copied().collect();
        for base in bases {
            self.remove_segment_and_delete(base)?;
        }
        let fresh = Segment::create(&self.dir, new_base, self.io.as_ref())?;
        self.segments.insert(new_base, fresh);
        self.generation = self.generation.saturating_add(1);
        self.hot_tail.clear();
        self.epoch_index.clear();
        self.epoch_index
            .persist(&self.dir.join(LEADER_EPOCH_FILE), self.io.as_ref())?;
        self.log_start_offset = new_base;
        self.persist_log_start_offset()?;
        self.high_watermark = new_base;
        self.last_stable_offset = new_base;
        self.persist_high_watermark()?;
        self.compacted_up_to_offset = new_base;
        self.earliest_compacted_tombstone_ts = None;
        self.compacted_aborted_count = 0;
        Ok(())
    }

    /// Advances `log_start_offset` on a follower replica when the leader reports a higher
    /// `log_start_offset` in a `FetchResponse` (replicating `DeleteRecords` & retention).
    pub fn advance_log_start_offset(&mut self, new_start_offset: Offset) -> RkResult<Offset> {
        let leo = self.log_end_offset();
        let target = new_start_offset.clamp(self.log_start_offset, leo);
        if !self.update_and_persist_log_start_offset(target)? {
            return Ok(self.log_start_offset);
        }
        self.advance_watermarks_to_start(target);
        self.delete_sealed_segments_up_to(target)?;
        Ok(self.log_start_offset)
    }

    /// Advances `log_start_offset` (for `DeleteRecords`), persists the checkpoint durably,
    /// and deletes fully superseded sealed segments.
    pub fn delete_records_before(&mut self, new_start_offset: Offset) -> RkResult<Offset> {
        let clamped = new_start_offset.clamp(self.log_start_offset, self.high_watermark);
        self.update_and_persist_log_start_offset(clamped)?;
        self.delete_sealed_segments_up_to(clamped)?;
        Ok(self.log_start_offset)
    }

    /// Enforces time-based (`retention_ms`) and size-based (`retention_bytes`) segment deletion.
    /// Deletes strictly contiguous oldest sealed prefixes strictly below `min(HW, LSO)` so
    /// middle-segment holes and premature deletion of open transactions are impossible.
    pub fn enforce_retention(
        &mut self,
        retention_ms: i64,
        retention_bytes: i64,
        now_ms: TimestampMs,
    ) -> RkResult<usize> {
        if self.segments.len() <= 1 {
            return Ok(0);
        }
        let mut deleted = 0usize;
        let active_base = *self.segments.keys().next_back().unwrap_or(&0);
        let safe_upper = self.last_stable_offset.min(self.high_watermark);

        if retention_ms >= 0 {
            let expired: Vec<Offset> = self
                .segments
                .iter()
                .take_while(|(base, seg)| {
                    **base < active_base
                        && seg.next_offset <= safe_upper
                        && (seg.size_bytes == 0
                            || (seg.max_timestamp >= 0
                                && now_ms.saturating_sub(seg.max_timestamp) > retention_ms))
                })
                .map(|(base, _)| *base)
                .collect();
            for base in expired {
                if self.remove_segment_and_delete(base)? {
                    deleted += 1;
                }
            }
        }

        if retention_bytes >= 0 {
            let limit = retention_bytes as u64;
            while self.total_size_bytes() > limit && self.segments.len() > 1 {
                let Some(&oldest_base) = self.segments.keys().next() else {
                    break;
                };
                if oldest_base >= active_base
                    || self.segments[&oldest_base].next_offset > safe_upper
                {
                    break;
                }
                if self.remove_segment_and_delete(oldest_base)? {
                    deleted += 1;
                }
            }
        }

        if let Some(&first_base) = self.segments.keys().next() {
            let next_start = self.log_start_offset.max(first_base);
            if self.update_and_persist_log_start_offset(next_start)? {
                self.advance_watermarks_to_start(next_start);
            }
        }
        Ok(deleted)
    }
}
