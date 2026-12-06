use std::sync::Arc;

use rk_common::{RkResult, TimestampMs};

use super::{CompactionSnapshot, PartitionLog};
use crate::compaction::{
    CompactionStats, SealedSegmentCompactInput, StagedCompaction, prepare_compaction,
};
use crate::segment::Segment;

impl PartitionLog {
    /// Snapshots sealed segment descriptors strictly below `min(LSO, HW)` under a brief read lock
    /// so compaction I/O can execute on a blocking thread without holding the partition write lock
    /// and without ever touching segments containing open/uncommitted transactions.
    pub fn snapshot_sealed_for_compaction(&self) -> Option<CompactionSnapshot> {
        self.snapshot_sealed_for_compaction_inner(None)
    }

    /// Time-aware compaction snapshot that skips already-clean sealed segments until either a new
    /// cleanable sealed segment appears, aborted-txn state changes, or a retained tombstone
    /// reaches `delete_retention_ms`.
    pub fn snapshot_sealed_for_compaction_at(
        &self,
        now_ms: TimestampMs,
        delete_retention_ms: i64,
    ) -> Option<CompactionSnapshot> {
        self.snapshot_sealed_for_compaction_inner(Some((now_ms, delete_retention_ms)))
    }

    fn snapshot_sealed_for_compaction_inner(
        &self,
        tombstone_check: Option<(TimestampMs, i64)>,
    ) -> Option<CompactionSnapshot> {
        if self.segments.len() <= 1 {
            return None;
        }
        let active_base = *self.segments.keys().next_back()?;
        let cleanable_upper = self.last_stable_offset.min(self.high_watermark);
        let inputs: Vec<SealedSegmentCompactInput> = self
            .segments
            .iter()
            .filter(|(base, seg)| **base < active_base && seg.next_offset <= cleanable_upper)
            .map(|(_, seg)| SealedSegmentCompactInput {
                base_offset: seg.base_offset,
                next_offset: seg.next_offset,
                log_path: seg.log_path.clone(),
                txn_index: seg.txn_index.clone(),
                log_generation: self.generation,
            })
            .collect();
        if inputs.is_empty() {
            return None;
        }
        let max_next_offset = inputs.iter().map(|s| s.next_offset).max().unwrap_or(0);
        let all_aborted = self.collect_aborted_txns(0, i64::MAX);
        let has_new_sealed = max_next_offset > self.compacted_up_to_offset;
        let aborted_changed = all_aborted.len() != self.compacted_aborted_count;
        let tombstone_due = match (tombstone_check, self.earliest_compacted_tombstone_ts) {
            (Some((now_ms, delete_retention_ms)), Some(ts)) if delete_retention_ms >= 0 => {
                now_ms.saturating_sub(ts) >= delete_retention_ms
            }
            _ => false,
        };
        if !has_new_sealed && !aborted_changed && !tombstone_due {
            return None;
        }
        Some((Arc::clone(&self.io), inputs, all_aborted))
    }

    /// Atomically swaps pre-staged `.log.cleaned` files into sealed segments while NEVER
    /// removing the active segment or losing existing segments if an I/O error occurs.
    pub fn apply_staged_compaction(
        &mut self,
        staged: StagedCompaction,
    ) -> RkResult<CompactionStats> {
        if staged.log_generation != self.generation {
            // Log was truncated or reset while background compaction ran; discard stale staging files.
            for st in &staged.segments {
                let _ = self.io.remove_file(&st.tmp_log_path);
            }
            return Ok(CompactionStats {
                segments_cleaned: 0,
                records_in: 0,
                records_out: 0,
                tombstones_removed: 0,
            });
        }
        let Some(&active_base) = self.segments.keys().next_back() else {
            for st in &staged.segments {
                let _ = self.io.remove_file(&st.tmp_log_path);
            }
            return Ok(staged.stats);
        };
        let mut applied_any = false;
        let segs = staged.segments;
        for idx in 0..segs.len() {
            let st = &segs[idx];
            if st.base_offset >= active_base || !self.segments.contains_key(&st.base_offset) {
                let _ = self.io.remove_file(&st.tmp_log_path);
                continue;
            }
            let step_res: RkResult<()> = if st.is_empty {
                let _ = self.io.remove_file(&st.tmp_log_path);
                self.remove_segment_and_delete(st.base_offset)?;
                applied_any = true;
                Ok(())
            } else {
                let log_path = self.segments[&st.base_offset].log_path.clone();
                self.io.rename(&st.tmp_log_path, &log_path)?;
                self.io.sync_dir(&self.dir)?;
                let mut rebuilt = Segment::open_and_recover_with_policy(
                    &self.dir,
                    st.base_offset,
                    self.io.as_ref(),
                    false,
                )?;
                let _ = rebuilt.txn_index.prune_below(
                    rebuilt.base_offset,
                    &rebuilt.txnindex_path,
                    self.io.as_ref(),
                );
                rebuilt.release_write_handles(self.io.as_ref());
                self.segments.insert(st.base_offset, rebuilt);
                applied_any = true;
                Ok(())
            };
            if let Err(err) = step_res {
                for rem in &segs[idx..] {
                    let _ = self.io.remove_file(&rem.tmp_log_path);
                }
                return Err(err);
            }
        }
        self.compacted_up_to_offset = self.compacted_up_to_offset.max(staged.cleaned_up_to_offset);
        self.earliest_compacted_tombstone_ts = staged.earliest_kept_tombstone_ts;
        self.compacted_aborted_count = staged.aborted_txns_count;
        if applied_any {
            if let Some(&first_base) = self.segments.keys().next() {
                let next_start = self.log_start_offset.max(first_base);
                if self.update_and_persist_log_start_offset(next_start)? {
                    self.advance_watermarks_to_start(next_start);
                }
            }
            self.hot_tail.clear();
        }
        Ok(staged.stats)
    }

    /// Runs Log Compaction over all sealed segments (never touching the active open segment
    /// and preserving all live segments if any I/O step fails).
    pub fn compact(
        &mut self,
        now_ms: TimestampMs,
        delete_retention_ms: i64,
    ) -> RkResult<CompactionStats> {
        let Some((io, inputs, aborted_txns)) =
            self.snapshot_sealed_for_compaction_at(now_ms, delete_retention_ms)
        else {
            return Ok(CompactionStats {
                segments_cleaned: 0,
                records_in: 0,
                records_out: 0,
                tombstones_removed: 0,
            });
        };
        let staged = prepare_compaction(
            &inputs,
            &aborted_txns,
            now_ms,
            delete_retention_ms,
            io.as_ref(),
        )?;
        self.apply_staged_compaction(staged)
    }
}
