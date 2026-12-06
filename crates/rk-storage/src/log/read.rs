use std::ops::{Bound, ControlFlow};

use rk_common::{ErrorCode, Offset, RkError, RkResult, TimestampMs};
use rk_protocol::RecordBatchHeader;

use super::{FetchLogResult, PartitionLog};
use crate::index::AbortedTxn;

impl PartitionLog {
    /// Streams every validated RecordBatch across all local segments in offset order using
    /// bounded chunked I/O. Used at broker startup to rebuild `ProducerStateManager`, `.txnindex`,
    /// and `LSO`.
    pub fn scan_all_batches<F>(&self, mut visitor: F) -> RkResult<()>
    where
        F: FnMut(&RecordBatchHeader, &[u8]) -> RkResult<()>,
    {
        for seg in self.segments.values() {
            if seg.size_bytes == 0 {
                continue;
            }
            seg.scan_batches_from(0, false, self.io.as_ref(), |_, hdr, frame| {
                visitor(hdr, frame)?;
                Ok(ControlFlow::Continue(()))
            })?;
        }
        Ok(())
    }

    /// Reads batches starting at `fetch_offset`, bounded by `max_offset` (HW, LSO, or LEO for followers).
    pub fn read(
        &self,
        fetch_offset: Offset,
        max_bytes: usize,
        read_committed: bool,
        is_follower: bool,
    ) -> RkResult<FetchLogResult> {
        self.read_inner(fetch_offset, max_bytes, read_committed, is_follower, false)
    }

    /// Zero-copy fast path for Fetch v4+: skips per-batch Vec allocation on disk reads.
    pub fn read_raw_fast(
        &self,
        fetch_offset: Offset,
        max_bytes: usize,
        read_committed: bool,
        is_follower: bool,
    ) -> RkResult<FetchLogResult> {
        self.read_inner(fetch_offset, max_bytes, read_committed, is_follower, true)
    }

    fn read_inner(
        &self,
        fetch_offset: Offset,
        max_bytes: usize,
        read_committed: bool,
        is_follower: bool,
        raw_only: bool,
    ) -> RkResult<FetchLogResult> {
        let leo = self.log_end_offset();
        if fetch_offset < self.log_start_offset || fetch_offset > leo {
            return Err(RkError::kafka(
                ErrorCode::OffsetOutOfRange,
                format!(
                    "requested offset {fetch_offset} outside [{}, {leo}]",
                    self.log_start_offset
                ),
            ));
        }

        let upper_offset = self.visible_upper_offset(read_committed, is_follower);
        if fetch_offset >= upper_offset {
            return Ok(FetchLogResult {
                batches: Vec::new(),
                contiguous_raw: None,
                aborted_txns: Vec::new(),
                high_watermark: self.high_watermark,
                log_start_offset: self.log_start_offset,
                served_from_hot_tail: true,
                file_slice: None,
            });
        }

        let aborted_txns = if read_committed {
            self.collect_aborted_txns(fetch_offset, upper_offset)
        } else {
            Vec::new()
        };

        // Fast path: serve real-time consumers directly from hot-tail RAM ring
        if let Some(cached) = self
            .hot_tail
            .read_from(fetch_offset, upper_offset, max_bytes)
        {
            return Ok(FetchLogResult {
                batches: cached,
                contiguous_raw: None,
                aborted_txns,
                high_watermark: self.high_watermark,
                log_start_offset: self.log_start_offset,
                served_from_hot_tail: true,
                file_slice: None,
            });
        }

        // Cold path: locate segment via BTreeMap range. If the floor segment ends before
        // `fetch_offset` (e.g., compacted-away tail records or removed empty compacted segment),
        // advance to the next surviving segment below `upper_offset` instead of stalling.
        let mut target_seg = self.segments.range(..=fetch_offset).next_back();
        if let Some((&floor_base, seg)) = target_seg {
            if seg.next_offset <= fetch_offset {
                target_seg = self
                    .segments
                    .range((Bound::Excluded(floor_base), Bound::Unbounded))
                    .find(|(_, s)| s.next_offset > fetch_offset && s.base_offset < upper_offset);
            }
        } else {
            // No floor segment at or before fetch_offset: either evicted to tiered storage
            // (when fetch_offset < first_base) or empty gap.
            return Err(RkError::kafka(
                ErrorCode::OffsetMovedToTieredStorage,
                format!("offset {fetch_offset} evicted locally; fetch from tiered remote storage"),
            ));
        }

        let Some((_, seg)) = target_seg else {
            return Ok(FetchLogResult {
                batches: Vec::new(),
                contiguous_raw: None,
                aborted_txns,
                high_watermark: self.high_watermark,
                log_start_offset: self.log_start_offset,
                served_from_hot_tail: false,
                file_slice: None,
            });
        };
        let eff_fetch = fetch_offset.max(seg.base_offset);
        let res = if raw_only {
            seg.read_range_raw_only(eff_fetch, upper_offset, max_bytes, self.io.as_ref())?
        } else {
            seg.read_range(eff_fetch, upper_offset, max_bytes, self.io.as_ref())?
        };
        Ok(FetchLogResult {
            batches: res.batches,
            contiguous_raw: res.contiguous_raw,
            aborted_txns,
            high_watermark: self.high_watermark,
            log_start_offset: self.log_start_offset,
            served_from_hot_tail: false,
            file_slice: res.file_slice,
        })
    }

    pub fn record_aborted_txn(&mut self, txn: AbortedTxn) -> RkResult<()> {
        if let Some((_, seg)) = self.segments.range_mut(..=txn.last_offset).next_back() {
            seg.record_aborted_txn(txn, self.io.as_ref())?;
        }
        Ok(())
    }

    pub fn collect_aborted_txns(
        &self,
        fetch_offset: Offset,
        upper_offset: Offset,
    ) -> Vec<AbortedTxn> {
        let mut out = Vec::new();
        for seg in self.segments.values() {
            if seg.next_offset <= fetch_offset {
                continue;
            }
            if seg.base_offset >= upper_offset {
                break;
            }
            out.extend(seg.txn_index.collect(fetch_offset, upper_offset));
        }
        out
    }

    pub fn find_offset_by_timestamp(
        &self,
        target_ts: TimestampMs,
    ) -> RkResult<Option<(TimestampMs, Offset)>> {
        for seg in self.segments.values() {
            if let Some(found) = seg.find_offset_by_timestamp(target_ts, self.io.as_ref())? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Finds the first record with the maximum timestamp visible below the caller's upper bound
    /// (`LSO` for `read_committed`, `HW` for `read_uncommitted`, or `LEO` for followers).
    pub fn find_max_timestamp(
        &self,
        read_committed: bool,
        is_follower: bool,
    ) -> RkResult<Option<(TimestampMs, Offset)>> {
        let upper_offset = self.visible_upper_offset(read_committed, is_follower);
        if upper_offset <= self.log_start_offset {
            return Ok(None);
        }
        let mut best: Option<(TimestampMs, Offset)> = None;
        for seg in self.segments.values() {
            if seg.base_offset >= upper_offset {
                break;
            }
            if seg.next_offset <= self.log_start_offset {
                continue;
            }
            if let Some((ts, off)) = seg.find_max_timestamp(upper_offset, self.io.as_ref())?
                && off >= self.log_start_offset
                && best.is_none_or(|(best_ts, _)| ts > best_ts)
            {
                best = Some((ts, off));
            }
        }
        Ok(best)
    }
}
