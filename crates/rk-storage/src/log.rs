use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;
use rk_common::{ErrorCode, LeaderEpoch, Offset, RkError, RkResult, TimestampMs};
use rk_config::FlushPolicy;
use rk_protocol::{
    RECORD_BATCH_HEADER_LEN, RecordBatchHeader, parse_batch_header_unchecked, patch_validated_batch,
    split_raw_batches,
};

use crate::compaction::{
    CompactionStats, SealedSegmentCompactInput, StagedCompaction, prepare_compaction,
};
use crate::hot_tail::{GlobalHotTailBudget, HotTailRing};
use crate::index::{AbortedTxn, LeaderEpochIndex};
use crate::io::{FileSlice, StorageIo};
use crate::segment::Segment;

pub type CompactionSnapshot = (
    Arc<dyn StorageIo>,
    Vec<SealedSegmentCompactInput>,
    Vec<AbortedTxn>,
);

#[derive(Debug, Clone)]
pub struct PartitionLogConfig {
    pub segment_size_bytes: u64,
    pub hot_tail_cache_bytes: usize,
    pub global_hot_tail_budget: Option<Arc<GlobalHotTailBudget>>,
    pub flush_policy: FlushPolicy,
    pub log_append_time: bool,
}

impl Default for PartitionLogConfig {
    fn default() -> Self {
        Self {
            segment_size_bytes: 64 * 1024 * 1024,
            hot_tail_cache_bytes: 4 * 1024 * 1024,
            global_hot_tail_budget: None,
            flush_policy: FlushPolicy::Periodic,
            log_append_time: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SealedSegmentSnapshot {
    pub base_offset: Offset,
    pub end_offset: Offset,
    pub max_timestamp: TimestampMs,
    pub size_bytes: u64,
    pub raw_log_bytes: Bytes,
    pub aborted_txns: Vec<AbortedTxn>,
}

#[derive(Debug, Clone)]
pub struct AppendResult {
    pub base_offset: Offset,
    pub next_offset: Offset,
    pub log_append_time: TimestampMs,
    pub records_appended: i32,
}

#[derive(Debug, Clone)]
pub struct FetchLogResult {
    pub batches: Vec<(RecordBatchHeader, Bytes)>,
    pub contiguous_raw: Option<Bytes>,
    pub aborted_txns: Vec<AbortedTxn>,
    pub high_watermark: Offset,
    pub log_start_offset: Offset,
    pub served_from_hot_tail: bool,
    pub file_slice: Option<FileSlice>,
}

/// Partition append-only log managing active & sealed segments, hot-tail cache,
/// epoch checkpointing, retention deletion, and log compaction.
#[derive(Debug)]
pub struct PartitionLog {
    dir: PathBuf,
    io: Arc<dyn StorageIo>,
    config: PartitionLogConfig,
    segments: BTreeMap<Offset, Segment>,
    log_start_offset: Offset,
    high_watermark: Offset,
    last_stable_offset: Offset,
    has_persisted_hw: bool,
    epoch_index: LeaderEpochIndex,
    hot_tail: HotTailRing,
    dirty: AtomicBool,
    hw_dirty: AtomicBool,
    pending_sealed_flush: Mutex<Vec<PathBuf>>,
    compacted_up_to_offset: Offset,
    earliest_compacted_tombstone_ts: Option<TimestampMs>,
    compacted_aborted_count: usize,
}

const LOG_START_OFFSET_FILE: &str = "log-start-offset-checkpoint";
const HIGH_WATERMARK_FILE: &str = "high-watermark-checkpoint";

impl PartitionLog {
    pub fn open(
        dir: impl AsRef<Path>,
        config: PartitionLogConfig,
        io: Arc<dyn StorageIo>,
    ) -> RkResult<Self> {
        Self::open_with_clean_flag(dir, config, io, false)
    }

    pub fn open_with_clean_flag(
        dir: impl AsRef<Path>,
        config: PartitionLogConfig,
        io: Arc<dyn StorageIo>,
        clean_shutdown: bool,
    ) -> RkResult<Self> {
        let dir = dir.as_ref().to_path_buf();
        io.create_dir_all(&dir)?;

        let mut base_offsets = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let s = fname.to_string_lossy();
            if let Some(stem) = s.strip_suffix(".log")
                && let Ok(base) = stem.parse::<Offset>()
            {
                base_offsets.push(base);
            }
        }
        base_offsets.sort_unstable();

        let mut segments = BTreeMap::new();
        if base_offsets.is_empty() {
            let seg = Segment::create(&dir, 0, io.as_ref())?;
            segments.insert(0, seg);
        } else {
            let total = base_offsets.len();
            for (idx, base) in base_offsets.into_iter().enumerate() {
                let is_active = idx + 1 == total;
                // Only the active segment may truncate a torn tail after an unclean crash.
                let allow_tail_truncate = is_active && !clean_shutdown;
                let seg = Segment::open_and_recover_with_policy(
                    &dir,
                    base,
                    io.as_ref(),
                    allow_tail_truncate,
                )?;
                segments.insert(base, seg);
            }
        }

        let min_seg_base = *segments.keys().next().unwrap_or(&0);
        let leo = segments
            .values()
            .next_back()
            .map(|s| s.next_offset)
            .unwrap_or(0);
        let log_start_offset = Self::load_log_start_offset(&dir, io.as_ref())?
            .map(|persisted| persisted.max(min_seg_base).min(leo))
            .unwrap_or(min_seg_base);
        let persisted_hw = Self::load_high_watermark(&dir, io.as_ref())?;
        let has_persisted_hw = persisted_hw.is_some();
        let high_watermark = persisted_hw
            .map(|hw| hw.clamp(log_start_offset, leo))
            .unwrap_or(leo);
        let epoch_path = dir.join("leader-epoch-checkpoint");
        let epoch_index = LeaderEpochIndex::load(&epoch_path, io.as_ref())?;
        let hot_tail = HotTailRing::with_global_budget(
            config.hot_tail_cache_bytes,
            config.global_hot_tail_budget.clone(),
        );

        Ok(Self {
            dir,
            io,
            config,
            segments,
            log_start_offset,
            high_watermark,
            last_stable_offset: high_watermark,
            has_persisted_hw,
            epoch_index,
            hot_tail,
            dirty: AtomicBool::new(false),
            hw_dirty: AtomicBool::new(false),
            pending_sealed_flush: Mutex::new(Vec::new()),
            compacted_up_to_offset: 0,
            earliest_compacted_tombstone_ts: None,
            compacted_aborted_count: 0,
        })
    }

    fn load_log_start_offset(dir: &Path, io: &dyn StorageIo) -> RkResult<Option<Offset>> {
        let path = dir.join(LOG_START_OFFSET_FILE);
        if !io.exists(&path) {
            return Ok(None);
        }
        let raw = io.read_all(&path)?;
        let text = std::str::from_utf8(&raw)
            .map_err(|e| RkError::CorruptData(format!("corrupt {LOG_START_OFFSET_FILE}: {e}")))?;
        let parsed = text.trim().parse::<Offset>().map_err(|e| {
            RkError::CorruptData(format!("invalid offset in {LOG_START_OFFSET_FILE}: {e}"))
        })?;
        Ok(Some(parsed))
    }

    fn persist_log_start_offset(&self) -> RkResult<()> {
        let path = self.dir.join(LOG_START_OFFSET_FILE);
        let payload = format!("{}\n", self.log_start_offset);
        self.io.write_atomic_durable(&path, payload.as_bytes())
    }

    fn load_high_watermark(dir: &Path, io: &dyn StorageIo) -> RkResult<Option<Offset>> {
        let path = dir.join(HIGH_WATERMARK_FILE);
        if !io.exists(&path) {
            return Ok(None);
        }
        let raw = io.read_all(&path)?;
        let text = std::str::from_utf8(&raw)
            .map_err(|e| RkError::CorruptData(format!("corrupt {HIGH_WATERMARK_FILE}: {e}")))?;
        let parsed = text.trim().parse::<Offset>().map_err(|e| {
            RkError::CorruptData(format!("invalid offset in {HIGH_WATERMARK_FILE}: {e}"))
        })?;
        Ok(Some(parsed))
    }

    pub fn persist_high_watermark(&self) -> RkResult<()> {
        let path = self.dir.join(HIGH_WATERMARK_FILE);
        let payload = format!("{}\n", self.high_watermark);
        self.io.write_atomic_durable(&path, payload.as_bytes())?;
        self.hw_dirty.store(false, Ordering::Release);
        Ok(())
    }

    pub fn persist_high_watermark_if_dirty(&self) -> RkResult<()> {
        if self.hw_dirty.load(Ordering::Acquire) {
            self.persist_high_watermark()?;
        }
        Ok(())
    }

    pub fn has_persisted_high_watermark(&self) -> bool {
        self.has_persisted_hw
    }

    /// Conservatively bounds high watermark during multi-replica recovery before replication
    /// confirms committed offsets.
    pub fn reset_high_watermark_for_recovery(&mut self, hw: Offset) {
        let leo = self.log_end_offset();
        let clamped = hw.clamp(self.log_start_offset, leo);
        self.high_watermark = clamped;
        self.last_stable_offset = self.last_stable_offset.min(clamped);
    }

    /// Iterates every validated RecordBatch across all local segments in offset order.
    /// Used at broker startup to rebuild `ProducerStateManager`, `.txnindex`, and `LSO`.
    pub fn scan_all_batches<F>(&self, mut visitor: F) -> RkResult<()>
    where
        F: FnMut(&RecordBatchHeader, &[u8]) -> RkResult<()>,
    {
        for seg in self.segments.values() {
            if seg.size_bytes == 0 {
                continue;
            }
            let raw = self.io.read_all(&seg.log_path)?;
            let mut cursor = 0usize;
            while cursor + RECORD_BATCH_HEADER_LEN <= raw.len() {
                let hdr = parse_batch_header_unchecked(&raw[cursor..])?;
                let frame_len = hdr.total_frame_len();
                if cursor + frame_len > raw.len() {
                    break;
                }
                visitor(&hdr, &raw[cursor..cursor + frame_len])?;
                cursor += frame_len;
            }
        }
        Ok(())
    }

    pub fn log_start_offset(&self) -> Offset {
        self.log_start_offset
    }

    /// Earliest offset still residing on local disk (may be > `log_start_offset` when KIP-405
    /// tiered storage has evicted older segments after offloading them to remote object storage).
    pub fn local_log_start_offset(&self) -> Offset {
        self.segments
            .keys()
            .next()
            .copied()
            .unwrap_or(self.log_start_offset)
            .max(self.log_start_offset)
    }

    pub fn set_log_start_offset(&mut self, offset: Offset) {
        let clamped = offset.clamp(0, self.log_end_offset());
        if clamped != self.log_start_offset {
            self.log_start_offset = clamped;
            if let Err(err) = self.persist_log_start_offset() {
                tracing::error!(
                    dir = %self.dir.display(),
                    offset = clamped,
                    %err,
                    "failed to persist log_start_offset checkpoint"
                );
            }
        }
    }

    pub fn log_end_offset(&self) -> Offset {
        self.segments
            .values()
            .next_back()
            .map(|s| s.next_offset)
            .unwrap_or(self.log_start_offset)
    }

    pub fn high_watermark(&self) -> Offset {
        self.high_watermark
    }

    pub fn last_stable_offset(&self) -> Offset {
        self.last_stable_offset
    }

    pub fn set_high_watermark(&mut self, hw: Offset) {
        let leo = self.log_end_offset();
        let prev_hw = self.high_watermark;
        let next_hw = hw.clamp(self.log_start_offset, leo);
        self.high_watermark = next_hw;
        if next_hw != prev_hw {
            self.hw_dirty.store(true, Ordering::Release);
        }
        // Only pull LSO up alongside HW when no open transaction was holding LSO below prev_hw.
        if self.last_stable_offset == prev_hw {
            self.last_stable_offset = next_hw;
        } else {
            self.last_stable_offset = self.last_stable_offset.clamp(self.log_start_offset, next_hw);
        }
    }

    pub fn set_last_stable_offset(&mut self, lso: Offset) {
        self.last_stable_offset = lso.clamp(self.log_start_offset, self.high_watermark);
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn total_size_bytes(&self) -> u64 {
        self.segments.values().map(|s| s.size_bytes).sum()
    }

    pub fn hot_tail_used_bytes(&self) -> usize {
        self.hot_tail.used_bytes()
    }

    pub fn end_offset_for_epoch(&self, epoch: LeaderEpoch) -> (LeaderEpoch, Offset) {
        self.epoch_index.end_offset_for(epoch, self.log_end_offset())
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
        self.append_validated_batches(incoming, leader_epoch, now_ms, advance_hw_immediately)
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
        let log_ts = if self.config.log_append_time {
            Some(now_ms)
        } else {
            None
        };

        for (in_hdr, raw_frame) in incoming {
            let (hdr, frame) =
                patch_validated_batch(in_hdr, raw_frame, cursor_offset, leader_epoch, log_ts)?;
            cursor_offset = hdr.next_offset();
            total_records += hdr.records_count;
            patched.push((hdr, frame));
        }

        // Roll segment if active segment would exceed segment_size_bytes
        let incoming_bytes: u64 = patched.iter().map(|(_, b)| b.len() as u64).sum();
        let need_roll = self
            .segments
            .values()
            .next_back()
            .is_some_and(|s| s.size_bytes > 0 && s.size_bytes + incoming_bytes > self.config.segment_size_bytes);
        if need_roll {
            let was_dirty = self.dirty.swap(false, Ordering::AcqRel);
            if let Some(prev) = self.segments.values().next_back() {
                if was_dirty {
                    self.pending_sealed_flush
                        .lock()
                        .push(prev.log_path.clone());
                }
                prev.release_write_handles(self.io.as_ref());
            }
            let new_seg = Segment::create(&self.dir, first_offset, self.io.as_ref())?;
            self.segments.insert(first_offset, new_seg);
        }

        if self.epoch_index.assign(leader_epoch, first_offset) {
            self.epoch_index
                .persist(&self.dir.join("leader-epoch-checkpoint"), self.io.as_ref())?;
        }

        let sync = matches!(self.config.flush_policy, FlushPolicy::StrictSync);
        let active = self
            .segments
            .values_mut()
            .next_back()
            .ok_or_else(|| RkError::Internal("no active segment".into()))?;
        active.append_batches(&patched, self.io.as_ref(), sync)?;
        if !sync {
            self.dirty.store(true, Ordering::Release);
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
        let batches = split_raw_batches(raw_payload)?;
        if batches.is_empty() {
            return Ok(self.log_end_offset());
        }
        let first_hdr = batches[0].0;
        let expected_leo = self.log_end_offset();
        if first_hdr.base_offset != expected_leo {
            return Err(RkError::kafka(
                ErrorCode::OffsetOutOfRange,
                format!(
                    "follower append offset mismatch: got {}, expected {expected_leo}",
                    first_hdr.base_offset
                ),
            ));
        }

        let incoming_bytes: u64 = batches.iter().map(|(_, b)| b.len() as u64).sum();
        let need_roll = self
            .segments
            .values()
            .next_back()
            .is_some_and(|s| s.size_bytes > 0 && s.size_bytes + incoming_bytes > self.config.segment_size_bytes);
        if need_roll {
            let was_dirty = self.dirty.swap(false, Ordering::AcqRel);
            if let Some(prev) = self.segments.values().next_back() {
                if was_dirty {
                    self.pending_sealed_flush
                        .lock()
                        .push(prev.log_path.clone());
                }
                prev.release_write_handles(self.io.as_ref());
            }
            let new_seg = Segment::create(&self.dir, first_hdr.base_offset, self.io.as_ref())?;
            self.segments.insert(first_hdr.base_offset, new_seg);
        }

        for (hdr, _) in &batches {
            if self
                .epoch_index
                .assign(hdr.partition_leader_epoch, hdr.base_offset)
            {
                self.epoch_index
                    .persist(&self.dir.join("leader-epoch-checkpoint"), self.io.as_ref())?;
            }
        }

        let sync = matches!(self.config.flush_policy, FlushPolicy::StrictSync);
        let active = self
            .segments
            .values_mut()
            .next_back()
            .ok_or_else(|| RkError::Internal("no active segment".into()))?;
        active.append_batches(&batches, self.io.as_ref(), sync)?;
        if !sync {
            self.dirty.store(true, Ordering::Release);
        }
        for (hdr, frame) in &batches {
            self.hot_tail.push(*hdr, frame.clone());
        }
        Ok(self.log_end_offset())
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

        let upper_offset = if is_follower {
            leo
        } else if read_committed {
            self.last_stable_offset
        } else {
            self.high_watermark
        };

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
        if let Some(cached) = self.hot_tail.read_from(fetch_offset, upper_offset, max_bytes) {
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

        // Cold path: locate segment via BTreeMap range and read using pooled zero-copy pread
        let Some((_, seg)) = self.segments.range(..=fetch_offset).next_back() else {
            return Err(RkError::kafka(
                ErrorCode::OffsetMovedToTieredStorage,
                format!("offset {fetch_offset} evicted locally; fetch from tiered remote storage"),
            ));
        };
        let res = if raw_only {
            seg.read_range_raw_only(fetch_offset, upper_offset, max_bytes, self.io.as_ref())?
        } else {
            seg.read_range(fetch_offset, upper_offset, max_bytes, self.io.as_ref())?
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

    pub fn collect_aborted_txns(&self, fetch_offset: Offset, upper_offset: Offset) -> Vec<AbortedTxn> {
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

    pub fn find_offset_by_timestamp(&self, target_ts: TimestampMs) -> RkResult<Option<(TimestampMs, Offset)>> {
        for seg in self.segments.values() {
            if let Some(found) = seg.find_offset_by_timestamp(target_ts, self.io.as_ref())? {
                return Ok(Some(found));
            }
        }
        Ok(None)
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
            .filter(|&base| base > target_offset || (base == target_offset && self.segments.len() > 1 && base > self.log_start_offset))
            .collect();
        for base in to_remove {
            if let Some(seg) = self.segments.remove(&base) {
                seg.delete_files(self.io.as_ref())?;
            }
        }
        if let Some((_, active)) = self.segments.iter_mut().next_back() {
            active.truncate_to(target_offset, self.io.as_ref())?;
        }
        self.hot_tail.truncate_from(target_offset);
        self.compacted_up_to_offset = self.compacted_up_to_offset.min(target_offset);
        self.earliest_compacted_tombstone_ts = None;
        self.compacted_aborted_count = 0;
        self.epoch_index.truncate_from_end(target_offset);
        self.epoch_index
            .persist(&self.dir.join("leader-epoch-checkpoint"), self.io.as_ref())?;
        let leo = self.log_end_offset();
        self.high_watermark = self.high_watermark.min(leo);
        self.last_stable_offset = self.last_stable_offset.min(self.high_watermark);
        self.persist_high_watermark()?;
        Ok(())
    }

    /// Advances `log_start_offset` on a follower replica when the leader reports a higher
    /// `log_start_offset` in a `FetchResponse` (replicating `DeleteRecords` & retention).
    pub fn advance_log_start_offset(&mut self, new_start_offset: Offset) -> RkResult<Offset> {
        let leo = self.log_end_offset();
        let target = new_start_offset.clamp(self.log_start_offset, leo);
        if target <= self.log_start_offset {
            return Ok(self.log_start_offset);
        }
        let prev = self.log_start_offset;
        self.log_start_offset = target;
        if let Err(err) = self.persist_log_start_offset() {
            self.log_start_offset = prev;
            return Err(err);
        }
        if self.high_watermark < target {
            self.high_watermark = target;
            self.hw_dirty.store(true, Ordering::Release);
        }
        if self.last_stable_offset < target {
            self.last_stable_offset = target;
        }
        let active_base = *self.segments.keys().next_back().unwrap_or(&0);
        let deletable: Vec<Offset> = self
            .segments
            .iter()
            .filter(|(base, seg)| **base < active_base && seg.next_offset <= target)
            .map(|(base, _)| *base)
            .collect();
        for base in deletable {
            if let Some(seg) = self.segments.get(&base) {
                seg.delete_files(self.io.as_ref())?;
            }
            self.segments.remove(&base);
        }
        Ok(self.log_start_offset)
    }

    /// Advances `log_start_offset` (for `DeleteRecords`), persists the checkpoint durably,
    /// and deletes fully superseded sealed segments.
    pub fn delete_records_before(&mut self, new_start_offset: Offset) -> RkResult<Offset> {
        let clamped = new_start_offset.clamp(self.log_start_offset, self.high_watermark);
        let prev = self.log_start_offset;
        self.log_start_offset = clamped;
        if clamped != prev
            && let Err(err) = self.persist_log_start_offset()
        {
            self.log_start_offset = prev;
            return Err(err);
        }
        let active_base = *self.segments.keys().next_back().unwrap_or(&0);
        let deletable: Vec<Offset> = self
            .segments
            .iter()
            .filter(|(base, seg)| **base < active_base && seg.next_offset <= clamped)
            .map(|(base, _)| *base)
            .collect();
        for base in deletable {
            if let Some(seg) = self.segments.remove(&base) {
                seg.delete_files(self.io.as_ref())?;
            }
        }
        Ok(self.log_start_offset)
    }

    /// Enforces time-based (`retention_ms`) and size-based (`retention_bytes`) segment deletion.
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

        if retention_ms >= 0 {
            let expired: Vec<Offset> = self
                .segments
                .iter()
                .filter(|(base, seg)| {
                    **base < active_base
                        && (seg.size_bytes == 0
                            || (seg.max_timestamp >= 0
                                && now_ms.saturating_sub(seg.max_timestamp) > retention_ms))
                })
                .map(|(base, _)| *base)
                .collect();
            for base in expired {
                if let Some(seg) = self.segments.remove(&base) {
                    seg.delete_files(self.io.as_ref())?;
                    deleted += 1;
                }
            }
        }

        if retention_bytes >= 0 {
            let limit = retention_bytes as u64;
            while self.total_size_bytes() > limit && self.segments.len() > 1 {
                let oldest_base = *self.segments.keys().next().unwrap();
                if oldest_base >= active_base {
                    break;
                }
                if let Some(seg) = self.segments.remove(&oldest_base) {
                    seg.delete_files(self.io.as_ref())?;
                    deleted += 1;
                }
            }
        }

        if let Some(&first_base) = self.segments.keys().next() {
            let next_start = self.log_start_offset.max(first_base);
            if next_start != self.log_start_offset {
                self.log_start_offset = next_start;
                self.persist_log_start_offset()?;
            }
        }
        Ok(deleted)
    }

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
            })
            .collect();
        if inputs.is_empty() {
            return None;
        }
        let max_next_offset = inputs
            .iter()
            .map(|s| s.next_offset)
            .max()
            .unwrap_or(0);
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
    pub fn apply_staged_compaction(&mut self, staged: StagedCompaction) -> RkResult<CompactionStats> {
        let Some(&active_base) = self.segments.keys().next_back() else {
            return Ok(staged.stats);
        };
        let mut applied_any = false;
        for st in staged.segments {
            if st.base_offset >= active_base || !self.segments.contains_key(&st.base_offset) {
                let _ = self.io.remove_file(&st.tmp_log_path);
                continue;
            }
            if st.is_empty {
                let _ = self.io.remove_file(&st.tmp_log_path);
                if let Some(seg) = self.segments.get(&st.base_offset) {
                    seg.delete_files(self.io.as_ref())?;
                }
                self.segments.remove(&st.base_offset);
                applied_any = true;
            } else {
                let log_path = self.segments[&st.base_offset].log_path.clone();
                if let Err(err) = self.io.rename(&st.tmp_log_path, &log_path) {
                    let _ = self.io.remove_file(&st.tmp_log_path);
                    return Err(err);
                }
                self.io.sync_dir(&self.dir)?;
                let rebuilt = Segment::open_and_recover_with_policy(
                    &self.dir,
                    st.base_offset,
                    self.io.as_ref(),
                    false,
                )?;
                rebuilt.release_write_handles(self.io.as_ref());
                self.segments.insert(st.base_offset, rebuilt);
                applied_any = true;
            }
        }
        self.compacted_up_to_offset = self
            .compacted_up_to_offset
            .max(staged.cleaned_up_to_offset);
        self.earliest_compacted_tombstone_ts = staged.earliest_kept_tombstone_ts;
        self.compacted_aborted_count = staged.aborted_txns_count;
        if applied_any {
            if let Some(&first_base) = self.segments.keys().next() {
                let next_start = self.log_start_offset.max(first_base);
                if next_start != self.log_start_offset {
                    self.log_start_offset = next_start;
                    self.persist_log_start_offset()?;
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

    pub fn flush(&self) -> RkResult<()> {
        let sealed: Vec<PathBuf> = std::mem::take(&mut *self.pending_sealed_flush.lock());
        for path in sealed {
            if self.io.exists(&path) {
                self.io.sync_file(&path)?;
            }
        }
        if let Some(active) = self.segments.values().next_back() {
            active.sync(self.io.as_ref())?;
        }
        self.persist_high_watermark()?;
        self.dirty.store(false, Ordering::Release);
        Ok(())
    }

    /// Consumes pending dirty state and returns `(io, paths)` so background flushers can
    /// invoke `fdatasync(2)` completely outside the partition `RwLock`.
    pub fn take_dirty_flush_targets(&self) -> Option<(Arc<dyn StorageIo>, Vec<PathBuf>)> {
        let mut paths = {
            let mut guard = self.pending_sealed_flush.lock();
            if guard.is_empty() {
                Vec::new()
            } else {
                std::mem::take(&mut *guard)
            }
        };
        if self.dirty.swap(false, Ordering::AcqRel)
            && let Some(active) = self.segments.values().next_back()
        {
            paths.push(active.log_path.clone());
        }
        if paths.is_empty() {
            return None;
        }
        Some((Arc::clone(&self.io), paths))
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    /// Reads all sealed (non-active) segments strictly below `min(LSO, HW)` not yet present in
    /// `already_uploaded_bases` so KIP-405 Tiered Storage never offloads or evicts an active open
    /// transaction before completion.
    pub fn sealed_segments_for_offload(
        &self,
        already_uploaded_bases: &BTreeSet<Offset>,
    ) -> RkResult<Vec<SealedSegmentSnapshot>> {
        if self.segments.len() <= 1 {
            return Ok(Vec::new());
        }
        let active_base = *self.segments.keys().next_back().unwrap();
        let stable_upper = self.last_stable_offset.min(self.high_watermark);
        let mut out = Vec::new();
        for (&base, seg) in &self.segments {
            if base >= active_base
                || seg.size_bytes == 0
                || seg.next_offset > stable_upper
                || already_uploaded_bases.contains(&base)
            {
                continue;
            }
            let raw = self.io.read_all(&seg.log_path)?;
            out.push(SealedSegmentSnapshot {
                base_offset: seg.base_offset,
                end_offset: seg.next_offset,
                max_timestamp: seg.max_timestamp,
                size_bytes: raw.len() as u64,
                raw_log_bytes: Bytes::from(raw),
                aborted_txns: seg.txn_index.entries().to_vec(),
            });
        }
        Ok(out)
    }

    /// Evicts local segment files that have ALREADY been uploaded to remote object storage
    /// once they exceed `local_retention_ms` or `local_retention_bytes`, WITHOUT advancing
    /// global `log_start_offset` (so clients transparently read cold data from remote storage).
    pub fn evict_offloaded_local_segments(
        &mut self,
        uploaded_bases: &BTreeSet<Offset>,
        local_retention_ms: i64,
        local_retention_bytes: i64,
        now_ms: TimestampMs,
    ) -> RkResult<usize> {
        if self.segments.len() <= 1 || uploaded_bases.is_empty() {
            return Ok(0);
        }
        let mut evicted = 0usize;
        let active_base = *self.segments.keys().next_back().unwrap();

        if local_retention_ms >= 0 {
            let expired: Vec<Offset> = self
                .segments
                .iter()
                .filter(|(base, seg)| {
                    **base < active_base
                        && uploaded_bases.contains(*base)
                        && seg.max_timestamp >= 0
                        && now_ms.saturating_sub(seg.max_timestamp) >= local_retention_ms
                })
                .map(|(base, _)| *base)
                .collect();
            for base in expired {
                if let Some(seg) = self.segments.remove(&base) {
                    seg.delete_files(self.io.as_ref())?;
                    evicted += 1;
                }
            }
        }

        if local_retention_bytes >= 0 {
            let limit = local_retention_bytes as u64;
            while self.total_size_bytes() > limit && self.segments.len() > 1 {
                let candidate = self
                    .segments
                    .keys()
                    .copied()
                    .find(|&b| b < active_base && uploaded_bases.contains(&b));
                let Some(base) = candidate else {
                    break;
                };
                if let Some(seg) = self.segments.remove(&base) {
                    seg.delete_files(self.io.as_ref())?;
                    evicted += 1;
                }
            }
        }

        if evicted > 0 {
            self.hot_tail.clear();
        }
        Ok(evicted)
    }
}
