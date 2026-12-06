mod compaction_ops;
mod maintenance;
mod read;
mod tiered_ops;
mod write;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;
use rk_common::{LeaderEpoch, Offset, RkError, RkResult, TimestampMs};
use rk_config::FlushPolicy;
use rk_protocol::RecordBatchHeader;

use crate::compaction::SealedSegmentCompactInput;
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
    pub(super) dir: PathBuf,
    pub(super) io: Arc<dyn StorageIo>,
    pub(super) config: PartitionLogConfig,
    pub(super) segments: BTreeMap<Offset, Segment>,
    pub(super) log_start_offset: Offset,
    pub(super) high_watermark: Offset,
    pub(super) last_stable_offset: Offset,
    pub(super) has_persisted_hw: bool,
    pub(super) epoch_index: LeaderEpochIndex,
    pub(super) hot_tail: HotTailRing,
    pub(super) dirty: AtomicBool,
    pub(super) hw_dirty: AtomicBool,
    pub(super) pending_sealed_flush: Mutex<Vec<PathBuf>>,
    pub(super) compacted_up_to_offset: Offset,
    pub(super) earliest_compacted_tombstone_ts: Option<TimestampMs>,
    pub(super) compacted_aborted_count: usize,
    /// Monotonically incremented on `truncate_to`/`reset_to_offset` so stale background
    /// compaction staging results cannot overwrite newly truncated/rebuilt segments.
    pub(super) generation: u64,
    /// Set before deleting the on-disk partition directory so concurrent holders cannot
    /// resurrect deleted directories.
    pub(super) deleted: bool,
}

const LOG_START_OFFSET_FILE: &str = "log-start-offset-checkpoint";
const HIGH_WATERMARK_FILE: &str = "high-watermark-checkpoint";
pub(super) const LEADER_EPOCH_FILE: &str = "leader-epoch-checkpoint";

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
                let seg = if !is_active && clean_shutdown {
                    Segment::open_sealed_clean(&dir, base, io.as_ref())?
                } else {
                    // Only the active segment may truncate a torn tail after an unclean crash.
                    let allow_tail_truncate = is_active && !clean_shutdown;
                    Segment::open_and_recover_with_policy(
                        &dir,
                        base,
                        io.as_ref(),
                        allow_tail_truncate,
                    )?
                };
                segments.insert(base, seg);
            }
        }

        let min_seg_base = *segments.keys().next().unwrap_or(&0);
        let leo = segments
            .values()
            .next_back()
            .map(|s| s.next_offset)
            .unwrap_or(0);
        let log_start_offset =
            Self::load_offset_checkpoint(&dir, LOG_START_OFFSET_FILE, io.as_ref())?
                .map(|persisted| persisted.max(min_seg_base).min(leo))
                .unwrap_or(min_seg_base);
        let persisted_hw = Self::load_offset_checkpoint(&dir, HIGH_WATERMARK_FILE, io.as_ref())?;
        let has_persisted_hw = persisted_hw.is_some();
        let high_watermark = persisted_hw
            .map(|hw| hw.clamp(log_start_offset, leo))
            .unwrap_or(leo);
        let epoch_path = dir.join(LEADER_EPOCH_FILE);
        let mut epoch_index = LeaderEpochIndex::load(&epoch_path, io.as_ref())?;
        epoch_index.truncate_from_end(leo);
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
            generation: 0,
            deleted: false,
        })
    }

    fn load_offset_checkpoint(
        dir: &Path,
        file_name: &str,
        io: &dyn StorageIo,
    ) -> RkResult<Option<Offset>> {
        let path = dir.join(file_name);
        if !io.exists(&path) {
            return Ok(None);
        }
        let raw = io.read_all(&path)?;
        let text = std::str::from_utf8(&raw)
            .map_err(|e| RkError::CorruptData(format!("corrupt {file_name}: {e}")))?;
        let parsed = text
            .trim()
            .parse::<Offset>()
            .map_err(|e| RkError::CorruptData(format!("invalid offset in {file_name}: {e}")))?;
        Ok(Some(parsed))
    }

    fn persist_offset_checkpoint(&self, file_name: &str, offset: Offset) -> RkResult<()> {
        let path = self.dir.join(file_name);
        let payload = format!("{offset}\n");
        self.io.write_atomic_durable(&path, payload.as_bytes())
    }

    pub(super) fn persist_log_start_offset(&self) -> RkResult<()> {
        self.persist_offset_checkpoint(LOG_START_OFFSET_FILE, self.log_start_offset)
    }

    /// Updates `log_start_offset` and durably persists the checkpoint, reverting the
    /// in-memory value on I/O failure so memory and disk never diverge.
    pub(super) fn update_and_persist_log_start_offset(
        &mut self,
        next_start: Offset,
    ) -> RkResult<bool> {
        if next_start == self.log_start_offset {
            return Ok(false);
        }
        let prev = self.log_start_offset;
        self.log_start_offset = next_start;
        if let Err(err) = self.persist_log_start_offset() {
            self.log_start_offset = prev;
            return Err(err);
        }
        Ok(true)
    }

    pub(super) fn advance_watermarks_to_start(&mut self, new_start: Offset) {
        if self.high_watermark < new_start {
            self.high_watermark = new_start;
            self.hw_dirty.store(true, Ordering::Release);
        }
        if self.last_stable_offset < new_start {
            self.last_stable_offset = new_start;
        }
    }

    pub(super) fn remove_segment_and_delete(&mut self, base: Offset) -> RkResult<bool> {
        if let Some(seg) = self.segments.get(&base) {
            seg.delete_files(self.io.as_ref())?;
            self.segments.remove(&base);
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn visible_upper_offset(&self, read_committed: bool, is_follower: bool) -> Offset {
        if is_follower {
            self.log_end_offset()
        } else if read_committed {
            self.last_stable_offset
        } else {
            self.high_watermark
        }
    }

    pub fn persist_high_watermark(&self) -> RkResult<()> {
        self.persist_offset_checkpoint(HIGH_WATERMARK_FILE, self.high_watermark)?;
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

    pub fn mark_deleted(&mut self) {
        self.deleted = true;
        self.hot_tail.clear();
    }

    pub fn is_deleted(&self) -> bool {
        self.deleted
    }

    /// Atomically replaces this `PartitionLog`'s directory and internal state in-place
    /// after a JBOD `AlterReplicaLogDirs` move so existing `Arc<RwLock<PartitionLog>>` holders
    /// seamlessly direct subsequent operations to the new directory.
    pub fn replace_in_place(&mut self, mut moved: PartitionLog) {
        self.hot_tail.clear();
        moved.generation = self.generation.saturating_add(1);
        *self = moved;
    }

    pub fn set_log_start_offset(&mut self, offset: Offset) {
        let clamped = offset.clamp(0, self.log_end_offset());
        match self.update_and_persist_log_start_offset(clamped) {
            Ok(true) => self.advance_watermarks_to_start(clamped),
            Ok(false) => {}
            Err(err) => {
                tracing::error!(
                    dir = %self.dir.display(),
                    offset = clamped,
                    %err,
                    "failed to persist log_start_offset checkpoint; reverting in-memory value"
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
            self.last_stable_offset = self
                .last_stable_offset
                .clamp(self.log_start_offset, next_hw);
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
        self.epoch_index
            .end_offset_for(epoch, self.log_end_offset())
    }
}
