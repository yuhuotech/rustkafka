use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use rk_common::{Offset, RkResult, TimestampMs};

use super::{PartitionLog, SealedSegmentSnapshot};
use crate::io::StorageIo;

impl PartitionLog {
    pub fn flush(&self) -> RkResult<()> {
        let sealed: Vec<PathBuf> = std::mem::take(&mut *self.pending_sealed_flush.lock());
        for (idx, path) in sealed.iter().enumerate() {
            if self.io.exists(path)
                && let Err(err) = self.io.sync_file(path)
            {
                // Preserve the failed path and every remaining unsynced sealed segment so a
                // transient EIO never drops pending durability obligations.
                let mut guard = self.pending_sealed_flush.lock();
                for rem in &sealed[idx..] {
                    if !guard.contains(rem) {
                        guard.push(rem.clone());
                    }
                }
                self.dirty.store(true, Ordering::Release);
                return Err(err);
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

    pub fn requeue_failed_flush(&self, path: PathBuf) {
        let mut guard = self.pending_sealed_flush.lock();
        if !guard.contains(&path) {
            guard.push(path);
        }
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
        let Some(&active_base) = self.segments.keys().next_back() else {
            return Ok(Vec::new());
        };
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
        let Some(&active_base) = self.segments.keys().next_back() else {
            return Ok(0);
        };
        let mut evicted = 0usize;

        if local_retention_ms >= 0 {
            let expired: Vec<Offset> = self
                .segments
                .iter()
                .take_while(|(base, seg)| {
                    **base < active_base
                        && uploaded_bases.contains(*base)
                        && seg.max_timestamp >= 0
                        && now_ms.saturating_sub(seg.max_timestamp) >= local_retention_ms
                })
                .map(|(base, _)| *base)
                .collect();
            for base in expired {
                if self.remove_segment_and_delete(base)? {
                    evicted += 1;
                }
            }
        }

        if local_retention_bytes >= 0 {
            let limit = local_retention_bytes as u64;
            while self.total_size_bytes() > limit && self.segments.len() > 1 {
                let Some(&oldest_base) = self.segments.keys().next() else {
                    break;
                };
                if oldest_base >= active_base || !uploaded_bases.contains(&oldest_base) {
                    break;
                }
                if self.remove_segment_and_delete(oldest_base)? {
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
