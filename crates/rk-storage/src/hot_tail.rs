use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use rk_common::{Offset, TimestampMs};
use rk_protocol::RecordBatchHeader;

/// Broker-wide shared hot-tail RAM budget preventing multi-partition RSS blowup.
#[derive(Debug)]
pub struct GlobalHotTailBudget {
    max_bytes: usize,
    used_bytes: AtomicUsize,
}

impl GlobalHotTailBudget {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: AtomicUsize::new(0),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub fn try_reserve(&self, bytes: usize) -> bool {
        if self.max_bytes == 0 || bytes > self.max_bytes {
            return false;
        }
        let mut cur = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(bytes);
            if next > self.max_bytes {
                return false;
            }
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut cur = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(bytes);
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct CachedBatch {
    pub header: RecordBatchHeader,
    pub raw: Bytes,
}

/// Bounded in-memory hot-tail ring cache serving live consumers with zero disk I/O
/// using O(log N) binary search and an optional broker-wide shared memory cap.
#[derive(Debug)]
pub struct HotTailRing {
    max_bytes: usize,
    used_bytes: usize,
    entries: VecDeque<CachedBatch>,
    global_budget: Option<Arc<GlobalHotTailBudget>>,
}

impl HotTailRing {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            entries: VecDeque::new(),
            global_budget: None,
        }
    }

    pub fn with_global_budget(
        max_bytes: usize,
        global_budget: Option<Arc<GlobalHotTailBudget>>,
    ) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            entries: VecDeque::new(),
            global_budget,
        }
    }

    fn release_global(&self, bytes: usize) {
        if let Some(ref g) = self.global_budget {
            g.release(bytes);
        }
    }

    fn evict_front(&mut self) -> bool {
        let Some(evicted) = self.entries.pop_front() else {
            return false;
        };
        let len = evicted.raw.len();
        self.used_bytes = self.used_bytes.saturating_sub(len);
        self.release_global(len);
        true
    }

    pub fn push(&mut self, header: RecordBatchHeader, raw: Bytes) {
        let len = raw.len();
        if self.max_bytes == 0 || len > self.max_bytes {
            // Never skip a batch while keeping older entries, which would create an offset hole.
            self.clear();
            return;
        }
        if let Some(back) = self.entries.back()
            && header.base_offset < back.header.next_offset()
        {
            self.clear();
        }
        while self.used_bytes + len > self.max_bytes {
            if !self.evict_front() {
                break;
            }
        }
        if let Some(ref g) = self.global_budget {
            let g = Arc::clone(g);
            while !g.try_reserve(len) {
                if !self.evict_front() {
                    // Global cap saturated by other partitions; clear local ring so no hole forms.
                    self.clear();
                    return;
                }
            }
        }
        self.used_bytes += len;
        self.entries.push_back(CachedBatch { header, raw });
    }

    /// Attempts to satisfy a Fetch directly from RAM in O(log N) time if `start_offset`
    /// lies inside the cached tail.
    pub fn read_from(
        &self,
        start_offset: Offset,
        max_offset: Offset,
        max_bytes: usize,
    ) -> Option<Vec<(RecordBatchHeader, Bytes)>> {
        let first = self.entries.front()?;
        let last = self.entries.back()?;
        if start_offset < first.header.base_offset || start_offset >= last.header.next_offset() {
            return None;
        }
        let start_idx = self
            .entries
            .partition_point(|e| e.header.next_offset() <= start_offset);
        let mut out = Vec::new();
        let mut total = 0usize;
        for entry in self.entries.iter().skip(start_idx) {
            if entry.header.base_offset >= max_offset {
                break;
            }
            if !out.is_empty() && total + entry.raw.len() > max_bytes {
                break;
            }
            total += entry.raw.len();
            out.push((entry.header, entry.raw.clone()));
            if total >= max_bytes {
                break;
            }
        }
        if out.is_empty() {
            return None;
        }
        Some(out)
    }

    pub fn truncate_from(&mut self, offset: Offset) {
        while self
            .entries
            .back()
            .is_some_and(|back| back.header.base_offset >= offset)
        {
            if let Some(removed) = self.entries.pop_back() {
                let rlen = removed.raw.len();
                self.used_bytes = self.used_bytes.saturating_sub(rlen);
                self.release_global(rlen);
            }
        }
    }

    pub fn clear(&mut self) {
        let prev = self.used_bytes;
        self.entries.clear();
        self.used_bytes = 0;
        self.release_global(prev);
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    pub fn latest_timestamp(&self) -> Option<TimestampMs> {
        self.entries.back().map(|e| e.header.max_timestamp)
    }
}

impl Drop for HotTailRing {
    fn drop(&mut self) {
        let prev = self.used_bytes;
        self.used_bytes = 0;
        self.release_global(prev);
    }
}
