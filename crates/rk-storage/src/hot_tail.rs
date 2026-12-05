use std::collections::VecDeque;

use bytes::Bytes;
use rk_common::{Offset, TimestampMs};
use rk_protocol::RecordBatchHeader;

#[derive(Debug, Clone)]
pub struct CachedBatch {
    pub header: RecordBatchHeader,
    pub raw: Bytes,
}

/// Bounded in-memory hot-tail ring cache serving live consumers with zero disk I/O
/// and isolating real-time P99 latency from historical backfill reads.
#[derive(Debug)]
pub struct HotTailRing {
    max_bytes: usize,
    used_bytes: usize,
    entries: VecDeque<CachedBatch>,
}

impl HotTailRing {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            entries: VecDeque::new(),
        }
    }

    pub fn push(&mut self, header: RecordBatchHeader, raw: Bytes) {
        if self.max_bytes == 0 || raw.len() > self.max_bytes {
            return;
        }
        while self.used_bytes + raw.len() > self.max_bytes {
            if let Some(evicted) = self.entries.pop_front() {
                self.used_bytes = self.used_bytes.saturating_sub(evicted.raw.len());
            } else {
                break;
            }
        }
        self.used_bytes += raw.len();
        self.entries.push_back(CachedBatch { header, raw });
    }

    /// Attempts to satisfy a Fetch directly from RAM if `start_offset` lies inside the cached tail.
    pub fn read_from(
        &self,
        start_offset: Offset,
        max_offset: Offset,
        max_bytes: usize,
    ) -> Option<Vec<(RecordBatchHeader, Bytes)>> {
        let first = self.entries.front()?;
        if start_offset < first.header.base_offset {
            return None;
        }
        let mut out = Vec::new();
        let mut total = 0usize;
        for entry in &self.entries {
            if entry.header.next_offset() <= start_offset {
                continue;
            }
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
        Some(out)
    }

    pub fn truncate_from(&mut self, offset: Offset) {
        while let Some(back) = self.entries.back() {
            if back.header.base_offset >= offset {
                let removed = self.entries.pop_back().unwrap();
                self.used_bytes = self.used_bytes.saturating_sub(removed.raw.len());
            } else {
                break;
            }
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.used_bytes = 0;
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    pub fn latest_timestamp(&self) -> Option<TimestampMs> {
        self.entries.back().map(|e| e.header.max_timestamp)
    }
}
