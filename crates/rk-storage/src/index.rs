use std::path::Path;

use rk_common::{LeaderEpoch, Offset, ProducerId, RkError, RkResult, TimestampMs};
use serde::{Deserialize, Serialize};

use crate::io::StorageIo;

/// Sparse offset index entry: 8 bytes on disk (`rel_offset: u32`, `position: u32`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetIndexEntry {
    pub relative_offset: u32,
    pub position: u32,
}

/// Sparse offset index with Kafka-style hot-tail binary search (checks trailing 1024 entries first).
#[derive(Debug, Default, Clone)]
pub struct OffsetIndex {
    base_offset: Offset,
    entries: Vec<OffsetIndexEntry>,
}

impl OffsetIndex {
    const WARM_ENTRIES: usize = 1024;

    pub fn new(base_offset: Offset) -> Self {
        Self {
            base_offset,
            entries: Vec::new(),
        }
    }

    pub fn load(base_offset: Offset, path: &Path, io: &dyn StorageIo) -> RkResult<Self> {
        if !io.exists(path) {
            return Ok(Self::new(base_offset));
        }
        let raw = io.read_all(path)?;
        if raw.len() % 8 != 0 {
            return Err(RkError::CorruptData("corrupt .index file length".into()));
        }
        let mut entries = Vec::with_capacity(raw.len() / 8);
        for chunk in raw.as_chunks::<8>().0 {
            let rel = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
            let pos = u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
            entries.push(OffsetIndexEntry {
                relative_offset: rel,
                position: pos,
            });
        }
        Ok(Self {
            base_offset,
            entries,
        })
    }

    pub fn append(&mut self, offset: Offset, position: u64) -> RkResult<Option<[u8; 8]>> {
        if offset < self.base_offset {
            return Err(RkError::CorruptData(
                "offset below segment base_offset".into(),
            ));
        }
        let rel = u32::try_from(offset - self.base_offset)
            .map_err(|_| RkError::CorruptData("relative offset overflow".into()))?;
        let pos = u32::try_from(position)
            .map_err(|_| RkError::CorruptData("segment position > 4GB".into()))?;
        if let Some(last) = self.entries.last()
            && rel <= last.relative_offset
        {
            return Ok(None);
        }
        self.entries.push(OffsetIndexEntry {
            relative_offset: rel,
            position: pos,
        });
        let mut encoded = [0u8; 8];
        encoded[0..4].copy_from_slice(&rel.to_be_bytes());
        encoded[4..8].copy_from_slice(&pos.to_be_bytes());
        Ok(Some(encoded))
    }

    /// Returns the greatest physical byte position whose offset <= `target_offset`.
    pub fn lookup(&self, target_offset: Offset) -> u64 {
        if self.entries.is_empty() || target_offset <= self.base_offset {
            return 0;
        }
        let target_rel = u32::try_from(target_offset - self.base_offset).unwrap_or(u32::MAX);
        let len = self.entries.len();
        let warm_start = len.saturating_sub(Self::WARM_ENTRIES);

        let slice = if self.entries[warm_start].relative_offset <= target_rel {
            &self.entries[warm_start..]
        } else {
            &self.entries[..warm_start]
        };
        if slice.is_empty() {
            return 0;
        }
        match slice.binary_search_by_key(&target_rel, |e| e.relative_offset) {
            Ok(idx) => u64::from(slice[idx].position),
            Err(0) => 0,
            Err(idx) => u64::from(slice[idx - 1].position),
        }
    }

    pub fn truncate_to(&mut self, offset: Offset) {
        let rel = u32::try_from(offset.saturating_sub(self.base_offset).max(0)).unwrap_or(u32::MAX);
        self.entries.retain(|e| e.relative_offset < rel);
    }

    pub fn last_entry(&self) -> Option<OffsetIndexEntry> {
        self.entries.last().copied()
    }

    pub fn encode_all(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.entries.len() * 8);
        for e in &self.entries {
            out.extend_from_slice(&e.relative_offset.to_be_bytes());
            out.extend_from_slice(&e.position.to_be_bytes());
        }
        out
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Sparse timestamp index entry: 12 bytes (`timestamp: i64`, `rel_offset: u32`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeIndexEntry {
    pub timestamp: TimestampMs,
    pub relative_offset: u32,
}

#[derive(Debug, Default, Clone)]
pub struct TimeIndex {
    base_offset: Offset,
    entries: Vec<TimeIndexEntry>,
}

impl TimeIndex {
    pub fn new(base_offset: Offset) -> Self {
        Self {
            base_offset,
            entries: Vec::new(),
        }
    }

    pub fn load(base_offset: Offset, path: &Path, io: &dyn StorageIo) -> RkResult<Self> {
        if !io.exists(path) {
            return Ok(Self::new(base_offset));
        }
        let raw = io.read_all(path)?;
        if raw.len() % 12 != 0 {
            return Err(RkError::CorruptData(
                "corrupt .timeindex file length".into(),
            ));
        }
        let mut entries = Vec::with_capacity(raw.len() / 12);
        for chunk in raw.as_chunks::<12>().0 {
            let ts = i64::from_be_bytes([
                chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
            ]);
            let rel = u32::from_be_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]);
            entries.push(TimeIndexEntry {
                timestamp: ts,
                relative_offset: rel,
            });
        }
        Ok(Self {
            base_offset,
            entries,
        })
    }

    pub fn append(&mut self, timestamp: TimestampMs, offset: Offset) -> Option<[u8; 12]> {
        let rel = u32::try_from(offset.saturating_sub(self.base_offset)).ok()?;
        if let Some(last) = self.entries.last()
            && (timestamp <= last.timestamp || rel <= last.relative_offset)
        {
            return None;
        }
        self.entries.push(TimeIndexEntry {
            timestamp,
            relative_offset: rel,
        });
        let mut encoded = [0u8; 12];
        encoded[0..8].copy_from_slice(&timestamp.to_be_bytes());
        encoded[8..12].copy_from_slice(&rel.to_be_bytes());
        Some(encoded)
    }

    /// Returns the first indexed offset with `timestamp >= target_ts`.
    pub fn lookup(&self, target_ts: TimestampMs) -> Option<(TimestampMs, Offset)> {
        let idx = self.entries.partition_point(|e| e.timestamp < target_ts);
        self.entries
            .get(idx)
            .map(|e| (e.timestamp, self.base_offset + i64::from(e.relative_offset)))
    }

    /// Returns the largest indexed offset strictly BEFORE the first entry with `timestamp >= target_ts`,
    /// or `base_offset` if none precedes it. Scanning forward from this floor ensures sparse unindexed
    /// batches between index entries are never skipped.
    pub fn lookup_floor(&self, target_ts: TimestampMs) -> Offset {
        let idx = self.entries.partition_point(|e| e.timestamp < target_ts);
        match idx.checked_sub(1).and_then(|i| self.entries.get(i)) {
            Some(prev) => self.base_offset + i64::from(prev.relative_offset),
            None => self.base_offset,
        }
    }

    pub fn max_timestamp(&self) -> Option<(TimestampMs, Offset)> {
        self.entries
            .last()
            .map(|e| (e.timestamp, self.base_offset + i64::from(e.relative_offset)))
    }

    pub fn encode_all(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.entries.len() * 12);
        for e in &self.entries {
            out.extend_from_slice(&e.timestamp.to_be_bytes());
            out.extend_from_slice(&e.relative_offset.to_be_bytes());
        }
        out
    }

    pub fn truncate_to(&mut self, offset: Offset) {
        let rel = u32::try_from(offset.saturating_sub(self.base_offset).max(0)).unwrap_or(u32::MAX);
        self.entries.retain(|e| e.relative_offset < rel);
    }
}

/// Aborted transaction interval stored in `.txnindex` for `read_committed` consumers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortedTxn {
    pub producer_id: ProducerId,
    pub first_offset: Offset,
    pub last_offset: Offset,
    pub last_stable_offset: Offset,
}

#[derive(Debug, Default, Clone)]
pub struct TxnIndex {
    entries: Vec<AbortedTxn>,
}

impl TxnIndex {
    pub fn load(path: &Path, io: &dyn StorageIo) -> RkResult<Self> {
        if !io.exists(path) {
            return Ok(Self::default());
        }
        let raw = io.read_all(path)?;
        if raw.is_empty() {
            return Ok(Self::default());
        }
        let entries: Vec<AbortedTxn> = serde_json::from_slice(&raw)
            .map_err(|e| RkError::CorruptData(format!("corrupt .txnindex: {e}")))?;
        Ok(Self { entries })
    }

    fn persist_entries(entries: &[AbortedTxn], path: &Path, io: &dyn StorageIo) -> RkResult<()> {
        let bytes = serde_json::to_vec(entries)
            .map_err(|e| RkError::Internal(format!("serialize txnindex: {e}")))?;
        io.write_atomic_durable(path, &bytes)
    }

    pub fn append(&mut self, txn: AbortedTxn, path: &Path, io: &dyn StorageIo) -> RkResult<()> {
        if self.entries.iter().any(|existing| {
            existing.producer_id == txn.producer_id
                && existing.first_offset == txn.first_offset
                && existing.last_offset == txn.last_offset
        }) {
            return Ok(());
        }
        // Persist before committing to memory so disk write errors never diverge state.
        let mut next = self.entries.clone();
        next.push(txn);
        Self::persist_entries(&next, path, io)?;
        self.entries = next;
        Ok(())
    }

    pub fn entries(&self) -> &[AbortedTxn] {
        &self.entries
    }

    pub fn is_aborted(&self, producer_id: ProducerId, offset: Offset) -> bool {
        self.entries.iter().any(|t| {
            t.producer_id == producer_id && offset >= t.first_offset && offset <= t.last_offset
        })
    }

    pub fn collect(&self, fetch_offset: Offset, upper_offset: Offset) -> Vec<AbortedTxn> {
        self.entries
            .iter()
            .filter(|t| t.last_offset >= fetch_offset && t.first_offset < upper_offset)
            .cloned()
            .collect()
    }

    pub fn truncate_to(&mut self, offset: Offset, path: &Path, io: &dyn StorageIo) -> RkResult<()> {
        let next: Vec<AbortedTxn> = self
            .entries
            .iter()
            .filter(|t| t.last_offset < offset)
            .cloned()
            .collect();
        if io.exists(path) {
            Self::persist_entries(&next, path, io)?;
        }
        self.entries = next;
        Ok(())
    }

    pub fn prune_below(
        &mut self,
        min_offset: Offset,
        path: &Path,
        io: &dyn StorageIo,
    ) -> RkResult<()> {
        let next: Vec<AbortedTxn> = self
            .entries
            .iter()
            .filter(|t| t.last_offset >= min_offset)
            .cloned()
            .collect();
        if next.len() != self.entries.len() && io.exists(path) {
            Self::persist_entries(&next, path, io)?;
        }
        self.entries = next;
        Ok(())
    }
}

/// Leader Epoch checkpoint mapping `(leader_epoch -> start_offset)` per KIP-101.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochEntry {
    pub epoch: LeaderEpoch,
    pub start_offset: Offset,
}

#[derive(Debug, Default, Clone)]
pub struct LeaderEpochIndex {
    entries: Vec<EpochEntry>,
}

impl LeaderEpochIndex {
    pub fn load(path: &Path, io: &dyn StorageIo) -> RkResult<Self> {
        if !io.exists(path) {
            return Ok(Self::default());
        }
        let raw = io.read_all(path)?;
        if raw.is_empty() {
            return Ok(Self::default());
        }
        let entries: Vec<EpochEntry> = serde_json::from_slice(&raw)
            .map_err(|e| RkError::CorruptData(format!("corrupt leader-epoch-checkpoint: {e}")))?;
        Ok(Self { entries })
    }

    pub fn assign(&mut self, epoch: LeaderEpoch, start_offset: Offset) -> bool {
        if epoch < 0 {
            return false;
        }
        if let Some(last) = self.entries.last()
            && last.epoch >= epoch
        {
            return false;
        }
        self.entries.push(EpochEntry {
            epoch,
            start_offset,
        });
        true
    }

    /// Resolves `(leader_epoch, end_offset)` for Kafka `OffsetsForLeaderEpoch`.
    pub fn end_offset_for(
        &self,
        requested_epoch: LeaderEpoch,
        log_end_offset: Offset,
    ) -> (LeaderEpoch, Offset) {
        if self.entries.is_empty() || requested_epoch < 0 {
            return (-1, -1);
        }
        // Find the largest epoch <= requested_epoch
        let mut match_idx = None;
        for (i, entry) in self.entries.iter().enumerate() {
            if entry.epoch <= requested_epoch {
                match_idx = Some(i);
            } else {
                break;
            }
        }
        match match_idx {
            None => (-1, -1),
            Some(idx) => {
                let matched_epoch = self.entries[idx].epoch;
                let end_offset = self
                    .entries
                    .get(idx + 1)
                    .map(|next| next.start_offset)
                    .unwrap_or(log_end_offset);
                (matched_epoch, end_offset)
            }
        }
    }

    pub fn truncate_from_end(&mut self, offset: Offset) {
        self.entries.retain(|e| e.start_offset < offset);
    }

    pub fn latest_epoch(&self) -> Option<LeaderEpoch> {
        self.entries.last().map(|e| e.epoch)
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn persist(&self, path: &Path, io: &dyn StorageIo) -> RkResult<()> {
        let bytes = serde_json::to_vec(&self.entries)
            .map_err(|e| RkError::Internal(format!("serialize epoch checkpoint: {e}")))?;
        io.write_atomic_durable(path, &bytes)
    }
}
