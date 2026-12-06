use std::path::{Path, PathBuf};

use bytes::Bytes;
use rk_common::{Offset, RkError, RkResult, TimestampMs};
use rk_protocol::{
    RECORD_BATCH_HEADER_LEN, RecordBatchHeader, parse_batch_header, parse_batch_header_unchecked,
};

use crate::index::{AbortedTxn, OffsetIndex, TimeIndex, TxnIndex};
use crate::io::{FileSlice, StorageIo};

const INDEX_INTERVAL_BYTES: u64 = 4096;

#[derive(Debug, Clone)]
pub struct SegmentReadResult {
    pub batches: Vec<(RecordBatchHeader, Bytes)>,
    pub contiguous_raw: Option<Bytes>,
    pub file_slice: Option<FileSlice>,
}

/// A single append-only log segment (`<base_offset>.log` + `.index` + `.timeindex` + `.txnindex`).
#[derive(Debug)]
pub struct Segment {
    pub base_offset: Offset,
    pub next_offset: Offset,
    pub size_bytes: u64,
    pub max_timestamp: TimestampMs,
    pub log_path: PathBuf,
    pub index_path: PathBuf,
    pub timeindex_path: PathBuf,
    pub txnindex_path: PathBuf,
    pub offset_index: OffsetIndex,
    pub time_index: TimeIndex,
    pub txn_index: TxnIndex,
    bytes_since_last_index: u64,
}

impl Segment {
    pub fn file_prefix(base_offset: Offset) -> String {
        format!("{base_offset:020}")
    }

    pub fn paths(dir: &Path, base_offset: Offset) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
        let prefix = Self::file_prefix(base_offset);
        (
            dir.join(format!("{prefix}.log")),
            dir.join(format!("{prefix}.index")),
            dir.join(format!("{prefix}.timeindex")),
            dir.join(format!("{prefix}.txnindex")),
        )
    }

    pub fn create(dir: &Path, base_offset: Offset, io: &dyn StorageIo) -> RkResult<Self> {
        io.create_dir_all(dir)?;
        let (log_path, index_path, timeindex_path, txnindex_path) = Self::paths(dir, base_offset);
        if !io.exists(&log_path) {
            io.append_vectored(&log_path, &[])?;
            io.sync_dir(dir)?;
        }
        Ok(Self {
            base_offset,
            next_offset: base_offset,
            size_bytes: 0,
            max_timestamp: -1,
            log_path,
            index_path,
            timeindex_path,
            txnindex_path,
            offset_index: OffsetIndex::new(base_offset),
            time_index: TimeIndex::new(base_offset),
            txn_index: TxnIndex::default(),
            bytes_since_last_index: INDEX_INTERVAL_BYTES,
        })
    }

    /// Fast-path open for a sealed segment after a clean shutdown: loads existing `.index`/`.timeindex`
    /// and scans only the tail after the last indexed offset instead of reading the entire `.log` into RAM.
    /// Falls back transparently to full recovery if indexes are missing or inconsistent.
    pub fn open_sealed_clean(
        dir: &Path,
        base_offset: Offset,
        io: &dyn StorageIo,
    ) -> RkResult<Self> {
        let (log_path, index_path, timeindex_path, txnindex_path) = Self::paths(dir, base_offset);
        let size_bytes = io.file_len(&log_path)?;
        if size_bytes == 0 {
            let txn_index = TxnIndex::load(&txnindex_path, io)?;
            return Ok(Self {
                base_offset,
                next_offset: base_offset,
                size_bytes: 0,
                max_timestamp: -1,
                log_path,
                index_path,
                timeindex_path,
                txnindex_path,
                offset_index: OffsetIndex::new(base_offset),
                time_index: TimeIndex::new(base_offset),
                txn_index,
                bytes_since_last_index: INDEX_INTERVAL_BYTES,
            });
        }
        if !io.exists(&index_path) || !io.exists(&timeindex_path) {
            return Self::open_and_recover_with_policy(dir, base_offset, io, false);
        }
        let Ok(offset_index) = OffsetIndex::load(base_offset, &index_path, io) else {
            return Self::open_and_recover_with_policy(dir, base_offset, io, false);
        };
        let Ok(time_index) = TimeIndex::load(base_offset, &timeindex_path, io) else {
            return Self::open_and_recover_with_policy(dir, base_offset, io, false);
        };
        let tail_pos = offset_index
            .last_entry()
            .map(|e| u64::from(e.position))
            .unwrap_or(0);
        if tail_pos >= size_bytes {
            return Self::open_and_recover_with_policy(dir, base_offset, io, false);
        }
        let mut next_offset = base_offset;
        let mut max_timestamp = time_index.max_timestamp().map(|(ts, _)| ts).unwrap_or(-1);
        let mut pos = tail_pos;
        let mut header_buf;
        while pos < size_bytes {
            let rem = (size_bytes - pos) as usize;
            if rem < RECORD_BATCH_HEADER_LEN {
                return Self::open_and_recover_with_policy(dir, base_offset, io, false);
            }
            header_buf = io.read_at(&log_path, pos, RECORD_BATCH_HEADER_LEN)?;
            if header_buf.len() < RECORD_BATCH_HEADER_LEN {
                return Self::open_and_recover_with_policy(dir, base_offset, io, false);
            }
            let batch_len = i32::from_be_bytes([
                header_buf[8],
                header_buf[9],
                header_buf[10],
                header_buf[11],
            ]);
            if batch_len < (RECORD_BATCH_HEADER_LEN as i32 - 12) {
                return Self::open_and_recover_with_policy(dir, base_offset, io, false);
            }
            let frame_len = 12 + batch_len as usize;
            if pos + frame_len as u64 > size_bytes {
                return Self::open_and_recover_with_policy(dir, base_offset, io, false);
            }
            let full = io.read_at(&log_path, pos, frame_len)?;
            let Ok(hdr) = parse_batch_header(&full) else {
                return Self::open_and_recover_with_policy(dir, base_offset, io, false);
            };
            next_offset = hdr.next_offset();
            max_timestamp = max_timestamp.max(hdr.max_timestamp);
            pos += frame_len as u64;
        }
        let txn_index = TxnIndex::load(&txnindex_path, io)?;
        Ok(Self {
            base_offset,
            next_offset,
            size_bytes,
            max_timestamp,
            log_path,
            index_path,
            timeindex_path,
            txnindex_path,
            offset_index,
            time_index,
            txn_index,
            bytes_since_last_index: size_bytes.saturating_sub(tail_pos),
        })
    }

    /// Opens an existing segment and performs crash-safe torn-write validation & index recovery.
    pub fn open_and_recover(dir: &Path, base_offset: Offset, io: &dyn StorageIo) -> RkResult<Self> {
        Self::open_and_recover_with_policy(dir, base_offset, io, true)
    }

    /// Opens an existing segment with explicit truncation policy:
    /// - Sealed segments (`allow_tail_truncate = false`) never silently truncate on corruption.
    /// - Active segments after an unclean crash (`allow_tail_truncate = true`) truncate torn tails,
    ///   but still reject mid-segment corruption when valid batches exist after the corrupt frame.
    pub fn open_and_recover_with_policy(
        dir: &Path,
        base_offset: Offset,
        io: &dyn StorageIo,
        allow_tail_truncate: bool,
    ) -> RkResult<Self> {
        let (log_path, index_path, timeindex_path, txnindex_path) = Self::paths(dir, base_offset);
        let raw = io.read_all(&log_path)?;
        let mut valid_len = 0usize;
        let mut next_offset = base_offset;
        let mut max_timestamp = -1_i64;
        let mut offset_index = OffsetIndex::new(base_offset);
        let mut time_index = TimeIndex::new(base_offset);
        let mut since_idx = INDEX_INTERVAL_BYTES;

        while valid_len < raw.len() {
            match parse_batch_header(&raw[valid_len..]) {
                Ok(hdr) => {
                    let frame_len = hdr.total_frame_len();
                    if valid_len + frame_len > raw.len() {
                        if !allow_tail_truncate {
                            return Err(RkError::CorruptData(format!(
                                "truncated batch in sealed segment {} at byte {valid_len}",
                                log_path.display()
                            )));
                        }
                        break;
                    }
                    if since_idx >= INDEX_INTERVAL_BYTES {
                        let _ = offset_index.append(hdr.base_offset, valid_len as u64);
                        let _ = time_index.append(hdr.max_timestamp, hdr.last_offset());
                        since_idx = 0;
                    }
                    valid_len += frame_len;
                    since_idx += frame_len as u64;
                    next_offset = hdr.next_offset();
                    max_timestamp = max_timestamp.max(hdr.max_timestamp);
                }
                Err(err) => {
                    if !allow_tail_truncate {
                        return Err(RkError::CorruptData(format!(
                            "corrupt batch in sealed segment {} at byte {valid_len}: {err}",
                            log_path.display()
                        )));
                    }
                    // Guard against silent truncation of mid-segment CRC corruption when intact
                    // batches follow the damaged frame.
                    if let Ok(unchecked) = parse_batch_header_unchecked(&raw[valid_len..]) {
                        let next_pos = valid_len.saturating_add(unchecked.total_frame_len());
                        if next_pos < raw.len() && parse_batch_header(&raw[next_pos..]).is_ok() {
                            return Err(RkError::CorruptData(format!(
                                "mid-segment corruption in {} at byte {valid_len} followed by intact batches: {err}",
                                log_path.display()
                            )));
                        }
                    }
                    // Torn write or corrupt trailing frame: truncate cleanly to last valid boundary
                    break;
                }
            }
        }

        if valid_len < raw.len() {
            tracing::warn!(
                path = %log_path.display(),
                old_len = raw.len(),
                new_len = valid_len,
                "truncated torn trailing bytes during segment recovery"
            );
            io.truncate(&log_path, valid_len as u64)?;
        }

        // Atomically persist rebuilt sparse indexes so crashes never leave half-written indexes
        io.write_atomic_durable(&index_path, &offset_index.encode_all())?;
        io.write_atomic_durable(&timeindex_path, &time_index.encode_all())?;
        let txn_index = TxnIndex::load(&txnindex_path, io)?;

        Ok(Self {
            base_offset,
            next_offset,
            size_bytes: valid_len as u64,
            max_timestamp,
            log_path,
            index_path,
            timeindex_path,
            txnindex_path,
            offset_index,
            time_index,
            txn_index,
            bytes_since_last_index: since_idx,
        })
    }

    /// Group-commit appends one or more validated RecordBatch v2 frames via a single vectored write.
    pub fn append_batches(
        &mut self,
        batches: &[(RecordBatchHeader, Bytes)],
        io: &dyn StorageIo,
        sync: bool,
    ) -> RkResult<()> {
        if batches.is_empty() {
            return Ok(());
        }
        // Pre-validate 32-bit sparse index bounds BEFORE mutating the `.log` file so an overflow
        // never leaves unindexed or partially written bytes on disk.
        let mut check_pos = self.size_bytes;
        for (hdr, raw) in batches {
            if hdr.base_offset < self.base_offset {
                return Err(RkError::CorruptData("offset below segment base_offset".into()));
            }
            if u32::try_from(hdr.base_offset - self.base_offset).is_err() {
                return Err(RkError::CorruptData("relative offset overflow".into()));
            }
            if u32::try_from(check_pos).is_err() {
                return Err(RkError::CorruptData("segment position > 4GB".into()));
            }
            check_pos = check_pos
                .checked_add(raw.len() as u64)
                .ok_or_else(|| RkError::CorruptData("segment size overflow".into()))?;
        }

        let pre_size = self.size_bytes;
        let append_res = if batches.len() == 1 {
            io.append_vectored(&self.log_path, &[batches[0].1.as_ref()])
        } else {
            let slices: Vec<&[u8]> = batches.iter().map(|(_, b)| b.as_ref()).collect();
            io.append_vectored(&self.log_path, &slices)
        };
        let start_pos = match append_res {
            Ok(pos) => pos,
            Err(e) => {
                // Roll back any partial bytes on ANY write failure (ENOSPC, EIO, torn write)
                // so subsequent appends never land after a corrupted partial frame.
                let _ = io.truncate(&self.log_path, pre_size);
                return Err(e);
            }
        };

        if sync
            && let Err(e) = io.sync_file(&self.log_path)
        {
            let _ = io.truncate(&self.log_path, pre_size);
            return Err(e);
        }

        let mut pos = start_pos;
        let mut idx_bytes = Vec::new();
        let mut tidx_bytes = Vec::new();
        for (hdr, raw) in batches {
            if self.bytes_since_last_index >= INDEX_INTERVAL_BYTES {
                if let Some(enc) = self.offset_index.append(hdr.base_offset, pos)? {
                    idx_bytes.extend_from_slice(&enc);
                }
                if let Some(tenc) = self.time_index.append(hdr.max_timestamp, hdr.last_offset()) {
                    tidx_bytes.extend_from_slice(&tenc);
                }
                self.bytes_since_last_index = 0;
            }
            let len = raw.len() as u64;
            pos += len;
            self.bytes_since_last_index += len;
            self.next_offset = hdr.next_offset();
            self.max_timestamp = self.max_timestamp.max(hdr.max_timestamp);
        }
        self.size_bytes = pos;

        if !idx_bytes.is_empty() {
            io.append_vectored(&self.index_path, &[&idx_bytes])?;
        }
        if !tidx_bytes.is_empty() {
            io.append_vectored(&self.timeindex_path, &[&tidx_bytes])?;
        }
        Ok(())
    }

    pub fn read_range(
        &self,
        start_offset: Offset,
        max_offset: Offset,
        max_bytes: usize,
        io: &dyn StorageIo,
    ) -> RkResult<SegmentReadResult> {
        self.read_range_inner(start_offset, max_offset, max_bytes, io, true)
    }

    /// Zero-copy fast path for modern Fetch v4+: avoids building per-batch Vec when caller
    /// only transmits the contiguous wire slice directly via `writev(2)`.
    pub fn read_range_raw_only(
        &self,
        start_offset: Offset,
        max_offset: Offset,
        max_bytes: usize,
        io: &dyn StorageIo,
    ) -> RkResult<SegmentReadResult> {
        self.read_range_inner(start_offset, max_offset, max_bytes, io, false)
    }

    fn read_range_inner(
        &self,
        start_offset: Offset,
        max_offset: Offset,
        max_bytes: usize,
        io: &dyn StorageIo,
        collect_batches: bool,
    ) -> RkResult<SegmentReadResult> {
        if self.size_bytes == 0 || start_offset >= self.next_offset || start_offset >= max_offset {
            return Ok(SegmentReadResult {
                batches: Vec::new(),
                contiguous_raw: None,
                file_slice: None,
            });
        }

        let scan_pos = self.offset_index.lookup(start_offset);
        // Read window bounded generously enough to cover full batch boundaries
        let read_window = (max_bytes.saturating_add(64 * 1024))
            .min((self.size_bytes.saturating_sub(scan_pos)) as usize);
        let raw_bytes = io.read_at_bytes(&self.log_path, scan_pos, read_window)?;

        let mut cursor = 0usize;
        let mut out = Vec::new();
        let mut collected_bytes = 0usize;
        let mut buf_start: Option<usize> = None;
        let mut buf_end: usize = 0;
        let mut slice_start: Option<u64> = None;
        let mut slice_end: u64 = 0;
        let mut single_oversized: Option<Bytes> = None;

        while cursor + RECORD_BATCH_HEADER_LEN <= raw_bytes.len() {
            let batch_len = i32::from_be_bytes([
                raw_bytes[cursor + 8],
                raw_bytes[cursor + 9],
                raw_bytes[cursor + 10],
                raw_bytes[cursor + 11],
            ]);
            if batch_len < 0 {
                return Err(RkError::CorruptData("negative batch length on disk".into()));
            }
            let frame_len = 12 + batch_len as usize;
            if cursor + frame_len > raw_bytes.len() {
                if collected_bytes == 0
                    && scan_pos + (cursor + frame_len) as u64 <= self.size_bytes
                {
                    // Single batch larger than read_window: read the exact single frame
                    let full = io.read_at_bytes(
                        &self.log_path,
                        scan_pos + cursor as u64,
                        frame_len,
                    )?;
                    let hdr = parse_batch_header_unchecked(&full)?;
                    if hdr.next_offset() > start_offset && hdr.base_offset < max_offset {
                        slice_start = Some(scan_pos + cursor as u64);
                        slice_end = scan_pos + (cursor + frame_len) as u64;
                        single_oversized = Some(full.clone());
                        if collect_batches {
                            out.push((hdr, full));
                        }
                    }
                }
                break;
            }
            let hdr = parse_batch_header_unchecked(&raw_bytes[cursor..cursor + frame_len])?;
            if hdr.next_offset() <= start_offset {
                cursor += frame_len;
                continue;
            }
            if hdr.base_offset >= max_offset {
                break;
            }
            if collected_bytes > 0 && collected_bytes + frame_len > max_bytes {
                break;
            }
            let abs_pos = scan_pos + cursor as u64;
            if slice_start.is_none() {
                slice_start = Some(abs_pos);
                buf_start = Some(cursor);
            }
            slice_end = abs_pos + frame_len as u64;
            buf_end = cursor + frame_len;
            collected_bytes += frame_len;
            if collect_batches {
                out.push((hdr, raw_bytes.slice(cursor..cursor + frame_len)));
            }
            cursor += frame_len;
            if collected_bytes >= max_bytes {
                break;
            }
        }

        let contiguous_raw = single_oversized
            .or_else(|| buf_start.map(|s| raw_bytes.slice(s..buf_end)));
        let file_slice = slice_start.map(|off| FileSlice {
            path: self.log_path.clone(),
            file_offset: off,
            len: slice_end - off,
        });

        Ok(SegmentReadResult {
            batches: out,
            contiguous_raw,
            file_slice,
        })
    }

    pub fn find_offset_by_timestamp(
        &self,
        target_ts: TimestampMs,
        io: &dyn StorageIo,
    ) -> RkResult<Option<(TimestampMs, Offset)>> {
        if self.size_bytes == 0 || self.max_timestamp < target_ts {
            return Ok(None);
        }
        // Start at the floor indexed offset so sparse unindexed batches before the ceiling
        // entry are scanned and never skipped.
        let start_offset = self.time_index.lookup_floor(target_ts);
        let mut pos = self.offset_index.lookup(start_offset);
        const CHUNK_SIZE: usize = 64 * 1024;

        while pos + RECORD_BATCH_HEADER_LEN as u64 <= self.size_bytes {
            let window = ((self.size_bytes - pos) as usize).min(CHUNK_SIZE);
            let raw = io.read_at(&self.log_path, pos, window)?;
            if raw.len() < RECORD_BATCH_HEADER_LEN {
                break;
            }
            let mut cursor = 0usize;
            while cursor + RECORD_BATCH_HEADER_LEN <= raw.len() {
                let batch_len = i32::from_be_bytes([
                    raw[cursor + 8],
                    raw[cursor + 9],
                    raw[cursor + 10],
                    raw[cursor + 11],
                ]);
                if batch_len < (RECORD_BATCH_HEADER_LEN as i32 - 12) {
                    return Err(RkError::CorruptData("invalid batch length during timestamp scan".into()));
                }
                let frame_len = 12 + batch_len as usize;
                let frame_owned;
                let frame_slice: &[u8] = if cursor + frame_len <= raw.len() {
                    &raw[cursor..cursor + frame_len]
                } else if cursor == 0 {
                    // Single batch larger than CHUNK_SIZE: read this exact frame
                    if pos + frame_len as u64 > self.size_bytes {
                        return Ok(None);
                    }
                    frame_owned = io.read_at(&self.log_path, pos, frame_len)?;
                    &frame_owned
                } else {
                    // Re-align outer read window on this batch boundary
                    break;
                };
                let hdr = parse_batch_header_unchecked(frame_slice)?;
                if !hdr.is_control() && hdr.max_timestamp >= target_ts {
                    if hdr.is_log_append_time() {
                        return Ok(Some((hdr.max_timestamp, hdr.base_offset)));
                    }
                    if let Ok((bhdr, records)) = rk_protocol::decode_batch_records(frame_slice)
                        && let Some(rec) = records
                            .iter()
                            .find(|r| bhdr.base_timestamp.saturating_add(r.timestamp_delta) >= target_ts)
                    {
                        return Ok(Some((
                            bhdr.base_timestamp.saturating_add(rec.timestamp_delta),
                            bhdr.base_offset.saturating_add(i64::from(rec.offset_delta)),
                        )));
                    }
                    return Ok(Some((hdr.max_timestamp, hdr.base_offset)));
                }
                cursor += frame_len;
            }
            if cursor == 0 {
                break;
            }
            pos += cursor as u64;
        }
        Ok(None)
    }

    /// Streams through the segment to find the first record achieving the maximum timestamp
    /// strictly below `upper_offset` (for KIP-734 `ListOffsets(-3)` `MAX_TIMESTAMP`).
    pub fn find_max_timestamp(
        &self,
        upper_offset: Offset,
        io: &dyn StorageIo,
    ) -> RkResult<Option<(TimestampMs, Offset)>> {
        if self.size_bytes == 0 || self.base_offset >= upper_offset {
            return Ok(None);
        }
        let mut pos = 0u64;
        let mut best: Option<(TimestampMs, Offset)> = None;
        const CHUNK_SIZE: usize = 64 * 1024;

        while pos + RECORD_BATCH_HEADER_LEN as u64 <= self.size_bytes {
            let window = ((self.size_bytes - pos) as usize).min(CHUNK_SIZE);
            let raw = io.read_at(&self.log_path, pos, window)?;
            if raw.len() < RECORD_BATCH_HEADER_LEN {
                break;
            }
            let mut cursor = 0usize;
            while cursor + RECORD_BATCH_HEADER_LEN <= raw.len() {
                let batch_len = i32::from_be_bytes([
                    raw[cursor + 8],
                    raw[cursor + 9],
                    raw[cursor + 10],
                    raw[cursor + 11],
                ]);
                if batch_len < (RECORD_BATCH_HEADER_LEN as i32 - 12) {
                    return Err(RkError::CorruptData("invalid batch length during max_timestamp scan".into()));
                }
                let frame_len = 12 + batch_len as usize;
                let frame_owned;
                let frame_slice: &[u8] = if cursor + frame_len <= raw.len() {
                    &raw[cursor..cursor + frame_len]
                } else if cursor == 0 {
                    if pos + frame_len as u64 > self.size_bytes {
                        return Ok(best);
                    }
                    frame_owned = io.read_at(&self.log_path, pos, frame_len)?;
                    &frame_owned
                } else {
                    break;
                };
                let hdr = parse_batch_header_unchecked(frame_slice)?;
                if hdr.base_offset >= upper_offset {
                    return Ok(best);
                }
                if !hdr.is_control()
                    && best.is_none_or(|(best_ts, _)| hdr.max_timestamp > best_ts)
                {
                    if hdr.is_log_append_time() {
                        best = Some((hdr.max_timestamp, hdr.base_offset));
                    } else if let Ok((bhdr, records)) = rk_protocol::decode_batch_records(frame_slice) {
                        for rec in records {
                            let off = bhdr.base_offset.saturating_add(i64::from(rec.offset_delta));
                            if off >= upper_offset {
                                break;
                            }
                            let ts = bhdr.base_timestamp.saturating_add(rec.timestamp_delta);
                            if best.is_none_or(|(best_ts, _)| ts > best_ts) {
                                best = Some((ts, off));
                            }
                        }
                    } else {
                        best = Some((hdr.max_timestamp, hdr.base_offset));
                    }
                }
                cursor += frame_len;
            }
            if cursor == 0 {
                break;
            }
            pos += cursor as u64;
        }
        Ok(best)
    }

    pub fn record_aborted_txn(&mut self, txn: AbortedTxn, io: &dyn StorageIo) -> RkResult<()> {
        self.txn_index.append(txn, &self.txnindex_path, io)
    }

    pub fn truncate_to(&mut self, target_offset: Offset, io: &dyn StorageIo) -> RkResult<()> {
        if target_offset >= self.next_offset {
            return Ok(());
        }
        // Stream-scan to find exact truncation byte boundary and recompute max_timestamp without
        // loading the entire segment into RAM at once.
        let mut pos = 0u64;
        let mut new_next = self.base_offset;
        let mut new_max_ts = -1_i64;
        const CHUNK_SIZE: usize = 64 * 1024;
        'scan: while pos + RECORD_BATCH_HEADER_LEN as u64 <= self.size_bytes {
            let window = ((self.size_bytes - pos) as usize).min(CHUNK_SIZE);
            let raw = io.read_at(&self.log_path, pos, window)?;
            if raw.len() < RECORD_BATCH_HEADER_LEN {
                break;
            }
            let mut cursor = 0usize;
            while cursor + RECORD_BATCH_HEADER_LEN <= raw.len() {
                let batch_len = i32::from_be_bytes([
                    raw[cursor + 8],
                    raw[cursor + 9],
                    raw[cursor + 10],
                    raw[cursor + 11],
                ]);
                if batch_len < (RECORD_BATCH_HEADER_LEN as i32 - 12) {
                    return Err(RkError::CorruptData("invalid batch length during truncate".into()));
                }
                let frame_len = 12 + batch_len as usize;
                let frame_owned;
                let frame_slice: &[u8] = if cursor + frame_len <= raw.len() {
                    &raw[cursor..cursor + frame_len]
                } else if cursor == 0 {
                    if pos + frame_len as u64 > self.size_bytes {
                        break 'scan;
                    }
                    frame_owned = io.read_at(&self.log_path, pos, frame_len)?;
                    &frame_owned
                } else {
                    break;
                };
                let hdr = parse_batch_header(frame_slice)?;
                if hdr.base_offset >= target_offset {
                    pos += cursor as u64;
                    break 'scan;
                }
                cursor += frame_len;
                new_next = hdr.next_offset();
                new_max_ts = new_max_ts.max(hdr.max_timestamp);
            }
            if cursor == 0 {
                break;
            }
            pos += cursor as u64;
        }
        io.truncate(&self.log_path, pos)?;
        self.size_bytes = pos;
        self.next_offset = new_next;
        self.max_timestamp = new_max_ts;
        self.offset_index.truncate_to(target_offset);
        self.time_index.truncate_to(target_offset);
        io.write_atomic_durable(&self.index_path, &self.offset_index.encode_all())?;
        io.write_atomic_durable(&self.timeindex_path, &self.time_index.encode_all())?;
        self.txn_index
            .truncate_to(target_offset, &self.txnindex_path, io)?;
        Ok(())
    }

    pub fn delete_files(&self, io: &dyn StorageIo) -> RkResult<()> {
        io.remove_file(&self.log_path)?;
        io.remove_file(&self.index_path)?;
        io.remove_file(&self.timeindex_path)?;
        io.remove_file(&self.txnindex_path)?;
        Ok(())
    }

    /// Releases cached append-mode write FDs once a segment is sealed so read-only historical
    /// segments do not pin 3-4 extra write descriptors per segment.
    pub fn release_write_handles(&self, io: &dyn StorageIo) {
        io.close_writer(&self.log_path);
        io.close_writer(&self.index_path);
        io.close_writer(&self.timeindex_path);
        io.close_writer(&self.txnindex_path);
    }

    pub fn sync(&self, io: &dyn StorageIo) -> RkResult<()> {
        io.sync_file(&self.log_path)?;
        if io.exists(&self.index_path) {
            io.sync_file(&self.index_path)?;
        }
        if io.exists(&self.timeindex_path) {
            io.sync_file(&self.timeindex_path)?;
        }
        Ok(())
    }
}
