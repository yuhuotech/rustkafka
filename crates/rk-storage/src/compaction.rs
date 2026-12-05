use std::collections::HashMap;
use std::path::Path;

use bytes::Bytes;
use rk_common::{Offset, RkResult, TimestampMs};
use rk_protocol::{
    Record, RecordBatchBuilder, decode_batch_records, parse_batch_header, split_raw_batches,
};

use crate::io::StorageIo;
use crate::segment::Segment;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionStats {
    pub segments_cleaned: usize,
    pub records_in: usize,
    pub records_out: usize,
    pub tombstones_removed: usize,
}

/// Runs Kafka-compatible Log Compaction across sealed segments:
/// keeps the latest record per key, preserves live tombstones within `delete_retention_ms`,
/// preserves transactional control batches, and atomically replaces compacted segments.
pub fn compact_sealed_segments(
    dir: &Path,
    sealed_segments: &mut [Segment],
    now_ms: TimestampMs,
    delete_retention_ms: i64,
    io: &dyn StorageIo,
) -> RkResult<CompactionStats> {
    if sealed_segments.is_empty() {
        return Ok(CompactionStats {
            segments_cleaned: 0,
            records_in: 0,
            records_out: 0,
            tombstones_removed: 0,
        });
    }

    // Pass 1: Build key -> highest offset map across all sealed segments.
    let mut latest_key_offset: HashMap<Bytes, Offset> = HashMap::new();
    for seg in sealed_segments.iter() {
        let raw = Bytes::from(io.read_all(&seg.log_path)?);
        for (hdr, frame) in split_raw_batches(raw)? {
            if hdr.is_control() {
                continue;
            }
            let (_, records) = decode_batch_records(&frame)?;
            for rec in records {
                if let Some(key) = rec.key {
                    let abs_offset = hdr.base_offset + i64::from(rec.offset_delta);
                    latest_key_offset.insert(key, abs_offset);
                }
            }
        }
    }

    let mut stats = CompactionStats {
        segments_cleaned: 0,
        records_in: 0,
        records_out: 0,
        tombstones_removed: 0,
    };

    // Pass 2: Rewrite each sealed segment retaining only live keys, unexpired tombstones & control batches.
    for seg in sealed_segments.iter_mut() {
        let raw = Bytes::from(io.read_all(&seg.log_path)?);
        let batches = split_raw_batches(raw)?;
        let tmp_log = seg.log_path.with_extension("log.cleaned");
        let mut kept_batches = Vec::new();

        for (hdr, frame) in batches {
            if hdr.is_control() {
                kept_batches.push((hdr, frame));
                continue;
            }
            let (_, records) = decode_batch_records(&frame)?;
            stats.records_in += records.len();
            let mut kept_records: Vec<Record> = Vec::new();
            for rec in records {
                let abs_offset = hdr.base_offset + i64::from(rec.offset_delta);
                let rec_ts = hdr.base_timestamp + rec.timestamp_delta;
                let keep = match &rec.key {
                    None => true,
                    Some(k) => {
                        let is_latest = latest_key_offset.get(k) == Some(&abs_offset);
                        if !is_latest {
                            false
                        } else if rec.value.is_none()
                            && delete_retention_ms >= 0
                            && now_ms.saturating_sub(rec_ts) >= delete_retention_ms
                        {
                            stats.tombstones_removed += 1;
                            false
                        } else {
                            true
                        }
                    }
                };
                if keep {
                    kept_records.push(rec);
                }
            }
            if kept_records.is_empty() {
                continue;
            }
            stats.records_out += kept_records.len();
            let first_offset = hdr.base_offset + i64::from(kept_records[0].offset_delta);
            let mut builder = RecordBatchBuilder::new(first_offset, hdr.base_timestamp);
            builder.partition_leader_epoch = hdr.partition_leader_epoch;
            builder.compression = hdr.compression()?;
            builder.producer_id = hdr.producer_id;
            builder.producer_epoch = hdr.producer_epoch;
            builder.base_sequence = hdr.base_sequence;
            builder.is_transactional = hdr.is_transactional();
            for mut r in kept_records {
                let abs_off = hdr.base_offset + i64::from(r.offset_delta);
                r.offset_delta = (abs_off - first_offset) as i32;
                builder.records.push(r);
            }
            let rebuilt = builder.build()?;
            let rebuilt_hdr = parse_batch_header(&rebuilt)?;
            kept_batches.push((rebuilt_hdr, rebuilt));
        }

        let mut combined = Vec::new();
        for (_, b) in &kept_batches {
            combined.extend_from_slice(b);
        }
        io.write_all_overwrite(&tmp_log, &combined)?;
        io.rename(&tmp_log, &seg.log_path)?;
        *seg = Segment::open_and_recover(dir, seg.base_offset, io)?;
        stats.segments_cleaned += 1;
    }

    Ok(stats)
}
