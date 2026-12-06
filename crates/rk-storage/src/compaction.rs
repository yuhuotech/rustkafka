use std::collections::HashMap;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use rk_common::{NO_PRODUCER_ID, Offset, RkResult, TimestampMs};
use rk_protocol::{
    Record, RecordBatchBuilder, decode_batch_records, parse_batch_header, split_raw_batches,
};

use crate::index::TxnIndex;
use crate::io::StorageIo;
use crate::segment::Segment;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionStats {
    pub segments_cleaned: usize,
    pub records_in: usize,
    pub records_out: usize,
    pub tombstones_removed: usize,
}

#[derive(Debug, Clone)]
pub struct SealedSegmentCompactInput {
    pub base_offset: Offset,
    pub log_path: PathBuf,
    pub txn_index: TxnIndex,
}

#[derive(Debug, Clone)]
pub struct StagedCompactedSegment {
    pub base_offset: Offset,
    pub tmp_log_path: PathBuf,
    pub is_empty: bool,
}

#[derive(Debug, Clone)]
pub struct StagedCompaction {
    pub stats: CompactionStats,
    pub segments: Vec<StagedCompactedSegment>,
}

/// Runs Kafka-compatible Log Compaction into `.log.cleaned` staging files without touching
/// live `.log` files or holding any partition lock. On error, removes all staging files.
pub fn prepare_compaction(
    sealed_inputs: &[SealedSegmentCompactInput],
    now_ms: TimestampMs,
    delete_retention_ms: i64,
    io: &dyn StorageIo,
) -> RkResult<StagedCompaction> {
    if sealed_inputs.is_empty() {
        return Ok(StagedCompaction {
            stats: CompactionStats {
                segments_cleaned: 0,
                records_in: 0,
                records_out: 0,
                tombstones_removed: 0,
            },
            segments: Vec::new(),
        });
    }

    // Pass 1: Build key -> highest committed offset map across all sealed segments.
    let mut latest_key_offset: HashMap<Bytes, Offset> = HashMap::new();
    for seg in sealed_inputs {
        let raw = Bytes::from(io.read_all(&seg.log_path)?);
        for (hdr, frame) in split_raw_batches(raw)? {
            if hdr.is_control() {
                continue;
            }
            if hdr.is_transactional()
                && hdr.producer_id != NO_PRODUCER_ID
                && seg.txn_index.is_aborted(hdr.producer_id, hdr.base_offset)
            {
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
    let mut staged = Vec::with_capacity(sealed_inputs.len());

    // Pass 2: Stage cleaned bytes to `.log.cleaned` for each sealed segment.
    for seg in sealed_inputs {
        let res: RkResult<StagedCompactedSegment> = (|| {
            let raw = Bytes::from(io.read_all(&seg.log_path)?);
            let batches = split_raw_batches(raw)?;
            let tmp_log = seg.log_path.with_extension("log.cleaned");
            let mut kept_batches = Vec::new();

            for (hdr, frame) in batches {
                if hdr.is_control() {
                    kept_batches.push((hdr, frame));
                    continue;
                }
                if hdr.is_transactional()
                    && hdr.producer_id != NO_PRODUCER_ID
                    && seg.txn_index.is_aborted(hdr.producer_id, hdr.base_offset)
                {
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
            let is_empty = combined.is_empty();
            if !is_empty {
                io.write_all_overwrite(&tmp_log, &combined)?;
            }
            stats.segments_cleaned += 1;
            Ok(StagedCompactedSegment {
                base_offset: seg.base_offset,
                tmp_log_path: tmp_log,
                is_empty,
            })
        })();

        match res {
            Ok(s) => staged.push(s),
            Err(e) => {
                for prev in &staged {
                    let _ = io.remove_file(&prev.tmp_log_path);
                }
                let _ = io.remove_file(&seg.log_path.with_extension("log.cleaned"));
                return Err(e);
            }
        }
    }

    Ok(StagedCompaction {
        stats,
        segments: staged,
    })
}

/// Runs Kafka-compatible Log Compaction across sealed segments in place.
/// Keeps all segments intact if staging fails before any rename occurs.
pub fn compact_sealed_segments(
    dir: &Path,
    sealed_segments: &mut [Segment],
    now_ms: TimestampMs,
    delete_retention_ms: i64,
    io: &dyn StorageIo,
) -> RkResult<CompactionStats> {
    let inputs: Vec<SealedSegmentCompactInput> = sealed_segments
        .iter()
        .map(|s| SealedSegmentCompactInput {
            base_offset: s.base_offset,
            log_path: s.log_path.clone(),
            txn_index: s.txn_index.clone(),
        })
        .collect();
    let staged = prepare_compaction(&inputs, now_ms, delete_retention_ms, io)?;
    for (seg, st) in sealed_segments.iter_mut().zip(staged.segments) {
        if st.is_empty {
            io.write_all_overwrite(&seg.log_path, &[])?;
        } else {
            io.rename(&st.tmp_log_path, &seg.log_path)?;
        }
        io.sync_dir(dir)?;
        *seg = Segment::open_and_recover_with_policy(dir, seg.base_offset, io, false)?;
    }
    Ok(staged.stats)
}
