use std::collections::HashMap;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use rk_common::{NO_PRODUCER_ID, Offset, RkResult, TimestampMs};
use rk_protocol::{
    Record, RecordBatchBuilder, decode_batch_records, parse_batch_header, split_raw_batches,
};

use crate::index::{AbortedTxn, TxnIndex};
use crate::io::StorageIo;
use crate::segment::Segment;

fn is_batch_aborted(aborted_txns: &[AbortedTxn], producer_id: i64, base_offset: Offset) -> bool {
    aborted_txns.iter().any(|a| {
        a.producer_id == producer_id
            && base_offset >= a.first_offset
            && base_offset <= a.last_offset
    })
}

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
    pub next_offset: Offset,
    pub log_path: PathBuf,
    pub txn_index: TxnIndex,
    pub log_generation: u64,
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
    pub cleaned_up_to_offset: Offset,
    pub earliest_kept_tombstone_ts: Option<TimestampMs>,
    pub aborted_txns_count: usize,
    pub log_generation: u64,
}

/// Runs Kafka-compatible Log Compaction into `.log.cleaned` staging files without touching
/// live `.log` files or holding any partition lock. On error, removes all staging files.
/// Callers must pass only sealed segments strictly below `min(LSO, HW)` along with all known
/// cross-segment `aborted_txns` so uncommitted or cross-segment aborted batches can never
/// displace committed keys.
pub fn prepare_compaction(
    sealed_inputs: &[SealedSegmentCompactInput],
    aborted_txns: &[AbortedTxn],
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
            cleaned_up_to_offset: 0,
            earliest_kept_tombstone_ts: None,
            aborted_txns_count: aborted_txns.len(),
            log_generation: 0,
        });
    }

    let log_generation = sealed_inputs[0].log_generation;
    let cleaned_up_to_offset = sealed_inputs
        .iter()
        .map(|s| s.next_offset)
        .max()
        .unwrap_or(0);

    // Pass 1: Build key -> highest committed offset map across all cleanable sealed segments.
    let mut latest_key_offset: HashMap<Bytes, Offset> = HashMap::new();
    for seg in sealed_inputs {
        let raw = Bytes::from(io.read_all(&seg.log_path)?);
        for (hdr, frame) in split_raw_batches(raw)? {
            if hdr.is_control() {
                continue;
            }
            if hdr.is_transactional()
                && hdr.producer_id != NO_PRODUCER_ID
                && (seg.txn_index.is_aborted(hdr.producer_id, hdr.base_offset)
                    || is_batch_aborted(aborted_txns, hdr.producer_id, hdr.base_offset))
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
    let mut earliest_kept_tombstone_ts: Option<TimestampMs> = None;

    // Pass 2: Stage cleaned bytes to `.log.cleaned` only for sealed segments whose
    // contents actually changed (skipping already-clean segments avoids needless rewrites).
    for seg in sealed_inputs {
        let res: RkResult<Option<StagedCompactedSegment>> = (|| {
            let raw = Bytes::from(io.read_all(&seg.log_path)?);
            let batches = split_raw_batches(raw)?;
            let tmp_log = seg.log_path.with_extension("log.cleaned");
            let mut kept_batches = Vec::new();
            let mut segment_modified = false;

            for (hdr, frame) in batches {
                if hdr.is_control() {
                    kept_batches.push((hdr, frame));
                    continue;
                }
                if hdr.is_transactional()
                    && hdr.producer_id != NO_PRODUCER_ID
                    && (seg.txn_index.is_aborted(hdr.producer_id, hdr.base_offset)
                        || is_batch_aborted(aborted_txns, hdr.producer_id, hdr.base_offset))
                {
                    segment_modified = true;
                    continue;
                }
                let (_, records) = decode_batch_records(&frame)?;
                let batch_in_len = records.len();
                stats.records_in += batch_in_len;
                let mut kept_records: Vec<Record> = Vec::new();
                for rec in records {
                    let abs_offset = hdr.base_offset.saturating_add(i64::from(rec.offset_delta));
                    let rec_ts = if hdr.is_log_append_time() {
                        hdr.max_timestamp
                    } else {
                        hdr.base_timestamp.saturating_add(rec.timestamp_delta)
                    };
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
                        // Only keyed tombstones can expire on future ticks; keyless null-value
                        // records are always kept and must not trigger endless re-compaction.
                        if rec.key.is_some() && rec.value.is_none() {
                            earliest_kept_tombstone_ts = Some(
                                earliest_kept_tombstone_ts
                                    .map_or(rec_ts, |prev| prev.min(rec_ts)),
                            );
                        }
                        kept_records.push(rec);
                    } else {
                        segment_modified = true;
                    }
                }
                if kept_records.is_empty() {
                    continue;
                }
                stats.records_out += kept_records.len();
                if kept_records.len() == batch_in_len {
                    // Preserve original wire batch bytes untouched when every record stays.
                    kept_batches.push((hdr, frame));
                    continue;
                }
                let first_offset = hdr.base_offset.saturating_add(i64::from(kept_records[0].offset_delta));
                let mut builder = RecordBatchBuilder::new(first_offset, hdr.base_timestamp);
                builder.partition_leader_epoch = hdr.partition_leader_epoch;
                builder.compression = hdr.compression()?;
                builder.is_log_append_time = hdr.is_log_append_time();
                builder.producer_id = hdr.producer_id;
                builder.producer_epoch = hdr.producer_epoch;
                // Advance base_sequence by the number of leading records compacted away so
                // ProducerStateManager recovery after restart reconstructs the exact last sequence.
                builder.base_sequence = if hdr.base_sequence >= 0 {
                    let seq_delta = first_offset - hdr.base_offset;
                    (i64::from(hdr.base_sequence) + seq_delta).rem_euclid(i64::from(i32::MAX)) as i32
                } else {
                    hdr.base_sequence
                };
                builder.is_transactional = hdr.is_transactional();
                for mut r in kept_records {
                    let abs_off = hdr.base_offset.saturating_add(i64::from(r.offset_delta));
                    r.offset_delta = (abs_off - first_offset) as i32;
                    builder.records.push(r);
                }
                let rebuilt = builder.build()?;
                let rebuilt_hdr = parse_batch_header(&rebuilt)?;
                kept_batches.push((rebuilt_hdr, rebuilt));
            }

            if !segment_modified {
                return Ok(None);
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
            Ok(Some(StagedCompactedSegment {
                base_offset: seg.base_offset,
                tmp_log_path: tmp_log,
                is_empty,
            }))
        })();

        match res {
            Ok(Some(s)) => staged.push(s),
            Ok(None) => {}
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
        cleaned_up_to_offset,
        earliest_kept_tombstone_ts,
        aborted_txns_count: aborted_txns.len(),
        log_generation,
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
            next_offset: s.next_offset,
            log_path: s.log_path.clone(),
            txn_index: s.txn_index.clone(),
            log_generation: 0,
        })
        .collect();
    let mut all_aborted = Vec::new();
    for s in sealed_segments.iter() {
        all_aborted.extend_from_slice(s.txn_index.entries());
    }
    let staged = prepare_compaction(&inputs, &all_aborted, now_ms, delete_retention_ms, io)?;
    for st in staged.segments {
        let Some(seg) = sealed_segments
            .iter_mut()
            .find(|s| s.base_offset == st.base_offset)
        else {
            let _ = io.remove_file(&st.tmp_log_path);
            continue;
        };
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
