//! RecordBatch v2 header parsing, zero-decompression patching, and batch splitting.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rk_common::{
    ErrorCode, LeaderEpoch, Offset, ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs,
};

use super::{
    ATTR_CONTROL_MASK, ATTR_TIMESTAMP_TYPE_MASK, ATTR_TRANSACTIONAL_MASK, RECORD_BATCH_HEADER_LEN,
    RECORD_BATCH_MAGIC_V2,
};
use crate::compression::CompressionType;

/// Parsed 61-byte RecordBatch v2 header metadata (without decompressing records).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordBatchHeader {
    pub base_offset: Offset,
    pub batch_length: i32,
    pub partition_leader_epoch: LeaderEpoch,
    pub magic: i8,
    pub crc: u32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: TimestampMs,
    pub max_timestamp: TimestampMs,
    pub producer_id: ProducerId,
    pub producer_epoch: ProducerEpoch,
    pub base_sequence: i32,
    pub records_count: i32,
}

impl RecordBatchHeader {
    pub fn compression(&self) -> RkResult<CompressionType> {
        CompressionType::from_attributes(self.attributes)
    }

    pub fn is_log_append_time(&self) -> bool {
        (self.attributes & ATTR_TIMESTAMP_TYPE_MASK) != 0
    }

    pub fn is_transactional(&self) -> bool {
        (self.attributes & ATTR_TRANSACTIONAL_MASK) != 0
    }

    pub fn is_control(&self) -> bool {
        (self.attributes & ATTR_CONTROL_MASK) != 0
    }

    pub fn last_offset(&self) -> Offset {
        self.base_offset + i64::from(self.last_offset_delta)
    }

    pub fn next_offset(&self) -> Offset {
        self.last_offset() + 1
    }

    pub fn total_frame_len(&self) -> usize {
        12 + (self.batch_length as usize)
    }
}

/// Parses the 61-byte header of a single RecordBatch v2 frame and validates CRC32C.
pub fn parse_batch_header(raw: &[u8]) -> RkResult<RecordBatchHeader> {
    parse_batch_header_inner(raw, true)
}

/// Fast-path O(1) header parse for already-validated stored segments (skips redundant CRC32C).
pub fn parse_batch_header_unchecked(raw: &[u8]) -> RkResult<RecordBatchHeader> {
    parse_batch_header_inner(raw, false)
}

fn parse_batch_header_inner(raw: &[u8], verify_crc: bool) -> RkResult<RecordBatchHeader> {
    if raw.len() < RECORD_BATCH_HEADER_LEN {
        return Err(RkError::CorruptData(format!(
            "record batch shorter than {RECORD_BATCH_HEADER_LEN} bytes: {}",
            raw.len()
        )));
    }
    let mut cur = raw;
    let base_offset = cur.get_i64();
    let batch_length = cur.get_i32();
    if batch_length < (RECORD_BATCH_HEADER_LEN as i32 - 12) {
        return Err(RkError::CorruptData(format!(
            "invalid batch_length: {batch_length}"
        )));
    }
    let total_len = 12 + batch_length as usize;
    if raw.len() < total_len {
        return Err(RkError::CorruptData(format!(
            "truncated record batch: expected {total_len}, have {}",
            raw.len()
        )));
    }
    let partition_leader_epoch = cur.get_i32();
    let magic = cur.get_i8();
    if magic != RECORD_BATCH_MAGIC_V2 {
        return Err(RkError::kafka(
            ErrorCode::UnsupportedForMessageFormat,
            format!("unsupported record batch magic byte: {magic}"),
        ));
    }
    let crc = cur.get_u32();
    if verify_crc {
        let computed_crc = crc32c::crc32c(&raw[21..total_len]);
        if crc != computed_crc {
            return Err(RkError::CorruptData(format!(
                "CRC32C mismatch: header={crc:#x}, computed={computed_crc:#x}"
            )));
        }
    }
    let attributes = cur.get_i16();
    let last_offset_delta = cur.get_i32();
    let base_timestamp = cur.get_i64();
    let max_timestamp = cur.get_i64();
    let producer_id = cur.get_i64();
    let producer_epoch = cur.get_i16();
    let base_sequence = cur.get_i32();
    let records_count = cur.get_i32();

    if records_count <= 0 {
        return Err(RkError::CorruptData(format!(
            "record batch must have positive records_count, got {records_count}"
        )));
    }
    if last_offset_delta < 0 {
        return Err(RkError::CorruptData(format!(
            "record batch must have non-negative last_offset_delta, got {last_offset_delta}"
        )));
    }
    if base_offset
        .checked_add(i64::from(last_offset_delta))
        .and_then(|last| last.checked_add(1))
        .is_none()
    {
        return Err(RkError::CorruptData(format!(
            "record batch offset overflow: base={base_offset}, last_offset_delta={last_offset_delta}"
        )));
    }
    let payload_len = total_len - RECORD_BATCH_HEADER_LEN;
    if payload_len == 0 {
        return Err(RkError::CorruptData(
            "record batch has positive records_count but empty payload".into(),
        ));
    }
    let codec = CompressionType::from_attributes(attributes)?;
    if codec == CompressionType::None && (records_count as usize) > payload_len {
        return Err(RkError::CorruptData(format!(
            "uncompressed record batch claims {records_count} records in {payload_len} bytes"
        )));
    }

    Ok(RecordBatchHeader {
        base_offset,
        batch_length,
        partition_leader_epoch,
        magic,
        crc,
        attributes,
        last_offset_delta,
        base_timestamp,
        max_timestamp,
        producer_id,
        producer_epoch,
        base_sequence,
        records_count,
    })
}

/// Patches `base_offset`, `leader_epoch`, and optional `LogAppendTime` on an already
/// CRC32C-validated RecordBatch v2 frame, mutating in-place with zero copy when uniquely owned.
pub fn patch_validated_batch(
    mut header: RecordBatchHeader,
    raw: Bytes,
    new_base_offset: Offset,
    new_leader_epoch: LeaderEpoch,
    log_append_time: Option<TimestampMs>,
) -> RkResult<(RecordBatchHeader, Bytes)> {
    if header.batch_length < (RECORD_BATCH_HEADER_LEN as i32 - 12) {
        return Err(RkError::CorruptData(format!(
            "invalid batch_length in header: {}",
            header.batch_length
        )));
    }
    let total_len = header.total_frame_len();
    if raw.len() < total_len {
        return Err(RkError::CorruptData(format!(
            "truncated record batch buffer: expected {total_len} bytes, got {}",
            raw.len()
        )));
    }

    let mut patched = match raw.try_into_mut() {
        Ok(mut bm) => {
            bm.truncate(total_len);
            bm
        }
        Err(shared) => {
            let mut bm = BytesMut::with_capacity(total_len);
            bm.put_slice(&shared[..total_len]);
            bm
        }
    };

    // Bytes 0..8 = base_offset, 12..16 = leader_epoch (both outside CRC32C range 21..)
    patched[0..8].copy_from_slice(&new_base_offset.to_be_bytes());
    patched[12..16].copy_from_slice(&new_leader_epoch.to_be_bytes());
    header.base_offset = new_base_offset;
    header.partition_leader_epoch = new_leader_epoch;

    if let Some(append_ts) = log_append_time {
        header.attributes |= ATTR_TIMESTAMP_TYPE_MASK;
        header.base_timestamp = append_ts;
        header.max_timestamp = append_ts;
        patched[21..23].copy_from_slice(&header.attributes.to_be_bytes());
        patched[27..35].copy_from_slice(&append_ts.to_be_bytes());
        patched[35..43].copy_from_slice(&append_ts.to_be_bytes());
        let new_crc = crc32c::crc32c(&patched[21..total_len]);
        patched[17..21].copy_from_slice(&new_crc.to_be_bytes());
        header.crc = new_crc;
    }

    Ok((header, patched.freeze()))
}

/// Zero-decompression fast path: validates CRC32C and patches `base_offset`, `leader_epoch`,
/// and optionally `LogAppendTime` directly on the raw wire frame.
pub fn validate_and_patch_batch(
    raw: &[u8],
    new_base_offset: Offset,
    new_leader_epoch: LeaderEpoch,
    log_append_time: Option<TimestampMs>,
) -> RkResult<(RecordBatchHeader, Bytes)> {
    let header = parse_batch_header(raw)?;
    let total_len = header.total_frame_len();
    patch_validated_batch(
        header,
        Bytes::copy_from_slice(&raw[..total_len]),
        new_base_offset,
        new_leader_epoch,
        log_append_time,
    )
}

/// Splits a buffer containing one or more concatenated RecordBatch v2 frames into validated slices.
pub fn split_raw_batches(mut data: Bytes) -> RkResult<Vec<(RecordBatchHeader, Bytes)>> {
    let mut batches = Vec::new();
    while !data.is_empty() {
        let header = parse_batch_header(&data)?;
        let len = header.total_frame_len();
        let frame = data.split_to(len);
        batches.push((header, frame));
    }
    Ok(batches)
}
