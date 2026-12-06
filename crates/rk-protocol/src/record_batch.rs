use bytes::{Buf, BufMut, Bytes, BytesMut};
use rk_common::{
    ErrorCode, LeaderEpoch, NO_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Offset,
    ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs,
};

use crate::compression::{CompressionType, compress, decompress};
use crate::wire::{read_varint, read_varlong, write_varint, write_varlong};

/// Fixed RecordBatch v2 header length in bytes (offsets 0..61).
pub const RECORD_BATCH_HEADER_LEN: usize = 61;
pub const RECORD_BATCH_MAGIC_V0: i8 = 0;
pub const RECORD_BATCH_MAGIC_V1: i8 = 1;
pub const RECORD_BATCH_MAGIC_V2: i8 = 2;

const ATTR_TIMESTAMP_TYPE_MASK: i16 = 1 << 3;
const ATTR_TRANSACTIONAL_MASK: i16 = 1 << 4;
const ATTR_CONTROL_MASK: i16 = 1 << 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordHeader {
    pub key: String,
    pub value: Option<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset_delta: i32,
    pub timestamp_delta: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<RecordHeader>,
}

impl Record {
    pub fn new(key: Option<Bytes>, value: Option<Bytes>) -> Self {
        Self {
            offset_delta: 0,
            timestamp_delta: 0,
            key,
            value,
            headers: Vec::new(),
        }
    }
}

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
    let total_len = header.total_frame_len();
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

/// Decoded legacy Kafka MessageSet v0 (Kafka 0.8–0.9) or v1 (Kafka 0.10) record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyMessage {
    pub offset: Offset,
    pub timestamp: TimestampMs,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
}

/// Inspects the magic byte at offset 16 of a Kafka records payload (shared across v0, v1, and v2).
pub fn inspect_records_magic(raw: &[u8]) -> RkResult<i8> {
    if raw.len() < 17 {
        return Err(RkError::CorruptData(format!(
            "records payload too short to contain magic byte: {} bytes",
            raw.len()
        )));
    }
    Ok(raw[16] as i8)
}

fn encode_single_legacy_entry(
    out: &mut BytesMut,
    offset: Offset,
    magic: i8,
    attributes: i8,
    timestamp: TimestampMs,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
) -> RkResult<()> {
    if magic != RECORD_BATCH_MAGIC_V0 && magic != RECORD_BATCH_MAGIC_V1 {
        return Err(RkError::kafka(
            ErrorCode::UnsupportedForMessageFormat,
            format!("legacy message set only supports magic 0 or 1, got {magic}"),
        ));
    }
    let mut body = BytesMut::new();
    body.put_i8(magic);
    body.put_i8(attributes);
    if magic == RECORD_BATCH_MAGIC_V1 {
        body.put_i64(timestamp);
    }
    match key {
        None => body.put_i32(-1),
        Some(k) => {
            body.put_i32(k.len() as i32);
            body.put_slice(k);
        }
    }
    match value {
        None => body.put_i32(-1),
        Some(v) => {
            body.put_i32(v.len() as i32);
            body.put_slice(v);
        }
    }
    let crc = crc32fast::hash(&body);
    let msg_size = (4 + body.len()) as i32;
    out.put_i64(offset);
    out.put_i32(msg_size);
    out.put_u32(crc);
    out.put_slice(&body);
    Ok(())
}

/// Builds a wire-valid Kafka MessageSet v0 or v1 (optionally wrapped with gzip/snappy/lz4).
pub fn build_legacy_message_set(
    magic: i8,
    compression: CompressionType,
    messages: &[LegacyMessage],
) -> RkResult<Bytes> {
    if messages.is_empty() {
        return Err(RkError::Protocol("cannot build empty legacy MessageSet".into()));
    }
    if compression == CompressionType::Zstd {
        return Err(RkError::kafka(
            ErrorCode::UnsupportedForMessageFormat,
            "zstd compression is only supported in RecordBatch v2",
        ));
    }
    let mut inner = BytesMut::new();
    for msg in messages {
        encode_single_legacy_entry(
            &mut inner,
            msg.offset,
            magic,
            0,
            msg.timestamp,
            msg.key.as_deref(),
            msg.value.as_deref(),
        )?;
    }
    if compression == CompressionType::None {
        return Ok(inner.freeze());
    }
    let compressed = compress(compression, &inner)?;
    let last_offset = messages.last().map(|m| m.offset).unwrap_or(0);
    let max_ts = messages.iter().map(|m| m.timestamp).max().unwrap_or(0);
    let attrs = (compression as i8) & 0x07;
    let mut wrapped = BytesMut::new();
    encode_single_legacy_entry(
        &mut wrapped,
        last_offset,
        magic,
        attrs,
        max_ts,
        None,
        Some(&compressed),
    )?;
    Ok(wrapped.freeze())
}

/// Decodes a Kafka MessageSet v0/v1 buffer, validating IEEE CRC32 and decompressing nested wrappers.
pub fn decode_legacy_message_set(raw: &[u8]) -> RkResult<(i8, CompressionType, Vec<LegacyMessage>)> {
    decode_legacy_inner(raw, 0)
}

fn decode_legacy_inner(raw: &[u8], depth: u8) -> RkResult<(i8, CompressionType, Vec<LegacyMessage>)> {
    if depth > 2 {
        return Err(RkError::CorruptData(
            "excessive nested compression depth in legacy MessageSet".into(),
        ));
    }
    let mut cur = raw;
    let mut out = Vec::new();
    let mut detected_magic = RECORD_BATCH_MAGIC_V0;
    let mut detected_codec = CompressionType::None;

    while cur.remaining() >= 12 {
        let offset = cur.get_i64();
        let msg_size = cur.get_i32();
        if msg_size < 6 {
            return Err(RkError::CorruptData(format!(
                "invalid legacy message_size {msg_size}"
            )));
        }
        let msg_len = msg_size as usize;
        if cur.remaining() < msg_len {
            // Kafka allows trailing partial message in Fetch responses; reject if zero complete records.
            if out.is_empty() {
                return Err(RkError::CorruptData(format!(
                    "truncated legacy message: need {msg_len}, have {}",
                    cur.remaining()
                )));
            }
            break;
        }
        let msg_slice = &cur[..msg_len];
        cur.advance(msg_len);

        let expected_crc = u32::from_be_bytes([msg_slice[0], msg_slice[1], msg_slice[2], msg_slice[3]]);
        let body = &msg_slice[4..];
        let actual_crc = crc32fast::hash(body);
        if expected_crc != actual_crc {
            return Err(RkError::CorruptData(format!(
                "legacy MessageSet CRC32 mismatch: header={expected_crc:#x}, computed={actual_crc:#x}"
            )));
        }

        let mut b = body;
        let magic = b.get_i8();
        if magic != RECORD_BATCH_MAGIC_V0 && magic != RECORD_BATCH_MAGIC_V1 {
            return Err(RkError::kafka(
                ErrorCode::UnsupportedForMessageFormat,
                format!("unexpected magic {magic} inside legacy MessageSet"),
            ));
        }
        detected_magic = detected_magic.max(magic);
        let attrs = b.get_i8();
        let codec = CompressionType::from_attributes(i16::from(attrs))?;
        if codec == CompressionType::Zstd {
            return Err(RkError::kafka(
                ErrorCode::UnsupportedForMessageFormat,
                "zstd is not valid in legacy MessageSet v0/v1",
            ));
        }
        let timestamp = if magic == RECORD_BATCH_MAGIC_V1 {
            if b.remaining() < 8 {
                return Err(RkError::CorruptData("truncated v1 timestamp".into()));
            }
            b.get_i64()
        } else {
            -1
        };

        if b.remaining() < 4 {
            return Err(RkError::CorruptData("truncated legacy key length".into()));
        }
        let key_len = b.get_i32();
        let key = if key_len < 0 {
            None
        } else {
            let kl = key_len as usize;
            if b.remaining() < kl {
                return Err(RkError::CorruptData("truncated legacy key payload".into()));
            }
            let bytes = Bytes::copy_from_slice(&b[..kl]);
            b.advance(kl);
            Some(bytes)
        };

        if b.remaining() < 4 {
            return Err(RkError::CorruptData("truncated legacy value length".into()));
        }
        let val_len = b.get_i32();
        let value = if val_len < 0 {
            None
        } else {
            let vl = val_len as usize;
            if b.remaining() < vl {
                return Err(RkError::CorruptData("truncated legacy value payload".into()));
            }
            let bytes = Bytes::copy_from_slice(&b[..vl]);
            b.advance(vl);
            Some(bytes)
        };

        if codec != CompressionType::None {
            detected_codec = codec;
            let compressed = value.ok_or_else(|| {
                RkError::CorruptData("compressed legacy wrapper has null value".into())
            })?;
            let decompressed = decompress(codec, &compressed)?;
            let (_, _, mut nested) = decode_legacy_inner(&decompressed, depth + 1)?;
            let is_log_append_time = magic == RECORD_BATCH_MAGIC_V1 && (attrs & 0x08) != 0;
            if is_log_append_time {
                for m in &mut nested {
                    m.timestamp = timestamp;
                }
            }
            out.extend(nested);
        } else {
            out.push(LegacyMessage {
                offset,
                timestamp,
                key,
                value,
            });
        }
    }

    if out.is_empty() {
        return Err(RkError::CorruptData("empty legacy MessageSet".into()));
    }
    Ok((detected_magic, detected_codec, out))
}

/// Normalizes incoming Produce payloads: RecordBatch v2 passes through zero-copy, while
/// legacy MessageSet v0/v1 frames are losslessly up-converted into a standard RecordBatch v2.
pub fn normalize_produce_records(data: Bytes, fallback_timestamp_ms: TimestampMs) -> RkResult<Bytes> {
    if data.is_empty() {
        return Ok(data);
    }
    match inspect_records_magic(&data)? {
        RECORD_BATCH_MAGIC_V2 => Ok(data),
        RECORD_BATCH_MAGIC_V0 | RECORD_BATCH_MAGIC_V1 => {
            let (_, codec, messages) = decode_legacy_message_set(&data)?;
            let base_ts = messages
                .first()
                .map(|m| if m.timestamp >= 0 { m.timestamp } else { fallback_timestamp_ms })
                .unwrap_or(fallback_timestamp_ms);
            let mut builder = RecordBatchBuilder::new(0, base_ts);
            builder.compression = codec;
            for (idx, msg) in messages.into_iter().enumerate() {
                let ts = if msg.timestamp >= 0 {
                    msg.timestamp
                } else {
                    base_ts
                };
                builder.push_full_record(Record {
                    offset_delta: idx as i32,
                    timestamp_delta: ts - base_ts,
                    key: msg.key,
                    value: msg.value,
                    headers: Vec::new(),
                });
            }
            builder.build()
        }
        other => Err(RkError::kafka(
            ErrorCode::UnsupportedForMessageFormat,
            format!("unsupported record batch magic byte: {other}"),
        )),
    }
}

/// Down-converts a stored RecordBatch v2 frame into legacy MessageSet v0 or v1 for Fetch v0–v3.
/// Transactional control batches are omitted per Kafka specification.
pub fn downconvert_v2_to_legacy(v2_frame: &[u8], target_magic: i8) -> RkResult<Bytes> {
    let (hdr, records) = decode_batch_records(v2_frame)?;
    if hdr.is_control() || records.is_empty() {
        return Ok(Bytes::new());
    }
    let legacy_msgs: Vec<LegacyMessage> = records
        .into_iter()
        .map(|rec| LegacyMessage {
            offset: hdr.base_offset.saturating_add(i64::from(rec.offset_delta)),
            timestamp: if hdr.is_log_append_time() {
                hdr.max_timestamp
            } else {
                hdr.base_timestamp.saturating_add(rec.timestamp_delta)
            },
            key: rec.key,
            value: rec.value,
        })
        .collect();
    build_legacy_message_set(target_magic, CompressionType::None, &legacy_msgs)
}

#[derive(Debug, Clone)]
pub struct RecordBatchBuilder {
    pub base_offset: Offset,
    pub partition_leader_epoch: LeaderEpoch,
    pub compression: CompressionType,
    pub is_log_append_time: bool,
    pub base_timestamp: TimestampMs,
    pub producer_id: ProducerId,
    pub producer_epoch: ProducerEpoch,
    pub base_sequence: i32,
    pub is_transactional: bool,
    pub is_control: bool,
    pub records: Vec<Record>,
}

impl RecordBatchBuilder {
    pub fn new(base_offset: Offset, base_timestamp: TimestampMs) -> Self {
        Self {
            base_offset,
            partition_leader_epoch: NO_EPOCH,
            compression: CompressionType::None,
            is_log_append_time: false,
            base_timestamp,
            producer_id: NO_PRODUCER_ID,
            producer_epoch: NO_PRODUCER_EPOCH,
            base_sequence: NO_SEQUENCE,
            is_transactional: false,
            is_control: false,
            records: Vec::new(),
        }
    }

    pub fn push_record(&mut self, key: Option<Bytes>, value: Option<Bytes>) -> &mut Self {
        let delta = self.records.len() as i32;
        self.records.push(Record {
            offset_delta: delta,
            timestamp_delta: 0,
            key,
            value,
            headers: Vec::new(),
        });
        self
    }

    pub fn push_full_record(&mut self, mut record: Record) -> &mut Self {
        record.offset_delta = self.records.len() as i32;
        self.records.push(record);
        self
    }

    pub fn build(self) -> RkResult<Bytes> {
        if self.records.is_empty() {
            return Err(RkError::Protocol("cannot build empty RecordBatch".into()));
        }
        let mut raw_records = BytesMut::new();
        let mut max_ts = self.base_timestamp;
        let last_offset_delta = self.records.last().map(|r| r.offset_delta).unwrap_or(0);

        for rec in &self.records {
            max_ts = max_ts.max(self.base_timestamp.saturating_add(rec.timestamp_delta));
            let mut rbuf = BytesMut::new();
            rbuf.put_i8(0); // attributes
            write_varlong(&mut rbuf, rec.timestamp_delta);
            write_varint(&mut rbuf, rec.offset_delta);
            match &rec.key {
                None => write_varint(&mut rbuf, -1),
                Some(k) => {
                    write_varint(&mut rbuf, k.len() as i32);
                    rbuf.put_slice(k);
                }
            }
            match &rec.value {
                None => write_varint(&mut rbuf, -1),
                Some(v) => {
                    write_varint(&mut rbuf, v.len() as i32);
                    rbuf.put_slice(v);
                }
            }
            write_varint(&mut rbuf, rec.headers.len() as i32);
            for h in &rec.headers {
                write_varint(&mut rbuf, h.key.len() as i32);
                rbuf.put_slice(h.key.as_bytes());
                match &h.value {
                    None => write_varint(&mut rbuf, -1),
                    Some(hv) => {
                        write_varint(&mut rbuf, hv.len() as i32);
                        rbuf.put_slice(hv);
                    }
                }
            }
            write_varint(&mut raw_records, rbuf.len() as i32);
            raw_records.put_slice(&rbuf);
        }

        let compressed_records = compress(self.compression, &raw_records)?;
        let mut attributes = (self.compression as i16) & 0x07;
        if self.is_log_append_time {
            attributes |= ATTR_TIMESTAMP_TYPE_MASK;
        }
        if self.is_transactional {
            attributes |= ATTR_TRANSACTIONAL_MASK;
        }
        if self.is_control {
            attributes |= ATTR_CONTROL_MASK;
        }

        let batch_length = i32::try_from(RECORD_BATCH_HEADER_LEN - 12 + compressed_records.len())
            .map_err(|_| RkError::Protocol("record batch exceeds i32::MAX bytes".into()))?;
        let mut out = BytesMut::with_capacity(12 + batch_length as usize);
        out.put_i64(self.base_offset);
        out.put_i32(batch_length);
        out.put_i32(self.partition_leader_epoch);
        out.put_i8(RECORD_BATCH_MAGIC_V2);
        out.put_u32(0); // CRC placeholder at 17..21
        out.put_i16(attributes);
        out.put_i32(last_offset_delta);
        out.put_i64(self.base_timestamp);
        out.put_i64(max_ts);
        out.put_i64(self.producer_id);
        out.put_i16(self.producer_epoch);
        out.put_i32(self.base_sequence);
        out.put_i32(self.records.len() as i32);
        out.put_slice(&compressed_records);

        let crc = crc32c::crc32c(&out[21..]);
        out[17..21].copy_from_slice(&crc.to_be_bytes());
        Ok(out.freeze())
    }
}

/// Decodes all individual records from a validated RecordBatch v2 frame (decompressing if needed).
pub fn decode_batch_records(raw: &[u8]) -> RkResult<(RecordBatchHeader, Vec<Record>)> {
    let header = parse_batch_header(raw)?;
    let total_len = header.total_frame_len();
    let payload = &raw[RECORD_BATCH_HEADER_LEN..total_len];
    let mut plain = decompress(header.compression()?, payload)?;
    let count = header.records_count as usize;
    if count > plain.remaining() {
        return Err(RkError::CorruptData(format!(
            "record batch claims {count} records but decompressed payload is only {} bytes",
            plain.remaining()
        )));
    }
    let mut records = Vec::with_capacity(count.min(4096));

    for _ in 0..count {
        let rec_len = read_varint(&mut plain)?;
        if rec_len < 0 || (rec_len as usize) > plain.remaining() {
            return Err(RkError::CorruptData(format!(
                "invalid record length {rec_len} (remaining {})",
                plain.remaining()
            )));
        }
        let mut rbuf = plain.split_to(rec_len as usize);
        if rbuf.remaining() < 1 {
            return Err(RkError::CorruptData("missing record attributes".into()));
        }
        let _attrs = rbuf.get_i8();
        let timestamp_delta = read_varlong(&mut rbuf)?;
        let offset_delta = read_varint(&mut rbuf)?;
        let key_len = read_varint(&mut rbuf)?;
        let key = if key_len < 0 {
            None
        } else {
            let kl = key_len as usize;
            if rbuf.remaining() < kl {
                return Err(RkError::CorruptData("truncated record key".into()));
            }
            Some(rbuf.split_to(kl))
        };
        let val_len = read_varint(&mut rbuf)?;
        let value = if val_len < 0 {
            None
        } else {
            let vl = val_len as usize;
            if rbuf.remaining() < vl {
                return Err(RkError::CorruptData("truncated record value".into()));
            }
            Some(rbuf.split_to(vl))
        };
        let header_count = read_varint(&mut rbuf)?;
        if header_count < 0 {
            return Err(RkError::CorruptData("negative header count".into()));
        }
        let mut headers = Vec::with_capacity((header_count as usize).min(128));
        for _ in 0..header_count {
            let hk_len = read_varint(&mut rbuf)?;
            if hk_len < 0 || (hk_len as usize) > rbuf.remaining() {
                return Err(RkError::CorruptData("invalid header key length".into()));
            }
            let hk_bytes = rbuf.split_to(hk_len as usize);
            let hk = String::from_utf8(hk_bytes.to_vec())
                .map_err(|e| RkError::CorruptData(format!("invalid header key utf8: {e}")))?;
            let hv_len = read_varint(&mut rbuf)?;
            let hv = if hv_len < 0 {
                None
            } else {
                let l = hv_len as usize;
                if rbuf.remaining() < l {
                    return Err(RkError::CorruptData("truncated header value".into()));
                }
                Some(rbuf.split_to(l))
            };
            headers.push(RecordHeader { key: hk, value: hv });
        }
        if !rbuf.is_empty() {
            return Err(RkError::CorruptData(format!(
                "trailing {} unparsed bytes inside record",
                rbuf.remaining()
            )));
        }
        records.push(Record {
            offset_delta,
            timestamp_delta,
            key,
            value,
            headers,
        });
    }
    if !plain.is_empty() {
        return Err(RkError::CorruptData(format!(
            "trailing {} unparsed bytes after {} records in batch",
            plain.remaining(),
            count
        )));
    }

    Ok((header, records))
}

/// Builds a Kafka transactional control batch (Commit = 1, Abort = 0) per KIP-98.
pub fn build_txn_control_batch(
    base_offset: Offset,
    leader_epoch: LeaderEpoch,
    timestamp: TimestampMs,
    producer_id: ProducerId,
    producer_epoch: ProducerEpoch,
    coordinator_epoch: i32,
    is_commit: bool,
) -> RkResult<Bytes> {
    let mut key = BytesMut::with_capacity(4);
    key.put_i16(0); // ControlRecordKey version = 0
    key.put_i16(if is_commit { 1 } else { 0 }); // 0=ABORT, 1=COMMIT

    let mut val = BytesMut::with_capacity(6);
    val.put_i16(0); // EndTransactionMarker version = 0
    val.put_i32(coordinator_epoch);

    let mut builder = RecordBatchBuilder::new(base_offset, timestamp);
    builder.partition_leader_epoch = leader_epoch;
    builder.producer_id = producer_id;
    builder.producer_epoch = producer_epoch;
    builder.is_transactional = true;
    builder.is_control = true;
    builder.push_record(Some(key.freeze()), Some(val.freeze()));
    builder.build()
}

/// Parses control record type (`Some(true)` = COMMIT, `Some(false)` = ABORT).
pub fn parse_control_batch_is_commit(raw: &[u8]) -> RkResult<Option<bool>> {
    let (hdr, records) = decode_batch_records(raw)?;
    if !hdr.is_control() || records.is_empty() {
        return Ok(None);
    }
    let Some(key) = &records[0].key else {
        return Ok(None);
    };
    if key.len() < 4 {
        return Err(RkError::CorruptData("short control record key".into()));
    }
    let control_type = i16::from_be_bytes([key[2], key[3]]);
    match control_type {
        0 => Ok(Some(false)),
        1 => Ok(Some(true)),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_patch_and_decode_all_compressions() {
        for codec in [
            CompressionType::None,
            CompressionType::Gzip,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let mut builder = RecordBatchBuilder::new(0, 1_700_000_000_000);
            builder.compression = codec;
            builder.producer_id = 42;
            builder.producer_epoch = 3;
            builder.base_sequence = 7;
            builder.push_full_record(Record {
                offset_delta: 0,
                timestamp_delta: 0,
                key: Some(Bytes::from_static(b"k1")),
                value: Some(Bytes::from_static(b"hello-world")),
                headers: vec![RecordHeader {
                    key: "trace-id".into(),
                    value: Some(Bytes::from_static(b"xyz")),
                }],
            });
            builder.push_record(None, Some(Bytes::from_static(b"second")));
            let raw = builder.build().unwrap();

            // Zero-decompression patch
            let (hdr, patched) = validate_and_patch_batch(&raw, 100, 9, None).unwrap();
            assert_eq!(hdr.base_offset, 100);
            assert_eq!(hdr.last_offset(), 101);
            assert_eq!(hdr.next_offset(), 102);
            assert_eq!(hdr.partition_leader_epoch, 9);
            assert_eq!(hdr.producer_id, 42);
            assert_eq!(hdr.base_sequence, 7);

            // Decode and verify full fidelity
            let (dhdr, recs) = decode_batch_records(&patched).unwrap();
            assert_eq!(dhdr.base_offset, 100);
            assert_eq!(recs.len(), 2);
            assert_eq!(recs[0].key.as_deref(), Some(b"k1".as_slice()));
            assert_eq!(recs[0].value.as_deref(), Some(b"hello-world".as_slice()));
            assert_eq!(recs[0].headers[0].key, "trace-id");
            assert_eq!(recs[1].key, None);
            assert_eq!(recs[1].value.as_deref(), Some(b"second".as_slice()));

            // Patch with LogAppendTime recomputes CRC
            let (lhdr, log_ts_patched) =
                validate_and_patch_batch(&raw, 200, 10, Some(1_700_000_005_000)).unwrap();
            assert!(lhdr.is_log_append_time());
            assert_eq!(lhdr.base_timestamp, 1_700_000_005_000);
            parse_batch_header(&log_ts_patched).unwrap();
        }
    }

    #[test]
    fn control_batch_and_corruption_detection() {
        let commit = build_txn_control_batch(50, 2, 1000, 77, 1, 5, true).unwrap();
        assert_eq!(parse_control_batch_is_commit(&commit).unwrap(), Some(true));
        let abort = build_txn_control_batch(51, 2, 1001, 77, 1, 5, false).unwrap();
        assert_eq!(parse_control_batch_is_commit(&abort).unwrap(), Some(false));

        let mut combined = BytesMut::new();
        combined.put_slice(&commit);
        combined.put_slice(&abort);
        let split = split_raw_batches(combined.freeze()).unwrap();
        assert_eq!(split.len(), 2);
        assert_eq!(split[0].0.base_offset, 50);
        assert_eq!(split[1].0.base_offset, 51);

        // Corrupt a byte inside CRC-protected region
        let mut bad = commit.to_vec();
        let last = bad.len() - 1;
        bad[last] ^= 0xff;
        assert!(parse_batch_header(&bad).is_err());
    }

    #[test]
    fn legacy_message_set_v0_and_v1_upconvert_and_downconvert() {
        let msgs = vec![
            LegacyMessage {
                offset: 0,
                timestamp: 1_700_000_000_100,
                key: Some(Bytes::from_static(b"k0")),
                value: Some(Bytes::from_static(b"val-0")),
            },
            LegacyMessage {
                offset: 1,
                timestamp: 1_700_000_000_250,
                key: None,
                value: Some(Bytes::from_static(b"val-1")),
            },
            LegacyMessage {
                offset: 2,
                timestamp: 1_700_000_000_500,
                key: Some(Bytes::from_static(b"tombstone")),
                value: None,
            },
        ];

        for magic in [RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1] {
            for codec in [
                CompressionType::None,
                CompressionType::Gzip,
                CompressionType::Snappy,
                CompressionType::Lz4,
            ] {
                let legacy_wire = build_legacy_message_set(magic, codec, &msgs).unwrap();
                assert_eq!(inspect_records_magic(&legacy_wire).unwrap(), magic);

                // Up-convert via Produce normalization path
                let normalized = normalize_produce_records(legacy_wire.clone(), 1_700_000_000_000).unwrap();
                let (hdr, patched) = validate_and_patch_batch(&normalized, 42, 3, None).unwrap();
                assert_eq!(hdr.magic, RECORD_BATCH_MAGIC_V2);
                assert_eq!(hdr.records_count, 3);
                assert_eq!(hdr.compression().unwrap(), codec);

                let (_, decoded) = decode_batch_records(&patched).unwrap();
                assert_eq!(decoded.len(), 3);
                assert_eq!(decoded[0].key.as_deref(), Some(b"k0".as_slice()));
                assert_eq!(decoded[0].value.as_deref(), Some(b"val-0".as_slice()));
                assert_eq!(decoded[1].key, None);
                assert_eq!(decoded[2].value, None);
                if magic == RECORD_BATCH_MAGIC_V1 {
                    assert_eq!(hdr.base_timestamp, 1_700_000_000_100);
                    assert_eq!(decoded[1].timestamp_delta, 150);
                    assert_eq!(decoded[2].timestamp_delta, 400);
                }

                // Down-convert back to v0 / v1 for legacy Fetch v0–v3
                let down = downconvert_v2_to_legacy(&patched, magic).unwrap();
                let (dm, _, dmsgs) = decode_legacy_message_set(&down).unwrap();
                assert_eq!(dm, magic);
                assert_eq!(dmsgs.len(), 3);
                assert_eq!(dmsgs[0].offset, 42);
                assert_eq!(dmsgs[1].offset, 43);
                assert_eq!(dmsgs[2].offset, 44);
                assert_eq!(dmsgs[0].value.as_deref(), Some(b"val-0".as_slice()));
                assert_eq!(dmsgs[2].value, None);
                if magic == RECORD_BATCH_MAGIC_V1 {
                    assert_eq!(dmsgs[0].timestamp, 1_700_000_000_100);
                    assert_eq!(dmsgs[2].timestamp, 1_700_000_000_500);
                }
            }
        }

        // Corrupt CRC32 must fail
        let mut corrupted = build_legacy_message_set(RECORD_BATCH_MAGIC_V1, CompressionType::None, &msgs)
            .unwrap()
            .to_vec();
        corrupted[18] ^= 0x55;
        assert!(decode_legacy_message_set(&corrupted).is_err());

        // Control batch down-converts to empty
        let ctrl = build_txn_control_batch(10, 1, 1000, 9, 0, 1, true).unwrap();
        assert!(downconvert_v2_to_legacy(&ctrl, RECORD_BATCH_MAGIC_V1).unwrap().is_empty());

        // Zstd rejected for legacy MessageSet
        assert!(build_legacy_message_set(RECORD_BATCH_MAGIC_V1, CompressionType::Zstd, &msgs).is_err());
    }

    #[test]
    fn malicious_batch_headers_and_log_append_time_downconvert() {
        // 1. 61-byte header with 0 payload bytes and records_count = i32::MAX must fail before OOM
        let mut fake = BytesMut::with_capacity(61);
        fake.put_i64(0);
        fake.put_i32(49); // batch_length = 49 (0 payload bytes)
        fake.put_i32(0);
        fake.put_i8(2);
        fake.put_u32(0); // crc placeholder
        fake.put_i16(0); // attributes
        fake.put_i32(0); // last_offset_delta
        fake.put_i64(1000);
        fake.put_i64(1000);
        fake.put_i64(-1);
        fake.put_i16(-1);
        fake.put_i32(-1);
        fake.put_i32(i32::MAX);
        let crc = crc32c::crc32c(&fake[21..]);
        fake[17..21].copy_from_slice(&crc.to_be_bytes());
        assert!(parse_batch_header(&fake).is_err());
        assert!(decode_batch_records(&fake).is_err());

        // 2. Negative last_offset_delta must be rejected
        let mut b = RecordBatchBuilder::new(0, 1000);
        b.push_record(Some(Bytes::from_static(b"k")), Some(Bytes::from_static(b"v")));
        let mut raw = b.build().unwrap().to_vec();
        raw[23..27].copy_from_slice(&(-5_i32).to_be_bytes());
        let crc2 = crc32c::crc32c(&raw[21..]);
        raw[17..21].copy_from_slice(&crc2.to_be_bytes());
        assert!(parse_batch_header(&raw).is_err());

        // 3. LogAppendTime downconversion must emit header max_timestamp, not base + delta
        let mut b2 = RecordBatchBuilder::new(0, 1000);
        b2.push_full_record(Record {
            offset_delta: 0,
            timestamp_delta: 500,
            key: None,
            value: Some(Bytes::from_static(b"v")),
            headers: vec![],
        });
        let raw2 = b2.build().unwrap();
        let (_, patched) = validate_and_patch_batch(&raw2, 10, 1, Some(99_999)).unwrap();
        let legacy = downconvert_v2_to_legacy(&patched, RECORD_BATCH_MAGIC_V1).unwrap();
        let (_, _, msgs) = decode_legacy_message_set(&legacy).unwrap();
        assert_eq!(msgs[0].timestamp, 99_999);

        // 4. Non-abort/non-commit control type (e.g. type 2) must return Ok(None), not Some(false)
        let mut key = BytesMut::with_capacity(4);
        key.put_i16(0);
        key.put_i16(2); // LEADER_CHANGE
        let mut cb = RecordBatchBuilder::new(0, 1000);
        cb.is_control = true;
        cb.push_record(Some(key.freeze()), Some(Bytes::from_static(b"\x00\x00")));
        let ctrl_raw = cb.build().unwrap();
        assert_eq!(parse_control_batch_is_commit(&ctrl_raw).unwrap(), None);
    }
}
