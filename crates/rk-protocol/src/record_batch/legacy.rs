//! Legacy Kafka MessageSet v0/v1 encoding, decoding, and lossless v0/v1 <-> v2 conversion.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rk_common::{ErrorCode, Offset, RkError, RkResult, TimestampMs};

use super::builder::{RecordBatchBuilder, decode_batch_records};
use super::{RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1, RECORD_BATCH_MAGIC_V2, Record};
use crate::compression::{CompressionType, compress, decompress};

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

fn write_i32_opt_bytes(out: &mut BytesMut, data: Option<&[u8]>, kind: &str) -> RkResult<()> {
    match data {
        None => out.put_i32(-1),
        Some(bytes) => {
            let len = i32::try_from(bytes.len())
                .map_err(|_| RkError::Protocol(format!("legacy {kind} exceeds i32::MAX")))?;
            out.put_i32(len);
            out.put_slice(bytes);
        }
    }
    Ok(())
}

fn read_i32_opt_bytes(cur: &mut &[u8], kind: &str) -> RkResult<Option<Bytes>> {
    if cur.remaining() < 4 {
        return Err(RkError::CorruptData(format!(
            "truncated legacy {kind} length"
        )));
    }
    let len = cur.get_i32();
    if len < 0 {
        return Ok(None);
    }
    let len = len as usize;
    if cur.remaining() < len {
        return Err(RkError::CorruptData(format!(
            "truncated legacy {kind} payload"
        )));
    }
    let bytes = Bytes::copy_from_slice(&cur[..len]);
    cur.advance(len);
    Ok(Some(bytes))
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
    write_i32_opt_bytes(&mut body, key, "key")?;
    write_i32_opt_bytes(&mut body, value, "value")?;
    let crc = crc32fast::hash(&body);
    let msg_size = i32::try_from(4 + body.len())
        .map_err(|_| RkError::Protocol("legacy message size exceeds i32::MAX".into()))?;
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
        return Err(RkError::Protocol(
            "cannot build empty legacy MessageSet".into(),
        ));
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
pub fn decode_legacy_message_set(
    raw: &[u8],
) -> RkResult<(i8, CompressionType, Vec<LegacyMessage>)> {
    decode_legacy_inner(raw, 0)
}

fn decode_legacy_inner(
    raw: &[u8],
    depth: u8,
) -> RkResult<(i8, CompressionType, Vec<LegacyMessage>)> {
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

        let expected_crc =
            u32::from_be_bytes([msg_slice[0], msg_slice[1], msg_slice[2], msg_slice[3]]);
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

        let key = read_i32_opt_bytes(&mut b, "key")?;
        let value = read_i32_opt_bytes(&mut b, "value")?;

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
pub fn normalize_produce_records(
    data: Bytes,
    fallback_timestamp_ms: TimestampMs,
) -> RkResult<Bytes> {
    if data.is_empty() {
        return Ok(data);
    }
    match inspect_records_magic(&data)? {
        RECORD_BATCH_MAGIC_V2 => Ok(data),
        RECORD_BATCH_MAGIC_V0 | RECORD_BATCH_MAGIC_V1 => {
            let (_, codec, messages) = decode_legacy_message_set(&data)?;
            let base_ts = messages
                .first()
                .map(|m| {
                    if m.timestamp >= 0 {
                        m.timestamp
                    } else {
                        fallback_timestamp_ms
                    }
                })
                .unwrap_or(fallback_timestamp_ms);
            let mut builder = RecordBatchBuilder::new(0, base_ts);
            builder.compression = codec;
            for msg in messages {
                let ts = if msg.timestamp >= 0 {
                    msg.timestamp
                } else {
                    base_ts
                };
                builder.push_full_record(Record {
                    offset_delta: 0, // assigned monotonically by push_full_record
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
