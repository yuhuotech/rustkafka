//! RecordBatch v2 builder and full record decoder.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rk_common::{
    LeaderEpoch, NO_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Offset, ProducerEpoch,
    ProducerId, RkError, RkResult, TimestampMs,
};

use super::header::{RecordBatchHeader, parse_batch_header};
use super::{
    ATTR_CONTROL_MASK, ATTR_TIMESTAMP_TYPE_MASK, ATTR_TRANSACTIONAL_MASK, RECORD_BATCH_HEADER_LEN,
    RECORD_BATCH_MAGIC_V2, Record, RecordHeader,
};
use crate::compression::{CompressionType, compress, decompress};
use crate::wire::{read_varint, read_varlong, write_varint, write_varlong};

fn checked_i32_len(len: usize, kind: &str) -> RkResult<i32> {
    i32::try_from(len)
        .map_err(|_| RkError::Protocol(format!("{kind} length {len} exceeds i32::MAX")))
}

fn write_varint_opt_bytes(buf: &mut BytesMut, data: Option<&Bytes>, kind: &str) -> RkResult<()> {
    match data {
        None => write_varint(buf, -1),
        Some(bytes) => {
            write_varint(buf, checked_i32_len(bytes.len(), kind)?);
            buf.put_slice(bytes);
        }
    }
    Ok(())
}

fn read_varint_opt_bytes(buf: &mut Bytes, kind: &str) -> RkResult<Option<Bytes>> {
    let len = read_varint(buf)?;
    if len < 0 {
        return Ok(None);
    }
    let len = len as usize;
    if buf.remaining() < len {
        return Err(RkError::CorruptData(format!("truncated {kind}")));
    }
    Ok(Some(buf.split_to(len)))
}

/// Builder for wire-valid Kafka RecordBatch v2 frames.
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
        let delta = i32::try_from(self.records.len()).unwrap_or(i32::MAX);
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
        record.offset_delta = i32::try_from(self.records.len()).unwrap_or(i32::MAX);
        self.records.push(record);
        self
    }

    pub fn build(self) -> RkResult<Bytes> {
        if self.records.is_empty() {
            return Err(RkError::Protocol("cannot build empty RecordBatch".into()));
        }
        let records_count = checked_i32_len(self.records.len(), "records_count")?;
        let mut raw_records = BytesMut::new();
        let mut max_ts = self.base_timestamp;
        let last_offset_delta = self.records.last().map(|r| r.offset_delta).unwrap_or(0);

        for rec in &self.records {
            max_ts = max_ts.max(self.base_timestamp.saturating_add(rec.timestamp_delta));
            let mut rbuf = BytesMut::new();
            rbuf.put_i8(0); // attributes
            write_varlong(&mut rbuf, rec.timestamp_delta);
            write_varint(&mut rbuf, rec.offset_delta);
            write_varint_opt_bytes(&mut rbuf, rec.key.as_ref(), "record key")?;
            write_varint_opt_bytes(&mut rbuf, rec.value.as_ref(), "record value")?;
            write_varint(&mut rbuf, checked_i32_len(rec.headers.len(), "headers")?);
            for h in &rec.headers {
                write_varint(&mut rbuf, checked_i32_len(h.key.len(), "header key")?);
                rbuf.put_slice(h.key.as_bytes());
                write_varint_opt_bytes(&mut rbuf, h.value.as_ref(), "header value")?;
            }
            write_varint(&mut raw_records, checked_i32_len(rbuf.len(), "record")?);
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

        let batch_length =
            i32::try_from(RECORD_BATCH_HEADER_LEN - 12 + compressed_records.len())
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
        out.put_i32(records_count);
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
        let key = read_varint_opt_bytes(&mut rbuf, "record key")?;
        let value = read_varint_opt_bytes(&mut rbuf, "record value")?;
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
            let hk = std::str::from_utf8(&hk_bytes)
                .map(ToOwned::to_owned)
                .map_err(|e| RkError::CorruptData(format!("invalid header key utf8: {e}")))?;
            let hv = read_varint_opt_bytes(&mut rbuf, "header value")?;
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
