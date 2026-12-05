use bytes::{Buf, BufMut, Bytes, BytesMut};
use rk_common::{
    ErrorCode, LeaderEpoch, NO_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Offset,
    ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs,
};

use crate::compression::{CompressionType, compress, decompress};
use crate::wire::{read_varint, read_varlong, write_varint, write_varlong};

/// Fixed RecordBatch v2 header length in bytes (offsets 0..61).
pub const RECORD_BATCH_HEADER_LEN: usize = 61;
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
    let computed_crc = crc32c::crc32c(&raw[21..total_len]);
    if crc != computed_crc {
        return Err(RkError::CorruptData(format!(
            "CRC32C mismatch: header={crc:#x}, computed={computed_crc:#x}"
        )));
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
    let _ = CompressionType::from_attributes(attributes)?;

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

/// Zero-decompression fast path: validates CRC32C and patches `base_offset`, `leader_epoch`,
/// and optionally `LogAppendTime` directly on the raw wire frame.
pub fn validate_and_patch_batch(
    raw: &[u8],
    new_base_offset: Offset,
    new_leader_epoch: LeaderEpoch,
    log_append_time: Option<TimestampMs>,
) -> RkResult<(RecordBatchHeader, Bytes)> {
    let mut header = parse_batch_header(raw)?;
    let total_len = header.total_frame_len();
    let mut patched = BytesMut::with_capacity(total_len);
    patched.put_slice(&raw[..total_len]);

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

#[derive(Debug, Clone)]
pub struct RecordBatchBuilder {
    pub base_offset: Offset,
    pub partition_leader_epoch: LeaderEpoch,
    pub compression: CompressionType,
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
            max_ts = max_ts.max(self.base_timestamp + rec.timestamp_delta);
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
        if self.is_transactional {
            attributes |= ATTR_TRANSACTIONAL_MASK;
        }
        if self.is_control {
            attributes |= ATTR_CONTROL_MASK;
        }

        let batch_length = (RECORD_BATCH_HEADER_LEN - 12 + compressed_records.len()) as i32;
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
    let mut records = Vec::with_capacity(header.records_count as usize);

    for _ in 0..header.records_count {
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
        records.push(Record {
            offset_delta,
            timestamp_delta,
            key,
            value,
            headers,
        });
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
    Ok(Some(control_type == 1))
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
}
