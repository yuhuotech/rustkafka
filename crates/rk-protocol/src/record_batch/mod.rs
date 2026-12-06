//! Kafka RecordBatch v2, legacy MessageSet v0/v1, and transactional control batch codecs.

mod builder;
mod control;
mod header;
mod legacy;

use bytes::Bytes;

pub use builder::{RecordBatchBuilder, decode_batch_records};
pub use control::{build_txn_control_batch, parse_control_batch_is_commit};
pub use header::{
    RecordBatchHeader, parse_batch_header, parse_batch_header_unchecked, patch_validated_batch,
    split_raw_batches, validate_and_patch_batch,
};
pub use legacy::{
    LegacyMessage, build_legacy_message_set, decode_legacy_message_set, downconvert_v2_to_legacy,
    inspect_records_magic, normalize_produce_records,
};

/// Fixed RecordBatch v2 header length in bytes (offsets 0..61).
pub const RECORD_BATCH_HEADER_LEN: usize = 61;
pub const RECORD_BATCH_MAGIC_V0: i8 = 0;
pub const RECORD_BATCH_MAGIC_V1: i8 = 1;
pub const RECORD_BATCH_MAGIC_V2: i8 = 2;

pub(super) const ATTR_TIMESTAMP_TYPE_MASK: i16 = 1 << 3;
pub(super) const ATTR_TRANSACTIONAL_MASK: i16 = 1 << 4;
pub(super) const ATTR_CONTROL_MASK: i16 = 1 << 5;

/// Single key/value header attached to a RecordBatch v2 [`Record`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordHeader {
    pub key: String,
    pub value: Option<Bytes>,
}

/// Individual decoded record within a RecordBatch v2 frame.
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

#[cfg(test)]
mod tests {
    use bytes::{BufMut, BytesMut};
    use rk_common::RkError;

    use super::*;
    use crate::compression::CompressionType;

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
    fn patch_validated_batch_rejects_truncated_buffers_without_panicking() {
        let mut builder = RecordBatchBuilder::new(0, 1_700_000_000_000);
        builder.push_record(
            Some(Bytes::from_static(b"k")),
            Some(Bytes::from_static(b"v")),
        );
        let raw = builder.build().unwrap();
        let hdr = parse_batch_header(&raw).unwrap();

        // Both uniquely owned and shared truncated buffers must return Err(CorruptData)
        let truncated_owned = Bytes::copy_from_slice(&raw[..raw.len() - 4]);
        let err = patch_validated_batch(hdr, truncated_owned, 1, 1, None).unwrap_err();
        assert!(matches!(err, RkError::CorruptData(_)));

        let truncated_shared = raw.slice(..raw.len() - 4);
        let _keep_shared = raw.clone();
        let err2 = patch_validated_batch(hdr, truncated_shared, 1, 1, None).unwrap_err();
        assert!(matches!(err2, RkError::CorruptData(_)));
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
                let normalized =
                    normalize_produce_records(legacy_wire.clone(), 1_700_000_000_000).unwrap();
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
        let mut corrupted =
            build_legacy_message_set(RECORD_BATCH_MAGIC_V1, CompressionType::None, &msgs)
                .unwrap()
                .to_vec();
        corrupted[18] ^= 0x55;
        assert!(decode_legacy_message_set(&corrupted).is_err());

        // Control batch down-converts to empty
        let ctrl = build_txn_control_batch(10, 1, 1000, 9, 0, 1, true).unwrap();
        assert!(
            downconvert_v2_to_legacy(&ctrl, RECORD_BATCH_MAGIC_V1)
                .unwrap()
                .is_empty()
        );

        // Zstd rejected for legacy MessageSet
        assert!(
            build_legacy_message_set(RECORD_BATCH_MAGIC_V1, CompressionType::Zstd, &msgs).is_err()
        );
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
        b.push_record(
            Some(Bytes::from_static(b"k")),
            Some(Bytes::from_static(b"v")),
        );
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
