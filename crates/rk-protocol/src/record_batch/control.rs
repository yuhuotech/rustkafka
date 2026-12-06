//! Transactional control batch (COMMIT / ABORT marker) encoding and parsing per KIP-98.

use bytes::{BufMut, Bytes, BytesMut};
use rk_common::{LeaderEpoch, Offset, ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs};

use super::builder::{RecordBatchBuilder, decode_batch_records};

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
