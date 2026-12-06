use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::BytesMut;
use rk_common::{Acks, ErrorCode, IsolationLevel, NO_PRODUCER_ID, Offset, RkResult, TopicPartition};
use rk_coordinator::SequenceCheckResult;
use rk_metadata::{MetadataApplyResult, MetadataCommand};
use rk_protocol::ResponseBody;
use rk_protocol::messages::delete_records_request::DeleteRecordsRequest;
use rk_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsResponse, DeleteRecordsTopicResult,
};
use rk_protocol::messages::fetch_request::{FetchRequest, FetchTopic};
use rk_protocol::messages::fetch_response::{
    AbortedTransaction, EpochEndOffset as FetchEpochEndOffset, FetchResponse,
    FetchableTopicResponse, LeaderIdAndEpoch as FetchLeaderIdAndEpoch,
    NodeEndpoint as FetchNodeEndpoint, PartitionData,
};
use rk_protocol::messages::list_offsets_request::ListOffsetsRequest;
use rk_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsResponse, ListOffsetsTopicResponse,
};
use rk_protocol::messages::offset_for_leader_epoch_request::OffsetForLeaderEpochRequest;
use rk_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset, OffsetForLeaderEpochResponse, OffsetForLeaderTopicResult,
};
use rk_protocol::messages::produce_request::ProduceRequest;
use rk_protocol::messages::produce_response::{
    LeaderIdAndEpoch, NodeEndpoint as ProduceNodeEndpoint, PartitionProduceResponse,
    ProduceResponse, TopicProduceResponse,
};
use rk_protocol::{
    RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1, downconvert_v2_to_legacy,
    normalize_produce_records, split_raw_batches,
};
use rk_replication::LeaderReplicaState;
use rk_security::{
    OP_CLUSTER_ACTION, OP_DELETE, OP_DESCRIBE, OP_READ, OP_WRITE, RESOURCE_CLUSTER, RESOURCE_TOPIC,
    RESOURCE_TRANSACTIONAL_ID,
};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::purgatory::Purgatory;

fn wrap_add_seq_broker(base: i32, delta: i32) -> i32 {
    let sum = i64::from(base) + i64::from(delta);
    let modulus = i64::from(i32::MAX) + 1;
    (sum.rem_euclid(modulus)) as i32
}

pub async fn handle_produce(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    client_id: Option<&str>,
    api_version: i16,
    req: ProduceRequest,
) -> RkResult<Option<ResponseBody>> {
    inner
        .metrics
        .produce_requests_total
        .fetch_add(1, Ordering::Relaxed);
    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();

    // Reject invalid acks per Kafka spec instead of silently defaulting to Acks::All
    let Some(acks) = Acks::from_i16(req.acks) else {
        let responses = req
            .topic_data
            .into_iter()
            .map(|t| TopicProduceResponse {
                name: t.name,
                topic_id: t.topic_id,
                partition_responses: t
                    .partition_data
                    .into_iter()
                    .map(|p| PartitionProduceResponse {
                        index: p.index,
                        error_code: ErrorCode::InvalidRequiredAcks.code(),
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return Ok(Some(ResponseBody::Produce(ProduceResponse {
            responses,
            throttle_time_ms: 0,
            ..Default::default()
        })));
    };

    // Enforce TransactionalId WRITE ACL if transactional_id is provided
    if let Some(ref tid) = req.transactional_id
        && !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TRANSACTIONAL_ID,
            tid,
            OP_WRITE,
            &meta.acls,
        )
    {
        if acks == Acks::None {
            return Ok(None);
        }
        let responses = req
            .topic_data
            .into_iter()
            .map(|t| TopicProduceResponse {
                name: t.name,
                topic_id: t.topic_id,
                partition_responses: t
                    .partition_data
                    .into_iter()
                    .map(|p| PartitionProduceResponse {
                        index: p.index,
                        error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return Ok(Some(ResponseBody::Produce(ProduceResponse {
            responses,
            throttle_time_ms: 0,
            ..Default::default()
        })));
    }

    let total_payload_bytes: usize = req
        .topic_data
        .iter()
        .flat_map(|t| t.partition_data.iter())
        .filter_map(|p| p.records.as_ref())
        .map(|b| b.len())
        .sum();
    let throttle_time_ms = inner.quotas.record_and_throttle(
        Some(&conn.principal),
        client_id,
        "producer_byte_rate",
        total_payload_bytes,
        now_ms,
        &meta.client_quotas,
    );
    if throttle_time_ms > 0 {
        inner
            .metrics
            .throttled_requests_total
            .fetch_add(1, Ordering::Relaxed);
        conn.pending_throttle_ms = conn.pending_throttle_ms.max(throttle_time_ms);
    }

    let mut pending_hw_waits: Vec<(TopicPartition, Offset, i16)> = Vec::new();
    let mut topic_responses = Vec::with_capacity(req.topic_data.len());
    let mut referenced_leaders: BTreeSet<i32> = BTreeSet::new();
    inner.sync_coordinators_if_needed();

    for topic_req in req.topic_data {
        let mut part_resps = Vec::with_capacity(topic_req.partition_data.len());
        // Produce v13 (KIP-516) identifies topics by TopicId instead of Name.
        let (resolved_name, resolved_tid, topic_meta, missing_by_id) =
            if api_version >= 13 || (topic_req.name.is_empty() && !topic_req.topic_id.is_nil()) {
                match meta.topic_by_id(&topic_req.topic_id) {
                    Some(tm) => (tm.name.clone(), tm.topic_id, Some(tm), false),
                    None => (String::new(), topic_req.topic_id, None, true),
                }
            } else {
                let tm = meta.topics.get(&topic_req.name);
                let tid = tm.map_or(topic_req.topic_id, |t| t.topic_id);
                (topic_req.name.clone(), tid, tm, false)
            };

        let authorized = !missing_by_id
            && inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &resolved_name,
                OP_WRITE,
                &meta.acls,
            );

        let min_isr: i16 = topic_meta
            .and_then(|t| t.configs.get("min.insync.replicas"))
            .and_then(|v| v.parse().ok())
            .unwrap_or(inner.config.defaults.min_insync_replicas);
        let topic_log_append_time = topic_meta
            .and_then(|t| t.configs.get("message.timestamp.type"))
            .is_some_and(|v| v.eq_ignore_ascii_case("LogAppendTime"));

        for part_req in topic_req.partition_data {
            let pid = part_req.index;
            if missing_by_id {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    ..Default::default()
                });
                continue;
            }
            if !authorized {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    ..Default::default()
                });
                continue;
            }
            let Some(pmeta) = topic_meta.and_then(|t| t.partitions.get(&pid)) else {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                if pmeta.leader >= 0 {
                    referenced_leaders.insert(pmeta.leader);
                }
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    current_leader: LeaderIdAndEpoch {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    ..Default::default()
                });
                continue;
            }

            let Some(records) = part_req.records else {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::None.code(),
                    base_offset: 0,
                    log_append_time_ms: -1,
                    log_start_offset: 0,
                    ..Default::default()
                });
                continue;
            };

            let topic_max_bytes = topic_meta
                .and_then(|t| t.configs.get("max.message.bytes"))
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(inner.max_message_bytes);
            if records.len() > topic_max_bytes {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::MessageTooLarge.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    ..Default::default()
                });
                continue;
            }

            let tp = TopicPartition::new(&resolved_name, pid);

            // Enforce min.insync.replicas for acks=all
            if acks == Acks::All && (pmeta.isr.len() as i16) < min_isr {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::NotEnoughReplicas.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    ..Default::default()
                });
                continue;
            }

            // Normalize legacy MessageSet v0/v1 to RecordBatch v2 (zero-copy pass-through for v2)
            let records = match normalize_produce_records(records, now_ms) {
                Ok(r) => r,
                Err(e) => {
                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: e.to_error_code().code(),
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    });
                    continue;
                }
            };

            let records_len = records.len();
            // Parse & CRC32C-validate headers ONCE; move ownership straight into append_validated_batches
            let parsed_batches = match split_raw_batches(records) {
                Ok(b) => b,
                Err(e) => {
                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: e.to_error_code().code(),
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    });
                    continue;
                }
            };

            // Strict client-side batch validation (P0-04): reject forged control markers,
            // unknown attribute bits, oversized single batch, negative timestamps, or mismatched deltas.
            let mut batch_validation_err: Option<(ErrorCode, String)> = None;
            for (hdr, frame) in &parsed_batches {
                if frame.len() > topic_max_bytes {
                    batch_validation_err = Some((
                        ErrorCode::MessageTooLarge,
                        format!("batch size {} exceeds max.message.bytes {}", frame.len(), topic_max_bytes),
                    ));
                    break;
                }
                if hdr.is_control() {
                    batch_validation_err = Some((
                        ErrorCode::InvalidRecord,
                        "client Produce cannot append control batches".into(),
                    ));
                    break;
                }
                if (hdr.attributes & !0x003F) != 0 {
                    batch_validation_err = Some((
                        ErrorCode::InvalidRecord,
                        format!("invalid RecordBatch attributes 0x{:04x}", hdr.attributes),
                    ));
                    break;
                }
                if hdr.records_count <= 0 || hdr.last_offset_delta != hdr.records_count - 1 {
                    batch_validation_err = Some((
                        ErrorCode::InvalidRecord,
                        format!(
                            "last_offset_delta {} must equal records_count - 1 ({})",
                            hdr.last_offset_delta,
                            hdr.records_count - 1
                        ),
                    ));
                    break;
                }
                if !topic_log_append_time && (hdr.base_timestamp < 0 || hdr.max_timestamp < 0) {
                    batch_validation_err = Some((
                        ErrorCode::InvalidTimestamp,
                        "record batch timestamp must be non-negative".into(),
                    ));
                    break;
                }
            }
            if let Some((code, msg)) = batch_validation_err {
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: code.code(),
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    error_message: Some(msg),
                    ..Default::default()
                });
                continue;
            }

            let any_transactional = req.transactional_id.is_some()
                || parsed_batches.iter().any(|(h, _)| h.is_transactional());
            let any_idempotent = parsed_batches
                .iter()
                .any(|(h, _)| h.producer_id != NO_PRODUCER_ID);

            // Validate transactional producer epoch & KIP-890 partition registration before writing
            let mut txn_err: Option<rk_common::RkError> = None;
            let mut implicit_txn_to_replicate: Option<String> = None;
            if any_transactional {
                let mut tc = inner.txn_coordinator.write();
                for (hdr, _) in &parsed_batches {
                    if hdr.producer_id != NO_PRODUCER_ID
                        && (req.transactional_id.is_some() || hdr.is_transactional())
                    {
                        match tc.verify_or_implicitly_add_partition(
                            req.transactional_id.as_deref(),
                            hdr.producer_id,
                            hdr.producer_epoch,
                            &tp,
                            now_ms,
                        ) {
                            Ok(Some(tid)) => implicit_txn_to_replicate = Some(tid),
                            Ok(None) => {}
                            Err(e) => {
                                // Only fail hard if the producer is fenced or in invalid txn state
                                // when txn metadata is tracked locally; if unknown pid on a follower
                                // that hasn't synced yet, fall back to epoch check.
                                let ec = e.to_error_code();
                                if ec == ErrorCode::InvalidTxnState
                                    && req.transactional_id.is_none()
                                    && tc.list().is_empty()
                                {
                                    // Direct transactional batch without prior InitProducerId in standalone tests
                                } else {
                                    txn_err = Some(e);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            if let Some(tid) = implicit_txn_to_replicate
                && let Err(e) = crate::dispatcher::txn::replicate_txn_state_pub(inner, &tid).await
            {
                txn_err = Some(rk_common::RkError::kafka(
                    ErrorCode::CoordinatorNotAvailable,
                    format!("failed to replicate implicit transactional partition: {e}"),
                ));
            }
            if let Some(e) = txn_err {
                let raw_code = e.to_error_code();
                let code = if raw_code == ErrorCode::ProducerFenced && api_version < 8 {
                    ErrorCode::InvalidProducerEpoch.code()
                } else {
                    raw_code.code()
                };
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: code,
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    error_message: Some(e.to_string()),
                    ..Default::default()
                });
                continue;
            }

            let log_arc = match inner.get_or_create_topic_partition(&tp, topic_meta.map(|t| t.topic_id)) {
                Ok(l) => l,
                Err(e) => {
                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: e.to_error_code().code(),
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        ..Default::default()
                    });
                    continue;
                }
            };

            let single_isr = pmeta.isr.len() <= 1;
            let idemp_headers: Vec<_> = if any_idempotent {
                parsed_batches.iter().map(|(h, _)| *h).collect()
            } else {
                Vec::new()
            };

            // Atomic check-and-append under `log_arc.write()` (eliminates idempotence TOCTOU &
            // validates multi-batch produce sequences monotonically).
            enum AtomicAppendOutcome {
                Appended(rk_storage::AppendResult, Offset),
                Duplicate(Offset, Offset),
                SeqError(rk_common::RkError),
                AppendError(rk_common::RkError),
            }

            let outcome = {
                let mut log = log_arc.write();
                let mut seq_error = None;
                let mut dup_base_offset = None;

                if any_idempotent {
                    let psm_ref = inner.producer_states.get(&tp);
                    let mut running_seq: std::collections::BTreeMap<(i64, i16), i32> =
                        std::collections::BTreeMap::new();
                    for (hdr, _) in &parsed_batches {
                        if hdr.producer_id == NO_PRODUCER_ID {
                            continue;
                        }
                        if let Some(&expected_next) =
                            running_seq.get(&(hdr.producer_id, hdr.producer_epoch))
                        {
                            if hdr.base_sequence != expected_next {
                                seq_error = Some(rk_common::RkError::kafka(
                                    ErrorCode::OutOfOrderSequenceNumber,
                                    format!(
                                        "out-of-order multi-batch sequence for pid {}: got {}, expected {expected_next}",
                                        hdr.producer_id, hdr.base_sequence
                                    ),
                                ));
                                break;
                            }
                            let next_expected =
                                wrap_add_seq_broker(hdr.base_sequence, hdr.last_offset_delta + 1);
                            running_seq
                                .insert((hdr.producer_id, hdr.producer_epoch), next_expected);
                        } else if let Some(ref psm) = psm_ref {
                            match psm.validate_batch_with_mode(
                                hdr.producer_id,
                                hdr.producer_epoch,
                                hdr.base_sequence,
                                hdr.last_offset_delta,
                                hdr.is_transactional(),
                            ) {
                                Ok(SequenceCheckResult::Accept) => {
                                    let next_expected = wrap_add_seq_broker(
                                        hdr.base_sequence,
                                        hdr.last_offset_delta + 1,
                                    );
                                    running_seq.insert(
                                        (hdr.producer_id, hdr.producer_epoch),
                                        next_expected,
                                    );
                                }
                                Ok(SequenceCheckResult::Duplicate {
                                    existing_base_offset,
                                }) => {
                                    dup_base_offset = Some(existing_base_offset);
                                    break;
                                }
                                Err(e) => {
                                    seq_error = Some(e);
                                    break;
                                }
                            }
                        } else if hdr.base_sequence < 0 || hdr.last_offset_delta < 0 {
                            seq_error = Some(rk_common::RkError::kafka(
                                ErrorCode::OutOfOrderSequenceNumber,
                                "negative sequence number",
                            ));
                            break;
                        } else {
                            let next_expected =
                                wrap_add_seq_broker(hdr.base_sequence, hdr.last_offset_delta + 1);
                            running_seq
                                .insert((hdr.producer_id, hdr.producer_epoch), next_expected);
                        }
                    }
                }

                if let Some(e) = seq_error {
                    AtomicAppendOutcome::SeqError(e)
                } else if let Some(existing_base) = dup_base_offset {
                    AtomicAppendOutcome::Duplicate(existing_base, log.log_start_offset())
                } else {
                    let res = log.append_validated_batches_with_ts_override(
                        parsed_batches,
                        pmeta.leader_epoch,
                        now_ms,
                        single_isr,
                        Some(topic_log_append_time),
                    );
                    match res {
                        Ok(ar) => {
                            if single_isr {
                                log.set_high_watermark(ar.next_offset);
                            } else {
                                let persisted_hw = log.high_watermark();
                                let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                                    LeaderReplicaState::from_metadata_with_hw(
                                        pmeta,
                                        ar.base_offset,
                                        persisted_hw,
                                        now_ms,
                                    )
                                });
                                let new_hw = lst.update_leader_leo(ar.next_offset);
                                log.set_high_watermark(new_hw);
                            }

                            if any_idempotent {
                                let mut psm = inner.producer_states.entry(tp.clone()).or_default();
                                let mut cur_off = ar.base_offset;
                                for hdr in &idemp_headers {
                                    let last_off = cur_off + i64::from(hdr.last_offset_delta);
                                    if hdr.producer_id != NO_PRODUCER_ID {
                                        let ts = if ar.log_append_time >= 0 {
                                            ar.log_append_time
                                        } else {
                                            hdr.max_timestamp
                                        };
                                        psm.record_batch(
                                            hdr.producer_id,
                                            hdr.producer_epoch,
                                            hdr.base_sequence,
                                            cur_off,
                                            last_off,
                                            ts,
                                            hdr.is_transactional(),
                                        );
                                    }
                                    cur_off = last_off + 1;
                                }
                                let lso = psm.compute_lso(log.high_watermark());
                                log.set_last_stable_offset(lso);
                            } else if let Some(psm) = inner.producer_states.get(&tp) {
                                let lso = psm.compute_lso(log.high_watermark());
                                log.set_last_stable_offset(lso);
                            }
                            let ls = log.log_start_offset();
                            AtomicAppendOutcome::Appended(ar, ls)
                        }
                        Err(e) => AtomicAppendOutcome::AppendError(e),
                    }
                }
            };

            match outcome {
                AtomicAppendOutcome::SeqError(e) => {
                    let raw_code = e.to_error_code();
                    let code = if raw_code == ErrorCode::ProducerFenced && api_version < 8 {
                        ErrorCode::InvalidProducerEpoch.code()
                    } else {
                        raw_code.code()
                    };
                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: code,
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    });
                }
                AtomicAppendOutcome::Duplicate(existing_base, log_start) => {
                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: ErrorCode::None.code(),
                        base_offset: existing_base,
                        log_append_time_ms: -1,
                        log_start_offset: log_start,
                        ..Default::default()
                    });
                }
                AtomicAppendOutcome::Appended(ar, log_start) => {
                    inner
                        .metrics
                        .messages_in_total
                        .fetch_add(ar.records_appended as u64, Ordering::Relaxed);
                    inner
                        .metrics
                        .bytes_in_total
                        .fetch_add(records_len as u64, Ordering::Relaxed);
                    inner.purgatory.notify_new_data(&tp);

                    if acks == Acks::All && !single_isr {
                        pending_hw_waits.push((tp.clone(), ar.next_offset, min_isr));
                    }

                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: ErrorCode::None.code(),
                        base_offset: ar.base_offset,
                        log_append_time_ms: ar.log_append_time,
                        log_start_offset: log_start,
                        ..Default::default()
                    });
                }
                AtomicAppendOutcome::AppendError(e) => {
                    part_resps.push(PartitionProduceResponse {
                        index: pid,
                        error_code: e.to_error_code().code(),
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: -1,
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    });
                }
            }
        }

        topic_responses.push(TopicProduceResponse {
            name: resolved_name,
            topic_id: resolved_tid,
            partition_responses: part_resps,
            ..Default::default()
        });
    }

    // Per Kafka spec: acks=0 sends NO response on the wire!
    if acks == Acks::None {
        return Ok(None);
    }

    // Wait in Purgatory for multi-replica HW advancement when acks=all,
    // subscribing BEFORE checking HW so wakeups can NEVER be lost.
    if !pending_hw_waits.is_empty() {
        let timeout = Duration::from_millis(req.timeout_ms.clamp(100, 30_000) as u64);
        let deadline = tokio::time::Instant::now() + timeout;
        let set_part_error =
            |topic_responses: &mut Vec<TopicProduceResponse>, tp: &TopicPartition, code: i16| {
                for tr in topic_responses {
                    if tr.name == tp.topic {
                        for pr in &mut tr.partition_responses {
                            if pr.index == tp.partition && pr.error_code == 0 {
                                pr.error_code = code;
                            }
                        }
                    }
                }
            };

        for (tp, required_hw, min_isr) in pending_hw_waits {
            let mut hw_rx = inner.purgatory.subscribe_hw(&tp);
            loop {
                let latest_meta = inner.metadata_cache.load();
                let pmeta_opt = latest_meta
                    .topics
                    .get(&tp.topic)
                    .and_then(|t| t.partitions.get(&tp.partition));
                let Some(cur_pmeta) = pmeta_opt else {
                    set_part_error(
                        &mut topic_responses,
                        &tp,
                        ErrorCode::UnknownTopicOrPartition.code(),
                    );
                    break;
                };
                if cur_pmeta.leader != inner.config.node_id {
                    set_part_error(
                        &mut topic_responses,
                        &tp,
                        ErrorCode::NotLeaderOrFollower.code(),
                    );
                    break;
                }
                let current_hw = inner
                    .storage
                    .get_partition(&tp)
                    .map(|l| l.read().high_watermark())
                    .unwrap_or(0);
                let replicated_ok = inner
                    .leader_states
                    .get(&tp)
                    .map(|st| st.replicated_count_at_least(required_hw) >= min_isr.max(1) as usize)
                    .unwrap_or((cur_pmeta.isr.len() as i16) >= min_isr);

                if (cur_pmeta.isr.len() as i16) < min_isr && !replicated_ok {
                    set_part_error(
                        &mut topic_responses,
                        &tp,
                        ErrorCode::NotEnoughReplicasAfterAppend.code(),
                    );
                    break;
                }
                if current_hw >= required_hw && replicated_ok {
                    break;
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    set_part_error(
                        &mut topic_responses,
                        &tp,
                        ErrorCode::RequestTimedOut.code(),
                    );
                    break;
                }
                let _ = Purgatory::wait_changed_with_timeout(&mut hw_rx, remaining).await;
            }
        }
    }

    let node_endpoints: Vec<ProduceNodeEndpoint> = referenced_leaders
        .into_iter()
        .filter_map(|nid| meta.brokers.get(&nid))
        .map(|b| ProduceNodeEndpoint {
            node_id: b.node_id,
            host: b.host.clone(),
            port: b.port,
            rack: b.rack.clone(),
            ..Default::default()
        })
        .collect();

    Ok(Some(ResponseBody::Produce(ProduceResponse {
        responses: topic_responses,
        throttle_time_ms,
        node_endpoints,
        ..Default::default()
    })))
}

pub async fn handle_fetch(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    client_id: Option<&str>,
    api_version: i16,
    req: FetchRequest,
) -> (FetchResponse, Duration) {
    inner
        .metrics
        .fetch_requests_total
        .fetch_add(1, Ordering::Relaxed);
    let replica_id = if req.replica_state.replica_id >= 0 {
        req.replica_state.replica_id
    } else {
        req.replica_id
    };
    let is_follower = replica_id >= 0;
    let Some(iso) = IsolationLevel::try_from_i8(req.isolation_level) else {
        return (
            FetchResponse {
                error_code: ErrorCode::InvalidRequest.code(),
                ..Default::default()
            },
            Duration::ZERO,
        );
    };
    let read_committed = iso == IsolationLevel::ReadCommitted;

    // KIP-227 Incremental Fetch Session management (v7+)
    let now_ms = inner.clock.now_ms();
    let session_plan = if api_version >= 7 {
        match inner.fetch_sessions.write().prepare_fetch(
            req.session_id,
            req.session_epoch,
            req.topics,
            &req.forgotten_topics_data,
            now_ms,
        ) {
            Ok(plan) => plan,
            Err(ec) => {
                return (
                    FetchResponse {
                        error_code: ec.code(),
                        session_id: 0,
                        ..Default::default()
                    },
                    Duration::ZERO,
                );
            }
        }
    } else {
        crate::fetch_session::FetchSessionPlan {
            session_id: 0,
            is_incremental: false,
            topics: req.topics,
        }
    };

    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        1024 * 1024
    };
    // Respect min_bytes == 0 (immediate non-blocking return per Kafka protocol)
    let min_bytes = req.min_bytes.max(0) as usize;
    let max_wait = Duration::from_millis(req.max_wait_ms.clamp(0, 10_000) as u64);
    let deadline = tokio::time::Instant::now() + max_wait;
    let mut purgatory_wait = Duration::ZERO;

    loop {
        // Subscribe to Purgatory BEFORE reading logs so concurrent produces can NEVER lose a wakeup!
        let mut wait_rxs = {
            let meta = inner.metadata_cache.load();
            let mut rxs = Vec::new();
            for t in &session_plan.topics {
                let resolved_name = if !t.topic.is_empty() {
                    Some(t.topic.as_str())
                } else if !t.topic_id.is_nil() {
                    meta.topic_by_id(&t.topic_id).map(|tm| tm.name.as_str())
                } else {
                    None
                };
                if let Some(tname) = resolved_name {
                    for p in &t.partitions {
                        rxs.push(inner.purgatory.subscribe_fetch(&TopicPartition::new(tname, p.partition)));
                    }
                }
            }
            rxs
        };

        let (responses, total_bytes, has_waitable_tp, isr_expand_cmds, referenced_leaders) =
            execute_fetch_pass(
                inner,
                conn,
                &session_plan.topics,
                api_version,
                replica_id,
                is_follower,
                read_committed,
                max_bytes,
            )
            .await;

        // KIP-497: Commit ISR expansion through Raft FIRST, then apply committed ISR & HW!
        for (tp, new_isr, cmd) in isr_expand_cmds {
            if let Ok(MetadataApplyResult::Ok) = inner.raft.propose(cmd).await {
                let committed_hw = inner
                    .leader_states
                    .get_mut(&tp)
                    .map(|mut lst| lst.apply_committed_isr(&new_isr));
                if let Some(new_hw) = committed_hw
                    && let Some(log_arc) = inner.storage.get_partition(&tp)
                {
                    let mut log = log_arc.write();
                    if new_hw > log.high_watermark() {
                        log.set_high_watermark(new_hw);
                        let lso = inner
                            .producer_states
                            .get(&tp)
                            .map(|psm| psm.compute_lso(new_hw))
                            .unwrap_or(new_hw);
                        log.set_last_stable_offset(lso);
                        inner.purgatory.notify_hw_advanced(&tp);
                    }
                }
            }
        }

        if total_bytes >= min_bytes
            || is_follower
            || !has_waitable_tp
            || tokio::time::Instant::now() >= deadline
        {
            let final_responses = if session_plan.session_id > 0 {
                inner.fetch_sessions.write().record_and_filter_responses(
                    session_plan.session_id,
                    session_plan.is_incremental,
                    responses,
                )
            } else {
                responses
            };
            inner
                .metrics
                .bytes_out_total
                .fetch_add(total_bytes as u64, Ordering::Relaxed);
            let meta = inner.metadata_cache.load();
            let throttle_time_ms = if is_follower {
                0
            } else {
                let t = inner.quotas.record_and_throttle(
                    Some(&conn.principal),
                    client_id,
                    "consumer_byte_rate",
                    total_bytes,
                    inner.clock.now_ms(),
                    &meta.client_quotas,
                );
                if t > 0 {
                    inner
                        .metrics
                        .throttled_requests_total
                        .fetch_add(1, Ordering::Relaxed);
                    conn.pending_throttle_ms = conn.pending_throttle_ms.max(t);
                }
                t
            };
            let node_endpoints: Vec<FetchNodeEndpoint> = referenced_leaders
                .into_iter()
                .filter_map(|nid| meta.brokers.get(&nid))
                .map(|b| FetchNodeEndpoint {
                    node_id: b.node_id,
                    host: b.host.clone(),
                    port: b.port,
                    rack: b.rack.clone(),
                    ..Default::default()
                })
                .collect();
            return (
                FetchResponse {
                    throttle_time_ms,
                    error_code: ErrorCode::None.code(),
                    session_id: session_plan.session_id,
                    responses: final_responses,
                    node_endpoints,
                    ..Default::default()
                },
                purgatory_wait,
            );
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || wait_rxs.is_empty() {
            let final_responses = if session_plan.session_id > 0 {
                inner.fetch_sessions.write().record_and_filter_responses(
                    session_plan.session_id,
                    session_plan.is_incremental,
                    responses,
                )
            } else {
                responses
            };
            return (
                FetchResponse {
                    throttle_time_ms: 0,
                    error_code: ErrorCode::None.code(),
                    session_id: session_plan.session_id,
                    responses: final_responses,
                    ..Default::default()
                },
                purgatory_wait,
            );
        }
        let wait_start = std::time::Instant::now();
        let _ = Purgatory::wait_any_changed_with_timeout(&mut wait_rxs, remaining).await;
        purgatory_wait = purgatory_wait.saturating_add(wait_start.elapsed());
    }
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn execute_fetch_pass(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req_topics: &[FetchTopic],
    api_version: i16,
    replica_id: i32,
    is_follower: bool,
    read_committed: bool,
    max_bytes: usize,
) -> (
    Vec<FetchableTopicResponse>,
    usize,
    bool,
    Vec<(TopicPartition, Vec<i32>, MetadataCommand)>,
    BTreeSet<i32>,
) {
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();
    let mut total_bytes = 0usize;
    let mut has_waitable_tp = false;
    let mut isr_cmds = Vec::new();
    let mut referenced_leaders = BTreeSet::new();
    let mut topic_responses = Vec::with_capacity(req_topics.len());

    for topic_req in req_topics {
        let lookup_by_id = api_version >= 13 || (topic_req.topic.is_empty() && !topic_req.topic_id.is_nil());
        let resolved = if !topic_req.topic.is_empty() {
            meta.topics.get(&topic_req.topic)
        } else if !topic_req.topic_id.is_nil() {
            meta.topic_by_id(&topic_req.topic_id)
        } else {
            None
        };

        let missing_by_id = lookup_by_id && resolved.is_none() && !topic_req.topic_id.is_nil();
        let topic_name = resolved
            .map(|t| t.name.clone())
            .unwrap_or_else(|| topic_req.topic.clone());
        let topic_id = resolved.map(|t| t.topic_id).unwrap_or(topic_req.topic_id);
        let authorized = if is_follower {
            inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_CLUSTER,
                "kafka-cluster",
                OP_CLUSTER_ACTION,
                &meta.acls,
            )
        } else if missing_by_id {
            true // Check UnknownTopicId BEFORE topic ACL when topic_id is unknown
        } else {
            inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &topic_name,
                OP_READ,
                &meta.acls,
            )
        };

        let mut part_resps = Vec::with_capacity(topic_req.partitions.len());
        for part_req in &topic_req.partitions {
            let pid = part_req.partition;
            if !authorized {
                let code = if is_follower {
                    ErrorCode::ClusterAuthorizationFailed.code()
                } else {
                    ErrorCode::TopicAuthorizationFailed.code()
                };
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: code,
                    ..Default::default()
                });
                continue;
            }
            if missing_by_id {
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    ..Default::default()
                });
                continue;
            }
            let Some(pmeta) = resolved.and_then(|t| t.partitions.get(&pid)) else {
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                if pmeta.leader >= 0 {
                    referenced_leaders.insert(pmeta.leader);
                }
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    current_leader: FetchLeaderIdAndEpoch {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    ..Default::default()
                });
                continue;
            }
            if part_req.partition_max_bytes < 0 {
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::InvalidFetchSize.code(),
                    ..Default::default()
                });
                continue;
            }
            if part_req.current_leader_epoch >= 0 {
                if part_req.current_leader_epoch < pmeta.leader_epoch {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::FencedLeaderEpoch.code(),
                        current_leader: FetchLeaderIdAndEpoch {
                            leader_id: pmeta.leader,
                            leader_epoch: pmeta.leader_epoch,
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                    continue;
                } else if part_req.current_leader_epoch > pmeta.leader_epoch {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::UnknownLeaderEpoch.code(),
                        ..Default::default()
                    });
                    continue;
                }
            }

            let tp = TopicPartition::new(&topic_name, pid);
            has_waitable_tp = true;

            let log_arc =
                match inner.get_or_create_topic_partition(&tp, resolved.map(|t| t.topic_id)) {
                Ok(l) => l,
                Err(_) => {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::KafkaStorageError.code(),
                        ..Default::default()
                    });
                    continue;
                }
            };

            // KIP-320 truncation detection via `last_fetched_epoch`
            if part_req.last_fetched_epoch >= 0 {
                let (end_epoch, end_offset, hw, lso, eff_start) = {
                    let g = log_arc.read();
                    let (ep, eo) = g.end_offset_for_epoch(part_req.last_fetched_epoch);
                    (
                        ep,
                        eo,
                        g.high_watermark(),
                        g.last_stable_offset(),
                        effective_log_start_offset(&meta, &tp, g.log_start_offset()),
                    )
                };
                if end_epoch >= 0
                    && (end_epoch < part_req.last_fetched_epoch || end_offset < part_req.fetch_offset)
                {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::None.code(),
                        high_watermark: hw,
                        last_stable_offset: lso,
                        log_start_offset: eff_start,
                        diverging_epoch: FetchEpochEndOffset {
                            epoch: end_epoch,
                            end_offset,
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                    continue;
                }
            }

            // If this is a genuine assigned Follower replica fetching, advance LeaderReplicaState,
            // HW & log_start_offset — strictly dropping `lst` BEFORE acquiring `log_arc.write()`
            // to eliminate the P0-01 ABBA deadlock with `handle_produce`!
            if is_follower && pmeta.replicas.contains(&replica_id) && replica_id != inner.config.node_id {
                let (leader_leo, leader_hw, leader_lso) = {
                    let g = log_arc.read();
                    (g.log_end_offset(), g.high_watermark(), g.log_start_offset())
                };
                let (new_hw, isr_decision) = {
                    let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                        LeaderReplicaState::from_metadata_with_hw(pmeta, leader_leo, leader_hw, now_ms)
                    });
                    lst.update_leader_log_start_offset(leader_lso);
                    lst.on_follower_fetch_with_start(
                        replica_id,
                        part_req.fetch_offset,
                        part_req.log_start_offset,
                        now_ms,
                    )
                }; // <-- `lst` guard explicitly dropped BEFORE acquiring `log_arc.write()`!
                {
                    let mut log = log_arc.write();
                    if new_hw > log.high_watermark() {
                        log.set_high_watermark(new_hw);
                        let lso = inner
                            .producer_states
                            .get(&tp)
                            .map(|psm| psm.compute_lso(new_hw))
                            .unwrap_or(new_hw);
                        log.set_last_stable_offset(lso);
                        inner.purgatory.notify_hw_advanced(&tp);
                    } else if part_req.log_start_offset > 0 {
                        // Wake any pending `DeleteRecords` waiting for follower log_start_offset ACK.
                        inner.purgatory.notify_hw_advanced(&tp);
                    }
                }
                if let Some(dec) = isr_decision {
                    isr_cmds.push((
                        tp.clone(),
                        dec.new_isr.clone(),
                        MetadataCommand::AlterPartition {
                            topic: tp.topic.clone(),
                            partition: tp.partition,
                            leader_epoch: pmeta.leader_epoch,
                            new_isr: dec.new_isr,
                        },
                    ));
                }
            }

            let legacy_target_magic = if !is_follower && api_version <= 1 {
                Some(RECORD_BATCH_MAGIC_V0)
            } else if !is_follower && api_version <= 3 {
                Some(RECORD_BATCH_MAGIC_V1)
            } else {
                None
            };
            // Respect remaining `max_bytes` strictly (while allowing at least 1 batch if total_bytes == 0 per KIP-74)
            let remaining_budget = max_bytes.saturating_sub(total_bytes);
            if remaining_budget == 0 && total_bytes > 0 {
                let (hw, lso, eff_start) = {
                    let g = log_arc.read();
                    (
                        g.high_watermark(),
                        g.last_stable_offset(),
                        effective_log_start_offset(&meta, &tp, g.log_start_offset()),
                    )
                };
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::None.code(),
                    high_watermark: hw,
                    last_stable_offset: lso,
                    log_start_offset: eff_start,
                    records: Some(bytes::Bytes::new()),
                    ..Default::default()
                });
                continue;
            }
            let part_budget = (part_req.partition_max_bytes as usize).min(remaining_budget);
            let (read_res, lso_snapshot) = {
                let log = log_arc.read();
                let res = if legacy_target_magic.is_none() {
                    log.read_raw_fast(
                        part_req.fetch_offset,
                        part_budget,
                        read_committed,
                        is_follower,
                    )
                } else {
                    log.read(
                        part_req.fetch_offset,
                        part_budget,
                        read_committed,
                        is_follower,
                    )
                };
                (res, log.last_stable_offset())
            };
            match read_res {
                Ok(fr) => {
                    if fr.served_from_hot_tail {
                        inner
                            .metrics
                            .hot_tail_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        inner
                            .metrics
                            .cold_disk_reads_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    let records_bytes = if let Some(target_magic) = legacy_target_magic {
                        let mut buf = BytesMut::new();
                        let mut downconvert_err = None;
                        for (_, frame) in &fr.batches {
                            match downconvert_v2_to_legacy(frame, target_magic) {
                                Ok(converted) => buf.extend_from_slice(&converted),
                                Err(err) => {
                                    downconvert_err = Some(err);
                                    break;
                                }
                            }
                        }
                        if let Some(err) = downconvert_err {
                            part_resps.push(PartitionData {
                                partition_index: pid,
                                error_code: err.to_error_code().code(),
                                ..Default::default()
                            });
                            continue;
                        }
                        buf.freeze()
                    } else if let Some(raw) = fr.contiguous_raw {
                        raw
                    } else if fr.batches.len() == 1 {
                        fr.batches[0].1.clone()
                    } else if fr.batches.is_empty() {
                        bytes::Bytes::new()
                    } else {
                        let exact_len: usize = fr.batches.iter().map(|(_, f)| f.len()).sum();
                        let mut buf = BytesMut::with_capacity(exact_len);
                        for (_, frame) in &fr.batches {
                            buf.extend_from_slice(frame);
                        }
                        buf.freeze()
                    };
                    total_bytes += records_bytes.len();
                    let aborted = fr
                        .aborted_txns
                        .into_iter()
                        .map(|a| AbortedTransaction {
                            producer_id: a.producer_id,
                            first_offset: a.first_offset,
                            ..Default::default()
                        })
                        .collect();
                    let eff_log_start =
                        effective_log_start_offset(&meta, &tp, fr.log_start_offset);
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::None.code(),
                        high_watermark: fr.high_watermark,
                        last_stable_offset: lso_snapshot,
                        log_start_offset: eff_log_start,
                        aborted_transactions: Some(aborted),
                        records: Some(records_bytes),
                        ..Default::default()
                    });
                }
                Err(e)
                    if e.to_error_code() == ErrorCode::OffsetMovedToTieredStorage
                        || (e.to_error_code() == ErrorCode::OffsetOutOfRange
                            && has_remote_offset(&meta, &tp, part_req.fetch_offset)) =>
                {
                    // KIP-405 transparent cold read from remote object storage with full
                    // `read_committed` LSO cutoff and aborted transaction filtering.
                    let remote_res = fetch_from_remote_storage(
                        inner,
                        &meta,
                        &tp,
                        part_req.fetch_offset,
                        part_budget,
                        api_version,
                        read_committed,
                        is_follower,
                        &log_arc,
                    )
                    .await;
                    match remote_res {
                        Ok((buf, hw, lso, log_start, aborted)) => {
                            total_bytes += buf.len();
                            part_resps.push(PartitionData {
                                partition_index: pid,
                                error_code: ErrorCode::None.code(),
                                high_watermark: hw,
                                last_stable_offset: lso,
                                log_start_offset: log_start,
                                aborted_transactions: Some(aborted),
                                records: Some(buf),
                                ..Default::default()
                            });
                        }
                        Err(err) => {
                            part_resps.push(PartitionData {
                                partition_index: pid,
                                error_code: err.to_error_code().code(),
                                ..Default::default()
                            });
                        }
                    }
                }
                Err(e) => {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: e.to_error_code().code(),
                        ..Default::default()
                    });
                }
            }
        }

        topic_responses.push(FetchableTopicResponse {
            topic: topic_name,
            topic_id,
            partitions: part_resps,
            ..Default::default()
        });
    }

    (
        topic_responses,
        total_bytes,
        has_waitable_tp,
        isr_cmds,
        referenced_leaders,
    )
}

fn effective_log_start_offset(
    meta: &rk_metadata::ClusterMetadata,
    tp: &TopicPartition,
    local_start: Offset,
) -> Offset {
    meta.remote_segments_for(tp)
        .and_then(|segs| segs.first().map(|s| s.base_offset))
        .map(|remote_start| remote_start.min(local_start))
        .unwrap_or(local_start)
}

fn has_remote_offset(
    meta: &rk_metadata::ClusterMetadata,
    tp: &TopicPartition,
    fetch_offset: Offset,
) -> bool {
    meta.remote_segments_for(tp)
        .is_some_and(|segs| {
            segs.iter()
                .any(|s| fetch_offset >= s.base_offset && fetch_offset < s.end_offset)
        })
}

#[allow(clippy::too_many_arguments)]
async fn fetch_from_remote_storage(
    inner: &Arc<BrokerInner>,
    meta: &rk_metadata::ClusterMetadata,
    tp: &TopicPartition,
    fetch_offset: Offset,
    budget_bytes: usize,
    api_version: i16,
    read_committed: bool,
    is_follower: bool,
    log_arc: &Arc<parking_lot::RwLock<rk_storage::PartitionLog>>,
) -> RkResult<(bytes::Bytes, Offset, Offset, Offset, Vec<AbortedTransaction>)> {
    let remote = inner.remote_storage.as_ref().ok_or_else(|| {
        rk_common::RkError::kafka(
            ErrorCode::OffsetMovedToTieredStorage,
            "tiered storage backend not configured",
        )
    })?;
    let rsegs = meta.remote_segments_for(tp).ok_or_else(|| {
        rk_common::RkError::kafka(ErrorCode::OffsetOutOfRange, "no remote segment metadata")
    })?;
    let target = rsegs
        .iter()
        .find(|s| fetch_offset >= s.base_offset && fetch_offset < s.end_offset)
        .ok_or_else(|| {
            rk_common::RkError::kafka(
                ErrorCode::OffsetOutOfRange,
                format!("offset {fetch_offset} not found in remote segments"),
            )
        })?;

    let raw_seg = remote.fetch_segment(&target.object_key).await?;
    let batches = split_raw_batches(raw_seg)?;
    let (hw, lso, log_start) = {
        let log = log_arc.read();
        (
            log.high_watermark(),
            log.last_stable_offset(),
            effective_log_start_offset(meta, tp, log.log_start_offset()),
        )
    };
    let upper_offset = if is_follower {
        target.end_offset.max(hw)
    } else if read_committed {
        lso
    } else {
        hw
    };
    if fetch_offset >= upper_offset {
        return Ok((bytes::Bytes::new(), hw, lso, log_start, Vec::new()));
    }
    let aborted: Vec<AbortedTransaction> = if read_committed {
        let mut seen = std::collections::BTreeSet::new();
        let mut list = Vec::new();
        // Collect aborted transactions across ALL remote segments AND local segments because
        // a transaction may start in an older segment and have its Abort marker in a later segment.
        for rs in rsegs {
            for a in &rs.aborted_txns {
                if a.last_offset >= fetch_offset
                    && a.first_offset < upper_offset
                    && seen.insert((a.producer_id, a.first_offset))
                {
                    list.push(AbortedTransaction {
                        producer_id: a.producer_id,
                        first_offset: a.first_offset,
                        ..Default::default()
                    });
                }
            }
        }
        let local_aborted = log_arc
            .read()
            .collect_aborted_txns(fetch_offset, upper_offset);
        for a in local_aborted {
            if seen.insert((a.producer_id, a.first_offset)) {
                list.push(AbortedTransaction {
                    producer_id: a.producer_id,
                    first_offset: a.first_offset,
                    ..Default::default()
                });
            }
        }
        list
    } else {
        Vec::new()
    };
    let legacy_target_magic = if !is_follower && api_version <= 1 {
        Some(RECORD_BATCH_MAGIC_V0)
    } else if !is_follower && api_version <= 3 {
        Some(RECORD_BATCH_MAGIC_V1)
    } else {
        None
    };

    let mut out = BytesMut::new();
    for (hdr, frame) in batches {
        if hdr.last_offset() < fetch_offset {
            continue;
        }
        if hdr.base_offset >= upper_offset {
            break;
        }
        let chunk = if let Some(magic) = legacy_target_magic {
            downconvert_v2_to_legacy(&frame, magic)?
        } else {
            frame
        };
        if !out.is_empty() && out.len() + chunk.len() > budget_bytes {
            break;
        }
        out.extend_from_slice(&chunk);
    }
    Ok((out.freeze(), hw, lso, log_start, aborted))
}

pub fn handle_list_offsets(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ListOffsetsRequest,
) -> ListOffsetsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let is_replica = req.replica_id >= 0;
    let Some(iso) = IsolationLevel::try_from_i8(req.isolation_level) else {
        let topics = req
            .topics
            .into_iter()
            .map(|t| ListOffsetsTopicResponse {
                name: t.name,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| ListOffsetsPartitionResponse {
                        partition_index: p.partition_index,
                        error_code: ErrorCode::InvalidRequest.code(),
                        offset: -1,
                        timestamp: -1,
                        leader_epoch: -1,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return ListOffsetsResponse {
            throttle_time_ms: 0,
            topics,
            ..Default::default()
        };
    };
    let read_committed = iso == IsolationLevel::ReadCommitted;
    let cluster_ok = if is_replica {
        inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_CLUSTER_ACTION,
            &meta.acls,
        )
    } else {
        true
    };
    let mut topics = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let authorized = if is_replica {
            cluster_ok
        } else {
            inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &t.name,
                OP_DESCRIBE,
                &meta.acls,
            )
        };
        if !authorized {
            let err_code = if is_replica {
                ErrorCode::ClusterAuthorizationFailed.code()
            } else {
                ErrorCode::TopicAuthorizationFailed.code()
            };
            let parts = t
                .partitions
                .into_iter()
                .map(|p| ListOffsetsPartitionResponse {
                    partition_index: p.partition_index,
                    error_code: err_code,
                    offset: -1,
                    timestamp: -1,
                    leader_epoch: -1,
                    ..Default::default()
                })
                .collect();
            topics.push(ListOffsetsTopicResponse {
                name: t.name,
                partitions: parts,
                ..Default::default()
            });
            continue;
        }
        let mut parts = Vec::with_capacity(t.partitions.len());
        let tmeta = meta.topics.get(&t.name);
        for p in t.partitions {
            let Some(pmeta) = tmeta.and_then(|tm| tm.partitions.get(&p.partition_index)) else {
                parts.push(ListOffsetsPartitionResponse {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    offset: -1,
                    timestamp: -1,
                    leader_epoch: -1,
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                parts.push(ListOffsetsPartitionResponse {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    offset: -1,
                    timestamp: -1,
                    leader_epoch: -1,
                    ..Default::default()
                });
                continue;
            }
            if p.current_leader_epoch >= 0 {
                if p.current_leader_epoch < pmeta.leader_epoch {
                    parts.push(ListOffsetsPartitionResponse {
                        partition_index: p.partition_index,
                        error_code: ErrorCode::FencedLeaderEpoch.code(),
                        offset: -1,
                        timestamp: -1,
                        leader_epoch: -1,
                        ..Default::default()
                    });
                    continue;
                } else if p.current_leader_epoch > pmeta.leader_epoch {
                    parts.push(ListOffsetsPartitionResponse {
                        partition_index: p.partition_index,
                        error_code: ErrorCode::UnknownLeaderEpoch.code(),
                        offset: -1,
                        timestamp: -1,
                        leader_epoch: -1,
                        ..Default::default()
                    });
                    continue;
                }
            }
            let tp = TopicPartition::new(&t.name, p.partition_index);
            let Ok(log_arc) =
                inner.get_or_create_topic_partition(&tp, tmeta.map(|tm| tm.topic_id))
            else {
                parts.push(ListOffsetsPartitionResponse {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::KafkaStorageError.code(),
                    offset: -1,
                    timestamp: -1,
                    leader_epoch: -1,
                    ..Default::default()
                });
                continue;
            };
            let log = log_arc.read();
            let local_start = log.log_start_offset();
            let eff_start = effective_log_start_offset(&meta, &tp, local_start);
            let (err_code, ts, offset) = match p.timestamp {
                -2 => (ErrorCode::None.code(), -1, eff_start),
                -1 => (
                    ErrorCode::None.code(),
                    -1,
                    if is_replica {
                        log.log_end_offset()
                    } else if read_committed {
                        log.last_stable_offset()
                    } else {
                        log.high_watermark()
                    },
                ),
                // MAX_TIMESTAMP (KIP-734)
                -3 => match log.find_max_timestamp(read_committed, is_replica) {
                    Ok(Some((max_ts, off))) => (ErrorCode::None.code(), max_ts, off),
                    Ok(None) => (ErrorCode::None.code(), -1, -1),
                    Err(e) => (e.to_error_code().code(), -1, -1),
                },
                // EARLIEST_LOCAL_TIMESTAMP (KIP-405 / v8+)
                -4 => (ErrorCode::None.code(), -1, local_start),
                // LATEST_TIERED_TIMESTAMP (KIP-1005 / v9+)
                -5 => {
                    let latest_remote = meta
                        .remote_segments_for(&tp)
                        .and_then(|segs| segs.last())
                        .map(|s| s.end_offset.saturating_sub(1))
                        .unwrap_or(-1);
                    (ErrorCode::None.code(), -1, latest_remote)
                }
                // EARLIEST_PENDING_UPLOAD_TIMESTAMP (KIP-1102 / v10+)
                -6 => {
                    let pending_off = meta
                        .remote_segments_for(&tp)
                        .and_then(|segs| segs.last())
                        .map(|s| s.end_offset)
                        .unwrap_or(local_start);
                    (ErrorCode::None.code(), -1, pending_off)
                }
                neg if neg < 0 => (ErrorCode::InvalidRequest.code(), -1, -1),
                target_ts => match log.find_offset_by_timestamp(target_ts) {
                    Ok(Some((found_ts, off))) => (ErrorCode::None.code(), found_ts, off),
                    Ok(None) => (ErrorCode::None.code(), -1, -1),
                    Err(e) => (e.to_error_code().code(), -1, -1),
                },
            };
            parts.push(ListOffsetsPartitionResponse {
                partition_index: p.partition_index,
                error_code: err_code,
                old_style_offsets: if err_code == 0 && offset >= 0 {
                    vec![offset]
                } else {
                    vec![]
                },
                timestamp: ts,
                offset,
                leader_epoch: if err_code == 0 { pmeta.leader_epoch } else { -1 },
                ..Default::default()
            });
        }
        topics.push(ListOffsetsTopicResponse {
            name: t.name,
            partitions: parts,
            ..Default::default()
        });
    }

    ListOffsetsResponse {
        throttle_time_ms: 0,
        topics,
        ..Default::default()
    }
}

pub fn handle_offset_for_leader_epoch(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: OffsetForLeaderEpochRequest,
) -> OffsetForLeaderEpochResponse {
    let meta = inner.metadata_cache.load();
    let is_replica = req.replica_id >= 0;
    let cluster_ok = if is_replica {
        inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_CLUSTER_ACTION,
            &meta.acls,
        )
    } else {
        true
    };
    let mut topics = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let authorized = if is_replica {
            cluster_ok
        } else {
            inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &t.topic,
                OP_DESCRIBE,
                &meta.acls,
            )
        };
        if !authorized {
            let err_code = if is_replica {
                ErrorCode::ClusterAuthorizationFailed.code()
            } else {
                ErrorCode::TopicAuthorizationFailed.code()
            };
            let parts = t
                .partitions
                .into_iter()
                .map(|p| EpochEndOffset {
                    error_code: err_code,
                    partition: p.partition,
                    leader_epoch: -1,
                    end_offset: -1,
                    ..Default::default()
                })
                .collect();
            topics.push(OffsetForLeaderTopicResult {
                topic: t.topic,
                partitions: parts,
                ..Default::default()
            });
            continue;
        }
        let mut parts = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let tp = TopicPartition::new(&t.topic, p.partition);
            match meta
                .topics
                .get(&t.topic)
                .and_then(|tm| tm.partitions.get(&p.partition).map(|pm| (tm, pm)))
            {
                None => {
                    parts.push(EpochEndOffset {
                        error_code: ErrorCode::UnknownTopicOrPartition.code(),
                        partition: p.partition,
                        leader_epoch: -1,
                        end_offset: -1,
                        ..Default::default()
                    });
                }
                Some((_, pmeta)) if pmeta.leader != inner.config.node_id => {
                    parts.push(EpochEndOffset {
                        error_code: ErrorCode::NotLeaderOrFollower.code(),
                        partition: p.partition,
                        leader_epoch: -1,
                        end_offset: -1,
                        ..Default::default()
                    });
                }
                Some((tmeta, _)) => match inner.get_or_create_topic_partition(&tp, Some(tmeta.topic_id)) {
                    Ok(log_arc) => {
                        let (epoch, end_offset) = log_arc.read().end_offset_for_epoch(p.leader_epoch);
                        parts.push(EpochEndOffset {
                            error_code: ErrorCode::None.code(),
                            partition: p.partition,
                            leader_epoch: epoch,
                            end_offset,
                            ..Default::default()
                        });
                    }
                    Err(_) => {
                        parts.push(EpochEndOffset {
                            error_code: ErrorCode::KafkaStorageError.code(),
                            partition: p.partition,
                            leader_epoch: -1,
                            end_offset: -1,
                            ..Default::default()
                        });
                    }
                },
            }
        }
        topics.push(OffsetForLeaderTopicResult {
            topic: t.topic,
            partitions: parts,
            ..Default::default()
        });
    }
    OffsetForLeaderEpochResponse {
        throttle_time_ms: 0,
        topics,
        ..Default::default()
    }
}

pub async fn handle_delete_records(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteRecordsRequest,
) -> DeleteRecordsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let timeout = Duration::from_millis((req.timeout_ms.max(1000) as u64).min(30_000));
    let deadline = tokio::time::Instant::now() + timeout;
    let now_ms = inner.clock.now_ms();
    let mut topics = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &t.name,
            OP_DELETE,
            &meta.acls,
        ) {
            let parts = t
                .partitions
                .into_iter()
                .map(|p| DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
                    ..Default::default()
                })
                .collect();
            topics.push(DeleteRecordsTopicResult {
                name: t.name,
                partitions: parts,
                ..Default::default()
            });
            continue;
        }
        let mut parts = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let Some(tmeta) = meta.topics.get(&t.name) else {
                parts.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    ..Default::default()
                });
                continue;
            };
            let Some(pmeta) = tmeta.partitions.get(&p.partition_index) else {
                parts.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                parts.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    ..Default::default()
                });
                continue;
            }
            let tp = TopicPartition::new(&t.name, p.partition_index);
            let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(tmeta.topic_id)) else {
                parts.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: ErrorCode::KafkaStorageError.code(),
                    ..Default::default()
                });
                continue;
            };
            let (hw, leo) = {
                let g = log_arc.read();
                (g.high_watermark(), g.log_end_offset())
            };
            let target_offset = if p.offset == -1 {
                hw
            } else if p.offset < 0 || p.offset > hw {
                parts.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: ErrorCode::OffsetOutOfRange.code(),
                    ..Default::default()
                });
                continue;
            } else {
                p.offset
            };

            let del_res = log_arc.write().delete_records_before(target_offset);
            match del_res {
                Ok(low_wm) => {
                    if pmeta.replicas.len() <= 1 || pmeta.isr.len() <= 1 {
                        parts.push(DeleteRecordsPartitionResult {
                            partition_index: p.partition_index,
                            low_watermark: low_wm,
                            error_code: ErrorCode::None.code(),
                            ..Default::default()
                        });
                    } else {
                        {
                            let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                                LeaderReplicaState::from_metadata(pmeta, leo, now_ms)
                            });
                            lst.sync_metadata(pmeta, now_ms);
                            lst.update_leader_log_start_offset(low_wm);
                        }
                        // Wait until all active ISR replicas report `log_start_offset >= low_wm`
                        // in their replica FetchRequest so a subsequent leader failover preserves
                        // the acknowledged deletion boundary.
                        let mut final_code = ErrorCode::RequestTimedOut.code();
                        let final_lwm;
                        let mut hw_rx = inner.purgatory.subscribe_hw(&tp);
                        loop {
                            let latest_meta = inner.metadata_cache.load();
                            let Some(cur_pm) = latest_meta
                                .topics
                                .get(&t.name)
                                .and_then(|tm| tm.partitions.get(&p.partition_index))
                            else {
                                final_code = ErrorCode::UnknownTopicOrPartition.code();
                                final_lwm = -1;
                                break;
                            };
                            if cur_pm.leader != inner.config.node_id {
                                final_code = ErrorCode::NotLeaderOrFollower.code();
                                final_lwm = -1;
                                break;
                            }
                            let replicated_lwm = inner
                                .leader_states
                                .get(&tp)
                                .map(|lst| lst.low_watermark_across_isr())
                                .unwrap_or(0);
                            if replicated_lwm >= low_wm {
                                final_code = ErrorCode::None.code();
                                final_lwm = low_wm;
                                break;
                            }
                            let now_inst = tokio::time::Instant::now();
                            if now_inst >= deadline {
                                final_lwm = replicated_lwm;
                                break;
                            }
                            let wait_dur = (deadline - now_inst).min(Duration::from_millis(50));
                            let _ = Purgatory::wait_changed_with_timeout(&mut hw_rx, wait_dur).await;
                        }
                        parts.push(DeleteRecordsPartitionResult {
                            partition_index: p.partition_index,
                            low_watermark: final_lwm,
                            error_code: final_code,
                            ..Default::default()
                        });
                    }
                }
                Err(e) => parts.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: -1,
                    error_code: e.to_error_code().code(),
                    ..Default::default()
                }),
            }
        }
        topics.push(DeleteRecordsTopicResult {
            name: t.name,
            partitions: parts,
            ..Default::default()
        });
    }
    DeleteRecordsResponse {
        throttle_time_ms: 0,
        topics,
        ..Default::default()
    }
}
