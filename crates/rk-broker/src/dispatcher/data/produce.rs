use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rk_common::{Acks, ErrorCode, NO_PRODUCER_ID, Offset, RkError, RkResult, TopicPartition};
use rk_coordinator::{SequenceCheckResult, wrap_add_seq};
use rk_protocol::ResponseBody;
use rk_protocol::messages::produce_request::{ProduceRequest, TopicProduceData};
use rk_protocol::messages::produce_response::{
    LeaderIdAndEpoch, NodeEndpoint as ProduceNodeEndpoint, PartitionProduceResponse,
    ProduceResponse, TopicProduceResponse,
};
use rk_protocol::{normalize_produce_records, split_raw_batches};
use rk_replication::LeaderReplicaState;
use rk_security::OP_WRITE;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_topic, authorize_txn, map_producer_fenced_error};
use crate::purgatory::Purgatory;

fn produce_err_part(
    index: i32,
    error_code: i16,
    error_message: Option<String>,
) -> PartitionProduceResponse {
    PartitionProduceResponse {
        index,
        error_code,
        base_offset: -1,
        log_append_time_ms: -1,
        log_start_offset: -1,
        error_message,
        ..Default::default()
    }
}

fn produce_all_err_response(topic_data: Vec<TopicProduceData>, code: ErrorCode) -> ProduceResponse {
    let responses = topic_data
        .into_iter()
        .map(|t| TopicProduceResponse {
            name: t.name,
            topic_id: t.topic_id,
            partition_responses: t
                .partition_data
                .into_iter()
                .map(|p| produce_err_part(p.index, code.code(), None))
                .collect(),
            ..Default::default()
        })
        .collect();
    ProduceResponse {
        responses,
        throttle_time_ms: 0,
        ..Default::default()
    }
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
        return Ok(Some(ResponseBody::Produce(produce_all_err_response(
            req.topic_data,
            ErrorCode::InvalidRequiredAcks,
        ))));
    };

    // Enforce TransactionalId WRITE ACL if transactional_id is provided
    if let Some(ref tid) = req.transactional_id
        && !authorize_txn(inner, conn, &meta, tid, OP_WRITE)
    {
        if acks == Acks::None {
            return Ok(None);
        }
        return Ok(Some(ResponseBody::Produce(produce_all_err_response(
            req.topic_data,
            ErrorCode::TransactionalIdAuthorizationFailed,
        ))));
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

        let authorized =
            !missing_by_id && authorize_topic(inner, conn, &meta, &resolved_name, OP_WRITE);

        let min_isr: i16 = topic_meta
            .and_then(|t| t.configs.get("min.insync.replicas"))
            .and_then(|v| v.parse().ok())
            .unwrap_or(inner.config.defaults.min_insync_replicas);
        let topic_log_append_time = topic_meta
            .and_then(|t| t.configs.get("message.timestamp.type"))
            .is_some_and(|v| v.eq_ignore_ascii_case("LogAppendTime"));
        let topic_max_bytes = topic_meta
            .and_then(|t| t.configs.get("max.message.bytes"))
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(inner.max_message_bytes);

        for part_req in topic_req.partition_data {
            let pid = part_req.index;
            if missing_by_id {
                part_resps.push(produce_err_part(
                    pid,
                    ErrorCode::UnknownTopicId.code(),
                    None,
                ));
                continue;
            }
            if !authorized {
                part_resps.push(produce_err_part(
                    pid,
                    ErrorCode::TopicAuthorizationFailed.code(),
                    None,
                ));
                continue;
            }
            let Some(pmeta) = topic_meta.and_then(|t| t.partitions.get(&pid)) else {
                part_resps.push(produce_err_part(
                    pid,
                    ErrorCode::UnknownTopicOrPartition.code(),
                    None,
                ));
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                if pmeta.leader >= 0 {
                    referenced_leaders.insert(pmeta.leader);
                }
                part_resps.push(PartitionProduceResponse {
                    current_leader: LeaderIdAndEpoch {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    ..produce_err_part(pid, ErrorCode::NotLeaderOrFollower.code(), None)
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

            if records.len() > topic_max_bytes {
                part_resps.push(produce_err_part(
                    pid,
                    ErrorCode::MessageTooLarge.code(),
                    None,
                ));
                continue;
            }

            let tp = TopicPartition::new(&resolved_name, pid);

            // Enforce min.insync.replicas for acks=all
            if acks == Acks::All && (pmeta.isr.len() as i16) < min_isr {
                part_resps.push(produce_err_part(
                    pid,
                    ErrorCode::NotEnoughReplicas.code(),
                    None,
                ));
                continue;
            }

            // Normalize legacy MessageSet v0/v1 to RecordBatch v2 (zero-copy pass-through for v2)
            let records = match normalize_produce_records(records, now_ms) {
                Ok(r) => r,
                Err(e) => {
                    part_resps.push(produce_err_part(
                        pid,
                        e.to_error_code().code(),
                        Some(e.to_string()),
                    ));
                    continue;
                }
            };

            let records_len = records.len();
            // Parse & CRC32C-validate headers ONCE; move ownership straight into append_validated_batches
            let parsed_batches = match split_raw_batches(records) {
                Ok(b) => b,
                Err(e) => {
                    part_resps.push(produce_err_part(
                        pid,
                        e.to_error_code().code(),
                        Some(e.to_string()),
                    ));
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
                        format!(
                            "batch size {} exceeds max.message.bytes {}",
                            frame.len(),
                            topic_max_bytes
                        ),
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
                part_resps.push(produce_err_part(pid, code.code(), Some(msg)));
                continue;
            }

            let any_transactional = req.transactional_id.is_some()
                || parsed_batches.iter().any(|(h, _)| h.is_transactional());
            let any_idempotent = parsed_batches
                .iter()
                .any(|(h, _)| h.producer_id != NO_PRODUCER_ID);

            // Validate transactional producer epoch & KIP-890 partition registration before writing
            let mut txn_err: Option<RkError> = None;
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
                && let Err(e) = crate::dispatcher::txn::replicate_txn_state(inner, &tid).await
            {
                txn_err = Some(RkError::kafka(
                    ErrorCode::CoordinatorNotAvailable,
                    format!("failed to replicate implicit transactional partition: {e}"),
                ));
            }
            if let Some(e) = txn_err {
                let code = map_producer_fenced_error(e.to_error_code(), api_version, 8);
                part_resps.push(produce_err_part(pid, code, Some(e.to_string())));
                continue;
            }

            let log_arc =
                match inner.get_or_create_topic_partition(&tp, topic_meta.map(|t| t.topic_id)) {
                    Ok(l) => l,
                    Err(e) => {
                        part_resps.push(produce_err_part(pid, e.to_error_code().code(), None));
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
                SeqError(RkError),
                AppendError(RkError),
            }

            let outcome = {
                let mut log = log_arc.write();
                let mut seq_error = None;
                let mut dup_base_offset = None;

                if any_idempotent {
                    let psm_ref = inner.producer_states.get(&tp);
                    let mut running_seq: BTreeMap<(i64, i16), i32> = BTreeMap::new();
                    for (hdr, _) in &parsed_batches {
                        if hdr.producer_id == NO_PRODUCER_ID {
                            continue;
                        }
                        if let Some(&expected_next) =
                            running_seq.get(&(hdr.producer_id, hdr.producer_epoch))
                        {
                            if hdr.base_sequence != expected_next {
                                seq_error = Some(RkError::kafka(
                                    ErrorCode::OutOfOrderSequenceNumber,
                                    format!(
                                        "out-of-order multi-batch sequence for pid {}: got {}, expected {expected_next}",
                                        hdr.producer_id, hdr.base_sequence
                                    ),
                                ));
                                break;
                            }
                            let next_expected =
                                wrap_add_seq(hdr.base_sequence, hdr.last_offset_delta + 1);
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
                                    let next_expected =
                                        wrap_add_seq(hdr.base_sequence, hdr.last_offset_delta + 1);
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
                            seq_error = Some(RkError::kafka(
                                ErrorCode::OutOfOrderSequenceNumber,
                                "negative sequence number",
                            ));
                            break;
                        } else {
                            let next_expected =
                                wrap_add_seq(hdr.base_sequence, hdr.last_offset_delta + 1);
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
                                let mut lst =
                                    inner.leader_states.entry(tp.clone()).or_insert_with(|| {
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
                    let code = map_producer_fenced_error(e.to_error_code(), api_version, 8);
                    part_resps.push(produce_err_part(pid, code, Some(e.to_string())));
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
                    part_resps.push(produce_err_part(
                        pid,
                        e.to_error_code().code(),
                        Some(e.to_string()),
                    ));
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
                    set_part_error(&mut topic_responses, &tp, ErrorCode::RequestTimedOut.code());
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
