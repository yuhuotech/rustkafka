use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::BytesMut;
use rk_common::{Acks, ErrorCode, IsolationLevel, NO_PRODUCER_ID, Offset, RkResult, TopicPartition};
use rk_coordinator::SequenceCheckResult;
use rk_metadata::MetadataCommand;
use rk_protocol::ResponseBody;
use rk_protocol::messages::delete_records_request::DeleteRecordsRequest;
use rk_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsResponse, DeleteRecordsTopicResult,
};
use rk_protocol::messages::fetch_request::FetchRequest;
use rk_protocol::messages::fetch_response::{
    AbortedTransaction, FetchResponse, FetchableTopicResponse, PartitionData,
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
    LeaderIdAndEpoch, PartitionProduceResponse, ProduceResponse, TopicProduceResponse,
};
use rk_protocol::{
    RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1, downconvert_v2_to_legacy,
    normalize_produce_records, split_raw_batches,
};
use rk_replication::LeaderReplicaState;
use rk_security::{
    OP_CLUSTER_ACTION, OP_DELETE, OP_DESCRIBE, OP_READ, OP_WRITE, RESOURCE_CLUSTER, RESOURCE_TOPIC,
};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::purgatory::Purgatory;

pub async fn handle_produce(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    api_version: i16,
    req: ProduceRequest,
) -> RkResult<Option<ResponseBody>> {
    inner
        .metrics
        .produce_requests_total
        .fetch_add(1, Ordering::Relaxed);
    let now_ms = inner.clock.now_ms();
    let acks = Acks::from_i16(req.acks).unwrap_or(Acks::All);
    let meta = inner.metadata_cache.load();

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
    }

    let mut pending_hw_waits: Vec<(TopicPartition, Offset, i16)> = Vec::new();
    let mut topic_responses = Vec::with_capacity(req.topic_data.len());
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

            let any_transactional = req.transactional_id.is_some()
                || parsed_batches.iter().any(|(h, _)| h.is_transactional());
            let any_idempotent = parsed_batches
                .iter()
                .any(|(h, _)| h.producer_id != NO_PRODUCER_ID);

            let mut dup_base_offset = None;
            let mut seq_error = None;
            if any_transactional {
                let tc = inner.txn_coordinator.read();
                for (hdr, _) in &parsed_batches {
                    if hdr.producer_id != NO_PRODUCER_ID
                        && (req.transactional_id.is_some() || hdr.is_transactional())
                        && let Err(e) = tc.validate_producer_epoch(
                            req.transactional_id.as_deref(),
                            hdr.producer_id,
                            hdr.producer_epoch,
                        )
                    {
                        seq_error = Some(e);
                        break;
                    }
                }
            }
            if seq_error.is_none()
                && any_idempotent
                && let Some(psm) = inner.producer_states.get(&tp)
            {
                for (hdr, _) in &parsed_batches {
                    if hdr.producer_id != NO_PRODUCER_ID {
                        match psm.validate_batch(
                            hdr.producer_id,
                            hdr.producer_epoch,
                            hdr.base_sequence,
                            hdr.last_offset_delta,
                        ) {
                            Ok(SequenceCheckResult::Accept) => {}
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
                    }
                }
            }

            if let Some(e) = seq_error {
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

            if let Some(existing_base) = dup_base_offset {
                let log_start = inner
                    .storage
                    .get_partition(&tp)
                    .map(|l| l.read().log_start_offset())
                    .unwrap_or(0);
                part_resps.push(PartitionProduceResponse {
                    index: pid,
                    error_code: ErrorCode::None.code(),
                    base_offset: existing_base,
                    log_append_time_ms: -1,
                    log_start_offset: log_start,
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
            let (append_res, log_start) = {
                let mut log = log_arc.write();
                let res = log.append_validated_batches(
                    parsed_batches,
                    pmeta.leader_epoch,
                    now_ms,
                    single_isr,
                );
                if let Ok(ref ar) = res {
                    // Advance HW before computing LSO so set_high_watermark() does not
                    // clobber the open-transaction LSO hold-back back up to HW.
                    if single_isr {
                        log.set_high_watermark(ar.next_offset);
                    } else {
                        let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                            LeaderReplicaState::from_metadata(pmeta, ar.base_offset, now_ms)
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
                                psm.record_batch(
                                    hdr.producer_id,
                                    hdr.producer_epoch,
                                    hdr.base_sequence,
                                    cur_off,
                                    last_off,
                                    hdr.max_timestamp,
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
                }
                let ls = log.log_start_offset();
                (res, ls)
            };

            match append_res {
                Ok(ar) => {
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
    // re-checking leadership and min.insync.replicas on every wakeup.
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
                let notifier = inner.purgatory.hw_notifier(&tp);
                let _ = Purgatory::wait_with_timeout(notifier, remaining).await;
            }
        }
    }

    Ok(Some(ResponseBody::Produce(ProduceResponse {
        responses: topic_responses,
        throttle_time_ms,
        ..Default::default()
    })))
}

pub async fn handle_fetch(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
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
    let read_committed = IsolationLevel::from_i8(req.isolation_level) == IsolationLevel::ReadCommitted;
    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        1024 * 1024
    };
    let min_bytes = req.min_bytes.max(1) as usize;
    let max_wait = Duration::from_millis(req.max_wait_ms.clamp(0, 10_000) as u64);
    let deadline = tokio::time::Instant::now() + max_wait;
    let mut purgatory_wait = Duration::ZERO;

    // First attempt + optional long-poll Purgatory wait if consumer requested min_bytes > 0
    loop {
        let (responses, total_bytes, first_wait_tp, isr_expand_cmds) = execute_fetch_pass(
            inner,
            conn,
            &req,
            api_version,
            replica_id,
            is_follower,
            read_committed,
            max_bytes,
        )
        .await;

        for cmd in isr_expand_cmds {
            let _ = inner.raft.propose(cmd).await;
        }

        if total_bytes >= min_bytes || is_follower || tokio::time::Instant::now() >= deadline {
            inner
                .metrics
                .bytes_out_total
                .fetch_add(total_bytes as u64, Ordering::Relaxed);
            let meta = inner.metadata_cache.load();
            let throttle_time_ms = if is_follower {
                0
            } else {
                inner.quotas.record_and_throttle(
                    Some(&conn.principal),
                    client_id,
                    "consumer_byte_rate",
                    total_bytes,
                    inner.clock.now_ms(),
                    &meta.client_quotas,
                )
            };
            return (
                FetchResponse {
                    throttle_time_ms,
                    error_code: ErrorCode::None.code(),
                    session_id: req.session_id,
                    responses,
                    ..Default::default()
                },
                purgatory_wait,
            );
        }

        let Some(wait_tp) = first_wait_tp else {
            return (
                FetchResponse {
                    throttle_time_ms: 0,
                    error_code: ErrorCode::None.code(),
                    session_id: req.session_id,
                    responses,
                    ..Default::default()
                },
                purgatory_wait,
            );
        };
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return (
                FetchResponse {
                    throttle_time_ms: 0,
                    error_code: ErrorCode::None.code(),
                    session_id: req.session_id,
                    responses,
                    ..Default::default()
                },
                purgatory_wait,
            );
        }
        let notifier = inner.purgatory.fetch_notifier(&wait_tp);
        let wait_start = std::time::Instant::now();
        let _ = Purgatory::wait_with_timeout(notifier, remaining).await;
        purgatory_wait = purgatory_wait.saturating_add(wait_start.elapsed());
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_fetch_pass(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: &FetchRequest,
    api_version: i16,
    replica_id: i32,
    is_follower: bool,
    read_committed: bool,
    max_bytes: usize,
) -> (
    Vec<FetchableTopicResponse>,
    usize,
    Option<TopicPartition>,
    Vec<MetadataCommand>,
) {
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();
    let mut total_bytes = 0usize;
    let mut first_wait_tp = None;
    let mut isr_cmds = Vec::new();
    let mut topic_responses = Vec::with_capacity(req.topics.len());

    for topic_req in &req.topics {
        let resolved = if !topic_req.topic.is_empty() {
            meta.topics.get(&topic_req.topic)
        } else if !topic_req.topic_id.is_nil() {
            meta.topic_by_id(&topic_req.topic_id)
        } else {
            None
        };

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
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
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
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    ..Default::default()
                });
                continue;
            }

            let tp = TopicPartition::new(&topic_name, pid);
            if first_wait_tp.is_none() {
                first_wait_tp = Some(tp.clone());
            }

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

            // If this is a Follower replica fetching, advance LeaderReplicaState, HW & log_start_offset!
            if is_follower {
                let (leader_leo, leader_lso) = {
                    let g = log_arc.read();
                    (g.log_end_offset(), g.log_start_offset())
                };
                let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                    LeaderReplicaState::from_metadata(pmeta, leader_leo, now_ms)
                });
                lst.update_leader_log_start_offset(leader_lso);
                let (new_hw, isr_decision) = lst.on_follower_fetch_with_start(
                    replica_id,
                    part_req.fetch_offset,
                    part_req.log_start_offset,
                    now_ms,
                );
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
                    isr_cmds.push(MetadataCommand::AlterPartition {
                        topic: tp.topic.clone(),
                        partition: tp.partition,
                        leader_epoch: pmeta.leader_epoch,
                        new_isr: dec.new_isr,
                    });
                }
            }

            let legacy_target_magic = if !is_follower && api_version <= 1 {
                Some(RECORD_BATCH_MAGIC_V0)
            } else if !is_follower && api_version <= 3 {
                Some(RECORD_BATCH_MAGIC_V1)
            } else {
                None
            };
            let part_budget = (part_req.partition_max_bytes.max(1024) as usize)
                .min(max_bytes.saturating_sub(total_bytes).max(1024));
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
                        for (_, frame) in &fr.batches {
                            if let Ok(converted) = downconvert_v2_to_legacy(frame, target_magic) {
                                buf.extend_from_slice(&converted);
                            }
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

    (topic_responses, total_bytes, first_wait_tp, isr_cmds)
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
    let read_committed = IsolationLevel::from_i8(req.isolation_level) == IsolationLevel::ReadCommitted;
    let mut topics = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &t.name,
            OP_DESCRIBE,
            &meta.acls,
        ) {
            let parts = t
                .partitions
                .into_iter()
                .map(|p| ListOffsetsPartitionResponse {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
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
            let eff_start = effective_log_start_offset(&meta, &tp, log.log_start_offset());
            let (ts, offset) = match p.timestamp {
                -2 => (-1, eff_start),
                -1 => (
                    -1,
                    if read_committed {
                        log.last_stable_offset()
                    } else {
                        log.high_watermark()
                    },
                ),
                -3 => (-1, log.high_watermark().saturating_sub(1).max(eff_start)),
                target_ts => match log.find_offset_by_timestamp(target_ts) {
                    Ok(Some((found_ts, off))) => (found_ts, off),
                    _ => (-1, -1),
                },
            };
            parts.push(ListOffsetsPartitionResponse {
                partition_index: p.partition_index,
                error_code: ErrorCode::None.code(),
                old_style_offsets: if offset >= 0 { vec![offset] } else { vec![] },
                timestamp: ts,
                offset,
                leader_epoch: pmeta.leader_epoch,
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
                            let notifier = inner.purgatory.hw_notifier(&tp);
                            let wait_dur = (deadline - now_inst).min(Duration::from_millis(50));
                            let _ = Purgatory::wait_with_timeout(notifier, wait_dur).await;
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
