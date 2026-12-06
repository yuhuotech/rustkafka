use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::{BoundedRegex, ErrorCode, TopicPartition};
use rk_coordinator::{CommittedOffset, InitProducerAction, TxnState};
use rk_protocol::messages::add_offsets_to_txn_request::AddOffsetsToTxnRequest;
use rk_protocol::messages::add_offsets_to_txn_response::AddOffsetsToTxnResponse;
use rk_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use rk_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnResponse, AddPartitionsToTxnResult,
    AddPartitionsToTxnTopicResult,
};
use rk_protocol::messages::describe_producers_request::DescribeProducersRequest;
use rk_protocol::messages::describe_producers_response::{
    DescribeProducersResponse, PartitionResponse, ProducerState, TopicResponse,
};
use rk_protocol::messages::describe_transactions_request::DescribeTransactionsRequest;
use rk_protocol::messages::describe_transactions_response::{
    DescribeTransactionsResponse, TopicData, TransactionState,
};
use rk_protocol::messages::end_txn_request::EndTxnRequest;
use rk_protocol::messages::end_txn_response::EndTxnResponse;
use rk_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use rk_protocol::messages::init_producer_id_response::InitProducerIdResponse;
use rk_protocol::messages::list_transactions_request::ListTransactionsRequest;
use rk_protocol::messages::list_transactions_response::{
    ListTransactionsResponse, TransactionState as ListedTxnState,
};
use rk_protocol::messages::txn_offset_commit_request::TxnOffsetCommitRequest;
use rk_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponse, TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use rk_protocol::messages::write_txn_markers_request::WriteTxnMarkersRequest;
use rk_protocol::messages::write_txn_markers_response::{
    WritableTxnMarkerPartitionResult, WritableTxnMarkerResult, WritableTxnMarkerTopicResult,
    WriteTxnMarkersResponse,
};
use rk_security::{OP_CLUSTER_ACTION, OP_DESCRIBE, OP_READ, OP_WRITE};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{
    authorize_cluster, authorize_group, authorize_topic, authorize_txn, ensure_is_coordinator,
    map_producer_fenced_error,
};

use super::engine::{
    MarkerWriteParams, allocate_raft_pid, execute_end_txn_plan, replicate_txn_state,
    write_marker_to_partition,
};

fn init_producer_err(error_code: i16) -> InitProducerIdResponse {
    InitProducerIdResponse {
        throttle_time_ms: 0,
        error_code,
        producer_id: -1,
        producer_epoch: -1,
        ..Default::default()
    }
}

fn add_partitions_topics_error(
    topics: Vec<AddPartitionsToTxnTopic>,
    error_code: i16,
) -> Vec<AddPartitionsToTxnTopicResult> {
    topics
        .into_iter()
        .map(|top| AddPartitionsToTxnTopicResult {
            name: top.name,
            results_by_partition: top
                .partitions
                .into_iter()
                .map(|pid| AddPartitionsToTxnPartitionResult {
                    partition_index: pid,
                    partition_error_code: error_code,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect()
}

pub async fn handle_init_producer_id(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: InitProducerIdRequest,
) -> InitProducerIdResponse {
    if let Some(tid) = req.transactional_id.as_deref() {
        if let Err(ec) = ensure_is_coordinator(inner).await {
            return init_producer_err(ec.code());
        }
        let meta = inner.metadata_cache.load();
        if !authorize_txn(inner, conn, &meta, tid, OP_WRITE) {
            return init_producer_err(ErrorCode::TransactionalIdAuthorizationFailed.code());
        }
    }
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();

    // Ephemeral idempotent-only InitProducerId: ALWAYS allocate cluster-unique PID via Raft
    if req.transactional_id.is_none() {
        return match allocate_raft_pid(inner).await {
            Ok(pid) => InitProducerIdResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::None.code(),
                producer_id: pid,
                producer_epoch: 0,
                ..Default::default()
            },
            Err(ec) => init_producer_err(ec.code()),
        };
    }

    let tid = req.transactional_id.as_deref().unwrap_or_default();
    let txn_lock = inner.txn_end_lock(tid);
    let _txn_guard = txn_lock.lock().await;
    let coord_epoch = inner.current_coordinator_epoch();

    // For an existing transactional_id with an Ongoing/Prepare* transaction, fence the prior
    // producer and durably complete all Abort/Commit markers BEFORE issuing a new epoch.
    let mut pre_allocated_pid: Option<i64> = None;
    for _ in 0..3 {
        let action = {
            let mut tc = inner.txn_coordinator.write();
            tc.prepare_init_producer_id_v2(
                req.transactional_id.as_deref(),
                req.transaction_timeout_ms,
                req.producer_id,
                req.producer_epoch,
                req.enable2_pc,
                req.keep_prepared_txn,
                pre_allocated_pid.take(),
                true,
                now_ms,
            )
        };
        match action {
            Ok(InitProducerAction::NeedRaftPidAllocation) => match allocate_raft_pid(inner).await {
                Ok(pid) => {
                    pre_allocated_pid = Some(pid);
                    continue;
                }
                Err(ec) => return init_producer_err(ec.code()),
            },
            Ok(InitProducerAction::Ready {
                producer_id: pid,
                producer_epoch: epoch,
            }) => {
                if let Err(err) = replicate_txn_state(inner, tid).await {
                    return init_producer_err(err.to_error_code().code());
                }
                return InitProducerIdResponse {
                    throttle_time_ms: 0,
                    error_code: ErrorCode::None.code(),
                    producer_id: pid,
                    producer_epoch: epoch,
                    ..Default::default()
                };
            }
            Ok(InitProducerAction::FinishPending {
                plan,
                newly_prepared_abort,
                previous_epoch,
            }) => {
                if newly_prepared_abort && let Err(err) = replicate_txn_state(inner, tid).await {
                    inner
                        .txn_coordinator
                        .write()
                        .rollback_fenced_abort(tid, previous_epoch);
                    return init_producer_err(err.to_error_code().code());
                }
                if let Err(err) = execute_end_txn_plan(inner, tid, plan, coord_epoch, now_ms).await
                {
                    tracing::warn!(
                        transactional_id = %tid,
                        %err,
                        "InitProducerId takeover abort incomplete; asking client to retry"
                    );
                    return init_producer_err(ErrorCode::ConcurrentTransactions.code());
                }
            }
            Err(e) => return init_producer_err(e.to_error_code().code()),
        }
    }

    init_producer_err(ErrorCode::ConcurrentTransactions.code())
}

pub async fn handle_add_partitions_to_txn(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: AddPartitionsToTxnRequest,
) -> AddPartitionsToTxnResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        if api_version >= 4 {
            return AddPartitionsToTxnResponse {
                throttle_time_ms: 0,
                error_code: ec.code(),
                ..Default::default()
            };
        }
        return AddPartitionsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            results_by_topic_v3_and_below: add_partitions_topics_error(
                req.v3_and_below_topics,
                ec.code(),
            ),
            ..Default::default()
        };
    }

    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();

    if api_version >= 4 {
        let cluster_action_ok = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
        let mut results_by_transaction = Vec::with_capacity(req.transactions.len());
        let mut tids_to_replicate = Vec::new();
        {
            let mut tc = inner.txn_coordinator.write();
            for t in req.transactions {
                let auth_ok = if t.verify_only {
                    cluster_action_ok
                } else {
                    authorize_txn(inner, conn, &meta, &t.transactional_id, OP_WRITE)
                };
                if !auth_ok {
                    let err_code = if t.verify_only {
                        ErrorCode::ClusterAuthorizationFailed.code()
                    } else {
                        ErrorCode::TransactionalIdAuthorizationFailed.code()
                    };
                    results_by_transaction.push(AddPartitionsToTxnResult {
                        transactional_id: t.transactional_id,
                        topic_results: add_partitions_topics_error(t.topics, err_code),
                        ..Default::default()
                    });
                    continue;
                }

                if t.verify_only {
                    let topic_results = t
                        .topics
                        .into_iter()
                        .map(|top| AddPartitionsToTxnTopicResult {
                            name: top.name.clone(),
                            results_by_partition: top
                                .partitions
                                .into_iter()
                                .map(|pid| {
                                    let exists = meta
                                        .topics
                                        .get(&top.name)
                                        .is_some_and(|tm| tm.partitions.contains_key(&pid));
                                    let pcode = if !exists {
                                        ErrorCode::UnknownTopicOrPartition.code()
                                    } else {
                                        let tp = TopicPartition::new(&top.name, pid);
                                        match tc.verify_partition_in_txn(
                                            &t.transactional_id,
                                            t.producer_id,
                                            t.producer_epoch,
                                            &tp,
                                        ) {
                                            Ok(true) => ErrorCode::None.code(),
                                            Ok(false) => ErrorCode::InvalidTxnState.code(),
                                            Err(e) => map_producer_fenced_error(
                                                e.to_error_code(),
                                                api_version,
                                                2,
                                            ),
                                        }
                                    };
                                    AddPartitionsToTxnPartitionResult {
                                        partition_index: pid,
                                        partition_error_code: pcode,
                                        ..Default::default()
                                    }
                                })
                                .collect(),
                            ..Default::default()
                        })
                        .collect();
                    results_by_transaction.push(AddPartitionsToTxnResult {
                        transactional_id: t.transactional_id,
                        topic_results,
                        ..Default::default()
                    });
                    continue;
                }

                let mut valid_tps = Vec::new();
                for top in &t.topics {
                    if authorize_topic(inner, conn, &meta, &top.name, OP_WRITE)
                        && let Some(tm) = meta.topics.get(&top.name)
                    {
                        for &pid in &top.partitions {
                            if tm.partitions.contains_key(&pid) {
                                valid_tps.push(TopicPartition::new(&top.name, pid));
                            }
                        }
                    }
                }
                let code = if valid_tps.is_empty() && !t.topics.is_empty() {
                    ErrorCode::None.code()
                } else {
                    match tc.add_partitions_to_txn(
                        &t.transactional_id,
                        t.producer_id,
                        t.producer_epoch,
                        &valid_tps,
                        now_ms,
                    ) {
                        Ok(()) => {
                            if !valid_tps.is_empty() {
                                tids_to_replicate.push(t.transactional_id.clone());
                            }
                            ErrorCode::None.code()
                        }
                        Err(e) => map_producer_fenced_error(e.to_error_code(), api_version, 2),
                    }
                };
                let topic_results = t
                    .topics
                    .into_iter()
                    .map(|top| {
                        let topic_ok = authorize_topic(inner, conn, &meta, &top.name, OP_WRITE);
                        let tmeta = meta.topics.get(&top.name);
                        AddPartitionsToTxnTopicResult {
                            name: top.name,
                            results_by_partition: top
                                .partitions
                                .into_iter()
                                .map(|pid| {
                                    let pcode = if !topic_ok {
                                        ErrorCode::TopicAuthorizationFailed.code()
                                    } else if tmeta
                                        .is_none_or(|tm| !tm.partitions.contains_key(&pid))
                                    {
                                        ErrorCode::UnknownTopicOrPartition.code()
                                    } else {
                                        code
                                    };
                                    AddPartitionsToTxnPartitionResult {
                                        partition_index: pid,
                                        partition_error_code: pcode,
                                        ..Default::default()
                                    }
                                })
                                .collect(),
                            ..Default::default()
                        }
                    })
                    .collect();
                results_by_transaction.push(AddPartitionsToTxnResult {
                    transactional_id: t.transactional_id,
                    topic_results,
                    ..Default::default()
                });
            }
        }
        for tid in tids_to_replicate {
            if let Err(err) = replicate_txn_state(inner, &tid).await {
                let ec = err.to_error_code().code();
                for tr in &mut results_by_transaction {
                    if tr.transactional_id == tid {
                        for top in &mut tr.topic_results {
                            for p in &mut top.results_by_partition {
                                if p.partition_error_code == 0 {
                                    p.partition_error_code = ec;
                                }
                            }
                        }
                    }
                }
            }
        }
        return AddPartitionsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            results_by_transaction,
            ..Default::default()
        };
    }

    if !authorize_txn(
        inner,
        conn,
        &meta,
        &req.v3_and_below_transactional_id,
        OP_WRITE,
    ) {
        return AddPartitionsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            results_by_topic_v3_and_below: add_partitions_topics_error(
                req.v3_and_below_topics,
                ErrorCode::TransactionalIdAuthorizationFailed.code(),
            ),
            ..Default::default()
        };
    }

    let mut tps = Vec::new();
    for top in &req.v3_and_below_topics {
        if authorize_topic(inner, conn, &meta, &top.name, OP_WRITE)
            && let Some(tm) = meta.topics.get(&top.name)
        {
            for &pid in &top.partitions {
                if tm.partitions.contains_key(&pid) {
                    tps.push(TopicPartition::new(&top.name, pid));
                }
            }
        }
    }
    let mut code = if tps.is_empty() && !req.v3_and_below_topics.is_empty() {
        ErrorCode::None.code()
    } else {
        match inner.txn_coordinator.write().add_partitions_to_txn(
            &req.v3_and_below_transactional_id,
            req.v3_and_below_producer_id,
            req.v3_and_below_producer_epoch,
            &tps,
            now_ms,
        ) {
            Ok(()) => ErrorCode::None.code(),
            Err(e) => map_producer_fenced_error(e.to_error_code(), api_version, 2),
        }
    };
    if code == ErrorCode::None.code()
        && !tps.is_empty()
        && let Err(err) = replicate_txn_state(inner, &req.v3_and_below_transactional_id).await
    {
        code = err.to_error_code().code();
    }
    let results_by_topic_v3_and_below = req
        .v3_and_below_topics
        .into_iter()
        .map(|top| {
            let topic_ok = authorize_topic(inner, conn, &meta, &top.name, OP_WRITE);
            let tmeta = meta.topics.get(&top.name);
            AddPartitionsToTxnTopicResult {
                name: top.name,
                results_by_partition: top
                    .partitions
                    .into_iter()
                    .map(|pid| {
                        let pcode = if !topic_ok {
                            ErrorCode::TopicAuthorizationFailed.code()
                        } else if tmeta.is_none_or(|tm| !tm.partitions.contains_key(&pid)) {
                            ErrorCode::UnknownTopicOrPartition.code()
                        } else {
                            code
                        };
                        AddPartitionsToTxnPartitionResult {
                            partition_index: pid,
                            partition_error_code: pcode,
                            ..Default::default()
                        }
                    })
                    .collect(),
                ..Default::default()
            }
        })
        .collect();

    AddPartitionsToTxnResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        results_by_topic_v3_and_below,
        ..Default::default()
    }
}

pub async fn handle_add_offsets_to_txn(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: AddOffsetsToTxnRequest,
) -> AddOffsetsToTxnResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return AddOffsetsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_txn(inner, conn, &meta, &req.transactional_id, OP_WRITE) {
        return AddOffsetsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        return AddOffsetsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let mut code = match inner.txn_coordinator.write().add_offsets_to_txn(
        &req.transactional_id,
        req.producer_id,
        req.producer_epoch,
        &req.group_id,
        inner.clock.now_ms(),
    ) {
        Ok(()) => ErrorCode::None.code(),
        Err(e) => map_producer_fenced_error(e.to_error_code(), api_version, 2),
    };
    if code == ErrorCode::None.code()
        && let Err(err) = replicate_txn_state(inner, &req.transactional_id).await
    {
        code = err.to_error_code().code();
    }
    AddOffsetsToTxnResponse {
        throttle_time_ms: 0,
        error_code: code,
        ..Default::default()
    }
}

pub async fn handle_txn_offset_commit(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: TxnOffsetCommitRequest,
) -> TxnOffsetCommitResponse {
    let meta = inner.metadata_cache.load();
    let pre_err = if let Err(ec) = ensure_is_coordinator(inner).await {
        Some(ec.code())
    } else if !authorize_txn(inner, conn, &meta, &req.transactional_id, OP_WRITE) {
        Some(ErrorCode::TransactionalIdAuthorizationFailed.code())
    } else if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        Some(ErrorCode::GroupAuthorizationFailed.code())
    } else {
        // KIP-447 (TxnOffsetCommit v3+): fence stale consumer group generation/member/instance
        let grp_check = inner.group_coordinator.read().validate_offset_commit(
            &req.group_id,
            req.generation_id_or_member_epoch,
            &req.member_id,
            req.group_instance_id.as_deref(),
        );
        if grp_check != ErrorCode::None {
            Some(grp_check.code())
        } else {
            None
        }
    };
    if let Some(ec) = pre_err {
        let topics = req
            .topics
            .into_iter()
            .map(|t| {
                let tid = if !t.topic_id.is_nil() {
                    t.topic_id
                } else {
                    meta.topics
                        .get(&t.name)
                        .map_or(uuid::Uuid::nil(), |tm| tm.topic_id)
                };
                TxnOffsetCommitResponseTopic {
                    name: t.name,
                    topic_id: tid,
                    partitions: t
                        .partitions
                        .into_iter()
                        .map(|p| TxnOffsetCommitResponsePartition {
                            partition_index: p.partition_index,
                            error_code: ec,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }
            })
            .collect();
        return TxnOffsetCommitResponse {
            throttle_time_ms: 0,
            topics,
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();
    let mut staged = Vec::new();
    let mut resolved_topics: Vec<(String, uuid::Uuid, Vec<i32>, ErrorCode)> =
        Vec::with_capacity(req.topics.len());
    for t in &req.topics {
        let (tname, tid, pre_topic_err) =
            if api_version >= 6 || (t.name.is_empty() && !t.topic_id.is_nil()) {
                match meta.topic_by_id(&t.topic_id) {
                    Some(tm) => (tm.name.clone(), tm.topic_id, ErrorCode::None),
                    None => (String::new(), t.topic_id, ErrorCode::UnknownTopicId),
                }
            } else {
                let id = meta
                    .topics
                    .get(&t.name)
                    .map_or(t.topic_id, |tm| tm.topic_id);
                (t.name.clone(), id, ErrorCode::None)
            };
        let topic_err = if pre_topic_err != ErrorCode::None {
            pre_topic_err
        } else if !authorize_topic(inner, conn, &meta, &tname, OP_READ) {
            ErrorCode::TopicAuthorizationFailed
        } else {
            ErrorCode::None
        };
        let pids: Vec<i32> = t.partitions.iter().map(|p| p.partition_index).collect();
        if topic_err == ErrorCode::None {
            for p in &t.partitions {
                staged.push((
                    TopicPartition::new(&tname, p.partition_index),
                    CommittedOffset {
                        offset: p.committed_offset,
                        leader_epoch: p.committed_leader_epoch,
                        metadata: p.committed_metadata.clone(),
                        commit_timestamp_ms: now_ms,
                    },
                ));
            }
        }
        resolved_topics.push((tname, tid, pids, topic_err));
    }
    let has_staged = !staged.is_empty();
    let mut code = match inner.txn_coordinator.write().stage_txn_offsets(
        &req.transactional_id,
        req.producer_id,
        req.producer_epoch,
        &req.group_id,
        staged,
        now_ms,
    ) {
        Ok(()) => ErrorCode::None.code(),
        Err(e) => map_producer_fenced_error(e.to_error_code(), api_version, 3),
    };
    if code == ErrorCode::None.code()
        && has_staged
        && let Err(err) = replicate_txn_state(inner, &req.transactional_id).await
    {
        code = err.to_error_code().code();
    }

    let topics = resolved_topics
        .into_iter()
        .map(
            |(name, topic_id, pids, topic_err)| TxnOffsetCommitResponseTopic {
                name,
                topic_id,
                partitions: pids
                    .into_iter()
                    .map(|partition_index| TxnOffsetCommitResponsePartition {
                        partition_index,
                        error_code: if topic_err != ErrorCode::None {
                            topic_err.code()
                        } else {
                            code
                        },
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .collect();

    TxnOffsetCommitResponse {
        throttle_time_ms: 0,
        topics,
        ..Default::default()
    }
}

pub async fn handle_end_txn(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: EndTxnRequest,
) -> EndTxnResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return EndTxnResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_txn(inner, conn, &meta, &req.transactional_id, OP_WRITE) {
        return EndTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let txn_lock = inner.txn_end_lock(&req.transactional_id);
    let _txn_guard = txn_lock.lock().await;
    let now_ms = inner.clock.now_ms();
    let coord_epoch = inner.current_coordinator_epoch();

    let plan = {
        let mut tc = inner.txn_coordinator.write();
        match tc.prepare_end_txn(
            &req.transactional_id,
            req.producer_id,
            req.producer_epoch,
            req.committed,
            now_ms,
        ) {
            Ok(p) => p,
            Err(e) => {
                return EndTxnResponse {
                    throttle_time_ms: 0,
                    error_code: map_producer_fenced_error(e.to_error_code(), api_version, 2),
                    ..Default::default()
                };
            }
        }
    };

    // Idempotent retry on an already-completed transaction (including KIP-890 EndTxn v5 retries)
    if plan.already_completed {
        let (resp_pid, resp_epoch) = if api_version >= 5 {
            (plan.producer_id, plan.producer_epoch)
        } else {
            (-1, -1)
        };
        return EndTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            producer_id: resp_pid,
            producer_epoch: resp_epoch,
            ..Default::default()
        };
    }

    // Persist PrepareCommit / PrepareAbort to Raft BEFORE dispatching markers so a Controller
    // crash mid-propagation is seamlessly recovered by the newly elected Controller.
    if plan.newly_prepared
        && let Err(err) = replicate_txn_state(inner, &req.transactional_id).await
    {
        inner
            .txn_coordinator
            .write()
            .rollback_prepare(&req.transactional_id);
        return EndTxnResponse {
            throttle_time_ms: 0,
            error_code: err.to_error_code().code(),
            ..Default::default()
        };
    }

    let mut code =
        match execute_end_txn_plan(inner, &req.transactional_id, plan, coord_epoch, now_ms).await {
            Ok(()) => ErrorCode::None.code(),
            Err(err) => err.to_error_code().code(),
        };

    // KIP-890 (Transactions v2, EndTxn v5+): bump producer_epoch on every completed EndTxn
    // (allocating a Raft PID if epoch rolled over `i16::MAX`) and replicate durably before replying.
    let (resp_pid, resp_epoch) = if api_version >= 5 && code == ErrorCode::None.code() {
        let allocated_pid = if inner
            .txn_coordinator
            .read()
            .needs_pid_rollover(&req.transactional_id)
        {
            match allocate_raft_pid(inner).await {
                Ok(pid) => Some(pid),
                Err(ec) => {
                    code = ec.code();
                    None
                }
            }
        } else {
            None
        };
        if code == ErrorCode::None.code() {
            let bumped = inner
                .txn_coordinator
                .write()
                .bump_epoch_for_end_txn_v5_with_pid(
                    &req.transactional_id,
                    allocated_pid,
                    req.committed,
                    now_ms,
                );
            if let Some((new_pid, new_ep)) = bumped {
                if let Err(err) = replicate_txn_state(inner, &req.transactional_id).await {
                    code = err.to_error_code().code();
                    (-1, -1)
                } else {
                    (new_pid, new_ep)
                }
            } else {
                (-1, -1)
            }
        } else {
            (-1, -1)
        }
    } else {
        (-1, -1)
    };

    EndTxnResponse {
        throttle_time_ms: 0,
        error_code: code,
        producer_id: resp_pid,
        producer_epoch: resp_epoch,
        ..Default::default()
    }
}

pub async fn handle_write_txn_markers(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: WriteTxnMarkersRequest,
) -> WriteTxnMarkersResponse {
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();
    let cluster_ok = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let mut results = Vec::with_capacity(req.markers.len());
    for m in req.markers {
        let mut topic_res = Vec::with_capacity(m.topics.len());
        for t in m.topics {
            let mut part_res = Vec::with_capacity(t.partition_indexes.len());
            for pid in t.partition_indexes {
                if !cluster_ok {
                    part_res.push(WritableTxnMarkerPartitionResult {
                        partition_index: pid,
                        error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                        ..Default::default()
                    });
                    continue;
                }
                let tp = TopicPartition::new(&t.name, pid);
                let code = match meta
                    .topics
                    .get(&t.name)
                    .and_then(|tm| tm.partitions.get(&pid).map(|pm| (tm, pm)))
                {
                    None => ErrorCode::UnknownTopicOrPartition.code(),
                    Some((_, pmeta)) if pmeta.leader != inner.config.node_id => {
                        ErrorCode::NotLeaderOrFollower.code()
                    }
                    Some((tmeta, pmeta)) => {
                        let min_isr = tmeta
                            .configs
                            .get("min.insync.replicas")
                            .and_then(|v| v.parse::<i16>().ok())
                            .unwrap_or(inner.config.defaults.min_insync_replicas);
                        match write_marker_to_partition(
                            inner,
                            MarkerWriteParams {
                                tp: &tp,
                                topic_id: Some(tmeta.topic_id),
                                pmeta,
                                min_isr,
                                leader_epoch: pmeta.leader_epoch,
                                producer_id: m.producer_id,
                                producer_epoch: m.producer_epoch,
                                coordinator_epoch: m.coordinator_epoch,
                                is_commit: m.transaction_result,
                                now_ms,
                            },
                        )
                        .await
                        {
                            Ok(()) => ErrorCode::None.code(),
                            Err(e) => e.to_error_code().code(),
                        }
                    }
                };
                part_res.push(WritableTxnMarkerPartitionResult {
                    partition_index: pid,
                    error_code: code,
                    ..Default::default()
                });
            }
            topic_res.push(WritableTxnMarkerTopicResult {
                name: t.name,
                partitions: part_res,
                ..Default::default()
            });
        }
        results.push(WritableTxnMarkerResult {
            producer_id: m.producer_id,
            topics: topic_res,
            ..Default::default()
        });
    }
    WriteTxnMarkersResponse {
        markers: results,
        ..Default::default()
    }
}

pub fn handle_describe_transactions(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeTransactionsRequest,
) -> DescribeTransactionsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let tc = inner.txn_coordinator.read();
    let states = req
        .transactional_ids
        .into_iter()
        .map(|tid| {
            if !authorize_txn(inner, conn, &meta, &tid, OP_DESCRIBE) {
                return TransactionState {
                    error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
                    transactional_id: tid,
                    ..Default::default()
                };
            }
            match tc.describe(&tid) {
                Some(tmeta) => {
                    let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                    for tp in &tmeta.partitions {
                        by_topic
                            .entry(tp.topic.clone())
                            .or_default()
                            .push(tp.partition);
                    }
                    TransactionState {
                        error_code: ErrorCode::None.code(),
                        transactional_id: tmeta.transactional_id.clone(),
                        transaction_state: tmeta.state.as_kafka_str().to_string(),
                        transaction_timeout_ms: tmeta.txn_timeout_ms,
                        transaction_start_time_ms: tmeta.txn_start_ms,
                        producer_id: tmeta.producer_id,
                        producer_epoch: tmeta.producer_epoch,
                        topics: by_topic
                            .into_iter()
                            .map(|(topic, partitions)| TopicData {
                                topic,
                                partitions,
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }
                }
                None => TransactionState {
                    error_code: ErrorCode::TransactionalIdNotFound.code(),
                    transactional_id: tid,
                    ..Default::default()
                },
            }
        })
        .collect();
    DescribeTransactionsResponse {
        throttle_time_ms: 0,
        transaction_states: states,
        ..Default::default()
    }
}

fn is_known_txn_state_name(s: &str) -> bool {
    [
        TxnState::Empty,
        TxnState::Ongoing,
        TxnState::PrepareCommit,
        TxnState::PrepareAbort,
        TxnState::CompleteCommit,
        TxnState::CompleteAbort,
        TxnState::Dead,
    ]
    .iter()
    .any(|st| st.as_kafka_str().eq_ignore_ascii_case(s))
}

pub fn handle_list_transactions(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ListTransactionsRequest,
) -> ListTransactionsResponse {
    inner.sync_coordinators_if_needed();
    let compiled_regex = match req
        .transactional_id_pattern
        .as_deref()
        .filter(|p| !p.is_empty())
    {
        Some(pat) => match BoundedRegex::compile(pat) {
            Ok(re) => Some(re),
            Err(_) => {
                return ListTransactionsResponse {
                    throttle_time_ms: 0,
                    error_code: ErrorCode::InvalidRegularExpression.code(),
                    ..Default::default()
                };
            }
        },
        None => None,
    };

    let mut unknown_state_filters = Vec::new();
    let mut valid_state_filters = Vec::new();
    for sf in &req.state_filters {
        if is_known_txn_state_name(sf) {
            valid_state_filters.push(sf.as_str());
        } else {
            unknown_state_filters.push(sf.clone());
        }
    }

    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();
    let tc = inner.txn_coordinator.read();
    let states = tc
        .list()
        .into_iter()
        .filter(|m| {
            let state_ok = if req.state_filters.is_empty() {
                true
            } else {
                valid_state_filters
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(m.state.as_kafka_str()))
            };
            let duration_ok = if req.duration_filter >= 0 {
                matches!(
                    m.state,
                    TxnState::Ongoing | TxnState::PrepareCommit | TxnState::PrepareAbort
                ) && now_ms.saturating_sub(m.txn_start_ms) >= req.duration_filter
            } else {
                true
            };
            authorize_txn(inner, conn, &meta, &m.transactional_id, OP_DESCRIBE)
                && state_ok
                && duration_ok
                && (req.producer_id_filters.is_empty()
                    || req.producer_id_filters.contains(&m.producer_id))
                && compiled_regex
                    .as_ref()
                    .is_none_or(|re| re.is_full_match(&m.transactional_id))
        })
        .map(|m| ListedTxnState {
            transactional_id: m.transactional_id.clone(),
            producer_id: m.producer_id,
            transaction_state: m.state.as_kafka_str().to_string(),
            ..Default::default()
        })
        .collect();
    ListTransactionsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        unknown_state_filters,
        transaction_states: states,
        ..Default::default()
    }
}

pub fn handle_describe_producers(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeProducersRequest,
) -> DescribeProducersResponse {
    let meta = inner.metadata_cache.load();
    let coord_epoch = inner.current_coordinator_epoch();
    let topics = req
        .topics
        .into_iter()
        .map(|t| {
            let topic_ok = authorize_topic(inner, conn, &meta, &t.name, OP_READ);
            let tmeta = meta.topics.get(&t.name);
            let partitions = t
                .partition_indexes
                .into_iter()
                .map(|pid| {
                    if !topic_ok {
                        return PartitionResponse {
                            partition_index: pid,
                            error_code: ErrorCode::TopicAuthorizationFailed.code(),
                            ..Default::default()
                        };
                    }
                    let Some(pmeta) = tmeta.and_then(|tm| tm.partitions.get(&pid)) else {
                        return PartitionResponse {
                            partition_index: pid,
                            error_code: ErrorCode::UnknownTopicOrPartition.code(),
                            ..Default::default()
                        };
                    };
                    if pmeta.leader != inner.config.node_id {
                        return PartitionResponse {
                            partition_index: pid,
                            error_code: ErrorCode::NotLeaderOrFollower.code(),
                            ..Default::default()
                        };
                    }
                    let tp = TopicPartition::new(&t.name, pid);
                    let active_producers = inner
                        .producer_states
                        .get(&tp)
                        .map(|psm| {
                            psm.active_producers_detailed()
                                .into_iter()
                                .map(|(producer_id, epoch, last_seq, _, txn_start, last_ts)| {
                                    ProducerState {
                                        producer_id,
                                        producer_epoch: i32::from(epoch),
                                        last_sequence: last_seq,
                                        last_timestamp: last_ts,
                                        coordinator_epoch: coord_epoch,
                                        current_txn_start_offset: txn_start.unwrap_or(-1),
                                        ..Default::default()
                                    }
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    PartitionResponse {
                        partition_index: pid,
                        error_code: ErrorCode::None.code(),
                        active_producers,
                        ..Default::default()
                    }
                })
                .collect();
            TopicResponse {
                name: t.name,
                partitions,
                ..Default::default()
            }
        })
        .collect();
    DescribeProducersResponse {
        throttle_time_ms: 0,
        topics,
        ..Default::default()
    }
}
