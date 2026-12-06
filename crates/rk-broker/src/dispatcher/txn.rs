use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rk_common::{BoundedRegex, ErrorCode, RkError, RkResult, TopicPartition};
use rk_coordinator::{CommittedOffset, EndTxnPlan, InitProducerAction, TxnState};
use rk_metadata::{MetadataApplyResult, MetadataCommand, ReplicatedOffsetRecord};
use rk_protocol::{RequestBody, ResponseBody, build_txn_control_batch};
use rk_replication::LeaderReplicaState;
use rk_protocol::messages::add_offsets_to_txn_request::AddOffsetsToTxnRequest;
use rk_protocol::messages::add_offsets_to_txn_response::AddOffsetsToTxnResponse;
use rk_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnRequest;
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
use rk_protocol::messages::write_txn_markers_request::{
    WritableTxnMarker, WritableTxnMarkerTopic, WriteTxnMarkersRequest,
};
use rk_protocol::messages::write_txn_markers_response::{
    WritableTxnMarkerPartitionResult, WritableTxnMarkerResult, WritableTxnMarkerTopicResult,
    WriteTxnMarkersResponse,
};
use rk_security::{
    OP_CLUSTER_ACTION, OP_DESCRIBE, OP_READ, OP_WRITE, RESOURCE_CLUSTER, RESOURCE_GROUP,
    RESOURCE_TOPIC, RESOURCE_TRANSACTIONAL_ID,
};
use rk_storage::AbortedTxn;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::purgatory::Purgatory;

fn txn_allowed(inner: &BrokerInner, conn: &ConnectionContext, tid: &str, op: i8) -> bool {
    let meta = inner.metadata_cache.load();
    inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_TRANSACTIONAL_ID,
        tid,
        op,
        &meta.acls,
    )
}

/// Downgrades `PRODUCER_FENCED (90)` to `INVALID_PRODUCER_EPOCH (47)` for legacy API versions
/// prior to KIP-588 (`EndTxn`/`AddPartitionsToTxn`/`AddOffsetsToTxn` < v2).
fn map_txn_error_code(err: ErrorCode, api_version: i16, min_fenced_version: i16) -> i16 {
    if err == ErrorCode::ProducerFenced && api_version < min_fenced_version {
        ErrorCode::InvalidProducerEpoch.code()
    } else {
        err.code()
    }
}

pub(crate) async fn replicate_txn_state_pub(
    inner: &Arc<BrokerInner>,
    transactional_id: &str,
) -> RkResult<()> {
    replicate_txn_state(inner, transactional_id).await
}

async fn replicate_txn_state(inner: &Arc<BrokerInner>, transactional_id: &str) -> RkResult<()> {
    let Some(rec) = inner
        .txn_coordinator
        .read()
        .export_replicated(transactional_id)
    else {
        return Ok(());
    };
    match inner
        .raft
        .propose(MetadataCommand::UpsertTransaction(rec))
        .await
    {
        Ok(MetadataApplyResult::Ok) => Ok(()),
        Ok(MetadataApplyResult::Error(code, msg)) => Err(RkError::kafka(code, msg)),
        Ok(_) => Ok(()),
        Err(e) => Err(RkError::kafka(
            ErrorCode::CoordinatorNotAvailable,
            format!("raft transaction replication failed: {e}"),
        )),
    }
}

async fn allocate_raft_pid(inner: &BrokerInner) -> Result<i64, ErrorCode> {
    match inner
        .raft
        .propose(MetadataCommand::AllocateProducerIdBlock { block_size: 1 })
        .await
    {
        Ok(MetadataApplyResult::ProducerIdBlock {
            first_producer_id, ..
        }) => Ok(first_producer_id),
        Ok(MetadataApplyResult::Error(ec, _)) => Err(ec),
        _ => Err(ErrorCode::CoordinatorNotAvailable),
    }
}

pub async fn handle_init_producer_id(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: InitProducerIdRequest,
) -> InitProducerIdResponse {
    if let Some(tid) = req.transactional_id.as_deref() {
        if let Err(ec) = super::ensure_is_coordinator(inner).await {
            return InitProducerIdResponse {
                throttle_time_ms: 0,
                error_code: ec.code(),
                producer_id: -1,
                producer_epoch: -1,
                ..Default::default()
            };
        }
        if !txn_allowed(inner, conn, tid, OP_WRITE) {
            return InitProducerIdResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
                producer_id: -1,
                producer_epoch: -1,
                ..Default::default()
            };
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
            Err(ec) => InitProducerIdResponse {
                throttle_time_ms: 0,
                error_code: ec.code(),
                producer_id: -1,
                producer_epoch: -1,
                ..Default::default()
            },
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
                Err(ec) => {
                    return InitProducerIdResponse {
                        throttle_time_ms: 0,
                        error_code: ec.code(),
                        producer_id: -1,
                        producer_epoch: -1,
                        ..Default::default()
                    };
                }
            },
            Ok(InitProducerAction::Ready {
                producer_id: pid,
                producer_epoch: epoch,
            }) => {
                if let Err(err) = replicate_txn_state(inner, tid).await {
                    return InitProducerIdResponse {
                        throttle_time_ms: 0,
                        error_code: err.to_error_code().code(),
                        producer_id: -1,
                        producer_epoch: -1,
                        ..Default::default()
                    };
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
                if newly_prepared_abort
                    && let Err(err) = replicate_txn_state(inner, tid).await
                {
                    inner
                        .txn_coordinator
                        .write()
                        .rollback_fenced_abort(tid, previous_epoch);
                    return InitProducerIdResponse {
                        throttle_time_ms: 0,
                        error_code: err.to_error_code().code(),
                        producer_id: -1,
                        producer_epoch: -1,
                        ..Default::default()
                    };
                }
                if let Err(err) = execute_end_txn_plan(inner, tid, plan, coord_epoch, now_ms).await
                {
                    tracing::warn!(
                        transactional_id = %tid,
                        %err,
                        "InitProducerId takeover abort incomplete; asking client to retry"
                    );
                    return InitProducerIdResponse {
                        throttle_time_ms: 0,
                        error_code: ErrorCode::ConcurrentTransactions.code(),
                        producer_id: -1,
                        producer_epoch: -1,
                        ..Default::default()
                    };
                }
            }
            Err(e) => {
                return InitProducerIdResponse {
                    throttle_time_ms: 0,
                    error_code: e.to_error_code().code(),
                    producer_id: -1,
                    producer_epoch: -1,
                    ..Default::default()
                };
            }
        }
    }

    InitProducerIdResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::ConcurrentTransactions.code(),
        producer_id: -1,
        producer_epoch: -1,
        ..Default::default()
    }
}

pub async fn handle_add_partitions_to_txn(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: AddPartitionsToTxnRequest,
) -> AddPartitionsToTxnResponse {
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        if api_version >= 4 {
            return AddPartitionsToTxnResponse {
                throttle_time_ms: 0,
                error_code: ec.code(),
                ..Default::default()
            };
        }
        let results_by_topic_v3_and_below = req
            .v3_and_below_topics
            .into_iter()
            .map(|top| AddPartitionsToTxnTopicResult {
                name: top.name,
                results_by_partition: top
                    .partitions
                    .into_iter()
                    .map(|pid| AddPartitionsToTxnPartitionResult {
                        partition_index: pid,
                        partition_error_code: ec.code(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return AddPartitionsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            results_by_topic_v3_and_below,
            ..Default::default()
        };
    }

    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();

    if api_version >= 4 {
        let cluster_action_ok = inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_CLUSTER_ACTION,
            &meta.acls,
        );
        let mut results_by_transaction = Vec::with_capacity(req.transactions.len());
        let mut tids_to_replicate = Vec::new();
        {
            let mut tc = inner.txn_coordinator.write();
            for t in req.transactions {
                let auth_ok = if t.verify_only {
                    cluster_action_ok
                } else {
                    inner.authorizer.is_allowed(
                        &conn.principal,
                        &conn.peer_host,
                        RESOURCE_TRANSACTIONAL_ID,
                        &t.transactional_id,
                        OP_WRITE,
                        &meta.acls,
                    )
                };
                if !auth_ok {
                    let err_code = if t.verify_only {
                        ErrorCode::ClusterAuthorizationFailed.code()
                    } else {
                        ErrorCode::TransactionalIdAuthorizationFailed.code()
                    };
                    let topic_results = t
                        .topics
                        .into_iter()
                        .map(|top| AddPartitionsToTxnTopicResult {
                            name: top.name,
                            results_by_partition: top
                                .partitions
                                .into_iter()
                                .map(|pid| AddPartitionsToTxnPartitionResult {
                                    partition_index: pid,
                                    partition_error_code: err_code,
                                    ..Default::default()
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
                                            Err(e) => map_txn_error_code(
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
                    if inner.authorizer.is_allowed(
                        &conn.principal,
                        &conn.peer_host,
                        RESOURCE_TOPIC,
                        &top.name,
                        OP_WRITE,
                        &meta.acls,
                    ) && let Some(tm) = meta.topics.get(&top.name)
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
                        Err(e) => map_txn_error_code(e.to_error_code(), api_version, 2),
                    }
                };
                let topic_results = t
                    .topics
                    .into_iter()
                    .map(|top| {
                        let topic_ok = inner.authorizer.is_allowed(
                            &conn.principal,
                            &conn.peer_host,
                            RESOURCE_TOPIC,
                            &top.name,
                            OP_WRITE,
                            &meta.acls,
                        );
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

    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_TRANSACTIONAL_ID,
        &req.v3_and_below_transactional_id,
        OP_WRITE,
        &meta.acls,
    ) {
        let results_by_topic_v3_and_below = req
            .v3_and_below_topics
            .into_iter()
            .map(|top| AddPartitionsToTxnTopicResult {
                name: top.name,
                results_by_partition: top
                    .partitions
                    .into_iter()
                    .map(|pid| AddPartitionsToTxnPartitionResult {
                        partition_index: pid,
                        partition_error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return AddPartitionsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            results_by_topic_v3_and_below,
            ..Default::default()
        };
    }

    let mut tps = Vec::new();
    for top in &req.v3_and_below_topics {
        if inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &top.name,
            OP_WRITE,
            &meta.acls,
        ) && let Some(tm) = meta.topics.get(&top.name)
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
            Err(e) => map_txn_error_code(e.to_error_code(), api_version, 2),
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
            let topic_ok = inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &top.name,
                OP_WRITE,
                &meta.acls,
            );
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
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return AddOffsetsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    if !txn_allowed(inner, conn, &req.transactional_id, OP_WRITE) {
        return AddOffsetsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_READ,
        &meta.acls,
    ) {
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
        Err(e) => map_txn_error_code(e.to_error_code(), api_version, 2),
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
    let pre_err = if let Err(ec) = super::ensure_is_coordinator(inner).await {
        Some(ec.code())
    } else if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_TRANSACTIONAL_ID,
        &req.transactional_id,
        OP_WRITE,
        &meta.acls,
    ) {
        Some(ErrorCode::TransactionalIdAuthorizationFailed.code())
    } else if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_READ,
        &meta.acls,
    ) {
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
                    meta.topics.get(&t.name).map_or(uuid::Uuid::nil(), |tm| tm.topic_id)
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
                let id = meta.topics.get(&t.name).map_or(t.topic_id, |tm| tm.topic_id);
                (t.name.clone(), id, ErrorCode::None)
            };
        let topic_err = if pre_topic_err != ErrorCode::None {
            pre_topic_err
        } else if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &tname,
            OP_READ,
            &meta.acls,
        ) {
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
        Err(e) => map_txn_error_code(e.to_error_code(), api_version, 3),
    };
    if code == ErrorCode::None.code()
        && has_staged
        && let Err(err) = replicate_txn_state(inner, &req.transactional_id).await
    {
        code = err.to_error_code().code();
    }

    let topics = resolved_topics
        .into_iter()
        .map(|(name, topic_id, pids, topic_err)| TxnOffsetCommitResponseTopic {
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
        })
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
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return EndTxnResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    if !txn_allowed(inner, conn, &req.transactional_id, OP_WRITE) {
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
                    error_code: map_txn_error_code(e.to_error_code(), api_version, 2),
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

    let mut code = match execute_end_txn_plan(inner, &req.transactional_id, plan, coord_epoch, now_ms).await {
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

/// Propagates Commit/Abort markers to local & remote partition leaders, commits staged
/// consumer offsets via Raft, and transitions the transaction to CompleteCommit/CompleteAbort
/// ONLY after every partition marker and staged offset batch has been durably confirmed.
pub async fn execute_end_txn_plan(
    inner: &Arc<BrokerInner>,
    transactional_id: &str,
    plan: EndTxnPlan,
    coord_epoch: i32,
    now_ms: i64,
) -> RkResult<()> {
    let meta = inner.metadata_cache.load();
    let mut remote_by_leader: BTreeMap<i32, BTreeMap<String, Vec<i32>>> = BTreeMap::new();
    let mut all_ok = true;
    let mut last_err: Option<RkError> = None;

    for tp in &plan.partitions {
        let Some((tmeta, pmeta)) = meta
            .topics
            .get(&tp.topic)
            .and_then(|t| t.partitions.get(&tp.partition).map(|p| (t, p)))
        else {
            // Topic/partition was deleted; no marker needed.
            inner
                .txn_coordinator
                .write()
                .mark_partition_marker_written(transactional_id, tp);
            continue;
        };
        let leader_id = pmeta.leader;
        let leader_epoch = pmeta.leader_epoch;
        if leader_id < 0 {
            all_ok = false;
            last_err = Some(RkError::kafka(
                ErrorCode::CoordinatorNotAvailable,
                format!("partition {tp} currently has no active leader for txn marker"),
            ));
            continue;
        }
        if leader_id == inner.config.node_id {
            let min_isr = tmeta
                .configs
                .get("min.insync.replicas")
                .and_then(|v| v.parse::<i16>().ok())
                .unwrap_or(inner.config.defaults.min_insync_replicas);
            match write_marker_to_partition(
                inner,
                tp,
                Some(tmeta.topic_id),
                pmeta,
                min_isr,
                leader_epoch,
                plan.producer_id,
                plan.producer_epoch,
                coord_epoch,
                plan.is_commit,
                now_ms,
            )
            .await
            {
                Ok(()) => {
                    inner
                        .txn_coordinator
                        .write()
                        .mark_partition_marker_written(transactional_id, tp);
                }
                Err(err) => {
                    all_ok = false;
                    last_err = Some(err);
                }
            }
        } else {
            remote_by_leader
                .entry(leader_id)
                .or_default()
                .entry(tp.topic.clone())
                .or_default()
                .push(tp.partition);
        }
    }

    for (leader_id, by_topic) in remote_by_leader {
        let Some(broker) = meta.brokers.get(&leader_id) else {
            all_ok = false;
            last_err = Some(RkError::kafka(
                ErrorCode::CoordinatorNotAvailable,
                format!("missing broker metadata for leader {leader_id}"),
            ));
            continue;
        };
        let addr = format!("{}:{}", broker.host, broker.port);
        let expected_tps: Vec<TopicPartition> = by_topic
            .iter()
            .flat_map(|(t, parts)| parts.iter().map(move |&p| TopicPartition::new(t, p)))
            .collect();
        let topics: Vec<WritableTxnMarkerTopic> = by_topic
            .into_iter()
            .map(|(name, partition_indexes)| WritableTxnMarkerTopic {
                name,
                partition_indexes,
                ..Default::default()
            })
            .collect();
        let marker_req = RequestBody::WriteTxnMarkers(WriteTxnMarkersRequest {
            markers: vec![WritableTxnMarker {
                producer_id: plan.producer_id,
                producer_epoch: plan.producer_epoch,
                transaction_result: plan.is_commit,
                topics,
                coordinator_epoch: coord_epoch,
                ..Default::default()
            }],
            ..Default::default()
        });
        match crate::replication_task::send_kafka_rpc(inner.as_ref(), &addr, 1, 1, &marker_req).await {
            Ok(ResponseBody::WriteTxnMarkers(resp)) => {
                let mut succeeded = std::collections::BTreeSet::new();
                for mr in resp.markers {
                    for tr in mr.topics {
                        for pr in tr.partitions {
                            let tp = TopicPartition::new(&tr.name, pr.partition_index);
                            if pr.error_code == ErrorCode::None.code() {
                                succeeded.insert(tp);
                            } else {
                                all_ok = false;
                                last_err = Some(RkError::kafka(
                                    ErrorCode::CoordinatorNotAvailable,
                                    format!(
                                        "remote WriteTxnMarkers failed for {tp} with code {}",
                                        pr.error_code
                                    ),
                                ));
                            }
                        }
                    }
                }
                let mut tc = inner.txn_coordinator.write();
                for tp in &expected_tps {
                    if succeeded.contains(tp) {
                        tc.mark_partition_marker_written(transactional_id, tp);
                    } else {
                        all_ok = false;
                        last_err.get_or_insert_with(|| {
                            RkError::kafka(
                                ErrorCode::CoordinatorNotAvailable,
                                format!("remote WriteTxnMarkers omitted partition {tp}"),
                            )
                        });
                    }
                }
            }
            Ok(_) => {
                all_ok = false;
                last_err = Some(RkError::kafka(
                    ErrorCode::CoordinatorNotAvailable,
                    format!("unexpected response to WriteTxnMarkers from {addr}"),
                ));
            }
            Err(err) => {
                all_ok = false;
                last_err = Some(RkError::kafka(
                    ErrorCode::CoordinatorNotAvailable,
                    format!("remote WriteTxnMarkers RPC to {addr} failed: {err}"),
                ));
            }
        }
    }

    // Apply staged consumer group offsets atomically on Commit ONLY after Raft confirms them.
    if plan.is_commit && !plan.group_offsets_to_commit.is_empty() {
        for (group_id, commits) in plan.group_offsets_to_commit {
            let repl_recs: Vec<(TopicPartition, ReplicatedOffsetRecord)> = commits
                .iter()
                .map(|(tp, co)| {
                    (
                        tp.clone(),
                        ReplicatedOffsetRecord {
                            offset: co.offset,
                            leader_epoch: co.leader_epoch,
                            metadata: co.metadata.clone(),
                            commit_timestamp_ms: co.commit_timestamp_ms,
                        },
                    )
                })
                .collect();
            match inner
                .raft
                .propose(MetadataCommand::CommitGroupOffsets {
                    group_id: group_id.clone(),
                    offsets: repl_recs,
                })
                .await
            {
                Ok(MetadataApplyResult::Ok) => {
                    inner
                        .group_coordinator
                        .write()
                        .commit_offsets(&group_id, commits);
                    inner
                        .txn_coordinator
                        .write()
                        .mark_group_offsets_committed(transactional_id, &group_id);
                }
                Ok(MetadataApplyResult::Error(ec, msg)) => {
                    all_ok = false;
                    last_err = Some(RkError::kafka(ec, msg));
                }
                Ok(_) => {
                    inner
                        .group_coordinator
                        .write()
                        .commit_offsets(&group_id, commits);
                    inner
                        .txn_coordinator
                        .write()
                        .mark_group_offsets_committed(transactional_id, &group_id);
                }
                Err(err) => {
                    all_ok = false;
                    last_err = Some(RkError::kafka(
                        ErrorCode::CoordinatorNotAvailable,
                        format!("raft CommitGroupOffsets failed for '{group_id}': {err}"),
                    ));
                }
            }
        }
    }

    if !all_ok {
        // Persist partial progress while keeping transaction in PrepareCommit/PrepareAbort so
        // Controller recovery retries only the remaining partitions/groups.
        let _ = replicate_txn_state(inner, transactional_id).await;
        return Err(last_err.unwrap_or_else(|| {
            RkError::kafka(
                ErrorCode::CoordinatorNotAvailable,
                format!("EndTxn for '{transactional_id}' did not complete all partitions"),
            )
        }));
    }

    inner.txn_coordinator.write().complete_end_txn_checked(
        transactional_id,
        plan.producer_id,
        plan.producer_epoch,
        plan.is_commit,
        now_ms,
    );
    replicate_txn_state(inner, transactional_id).await?;
    Ok(())
}

pub async fn handle_write_txn_markers(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: WriteTxnMarkersRequest,
) -> WriteTxnMarkersResponse {
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();
    let cluster_ok = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CLUSTER_ACTION,
        &meta.acls,
    );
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
                            &tp,
                            Some(tmeta.topic_id),
                            pmeta,
                            min_isr,
                            pmeta.leader_epoch,
                            m.producer_id,
                            m.producer_epoch,
                            m.coordinator_epoch,
                            m.transaction_result,
                            now_ms,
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

#[allow(clippy::too_many_arguments)]
async fn write_marker_to_partition(
    inner: &Arc<BrokerInner>,
    tp: &TopicPartition,
    topic_id: Option<rk_common::TopicId>,
    pmeta: &rk_metadata::PartitionMetadata,
    min_isr: i16,
    leader_epoch: i32,
    producer_id: i64,
    producer_epoch: i16,
    coordinator_epoch: i32,
    is_commit: bool,
    now_ms: i64,
) -> RkResult<()> {
    let single_replica = pmeta.replicas.len() <= 1;
    let effective_min_isr = if single_replica { 1 } else { min_isr.max(1) };
    if (pmeta.isr.len() as i16) < effective_min_isr {
        return Err(RkError::kafka(
            ErrorCode::NotEnoughReplicas,
            format!(
                "ISR size {} below min.insync.replicas {effective_min_isr} for marker write on {tp}",
                pmeta.isr.len()
            ),
        ));
    }

    let log_arc = inner.get_or_create_topic_partition(tp, topic_id)?;
    let single_isr = pmeta.isr.len() <= 1;
    let (next_offset, target_hw) = {
        let mut log = log_arc.write();
        let next_offset = log.log_end_offset();
        let marker = build_txn_control_batch(
            next_offset,
            leader_epoch,
            now_ms,
            producer_id,
            producer_epoch,
            coordinator_epoch,
            is_commit,
        )?;
        let ar = log.append_raw(marker, leader_epoch, now_ms, single_isr)?;
        if single_isr {
            log.set_high_watermark(ar.next_offset);
        } else {
            let persisted_hw = log.high_watermark();
            let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                LeaderReplicaState::from_metadata_with_hw(pmeta, ar.base_offset, persisted_hw, now_ms)
            });
            lst.sync_metadata(pmeta, now_ms);
            let new_hw = lst.update_leader_leo(ar.next_offset);
            log.set_high_watermark(new_hw);
        }
        (next_offset, ar.next_offset)
    };
    inner.purgatory.notify_new_data(tp);

    // For multi-replica partitions, wait until the marker is durably replicated past HW across
    // at least `min.insync.replicas` BEFORE marking the transaction complete on this partition.
    if !single_replica && !single_isr {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut hw_rx = inner.purgatory.subscribe_hw(tp);
        loop {
            let latest_meta = inner.metadata_cache.load();
            let Some(cur_pm) = latest_meta
                .topics
                .get(&tp.topic)
                .and_then(|t| t.partitions.get(&tp.partition))
            else {
                return Err(RkError::kafka(
                    ErrorCode::UnknownTopicOrPartition,
                    format!("partition {tp} disappeared during marker replication"),
                ));
            };
            if cur_pm.leader != inner.config.node_id {
                return Err(RkError::kafka(
                    ErrorCode::NotLeaderOrFollower,
                    format!("lost leadership on {tp} before marker replicated"),
                ));
            }
            if (cur_pm.isr.len() as i16) < effective_min_isr {
                return Err(RkError::kafka(
                    ErrorCode::NotEnoughReplicasAfterAppend,
                    format!(
                        "ISR shrunk below min.insync.replicas {effective_min_isr} before marker replicated on {tp}"
                    ),
                ));
            }
            let cur_hw = log_arc.read().high_watermark();
            let rep_ok = inner
                .leader_states
                .get(tp)
                .map(|lst| lst.replicated_count_at_least(target_hw) >= effective_min_isr as usize)
                .unwrap_or(cur_hw >= target_hw);
            if cur_hw >= target_hw && rep_ok {
                break;
            }
            let now_inst = tokio::time::Instant::now();
            if now_inst >= deadline {
                return Err(RkError::kafka(
                    ErrorCode::RequestTimedOut,
                    format!("timed out waiting for marker replication to HW {target_hw} on {tp}"),
                ));
            }
            let wait_dur = (deadline - now_inst).min(Duration::from_millis(50));
            let _ = Purgatory::wait_changed_with_timeout(&mut hw_rx, wait_dur).await;
        }
    }

    let first_offset = inner
        .producer_states
        .entry(tp.clone())
        .or_default()
        .complete_txn_with_epoch(producer_id, producer_epoch);

    let mut log = log_arc.write();
    if !is_commit && let Some(first_off) = first_offset {
        let hw = log.high_watermark();
        log.record_aborted_txn(AbortedTxn {
            producer_id,
            first_offset: first_off,
            last_offset: next_offset,
            last_stable_offset: hw,
        })?;
    }

    let lso = inner
        .producer_states
        .get(tp)
        .map(|psm| psm.compute_lso(log.high_watermark()))
        .unwrap_or_else(|| log.high_watermark());
    log.set_last_stable_offset(lso);
    inner.purgatory.notify_hw_advanced(tp);
    Ok(())
}

pub fn handle_describe_transactions(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeTransactionsRequest,
) -> DescribeTransactionsResponse {
    inner.sync_coordinators_if_needed();
    let tc = inner.txn_coordinator.read();
    let states = req
        .transactional_ids
        .into_iter()
        .map(|tid| {
            if !txn_allowed(inner, conn, &tid, OP_DESCRIBE) {
                return TransactionState {
                    error_code: ErrorCode::TransactionalIdAuthorizationFailed.code(),
                    transactional_id: tid,
                    ..Default::default()
                };
            }
            match tc.describe(&tid) {
                Some(meta) => {
                    let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                    for tp in &meta.partitions {
                        by_topic
                            .entry(tp.topic.clone())
                            .or_default()
                            .push(tp.partition);
                    }
                    TransactionState {
                        error_code: ErrorCode::None.code(),
                        transactional_id: meta.transactional_id.clone(),
                        transaction_state: meta.state.as_kafka_str().to_string(),
                        transaction_timeout_ms: meta.txn_timeout_ms,
                        transaction_start_time_ms: meta.txn_start_ms,
                        producer_id: meta.producer_id,
                        producer_epoch: meta.producer_epoch,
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
            txn_allowed(inner, conn, &m.transactional_id, OP_DESCRIBE)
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
            let topic_ok = inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &t.name,
                OP_READ,
                &meta.acls,
            );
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
