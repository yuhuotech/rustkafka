use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::{ErrorCode, TopicPartition};
use rk_coordinator::{CommittedOffset, EndTxnPlan};
use rk_metadata::{MetadataApplyResult, MetadataCommand, ReplicatedOffsetRecord};
use rk_protocol::RequestBody;
use rk_protocol::build_txn_control_batch;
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
use rk_storage::AbortedTxn;

use crate::broker::BrokerInner;

/// Downgrades `PRODUCER_FENCED (90)` to `INVALID_PRODUCER_EPOCH (47)` for legacy API versions
/// prior to KIP-588 (`EndTxn`/`AddPartitionsToTxn`/`AddOffsetsToTxn` < v2).
fn map_txn_error_code(err: ErrorCode, api_version: i16, min_fenced_version: i16) -> i16 {
    if err == ErrorCode::ProducerFenced && api_version < min_fenced_version {
        ErrorCode::InvalidProducerEpoch.code()
    } else {
        err.code()
    }
}

async fn replicate_txn_state(inner: &Arc<BrokerInner>, transactional_id: &str) {
    let snapshot = inner
        .txn_coordinator
        .read()
        .export_replicated(transactional_id);
    if let Some(rec) = snapshot {
        let _ = inner
            .raft
            .propose(MetadataCommand::UpsertTransaction(rec))
            .await;
    }
}

pub async fn handle_init_producer_id(
    inner: &Arc<BrokerInner>,
    req: InitProducerIdRequest,
) -> InitProducerIdResponse {
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();
    // Allocate a durable ProducerId block from Controller Raft if requested for first time
    if req.transactional_id.is_none()
        && let Ok(MetadataApplyResult::ProducerIdBlock {
            first_producer_id, ..
        }) = inner
            .raft
            .propose(MetadataCommand::AllocateProducerIdBlock { block_size: 1 })
            .await
    {
        return InitProducerIdResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            producer_id: first_producer_id,
            producer_epoch: 0,
            ..Default::default()
        };
    }

    let init_res = inner.txn_coordinator.write().init_producer_id(
        req.transactional_id.as_deref(),
        req.transaction_timeout_ms,
        req.producer_id,
        req.producer_epoch,
        now_ms,
    );
    match init_res {
        Ok((pid, epoch)) => {
            if let Some(tid) = req.transactional_id.as_deref() {
                replicate_txn_state(inner, tid).await;
            }
            InitProducerIdResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::None.code(),
                producer_id: pid,
                producer_epoch: epoch,
                ..Default::default()
            }
        }
        Err(e) => InitProducerIdResponse {
            throttle_time_ms: 0,
            error_code: e.to_error_code().code(),
            producer_id: -1,
            producer_epoch: -1,
            ..Default::default()
        },
    }
}

pub async fn handle_add_partitions_to_txn(
    inner: &Arc<BrokerInner>,
    api_version: i16,
    req: AddPartitionsToTxnRequest,
) -> AddPartitionsToTxnResponse {
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();

    if api_version >= 4 && !req.transactions.is_empty() {
        let mut results_by_transaction = Vec::with_capacity(req.transactions.len());
        let mut tids_to_replicate = Vec::new();
        {
            let mut tc = inner.txn_coordinator.write();
            for t in req.transactions {
                let mut tps = Vec::new();
                for top in &t.topics {
                    for &pid in &top.partitions {
                        tps.push(TopicPartition::new(&top.name, pid));
                    }
                }
                let code = match tc.add_partitions_to_txn(
                    &t.transactional_id,
                    t.producer_id,
                    t.producer_epoch,
                    &tps,
                    now_ms,
                ) {
                    Ok(()) => {
                        tids_to_replicate.push(t.transactional_id.clone());
                        ErrorCode::None.code()
                    }
                    Err(e) => map_txn_error_code(e.to_error_code(), api_version, 2),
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
                                partition_error_code: code,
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
            }
        }
        for tid in tids_to_replicate {
            replicate_txn_state(inner, &tid).await;
        }
        return AddPartitionsToTxnResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            results_by_transaction,
            ..Default::default()
        };
    }

    let mut tps = Vec::new();
    for top in &req.v3_and_below_topics {
        for &pid in &top.partitions {
            tps.push(TopicPartition::new(&top.name, pid));
        }
    }
    let code = match inner.txn_coordinator.write().add_partitions_to_txn(
        &req.v3_and_below_transactional_id,
        req.v3_and_below_producer_id,
        req.v3_and_below_producer_epoch,
        &tps,
        now_ms,
    ) {
        Ok(()) => ErrorCode::None.code(),
        Err(e) => map_txn_error_code(e.to_error_code(), api_version, 2),
    };
    if code == ErrorCode::None.code() {
        replicate_txn_state(inner, &req.v3_and_below_transactional_id).await;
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
                    partition_error_code: code,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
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
    api_version: i16,
    req: AddOffsetsToTxnRequest,
) -> AddOffsetsToTxnResponse {
    inner.sync_coordinators_if_needed();
    let code = match inner.txn_coordinator.write().add_offsets_to_txn(
        &req.transactional_id,
        req.producer_id,
        req.producer_epoch,
        &req.group_id,
        inner.clock.now_ms(),
    ) {
        Ok(()) => ErrorCode::None.code(),
        Err(e) => map_txn_error_code(e.to_error_code(), api_version, 2),
    };
    if code == ErrorCode::None.code() {
        replicate_txn_state(inner, &req.transactional_id).await;
    }
    AddOffsetsToTxnResponse {
        throttle_time_ms: 0,
        error_code: code,
        ..Default::default()
    }
}

pub async fn handle_txn_offset_commit(
    inner: &Arc<BrokerInner>,
    req: TxnOffsetCommitRequest,
) -> TxnOffsetCommitResponse {
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();
    let mut staged = Vec::new();
    for t in &req.topics {
        for p in &t.partitions {
            staged.push((
                TopicPartition::new(&t.name, p.partition_index),
                CommittedOffset {
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.committed_metadata.clone(),
                    commit_timestamp_ms: now_ms,
                },
            ));
        }
    }
    let code = match inner.txn_coordinator.write().stage_txn_offsets(
        &req.transactional_id,
        req.producer_id,
        req.producer_epoch,
        &req.group_id,
        staged,
        now_ms,
    ) {
        Ok(()) => ErrorCode::None.code(),
        Err(e) => map_txn_error_code(e.to_error_code(), 0, i16::MAX),
    };
    if code == ErrorCode::None.code() {
        replicate_txn_state(inner, &req.transactional_id).await;
    }

    let topics = req
        .topics
        .into_iter()
        .map(|t| TxnOffsetCommitResponseTopic {
            name: t.name,
            partitions: t
                .partitions
                .into_iter()
                .map(|p| TxnOffsetCommitResponsePartition {
                    partition_index: p.partition_index,
                    error_code: code,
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
    api_version: i16,
    req: EndTxnRequest,
) -> EndTxnResponse {
    inner.sync_coordinators_if_needed();
    let now_ms = inner.clock.now_ms();
    let (plan, coord_epoch) = {
        let mut tc = inner.txn_coordinator.write();
        let ce = tc.coordinator_epoch();
        match tc.prepare_end_txn(
            &req.transactional_id,
            req.producer_id,
            req.producer_epoch,
            req.committed,
            now_ms,
        ) {
            Ok(p) => (p, ce),
            Err(e) => {
                return EndTxnResponse {
                    throttle_time_ms: 0,
                    error_code: map_txn_error_code(e.to_error_code(), api_version, 2),
                    ..Default::default()
                };
            }
        }
    };

    // Persist PrepareCommit / PrepareAbort to Raft BEFORE dispatching markers so a Controller
    // crash mid-propagation is seamlessly recovered by the newly elected Controller.
    replicate_txn_state(inner, &req.transactional_id).await;
    execute_end_txn_plan(inner, &req.transactional_id, plan, coord_epoch, now_ms).await;

    EndTxnResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        ..Default::default()
    }
}

/// Propagates Commit/Abort markers to local & remote partition leaders, commits staged
/// consumer offsets via Raft, and transitions the transaction to CompleteCommit/CompleteAbort.
pub async fn execute_end_txn_plan(
    inner: &Arc<BrokerInner>,
    transactional_id: &str,
    plan: EndTxnPlan,
    coord_epoch: i32,
    now_ms: i64,
) {
    let meta = inner.metadata_cache.load();
    let mut remote_by_leader: BTreeMap<i32, BTreeMap<String, Vec<i32>>> = BTreeMap::new();
    for tp in &plan.partitions {
        let pmeta = meta
            .topics
            .get(&tp.topic)
            .and_then(|t| t.partitions.get(&tp.partition));
        let leader_id = pmeta.map(|p| p.leader).unwrap_or(inner.config.node_id);
        let leader_epoch = pmeta.map(|p| p.leader_epoch).unwrap_or(0);
        if leader_id == inner.config.node_id || leader_id < 0 {
            write_marker_to_partition(
                inner,
                tp,
                leader_epoch,
                plan.producer_id,
                plan.producer_epoch,
                coord_epoch,
                plan.is_commit,
                now_ms,
            );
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
        if let Some(broker) = meta.brokers.get(&leader_id) {
            let addr = format!("{}:{}", broker.host, broker.port);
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
            let _ = crate::replication_task::send_kafka_rpc(&addr, 1, 1, &marker_req).await;
        }
    }

    // Apply staged consumer group offsets atomically on Commit (locally + Raft replicated)
    if plan.is_commit && !plan.group_offsets_to_commit.is_empty() {
        let mut repl_groups = Vec::new();
        {
            let mut gc = inner.group_coordinator.write();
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
                gc.commit_offsets(&group_id, commits);
                repl_groups.push((group_id, repl_recs));
            }
        }
        for (group_id, offsets) in repl_groups {
            let _ = inner
                .raft
                .propose(MetadataCommand::CommitGroupOffsets { group_id, offsets })
                .await;
        }
        inner.persist_offsets();
    }

    inner
        .txn_coordinator
        .write()
        .complete_end_txn(transactional_id, plan.is_commit, now_ms);
    replicate_txn_state(inner, transactional_id).await;
}

pub fn handle_write_txn_markers(
    inner: &Arc<BrokerInner>,
    req: WriteTxnMarkersRequest,
) -> WriteTxnMarkersResponse {
    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();
    let mut results = Vec::with_capacity(req.markers.len());
    for m in req.markers {
        let mut topic_res = Vec::with_capacity(m.topics.len());
        for t in m.topics {
            let mut part_res = Vec::with_capacity(t.partition_indexes.len());
            for pid in t.partition_indexes {
                let tp = TopicPartition::new(&t.name, pid);
                let epoch = meta
                    .topics
                    .get(&t.name)
                    .and_then(|tm| tm.partitions.get(&pid))
                    .map(|p| p.leader_epoch)
                    .unwrap_or(0);
                write_marker_to_partition(
                    inner,
                    &tp,
                    epoch,
                    m.producer_id,
                    m.producer_epoch,
                    m.coordinator_epoch,
                    m.transaction_result,
                    now_ms,
                );
                part_res.push(WritableTxnMarkerPartitionResult {
                    partition_index: pid,
                    error_code: ErrorCode::None.code(),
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
fn write_marker_to_partition(
    inner: &Arc<BrokerInner>,
    tp: &TopicPartition,
    leader_epoch: i32,
    producer_id: i64,
    producer_epoch: i16,
    coordinator_epoch: i32,
    is_commit: bool,
    now_ms: i64,
) {
    let Ok(log_arc) = inner.storage.get_or_create_partition(tp) else {
        return;
    };
    let mut log = log_arc.write();
    let next_offset = log.log_end_offset();
    if let Ok(marker) = build_txn_control_batch(
        next_offset,
        leader_epoch,
        now_ms,
        producer_id,
        producer_epoch,
        coordinator_epoch,
        is_commit,
    ) {
        let _ = log.append_raw(marker, leader_epoch, now_ms, true);
    }

    let first_offset = inner
        .producer_states
        .get_mut(tp)
        .and_then(|mut psm| psm.complete_txn(producer_id));

    if !is_commit && let Some(first_off) = first_offset {
        let hw = log.high_watermark();
        let _ = log.record_aborted_txn(AbortedTxn {
            producer_id,
            first_offset: first_off,
            last_offset: next_offset,
            last_stable_offset: hw,
        });
    }

    let lso = inner
        .producer_states
        .get(tp)
        .map(|psm| psm.compute_lso(log.high_watermark()))
        .unwrap_or_else(|| log.high_watermark());
    log.set_last_stable_offset(lso);
    let new_leo = log.log_end_offset();
    if let Some(mut lst) = inner.leader_states.get_mut(tp) {
        lst.update_leader_leo(new_leo);
    }
    inner.purgatory.notify_hw_advanced(tp);
}

pub fn handle_describe_transactions(
    inner: &Arc<BrokerInner>,
    req: DescribeTransactionsRequest,
) -> DescribeTransactionsResponse {
    inner.sync_coordinators_if_needed();
    let tc = inner.txn_coordinator.read();
    let states = req
        .transactional_ids
        .into_iter()
        .map(|tid| match tc.describe(&tid) {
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
        })
        .collect();
    DescribeTransactionsResponse {
        throttle_time_ms: 0,
        transaction_states: states,
        ..Default::default()
    }
}

pub fn handle_list_transactions(
    inner: &Arc<BrokerInner>,
    req: ListTransactionsRequest,
) -> ListTransactionsResponse {
    inner.sync_coordinators_if_needed();
    let tc = inner.txn_coordinator.read();
    let states = tc
        .list()
        .into_iter()
        .filter(|m| {
            (req.state_filters.is_empty()
                || req
                    .state_filters
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(m.state.as_kafka_str())))
                && (req.producer_id_filters.is_empty()
                    || req.producer_id_filters.contains(&m.producer_id))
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
        transaction_states: states,
        ..Default::default()
    }
}

pub fn handle_describe_producers(
    inner: &Arc<BrokerInner>,
    req: DescribeProducersRequest,
) -> DescribeProducersResponse {
    let topics = req
        .topics
        .into_iter()
        .map(|t| {
            let partitions = t
                .partition_indexes
                .into_iter()
                .map(|pid| {
                    let tp = TopicPartition::new(&t.name, pid);
                    let active_producers = inner
                        .producer_states
                        .get(&tp)
                        .map(|psm| {
                            psm.active_producers()
                                .into_iter()
                                .map(|(producer_id, epoch, last_seq, _, txn_start)| ProducerState {
                                    producer_id,
                                    producer_epoch: i32::from(epoch),
                                    last_sequence: last_seq,
                                    last_timestamp: inner.clock.now_ms(),
                                    coordinator_epoch: 1,
                                    current_txn_start_offset: txn_start.unwrap_or(-1),
                                    ..Default::default()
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
