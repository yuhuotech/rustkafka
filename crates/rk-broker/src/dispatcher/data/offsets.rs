use std::sync::Arc;
use std::time::Duration;

use rk_common::{ErrorCode, IsolationLevel, TopicPartition};
use rk_protocol::messages::delete_records_request::DeleteRecordsRequest;
use rk_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsResponse, DeleteRecordsTopicResult,
};
use rk_protocol::messages::list_offsets_request::ListOffsetsRequest;
use rk_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsResponse, ListOffsetsTopicResponse,
};
use rk_protocol::messages::offset_for_leader_epoch_request::OffsetForLeaderEpochRequest;
use rk_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset, OffsetForLeaderEpochResponse, OffsetForLeaderTopicResult,
};
use rk_replication::LeaderReplicaState;
use rk_security::{OP_CLUSTER_ACTION, OP_DELETE, OP_DESCRIBE};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_cluster, authorize_topic};
use crate::purgatory::Purgatory;

use super::fetch::effective_log_start_offset;

fn list_offsets_err_part(partition_index: i32, error_code: i16) -> ListOffsetsPartitionResponse {
    ListOffsetsPartitionResponse {
        partition_index,
        error_code,
        offset: -1,
        timestamp: -1,
        leader_epoch: -1,
        ..Default::default()
    }
}

fn epoch_end_offset_err(partition: i32, error_code: i16) -> EpochEndOffset {
    EpochEndOffset {
        error_code,
        partition,
        leader_epoch: -1,
        end_offset: -1,
        ..Default::default()
    }
}

fn delete_records_err_part(
    partition_index: i32,
    error_code: ErrorCode,
) -> DeleteRecordsPartitionResult {
    DeleteRecordsPartitionResult {
        partition_index,
        low_watermark: -1,
        error_code: error_code.code(),
        ..Default::default()
    }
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
                    .map(|p| {
                        list_offsets_err_part(p.partition_index, ErrorCode::InvalidRequest.code())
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
    let cluster_ok = !is_replica || authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let mut topics = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let authorized = if is_replica {
            cluster_ok
        } else {
            authorize_topic(inner, conn, &meta, &t.name, OP_DESCRIBE)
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
                .map(|p| list_offsets_err_part(p.partition_index, err_code))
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
                parts.push(list_offsets_err_part(
                    p.partition_index,
                    ErrorCode::UnknownTopicOrPartition.code(),
                ));
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                parts.push(list_offsets_err_part(
                    p.partition_index,
                    ErrorCode::NotLeaderOrFollower.code(),
                ));
                continue;
            }
            if p.current_leader_epoch >= 0 {
                if p.current_leader_epoch < pmeta.leader_epoch {
                    parts.push(list_offsets_err_part(
                        p.partition_index,
                        ErrorCode::FencedLeaderEpoch.code(),
                    ));
                    continue;
                } else if p.current_leader_epoch > pmeta.leader_epoch {
                    parts.push(list_offsets_err_part(
                        p.partition_index,
                        ErrorCode::UnknownLeaderEpoch.code(),
                    ));
                    continue;
                }
            }
            let tp = TopicPartition::new(&t.name, p.partition_index);
            let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, tmeta.map(|tm| tm.topic_id))
            else {
                parts.push(list_offsets_err_part(
                    p.partition_index,
                    ErrorCode::KafkaStorageError.code(),
                ));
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
                leader_epoch: if err_code == 0 {
                    pmeta.leader_epoch
                } else {
                    -1
                },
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
    let cluster_ok = !is_replica || authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let mut topics = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let authorized = if is_replica {
            cluster_ok
        } else {
            authorize_topic(inner, conn, &meta, &t.topic, OP_DESCRIBE)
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
                .map(|p| epoch_end_offset_err(p.partition, err_code))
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
                None => parts.push(epoch_end_offset_err(
                    p.partition,
                    ErrorCode::UnknownTopicOrPartition.code(),
                )),
                Some((_, pmeta)) if pmeta.leader != inner.config.node_id => parts.push(
                    epoch_end_offset_err(p.partition, ErrorCode::NotLeaderOrFollower.code()),
                ),
                Some((tmeta, _)) => {
                    match inner.get_or_create_topic_partition(&tp, Some(tmeta.topic_id)) {
                        Ok(log_arc) => {
                            let (epoch, end_offset) =
                                log_arc.read().end_offset_for_epoch(p.leader_epoch);
                            parts.push(EpochEndOffset {
                                error_code: ErrorCode::None.code(),
                                partition: p.partition,
                                leader_epoch: epoch,
                                end_offset,
                                ..Default::default()
                            });
                        }
                        Err(_) => parts.push(epoch_end_offset_err(
                            p.partition,
                            ErrorCode::KafkaStorageError.code(),
                        )),
                    }
                }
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
        if !authorize_topic(inner, conn, &meta, &t.name, OP_DELETE) {
            let parts = t
                .partitions
                .into_iter()
                .map(|p| {
                    delete_records_err_part(p.partition_index, ErrorCode::TopicAuthorizationFailed)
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
                parts.push(delete_records_err_part(
                    p.partition_index,
                    ErrorCode::UnknownTopicOrPartition,
                ));
                continue;
            };
            let Some(pmeta) = tmeta.partitions.get(&p.partition_index) else {
                parts.push(delete_records_err_part(
                    p.partition_index,
                    ErrorCode::UnknownTopicOrPartition,
                ));
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                parts.push(delete_records_err_part(
                    p.partition_index,
                    ErrorCode::NotLeaderOrFollower,
                ));
                continue;
            }
            let tp = TopicPartition::new(&t.name, p.partition_index);
            let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(tmeta.topic_id)) else {
                parts.push(delete_records_err_part(
                    p.partition_index,
                    ErrorCode::KafkaStorageError,
                ));
                continue;
            };
            let (hw, leo) = {
                let g = log_arc.read();
                (g.high_watermark(), g.log_end_offset())
            };
            let target_offset = if p.offset == -1 {
                hw
            } else if p.offset < 0 || p.offset > hw {
                parts.push(delete_records_err_part(
                    p.partition_index,
                    ErrorCode::OffsetOutOfRange,
                ));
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
                            let mut lst =
                                inner.leader_states.entry(tp.clone()).or_insert_with(|| {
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
                            let _ =
                                Purgatory::wait_changed_with_timeout(&mut hw_rx, wait_dur).await;
                        }
                        parts.push(DeleteRecordsPartitionResult {
                            partition_index: p.partition_index,
                            low_watermark: final_lwm,
                            error_code: final_code,
                            ..Default::default()
                        });
                    }
                }
                Err(e) => parts.push(delete_records_err_part(
                    p.partition_index,
                    e.to_error_code(),
                )),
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
