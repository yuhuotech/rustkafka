use std::sync::Arc;

use rk_common::{ErrorCode, Offset, TopicPartition};
use rk_metadata::{ClusterMetadata, MetadataCommand, TopicMetadata};
use rk_protocol::messages::delete_share_group_state_request::DeleteShareGroupStateRequest;
use rk_protocol::messages::delete_share_group_state_response::{
    DeleteShareGroupStateResponse, DeleteStateResult, PartitionResult as DeleteSharePartResult,
};
use rk_protocol::messages::initialize_share_group_state_request::InitializeShareGroupStateRequest;
use rk_protocol::messages::initialize_share_group_state_response::{
    InitializeShareGroupStateResponse, InitializeStateResult,
    PartitionResult as InitSharePartResult,
};
use rk_protocol::messages::read_share_group_state_request::ReadShareGroupStateRequest;
use rk_protocol::messages::read_share_group_state_response::{
    PartitionResult as ReadSharePartResult, ReadShareGroupStateResponse, ReadStateResult,
    StateBatch as ReadStateBatch,
};
use rk_protocol::messages::read_share_group_state_summary_request::ReadShareGroupStateSummaryRequest;
use rk_protocol::messages::read_share_group_state_summary_response::{
    PartitionResult as SummarySharePartResult, ReadShareGroupStateSummaryResponse,
    ReadStateSummaryResult,
};
use rk_protocol::messages::write_share_group_state_request::WriteShareGroupStateRequest;
use rk_protocol::messages::write_share_group_state_response::{
    PartitionResult as WriteSharePartResult, WriteShareGroupStateResponse, WriteStateResult,
};
use rk_security::OP_CLUSTER_ACTION;
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

use super::persist_share_partition_state;

/// Validates cluster authorization and resolves `topic_id` to `TopicMetadata` for the
/// 5 KIP-932 inter-broker share-group state RPCs.
fn resolve_share_state_target<'a>(
    allowed: bool,
    meta: &'a ClusterMetadata,
    topic_id: &Uuid,
    rpc_name: &str,
) -> Result<&'a TopicMetadata, (ErrorCode, String)> {
    if !allowed {
        return Err((
            ErrorCode::ClusterAuthorizationFailed,
            format!("not authorized for {rpc_name}"),
        ));
    }
    meta.topic_by_id(topic_id)
        .ok_or_else(|| (ErrorCode::UnknownTopicId, "unknown topic_id".to_string()))
}

pub async fn handle_initialize_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: InitializeShareGroupStateRequest,
) -> InitializeShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let target =
            resolve_share_state_target(allowed, &meta, &t.topic_id, "InitializeShareGroupState");
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let tm = match target {
                Ok(tm) => tm,
                Err((ec, ref msg)) => {
                    partitions.push(InitSharePartResult {
                        partition: p.partition,
                        error_code: ec.code(),
                        error_message: Some(msg.clone()),
                        ..Default::default()
                    });
                    continue;
                }
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let mut ec = inner.share_coordinator.write().initialize_partition_state(
                &req.group_id,
                &tp,
                p.state_epoch,
                p.start_offset,
            );
            if ec == ErrorCode::None {
                ec = persist_share_partition_state(inner, &req.group_id, &tp).await;
            }
            partitions.push(InitSharePartResult {
                partition: p.partition,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        results.push(InitializeStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    InitializeShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub fn handle_read_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ReadShareGroupStateRequest,
) -> ReadShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let sc = inner.share_coordinator.read();
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let target = resolve_share_state_target(allowed, &meta, &t.topic_id, "ReadShareGroupState");
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let tm = match target {
                Ok(tm) => tm,
                Err((ec, ref msg)) => {
                    partitions.push(ReadSharePartResult {
                        partition: p.partition,
                        error_code: ec.code(),
                        error_message: Some(msg.clone()),
                        ..Default::default()
                    });
                    continue;
                }
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let (state_epoch, start_offset, batches) =
                match sc.export_state_batches(&req.group_id, &tp) {
                    Some((se, so, _, b)) => (se, so, b),
                    None => (0, -1, Vec::new()),
                };
            partitions.push(ReadSharePartResult {
                partition: p.partition,
                error_code: ErrorCode::None.code(),
                error_message: None,
                state_epoch,
                start_offset,
                state_batches: batches
                    .into_iter()
                    .map(
                        |(first_offset, last_offset, delivery_state, delivery_count)| {
                            ReadStateBatch {
                                first_offset,
                                last_offset,
                                delivery_state,
                                delivery_count,
                                ..Default::default()
                            }
                        },
                    )
                    .collect(),
                ..Default::default()
            });
        }
        results.push(ReadStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    ReadShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub async fn handle_write_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: WriteShareGroupStateRequest,
) -> WriteShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let target =
            resolve_share_state_target(allowed, &meta, &t.topic_id, "WriteShareGroupState");
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let tm = match target {
                Ok(tm) => tm,
                Err((ec, ref msg)) => {
                    partitions.push(WriteSharePartResult {
                        partition: p.partition,
                        error_code: ec.code(),
                        error_message: Some(msg.clone()),
                        ..Default::default()
                    });
                    continue;
                }
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let batches: Vec<(Offset, Offset, i8, i16)> = p
                .state_batches
                .into_iter()
                .map(|b| {
                    (
                        b.first_offset,
                        b.last_offset,
                        b.delivery_state,
                        b.delivery_count,
                    )
                })
                .collect();
            let mut ec = inner.share_coordinator.write().write_partition_state(
                &req.group_id,
                &tp,
                p.state_epoch,
                p.start_offset,
                p.delivery_complete_count,
                &batches,
            );
            if ec == ErrorCode::None {
                ec = persist_share_partition_state(inner, &req.group_id, &tp).await;
            }
            partitions.push(WriteSharePartResult {
                partition: p.partition,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        results.push(WriteStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    WriteShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub async fn handle_delete_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteShareGroupStateRequest,
) -> DeleteShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let target =
            resolve_share_state_target(allowed, &meta, &t.topic_id, "DeleteShareGroupState");
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let tm = match target {
                Ok(tm) => tm,
                Err((ec, ref msg)) => {
                    partitions.push(DeleteSharePartResult {
                        partition: p.partition,
                        error_code: ec.code(),
                        error_message: Some(msg.clone()),
                        ..Default::default()
                    });
                    continue;
                }
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let ec = match inner
                .raft
                .propose(MetadataCommand::DeleteSharePartitionState {
                    group_id: req.group_id.clone(),
                    topic: tm.name.clone(),
                    partition: p.partition,
                })
                .await
            {
                Ok(_) => {
                    inner
                        .share_coordinator
                        .write()
                        .delete_partition_state(&req.group_id, &tp);
                    ErrorCode::None
                }
                Err(_) => ErrorCode::CoordinatorNotAvailable,
            };
            partitions.push(DeleteSharePartResult {
                partition: p.partition,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        results.push(DeleteStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    DeleteShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub fn handle_read_share_group_state_summary(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ReadShareGroupStateSummaryRequest,
) -> ReadShareGroupStateSummaryResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION);
    let sc = inner.share_coordinator.read();
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let target =
            resolve_share_state_target(allowed, &meta, &t.topic_id, "ReadShareGroupStateSummary");
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let tm = match target {
                Ok(tm) => tm,
                Err((ec, ref msg)) => {
                    partitions.push(SummarySharePartResult {
                        partition: p.partition,
                        error_code: ec.code(),
                        error_message: Some(msg.clone()),
                        ..Default::default()
                    });
                    continue;
                }
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let leader_epoch = tm
                .partitions
                .get(&p.partition)
                .map_or(p.leader_epoch, |pm| pm.leader_epoch);
            let (state_epoch, start_offset, delivery_complete_count) =
                match sc.read_partition_state(&req.group_id, &tp) {
                    Some(st) => (st.state_epoch, st.start_offset, st.delivery_complete_count),
                    None => (0, -1, -1),
                };
            partitions.push(SummarySharePartResult {
                partition: p.partition,
                error_code: ErrorCode::None.code(),
                error_message: None,
                state_epoch,
                leader_epoch,
                start_offset,
                delivery_complete_count,
                ..Default::default()
            });
        }
        results.push(ReadStateSummaryResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    ReadShareGroupStateSummaryResponse {
        results,
        ..Default::default()
    }
}
