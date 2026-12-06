mod data;
mod offsets;
mod state;

use std::sync::Arc;

use rk_common::{ErrorCode, TopicPartition};
use rk_coordinator::ShareHeartbeatInput;
use rk_metadata::MetadataCommand;
use rk_protocol::messages::share_group_describe_request::ShareGroupDescribeRequest;
use rk_protocol::messages::share_group_describe_response::{
    Assignment as DescAssignment, DescribedGroup, Member as DescMember, ShareGroupDescribeResponse,
    TopicPartitions as DescTopicPartitions,
};
use rk_protocol::messages::share_group_heartbeat_request::ShareGroupHeartbeatRequest;
use rk_protocol::messages::share_group_heartbeat_response::{
    Assignment as HbAssignment, ShareGroupHeartbeatResponse, TopicPartitions as HbTopicPartitions,
};
use rk_security::{OP_DESCRIBE, OP_READ};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{AUTHORIZED_OPS_NOT_REQUESTED, authorize_group};

pub use data::{handle_share_acknowledge, handle_share_fetch};
pub use offsets::{
    handle_alter_share_group_offsets, handle_delete_share_group_offsets,
    handle_describe_share_group_offsets,
};
pub use state::{
    handle_delete_share_group_state, handle_initialize_share_group_state,
    handle_read_share_group_state, handle_read_share_group_state_summary,
    handle_write_share_group_state,
};

pub(super) async fn persist_share_partition_state(
    inner: &Arc<BrokerInner>,
    group_id: &str,
    tp: &TopicPartition,
) -> ErrorCode {
    let Some(state) = inner
        .share_coordinator
        .read()
        .export_partition_state(group_id, tp)
    else {
        return ErrorCode::None;
    };
    match inner
        .raft
        .propose(MetadataCommand::UpsertSharePartitionState {
            group_id: group_id.to_string(),
            topic: tp.topic.clone(),
            partition: tp.partition,
            state,
        })
        .await
    {
        Ok(_) => ErrorCode::None,
        Err(_) => ErrorCode::CoordinatorNotAvailable,
    }
}

pub fn handle_share_group_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    req: ShareGroupHeartbeatRequest,
) -> ShareGroupHeartbeatResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        return ShareGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to access share group".into()),
            ..Default::default()
        };
    }
    let now_ms = inner.clock.now_ms();
    let out = inner.share_coordinator.write().heartbeat(
        ShareHeartbeatInput {
            group_id: req.group_id,
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            rack_id: req.rack_id,
            subscribed_topic_names: req.subscribed_topic_names,
            client_id: client_id.unwrap_or("").to_string(),
            client_host: conn.peer_host.clone(),
            now_ms,
        },
        &meta,
    );
    let assignment = out.assignment.map(|map| HbAssignment {
        topic_partitions: map
            .into_iter()
            .map(|(topic_id, partitions)| HbTopicPartitions {
                topic_id,
                partitions,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: out.error_code.code(),
        error_message: (out.error_code != ErrorCode::None).then(|| out.error_code.to_string()),
        member_id: out.member_id,
        member_epoch: out.member_epoch,
        heartbeat_interval_ms: out.heartbeat_interval_ms,
        assignment,
        ..Default::default()
    }
}

pub fn handle_share_group_describe(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ShareGroupDescribeRequest,
) -> ShareGroupDescribeResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let sc = inner.share_coordinator.read();
    let mut groups = Vec::with_capacity(req.group_ids.len());
    for gid in req.group_ids {
        if !authorize_group(inner, conn, &meta, &gid, OP_DESCRIBE) {
            groups.push(DescribedGroup {
                error_code: ErrorCode::GroupAuthorizationFailed.code(),
                error_message: Some("not authorized to describe share group".into()),
                group_id: gid,
                authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
                ..Default::default()
            });
            continue;
        }
        if let Some(g) = sc.describe_group(&gid) {
            let members = g
                .members
                .values()
                .map(|m| DescMember {
                    member_id: m.member_id.clone(),
                    rack_id: m.rack_id.clone(),
                    member_epoch: m.member_epoch,
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    subscribed_topic_names: m.subscribed_topics.iter().cloned().collect(),
                    assignment: DescAssignment {
                        topic_partitions: m
                            .assigned
                            .iter()
                            .map(|(tid, parts)| DescTopicPartitions {
                                topic_id: *tid,
                                topic_name: meta
                                    .topic_by_id(tid)
                                    .map(|t| t.name.clone())
                                    .unwrap_or_default(),
                                partitions: parts.clone(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .collect();
            groups.push(DescribedGroup {
                error_code: ErrorCode::None.code(),
                error_message: None,
                group_id: g.group_id.clone(),
                group_state: g.state_str().to_string(),
                group_epoch: g.group_epoch,
                assignment_epoch: g.assignment_epoch,
                assignor_name: "simple".to_string(),
                members,
                authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
                ..Default::default()
            });
        } else {
            groups.push(DescribedGroup {
                error_code: ErrorCode::GroupIdNotFound.code(),
                error_message: Some(format!("share group '{gid}' not found")),
                group_id: gid,
                group_state: "Dead".into(),
                authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
                ..Default::default()
            });
        }
    }
    ShareGroupDescribeResponse {
        throttle_time_ms: 0,
        groups,
        ..Default::default()
    }
}
