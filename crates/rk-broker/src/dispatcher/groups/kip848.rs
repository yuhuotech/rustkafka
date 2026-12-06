use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_coordinator::Kip848HeartbeatInput;
use rk_protocol::messages::consumer_group_describe_request::ConsumerGroupDescribeRequest;
use rk_protocol::messages::consumer_group_describe_response::{
    Assignment as Kip848DescAssignment, ConsumerGroupDescribeResponse,
    DescribedGroup as Kip848DescribedGroup, Member as Kip848DescMember,
    TopicPartitions as Kip848DescTopicPartitions,
};
use rk_protocol::messages::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
use rk_protocol::messages::consumer_group_heartbeat_response::{
    Assignment as Kip848HbAssignment, ConsumerGroupHeartbeatResponse,
    TopicPartitions as Kip848HbTopicPartitions,
};
use rk_security::{OP_DESCRIBE, OP_READ};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{
    AUTHORIZED_OPS_NOT_REQUESTED, authorize_group, ensure_is_coordinator,
};

pub async fn handle_kip848_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    req: ConsumerGroupHeartbeatRequest,
) -> ConsumerGroupHeartbeatResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return ConsumerGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        return ConsumerGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to access consumer group".into()),
            ..Default::default()
        };
    }
    let owned_partitions = req.topic_partitions.map(|list| {
        let mut map = BTreeMap::new();
        for tp in list {
            map.insert(tp.topic_id, tp.partitions);
        }
        map
    });
    let out = inner.group_coordinator.write().kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: req.group_id,
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            instance_id: req.instance_id,
            rack_id: req.rack_id,
            client_id: client_id.unwrap_or("").to_string(),
            client_host: conn.peer_host.clone(),
            rebalance_timeout_ms: req.rebalance_timeout_ms,
            subscribed_topic_names: req.subscribed_topic_names,
            subscribed_topic_regex: req.subscribed_topic_regex,
            owned_partitions,
            server_assignor: req.server_assignor,
            now_ms: inner.clock.now_ms(),
        },
        &meta,
    );
    let assignment = out.assignment.map(|map| Kip848HbAssignment {
        topic_partitions: map
            .into_iter()
            .map(|(topic_id, partitions)| Kip848HbTopicPartitions {
                topic_id,
                partitions,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    ConsumerGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: out.error_code.code(),
        error_message: out.error_message,
        member_id: Some(out.member_id),
        member_epoch: out.member_epoch,
        heartbeat_interval_ms: out.heartbeat_interval_ms,
        assignment,
        ..Default::default()
    }
}

pub fn handle_kip848_describe(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ConsumerGroupDescribeRequest,
) -> ConsumerGroupDescribeResponse {
    let coord = inner.group_coordinator.read();
    let meta = inner.metadata_cache.load();
    let groups = req
        .group_ids
        .into_iter()
        .map(|gid| {
            if !authorize_group(inner, conn, &meta, &gid, OP_DESCRIBE) {
                return Kip848DescribedGroup {
                    error_code: ErrorCode::GroupAuthorizationFailed.code(),
                    group_id: gid,
                    ..Default::default()
                };
            }
            match coord.describe_kip848_group(&gid) {
                Some(g) => Kip848DescribedGroup {
                    error_code: ErrorCode::None.code(),
                    group_id: g.group_id.clone(),
                    group_state: if g.members.is_empty() {
                        "Empty".into()
                    } else {
                        "Stable".into()
                    },
                    group_epoch: g.group_epoch,
                    assignment_epoch: g.target_assignment_epoch,
                    assignor_name: g.assignor.clone(),
                    members: g
                        .members
                        .values()
                        .map(|m| {
                            let tps: Vec<Kip848DescTopicPartitions> = m
                                .assigned_partitions
                                .iter()
                                .map(|(&tid, pids)| Kip848DescTopicPartitions {
                                    topic_id: tid,
                                    topic_name: meta
                                        .topic_by_id(&tid)
                                        .map(|t| t.name.clone())
                                        .unwrap_or_default(),
                                    partitions: pids.clone(),
                                    ..Default::default()
                                })
                                .collect();
                            let assign = Kip848DescAssignment {
                                topic_partitions: tps,
                                ..Default::default()
                            };
                            Kip848DescMember {
                                member_id: m.member_id.clone(),
                                instance_id: m.instance_id.clone(),
                                rack_id: m.rack_id.clone(),
                                member_epoch: m.member_epoch,
                                client_id: m.client_id.clone(),
                                client_host: m.client_host.clone(),
                                subscribed_topic_names: m.subscribed_topics.clone(),
                                assignment: assign.clone(),
                                target_assignment: assign,
                                member_type: 1,
                                ..Default::default()
                            }
                        })
                        .collect(),
                    authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
                    ..Default::default()
                },
                None => Kip848DescribedGroup {
                    error_code: ErrorCode::GroupIdNotFound.code(),
                    group_id: gid,
                    ..Default::default()
                },
            }
        })
        .collect();
    ConsumerGroupDescribeResponse {
        throttle_time_ms: 0,
        groups,
        ..Default::default()
    }
}
