use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rk_common::{ErrorCode, TopicPartition};
use rk_coordinator::{CommittedOffset, JoinBarrierAction, JoinGroupInput, Kip848HeartbeatInput};
use rk_metadata::{MetadataApplyResult, MetadataCommand, ReplicatedOffsetRecord};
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
use rk_protocol::messages::delete_groups_request::DeleteGroupsRequest;
use rk_protocol::messages::delete_groups_response::{DeletableGroupResult, DeleteGroupsResponse};
use rk_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use rk_protocol::messages::describe_groups_response::{
    DescribeGroupsResponse, DescribedGroup, DescribedGroupMember,
};
use rk_protocol::messages::find_coordinator_request::FindCoordinatorRequest;
use rk_protocol::messages::find_coordinator_response::{Coordinator, FindCoordinatorResponse};
use rk_protocol::messages::heartbeat_request::HeartbeatRequest;
use rk_protocol::messages::heartbeat_response::HeartbeatResponse;
use rk_protocol::messages::join_group_request::JoinGroupRequest;
use rk_protocol::messages::join_group_response::{JoinGroupResponse, JoinGroupResponseMember};
use rk_protocol::messages::leave_group_request::LeaveGroupRequest;
use rk_protocol::messages::leave_group_response::{LeaveGroupResponse, MemberResponse};
use rk_protocol::messages::list_groups_request::ListGroupsRequest;
use rk_protocol::messages::list_groups_response::{ListGroupsResponse, ListedGroup};
use rk_protocol::messages::offset_commit_request::OffsetCommitRequest;
use rk_protocol::messages::offset_commit_response::{
    OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use rk_protocol::messages::offset_delete_request::OffsetDeleteRequest;
use rk_protocol::messages::offset_delete_response::{
    OffsetDeleteResponse, OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use rk_protocol::messages::offset_fetch_request::OffsetFetchRequest;
use rk_protocol::messages::offset_fetch_response::{
    OffsetFetchResponse, OffsetFetchResponseGroup, OffsetFetchResponsePartition,
    OffsetFetchResponsePartitions, OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use rk_protocol::messages::sync_group_request::SyncGroupRequest;
use rk_protocol::messages::sync_group_response::SyncGroupResponse;
use rk_security::{OP_DELETE, OP_DESCRIBE, OP_READ, RESOURCE_GROUP, RESOURCE_TOPIC};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

fn group_allowed(inner: &BrokerInner, conn: &ConnectionContext, group_id: &str, op: i8) -> bool {
    let meta = inner.metadata_cache.load();
    inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        group_id,
        op,
        &meta.acls,
    )
}

pub async fn handle_find_coordinator(
    inner: &Arc<BrokerInner>,
    req: FindCoordinatorRequest,
) -> FindCoordinatorResponse {
    let meta = inner.metadata_cache.load();
    let active = meta.active_brokers();
    let controller_id = inner
        .raft
        .current_leader_id()
        .await
        .unwrap_or(meta.controller_id);
    // Deterministically route all cluster clients to the active Raft Controller so every broker
    // agrees on one authoritative GroupCoordinator / TransactionCoordinator.
    let target = active
        .iter()
        .find(|b| b.node_id == controller_id)
        .or_else(|| active.first())
        .copied()
        .or_else(|| meta.brokers.get(&inner.config.node_id));
    let (node_id, host, port) = match target {
        Some(b) => (b.node_id, b.host.clone(), b.port),
        None => (
            inner.config.node_id,
            inner.config.advertise_host.clone(),
            inner.kafka_port as i32,
        ),
    };

    let coordinators = if !req.coordinator_keys.is_empty() {
        req.coordinator_keys
            .into_iter()
            .map(|k| Coordinator {
                key: k,
                node_id,
                host: host.clone(),
                port,
                error_code: ErrorCode::None.code(),
                error_message: None,
                ..Default::default()
            })
            .collect()
    } else {
        Vec::new()
    };

    FindCoordinatorResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        error_message: None,
        node_id,
        host,
        port,
        coordinators,
        ..Default::default()
    }
}

pub async fn handle_join_group(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    api_version: i16,
    req: JoinGroupRequest,
) -> JoinGroupResponse {
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        return JoinGroupResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            generation_id: -1,
            member_id: req.member_id,
            ..Default::default()
        };
    }
    let protocols = req
        .protocols
        .into_iter()
        .map(|p| (p.name, p.metadata))
        .collect();
    let group_id = req.group_id.clone();
    let action = inner
        .group_coordinator
        .write()
        .begin_rebalance_join(JoinGroupInput {
            group_id: req.group_id,
            member_id: req.member_id,
            group_instance_id: req.group_instance_id,
            client_id: client_id.unwrap_or("").to_string(),
            client_host: conn.peer_host.clone(),
            session_timeout_ms: req.session_timeout_ms,
            rebalance_timeout_ms: req.rebalance_timeout_ms,
            protocol_type: req.protocol_type,
            protocols,
            require_known_member_id: api_version >= 4,
            now_ms: inner.clock.now_ms(),
        });

    let out = match action {
        JoinBarrierAction::Immediate {
            output,
            notify_peers,
        } => {
            if notify_peers {
                inner.purgatory.notify_group_join(&group_id);
            }
            output
        }
        JoinBarrierAction::Wait {
            group_id,
            member_id,
            rebalance_epoch,
            wait_ms,
        } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
            let mut timed_out = false;
            loop {
                if inner
                    .group_coordinator
                    .read()
                    .is_rebalance_round_ready(&group_id, rebalance_epoch)
                {
                    break;
                }
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    timed_out = true;
                    break;
                }
                let notifier = inner.purgatory.group_join_notifier(&group_id);
                let _ = crate::purgatory::Purgatory::wait_with_timeout(notifier, rem).await;
            }
            let (out, notify_peers) = inner
                .group_coordinator
                .write()
                .finish_rebalance_join(&group_id, rebalance_epoch, &member_id, timed_out);
            if notify_peers {
                inner.purgatory.notify_group_join(&group_id);
            }
            out
        }
    };

    JoinGroupResponse {
        throttle_time_ms: 0,
        error_code: out.error_code.code(),
        generation_id: out.generation_id,
        protocol_type: Some(out.protocol_type),
        protocol_name: Some(out.protocol_name),
        leader: out.leader_id,
        skip_assignment: false,
        member_id: out.member_id,
        members: out
            .members
            .into_iter()
            .map(|(mid, inst, meta)| JoinGroupResponseMember {
                member_id: mid,
                group_instance_id: inst,
                metadata: meta,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

pub async fn handle_sync_group(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: SyncGroupRequest,
) -> SyncGroupResponse {
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        return SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let is_follower_wait = req.assignments.is_empty()
        && inner
            .group_coordinator
            .read()
            .should_wait_for_sync_leader(&req.group_id, req.generation_id, &req.member_id);

    if is_follower_wait {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if !inner.group_coordinator.read().should_wait_for_sync_leader(
                &req.group_id,
                req.generation_id,
                &req.member_id,
            ) {
                break;
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            let notifier = inner.purgatory.group_sync_notifier(&req.group_id);
            let _ = crate::purgatory::Purgatory::wait_with_timeout(notifier, rem).await;
        }
    }

    let assigns: Vec<_> = req
        .assignments
        .into_iter()
        .map(|a| (a.member_id, a.assignment))
        .collect();
    let has_assignments = !assigns.is_empty();
    let res = inner.group_coordinator.write().sync_group(
        &req.group_id,
        req.generation_id,
        &req.member_id,
        assigns,
    );
    if has_assignments && res.is_ok() {
        inner.purgatory.notify_group_sync(&req.group_id);
    }
    match res {
        Ok((ptype, pname, assignment)) => SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            protocol_type: Some(ptype),
            protocol_name: Some(pname),
            assignment,
            ..Default::default()
        },
        Err(e) => SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: e.to_error_code().code(),
            ..Default::default()
        },
    }
}

pub fn handle_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: HeartbeatRequest,
) -> HeartbeatResponse {
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        return HeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let code = inner.group_coordinator.write().heartbeat(
        &req.group_id,
        req.generation_id,
        &req.member_id,
        req.group_instance_id.as_deref(),
        inner.clock.now_ms(),
    );
    HeartbeatResponse {
        throttle_time_ms: 0,
        error_code: code.code(),
        ..Default::default()
    }
}

pub fn handle_leave_group(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: LeaveGroupRequest,
) -> LeaveGroupResponse {
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        return LeaveGroupResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let members_in: Vec<(String, Option<String>)> = if !req.members.is_empty() {
        req.members
            .iter()
            .map(|m| (m.member_id.clone(), m.group_instance_id.clone()))
            .collect()
    } else if !req.member_id.is_empty() {
        vec![(req.member_id.clone(), None)]
    } else {
        Vec::new()
    };
    let res = inner
        .group_coordinator
        .write()
        .leave_group_with_instances(&req.group_id, &members_in);
    let top_err = if req.members.is_empty() {
        res.first()
            .map(|(_, c)| c.code())
            .unwrap_or(ErrorCode::None.code())
    } else {
        ErrorCode::None.code()
    };
    let members = res
        .into_iter()
        .enumerate()
        .map(|(i, (mid, code))| MemberResponse {
            member_id: mid,
            group_instance_id: req.members.get(i).and_then(|m| m.group_instance_id.clone()),
            error_code: code.code(),
            ..Default::default()
        })
        .collect();

    LeaveGroupResponse {
        throttle_time_ms: 0,
        error_code: top_err,
        members,
        ..Default::default()
    }
}

pub async fn handle_offset_commit(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: OffsetCommitRequest,
) -> OffsetCommitResponse {
    let meta = inner.metadata_cache.load();
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        let topic_resps = req
            .topics
            .into_iter()
            .map(|t| {
                let tid = if !t.topic_id.is_nil() {
                    t.topic_id
                } else {
                    meta.topics.get(&t.name).map_or(uuid::Uuid::nil(), |tm| tm.topic_id)
                };
                OffsetCommitResponseTopic {
                    name: t.name,
                    topic_id: tid,
                    partitions: t
                        .partitions
                        .into_iter()
                        .map(|p| OffsetCommitResponsePartition {
                            partition_index: p.partition_index,
                            error_code: ErrorCode::GroupAuthorizationFailed.code(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }
            })
            .collect();
        return OffsetCommitResponse {
            throttle_time_ms: 0,
            topics: topic_resps,
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let validation_code = inner.group_coordinator.read().validate_offset_commit(
        &req.group_id,
        req.generation_id_or_member_epoch,
        &req.member_id,
        req.group_instance_id.as_deref(),
    );
    if validation_code != ErrorCode::None {
        let topic_resps = req
            .topics
            .into_iter()
            .map(|t| {
                let tid = if !t.topic_id.is_nil() {
                    t.topic_id
                } else {
                    meta.topics.get(&t.name).map_or(uuid::Uuid::nil(), |tm| tm.topic_id)
                };
                OffsetCommitResponseTopic {
                    name: t.name,
                    topic_id: tid,
                    partitions: t
                        .partitions
                        .into_iter()
                        .map(|p| OffsetCommitResponsePartition {
                            partition_index: p.partition_index,
                            error_code: validation_code.code(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }
            })
            .collect();
        return OffsetCommitResponse {
            throttle_time_ms: 0,
            topics: topic_resps,
            ..Default::default()
        };
    }

    let now_ms = inner.clock.now_ms();
    let mut commits = Vec::new();
    let mut repl_commits = Vec::new();
    let mut topic_shapes: Vec<(String, uuid::Uuid, Vec<i32>, ErrorCode)> =
        Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let (tname, tid, pre_err) =
            if api_version >= 10 || (t.name.is_empty() && !t.topic_id.is_nil()) {
                match meta.topic_by_id(&t.topic_id) {
                    Some(tm) => (tm.name.clone(), tm.topic_id, ErrorCode::None),
                    None => (String::new(), t.topic_id, ErrorCode::UnknownTopicId),
                }
            } else {
                let id = meta.topics.get(&t.name).map_or(t.topic_id, |tm| tm.topic_id);
                (t.name, id, ErrorCode::None)
            };
        let topic_err = if pre_err != ErrorCode::None {
            pre_err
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
        let mut part_ids = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            part_ids.push(p.partition_index);
            if topic_err != ErrorCode::None {
                continue;
            }
            let ts = if p.commit_timestamp > 0 {
                p.commit_timestamp
            } else {
                now_ms
            };
            let tp = TopicPartition::new(&tname, p.partition_index);
            repl_commits.push((
                tp.clone(),
                ReplicatedOffsetRecord {
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.committed_metadata.clone(),
                    commit_timestamp_ms: ts,
                },
            ));
            commits.push((
                tp,
                CommittedOffset {
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.committed_metadata,
                    commit_timestamp_ms: ts,
                },
            ));
        }
        topic_shapes.push((tname, tid, part_ids, topic_err));
    }

    // Commit durably through Control Plane Raft BEFORE updating local memory or acknowledging.
    let result_code = if repl_commits.is_empty() {
        ErrorCode::None.code()
    } else {
        match inner
            .raft
            .propose(MetadataCommand::CommitGroupOffsets {
                group_id: req.group_id.clone(),
                offsets: repl_commits,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => {
                inner
                    .group_coordinator
                    .write()
                    .commit_offsets(&req.group_id, commits);
                inner.persist_offsets();
                ErrorCode::None.code()
            }
            Ok(MetadataApplyResult::Error(ec, _)) => ec.code(),
            Ok(_) => {
                inner
                    .group_coordinator
                    .write()
                    .commit_offsets(&req.group_id, commits);
                inner.persist_offsets();
                ErrorCode::None.code()
            }
            Err(_) => ErrorCode::CoordinatorNotAvailable.code(),
        }
    };

    let topic_resps = topic_shapes
        .into_iter()
        .map(|(name, topic_id, part_ids, topic_err)| OffsetCommitResponseTopic {
            name,
            topic_id,
            partitions: part_ids
                .into_iter()
                .map(|partition_index| OffsetCommitResponsePartition {
                    partition_index,
                    error_code: if topic_err == ErrorCode::None {
                        result_code
                    } else {
                        topic_err.code()
                    },
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect();

    OffsetCommitResponse {
        throttle_time_ms: 0,
        topics: topic_resps,
        ..Default::default()
    }
}

pub fn handle_offset_fetch(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: OffsetFetchRequest,
) -> OffsetFetchResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let coord = inner.group_coordinator.read();
    if api_version >= 8 && !req.groups.is_empty() {
        let mut groups = Vec::with_capacity(req.groups.len());
        for g in req.groups {
            if !group_allowed(inner, conn, &g.group_id, OP_DESCRIBE)
                && !group_allowed(inner, conn, &g.group_id, OP_READ)
            {
                groups.push(OffsetFetchResponseGroup {
                    group_id: g.group_id,
                    topics: Vec::new(),
                    error_code: ErrorCode::GroupAuthorizationFailed.code(),
                    ..Default::default()
                });
                continue;
            }
            let stored = coord.fetch_offsets(&g.group_id, None);
            let topics = match g.topics {
                None => group_offsets_to_batched_topics(&stored, &meta),
                Some(wanted) => wanted
                    .into_iter()
                    .map(|t| {
                        let (tname, tid, unknown_id) = if api_version >= 10
                            || (t.name.is_empty() && !t.topic_id.is_nil())
                        {
                            match meta.topic_by_id(&t.topic_id) {
                                Some(tm) => (tm.name.clone(), tm.topic_id, false),
                                None => (String::new(), t.topic_id, true),
                            }
                        } else {
                            let id = meta
                                .topics
                                .get(&t.name)
                                .map_or(t.topic_id, |tm| tm.topic_id);
                            (t.name, id, false)
                        };
                        let partitions = t
                            .partition_indexes
                            .into_iter()
                            .map(|pid| {
                                if unknown_id {
                                    return OffsetFetchResponsePartitions {
                                        partition_index: pid,
                                        committed_offset: -1,
                                        committed_leader_epoch: -1,
                                        metadata: None,
                                        error_code: ErrorCode::UnknownTopicId.code(),
                                        ..Default::default()
                                    };
                                }
                                let tp = TopicPartition::new(&tname, pid);
                                match stored.get(&tp) {
                                    Some(co) => OffsetFetchResponsePartitions {
                                        partition_index: pid,
                                        committed_offset: co.offset,
                                        committed_leader_epoch: co.leader_epoch,
                                        metadata: co.metadata.clone(),
                                        error_code: ErrorCode::None.code(),
                                        ..Default::default()
                                    },
                                    None => OffsetFetchResponsePartitions {
                                        partition_index: pid,
                                        committed_offset: -1,
                                        committed_leader_epoch: -1,
                                        metadata: None,
                                        error_code: ErrorCode::None.code(),
                                        ..Default::default()
                                    },
                                }
                            })
                            .collect();
                        OffsetFetchResponseTopics {
                            name: tname,
                            topic_id: tid,
                            partitions,
                            ..Default::default()
                        }
                    })
                    .collect(),
            };
            groups.push(OffsetFetchResponseGroup {
                group_id: g.group_id,
                topics,
                error_code: ErrorCode::None.code(),
                ..Default::default()
            });
        }
        return OffsetFetchResponse {
            throttle_time_ms: 0,
            groups,
            ..Default::default()
        };
    }

    if !group_allowed(inner, conn, &req.group_id, OP_DESCRIBE)
        && !group_allowed(inner, conn, &req.group_id, OP_READ)
    {
        return OffsetFetchResponse {
            throttle_time_ms: 0,
            topics: Vec::new(),
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }

    let stored = coord.fetch_offsets(&req.group_id, None);
    let topics = match req.topics {
        None => {
            let mut by_topic: BTreeMap<String, Vec<OffsetFetchResponsePartition>> = BTreeMap::new();
            for (tp, co) in stored {
                by_topic
                    .entry(tp.topic)
                    .or_default()
                    .push(OffsetFetchResponsePartition {
                        partition_index: tp.partition,
                        committed_offset: co.offset,
                        committed_leader_epoch: co.leader_epoch,
                        metadata: co.metadata,
                        error_code: ErrorCode::None.code(),
                        ..Default::default()
                    });
            }
            by_topic
                .into_iter()
                .map(|(name, partitions)| OffsetFetchResponseTopic {
                    name,
                    partitions,
                    ..Default::default()
                })
                .collect()
        }
        Some(wanted) => wanted
            .into_iter()
            .map(|t| {
                let partitions = t
                    .partition_indexes
                    .into_iter()
                    .map(|pid| {
                        let tp = TopicPartition::new(&t.name, pid);
                        match stored.get(&tp) {
                            Some(co) => OffsetFetchResponsePartition {
                                partition_index: pid,
                                committed_offset: co.offset,
                                committed_leader_epoch: co.leader_epoch,
                                metadata: co.metadata.clone(),
                                error_code: ErrorCode::None.code(),
                                ..Default::default()
                            },
                            None => OffsetFetchResponsePartition {
                                partition_index: pid,
                                committed_offset: -1,
                                committed_leader_epoch: -1,
                                metadata: None,
                                error_code: ErrorCode::None.code(),
                                ..Default::default()
                            },
                        }
                    })
                    .collect();
                OffsetFetchResponseTopic {
                    name: t.name,
                    partitions,
                    ..Default::default()
                }
            })
            .collect(),
    };

    OffsetFetchResponse {
        throttle_time_ms: 0,
        topics,
        error_code: ErrorCode::None.code(),
        ..Default::default()
    }
}

fn group_offsets_to_batched_topics(
    stored: &BTreeMap<TopicPartition, CommittedOffset>,
    meta: &rk_metadata::ClusterMetadata,
) -> Vec<OffsetFetchResponseTopics> {
    let mut by_topic: BTreeMap<String, Vec<OffsetFetchResponsePartitions>> = BTreeMap::new();
    for (tp, co) in stored {
        by_topic
            .entry(tp.topic.clone())
            .or_default()
            .push(OffsetFetchResponsePartitions {
                partition_index: tp.partition,
                committed_offset: co.offset,
                committed_leader_epoch: co.leader_epoch,
                metadata: co.metadata.clone(),
                error_code: ErrorCode::None.code(),
                ..Default::default()
            });
    }
    by_topic
        .into_iter()
        .map(|(name, partitions)| {
            let topic_id = meta.topics.get(&name).map_or(uuid::Uuid::nil(), |t| t.topic_id);
            OffsetFetchResponseTopics {
                name,
                topic_id,
                partitions,
                ..Default::default()
            }
        })
        .collect()
}

pub async fn handle_offset_delete(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: OffsetDeleteRequest,
) -> OffsetDeleteResponse {
    if !group_allowed(inner, conn, &req.group_id, OP_DELETE) {
        return OffsetDeleteResponse {
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            throttle_time_ms: 0,
            topics: Vec::new(),
        };
    }
    inner.sync_coordinators_if_needed();
    let mut tps = Vec::new();
    for t in &req.topics {
        for p in &t.partitions {
            tps.push(TopicPartition::new(&t.name, p.partition_index));
        }
    }
    let code = inner
        .group_coordinator
        .write()
        .delete_offsets(&req.group_id, &tps);
    if code == ErrorCode::None {
        let _ = inner
            .raft
            .propose(MetadataCommand::DeleteGroupOffsets {
                group_id: req.group_id,
                partitions: tps,
            })
            .await;
        inner.persist_offsets();
    }
    let topics = req
        .topics
        .into_iter()
        .map(|t| OffsetDeleteResponseTopic {
            name: t.name,
            partitions: t
                .partitions
                .into_iter()
                .map(|p| OffsetDeleteResponsePartition {
                    partition_index: p.partition_index,
                    error_code: code.code(),
                })
                .collect(),
        })
        .collect();
    OffsetDeleteResponse {
        error_code: code.code(),
        throttle_time_ms: 0,
        topics,
    }
}

pub fn handle_list_groups(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ListGroupsRequest,
) -> ListGroupsResponse {
    inner.sync_coordinators_if_needed();
    let mut all = inner.group_coordinator.read().list_groups();
    for (gid, state) in inner.streams_coordinator.read().list_groups() {
        all.push((gid, "streams".into(), state, "streams".into()));
    }
    let sc_share = inner.share_coordinator.read();
    for gid in sc_share.list_group_ids() {
        let state = if sc_share.is_group_empty(&gid) {
            "Empty"
        } else {
            "Stable"
        };
        all.push((gid, "share".into(), state.into(), "share".into()));
    }
    let groups = all
        .into_iter()
        .filter(|(gid, _, state, gtype)| {
            group_allowed(inner, conn, gid, OP_DESCRIBE)
                && (req.states_filter.is_empty()
                    || req
                        .states_filter
                        .iter()
                        .any(|s| s.eq_ignore_ascii_case(state)))
                && (req.types_filter.is_empty()
                    || req
                        .types_filter
                        .iter()
                        .any(|t| t.eq_ignore_ascii_case(gtype)))
        })
        .map(|(group_id, protocol_type, group_state, group_type)| ListedGroup {
            group_id,
            protocol_type,
            group_state,
            group_type,
            ..Default::default()
        })
        .collect();
    ListGroupsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        groups,
        ..Default::default()
    }
}

pub fn handle_describe_groups(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeGroupsRequest,
) -> DescribeGroupsResponse {
    inner.sync_coordinators_if_needed();
    let coord = inner.group_coordinator.read();
    let groups = req
        .groups
        .into_iter()
        .map(|gid| {
            if !group_allowed(inner, conn, &gid, OP_DESCRIBE) {
                return DescribedGroup {
                    error_code: ErrorCode::GroupAuthorizationFailed.code(),
                    error_message: Some("not authorized to describe group".into()),
                    group_id: gid,
                    ..Default::default()
                };
            }
            match coord.describe_classic_group(&gid) {
                Some(g) => DescribedGroup {
                    error_code: ErrorCode::None.code(),
                    group_id: g.group_id.clone(),
                    group_state: g.state.as_kafka_str().to_string(),
                    protocol_type: g.protocol_type.clone(),
                    protocol_data: g.protocol_name.clone(),
                    members: g
                        .members
                        .values()
                        .map(|m| DescribedGroupMember {
                            member_id: m.member_id.clone(),
                            group_instance_id: m.group_instance_id.clone(),
                            client_id: m.client_id.clone(),
                            client_host: m.client_host.clone(),
                            member_metadata: m
                                .protocols
                                .first()
                                .map(|(_, b)| b.clone())
                                .unwrap_or_default(),
                            member_assignment: m.assignment.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    authorized_operations: -2_147_483_648,
                    ..Default::default()
                },
                None => DescribedGroup {
                    error_code: ErrorCode::None.code(),
                    group_id: gid,
                    group_state: "Dead".into(),
                    ..Default::default()
                },
            }
        })
        .collect();
    DescribeGroupsResponse {
        throttle_time_ms: 0,
        groups,
        ..Default::default()
    }
}

pub async fn handle_delete_groups(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteGroupsRequest,
) -> DeleteGroupsResponse {
    inner.sync_coordinators_if_needed();
    let mut deleted_gids = Vec::new();
    let mut deleted_streams = Vec::new();
    let results = {
        let mut coord = inner.group_coordinator.write();
        let mut sc = inner.streams_coordinator.write();
        req.groups_names
            .into_iter()
            .map(|gid| {
                if !group_allowed(inner, conn, &gid, OP_DELETE) {
                    return DeletableGroupResult {
                        group_id: gid,
                        error_code: ErrorCode::GroupAuthorizationFailed.code(),
                        error_message: Some("not authorized to delete group".into()),
                        ..Default::default()
                    };
                }
                let mut code = coord.delete_group(&gid);
                if code == ErrorCode::GroupIdNotFound {
                    code = sc.delete_group(&gid);
                    if code == ErrorCode::None {
                        deleted_streams.push(gid.clone());
                    }
                } else if code == ErrorCode::None {
                    deleted_gids.push(gid.clone());
                }
                DeletableGroupResult {
                    group_id: gid,
                    error_code: code.code(),
                    error_message: (code != ErrorCode::None).then(|| code.to_string()),
                    ..Default::default()
                }
            })
            .collect()
    };
    for gid in deleted_streams {
        let _ = inner
            .raft
            .propose(MetadataCommand::DeleteStreamsGroup { group_id: gid })
            .await;
    }
    for gid in deleted_gids {
        let _ = inner
            .raft
            .propose(MetadataCommand::DeleteReplicatedGroup { group_id: gid })
            .await;
    }
    inner.persist_offsets();
    DeleteGroupsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub fn handle_kip848_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    req: ConsumerGroupHeartbeatRequest,
) -> ConsumerGroupHeartbeatResponse {
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        return ConsumerGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to access consumer group".into()),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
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
            if !group_allowed(inner, conn, &gid, OP_DESCRIBE) {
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
                    authorized_operations: -2_147_483_648,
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
