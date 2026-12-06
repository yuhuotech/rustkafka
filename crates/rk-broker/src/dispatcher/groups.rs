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
use rk_security::{
    OP_DELETE, OP_DESCRIBE, OP_READ, RESOURCE_GROUP, RESOURCE_TOPIC, RESOURCE_TRANSACTIONAL_ID,
};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

const MAX_OFFSET_METADATA_BYTES: usize = 4096;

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

fn find_coordinator_key_auth_error(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    key_type: i8,
    key: &str,
    meta: &rk_metadata::ClusterMetadata,
) -> Option<ErrorCode> {
    if key_type == 1 {
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TRANSACTIONAL_ID,
            key,
            OP_DESCRIBE,
            &meta.acls,
        ) {
            return Some(ErrorCode::TransactionalIdAuthorizationFailed);
        }
    } else if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        key,
        OP_DESCRIBE,
        &meta.acls,
    ) {
        return Some(ErrorCode::GroupAuthorizationFailed);
    }
    None
}

pub async fn handle_find_coordinator(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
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

    if !req.coordinator_keys.is_empty() {
        let coordinators = req
            .coordinator_keys
            .into_iter()
            .map(|k| {
                if let Some(ec) =
                    find_coordinator_key_auth_error(inner, conn, req.key_type, &k, &meta)
                {
                    Coordinator {
                        key: k,
                        node_id: -1,
                        host: String::new(),
                        port: -1,
                        error_code: ec.code(),
                        error_message: Some(ec.to_string()),
                        ..Default::default()
                    }
                } else {
                    Coordinator {
                        key: k,
                        node_id,
                        host: host.clone(),
                        port,
                        error_code: ErrorCode::None.code(),
                        error_message: None,
                        ..Default::default()
                    }
                }
            })
            .collect();
        return FindCoordinatorResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            node_id,
            host,
            port,
            coordinators,
            ..Default::default()
        };
    }

    if !req.key.is_empty()
        && let Some(ec) =
            find_coordinator_key_auth_error(inner, conn, req.key_type, &req.key, &meta)
    {
        return FindCoordinatorResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            node_id: -1,
            host: String::new(),
            port: -1,
            ..Default::default()
        };
    }

    FindCoordinatorResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        error_message: None,
        node_id,
        host,
        port,
        coordinators: Vec::new(),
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
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return JoinGroupResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            generation_id: -1,
            member_id: req.member_id,
            ..Default::default()
        };
    }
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
    // Subscribe BEFORE entering the rebalance barrier so concurrent peer completions cannot lose wakeups.
    let mut join_rx = inner.purgatory.subscribe_group_join(&group_id);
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
                let _ = crate::purgatory::Purgatory::wait_changed_with_timeout(&mut join_rx, rem)
                    .await;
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
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        return SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let mut sync_rx = inner.purgatory.subscribe_group_sync(&req.group_id);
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
            let _ = crate::purgatory::Purgatory::wait_changed_with_timeout(&mut sync_rx, rem).await;
        }
    }

    let assigns: Vec<_> = req
        .assignments
        .into_iter()
        .map(|a| (a.member_id, a.assignment))
        .collect();
    let is_leader = inner
        .group_coordinator
        .read()
        .describe_classic_group(&req.group_id)
        .is_some_and(|g| g.leader_id.as_deref() == Some(req.member_id.as_str()));
    let res = inner.group_coordinator.write().sync_group(
        &req.group_id,
        req.generation_id,
        &req.member_id,
        assigns,
    );
    if is_leader && res.is_ok() {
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
    if res.iter().any(|(_, c)| *c == ErrorCode::None) {
        inner.purgatory.notify_group_join(&req.group_id);
        inner.purgatory.notify_group_sync(&req.group_id);
    }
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
    let pre_err = if let Err(ec) = super::ensure_is_coordinator(inner).await {
        Some(ec)
    } else if !group_allowed(inner, conn, &req.group_id, OP_READ) {
        Some(ErrorCode::GroupAuthorizationFailed)
    } else {
        None
    };
    if let Some(ec) = pre_err {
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
                            error_code: ec.code(),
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
    type OffsetCommitTopicShape = (String, uuid::Uuid, Vec<(i32, ErrorCode)>);
    let mut topic_shapes: Vec<OffsetCommitTopicShape> =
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
        let mut part_entries = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if topic_err != ErrorCode::None {
                part_entries.push((p.partition_index, topic_err));
                continue;
            }
            if p.committed_offset < 0 {
                part_entries.push((p.partition_index, ErrorCode::InvalidRequest));
                continue;
            }
            if p.committed_metadata
                .as_ref()
                .is_some_and(|m| m.len() > MAX_OFFSET_METADATA_BYTES)
            {
                part_entries.push((p.partition_index, ErrorCode::OffsetMetadataTooLarge));
                continue;
            }
            part_entries.push((p.partition_index, ErrorCode::None));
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
        topic_shapes.push((tname, tid, part_entries));
    }

    // Commit durably through Control Plane Raft BEFORE updating local memory or acknowledging.
    // Local JSON backup is written asynchronously on the maintenance loop & clean shutdown (no blocking fsync here).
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
                ErrorCode::None.code()
            }
            Ok(MetadataApplyResult::Error(ec, _)) => ec.code(),
            Ok(_) => {
                inner
                    .group_coordinator
                    .write()
                    .commit_offsets(&req.group_id, commits);
                ErrorCode::None.code()
            }
            Err(_) => ErrorCode::CoordinatorNotAvailable.code(),
        }
    };

    let topic_resps = topic_shapes
        .into_iter()
        .map(|(name, topic_id, part_entries)| OffsetCommitResponseTopic {
            name,
            topic_id,
            partitions: part_entries
                .into_iter()
                .map(|(partition_index, perr)| OffsetCommitResponsePartition {
                    partition_index,
                    error_code: if perr == ErrorCode::None {
                        result_code
                    } else {
                        perr.code()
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
    let tc = inner.txn_coordinator.read();
    let require_stable = req.require_stable;
    let topic_describe_ok = |tname: &str| {
        inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            tname,
            OP_DESCRIBE,
            &meta.acls,
        )
    };

    if api_version >= 8 {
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
            if api_version >= 9 {
                let member_err = coord.validate_offset_fetch_member(
                    &g.group_id,
                    g.member_id.as_deref(),
                    g.member_epoch,
                );
                if member_err != ErrorCode::None {
                    groups.push(OffsetFetchResponseGroup {
                        group_id: g.group_id,
                        topics: Vec::new(),
                        error_code: member_err.code(),
                        ..Default::default()
                    });
                    continue;
                }
            }
            let stored = coord.fetch_offsets(&g.group_id, None);
            let topics = match g.topics {
                None => group_offsets_to_batched_topics(
                    &g.group_id,
                    &stored,
                    &meta,
                    api_version,
                    require_stable,
                    &tc,
                    &topic_describe_ok,
                ),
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
                        let t_auth = unknown_id || topic_describe_ok(&tname);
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
                                if !t_auth {
                                    return OffsetFetchResponsePartitions {
                                        partition_index: pid,
                                        committed_offset: -1,
                                        committed_leader_epoch: -1,
                                        metadata: None,
                                        error_code: ErrorCode::TopicAuthorizationFailed.code(),
                                        ..Default::default()
                                    };
                                }
                                let tp = TopicPartition::new(&tname, pid);
                                if require_stable && tc.has_pending_offsets(&g.group_id, &tp) {
                                    return OffsetFetchResponsePartitions {
                                        partition_index: pid,
                                        committed_offset: -1,
                                        committed_leader_epoch: -1,
                                        metadata: None,
                                        error_code: ErrorCode::UnstableOffsetCommit.code(),
                                        ..Default::default()
                                    };
                                }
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
                if !topic_describe_ok(&tp.topic) {
                    continue;
                }
                if require_stable && tc.has_pending_offsets(&req.group_id, &tp) {
                    by_topic
                        .entry(tp.topic)
                        .or_default()
                        .push(OffsetFetchResponsePartition {
                            partition_index: tp.partition,
                            committed_offset: -1,
                            committed_leader_epoch: -1,
                            metadata: None,
                            error_code: ErrorCode::UnstableOffsetCommit.code(),
                            ..Default::default()
                        });
                } else {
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
                let t_auth = topic_describe_ok(&t.name);
                let partitions = t
                    .partition_indexes
                    .into_iter()
                    .map(|pid| {
                        if !t_auth {
                            return OffsetFetchResponsePartition {
                                partition_index: pid,
                                committed_offset: -1,
                                committed_leader_epoch: -1,
                                metadata: None,
                                error_code: ErrorCode::TopicAuthorizationFailed.code(),
                                ..Default::default()
                            };
                        }
                        let tp = TopicPartition::new(&t.name, pid);
                        if require_stable && tc.has_pending_offsets(&req.group_id, &tp) {
                            return OffsetFetchResponsePartition {
                                partition_index: pid,
                                committed_offset: -1,
                                committed_leader_epoch: -1,
                                metadata: None,
                                error_code: ErrorCode::UnstableOffsetCommit.code(),
                                ..Default::default()
                            };
                        }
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

fn group_offsets_to_batched_topics<F>(
    group_id: &str,
    stored: &BTreeMap<TopicPartition, CommittedOffset>,
    meta: &rk_metadata::ClusterMetadata,
    api_version: i16,
    require_stable: bool,
    tc: &rk_coordinator::TransactionCoordinator,
    topic_describe_ok: &F,
) -> Vec<OffsetFetchResponseTopics>
where
    F: Fn(&str) -> bool,
{
    let mut by_topic: BTreeMap<String, Vec<OffsetFetchResponsePartitions>> = BTreeMap::new();
    for (tp, co) in stored {
        if !topic_describe_ok(&tp.topic) {
            continue;
        }
        // OffsetFetch v10+ identifies topics by TopicId; skip deleted topics with nil UUID
        if api_version >= 10 && !meta.topics.contains_key(&tp.topic) {
            continue;
        }
        if require_stable && tc.has_pending_offsets(group_id, tp) {
            by_topic
                .entry(tp.topic.clone())
                .or_default()
                .push(OffsetFetchResponsePartitions {
                    partition_index: tp.partition,
                    committed_offset: -1,
                    committed_leader_epoch: -1,
                    metadata: None,
                    error_code: ErrorCode::UnstableOffsetCommit.code(),
                    ..Default::default()
                });
        } else {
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
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return OffsetDeleteResponse {
            error_code: ec.code(),
            throttle_time_ms: 0,
            topics: Vec::new(),
        };
    }
    if !group_allowed(inner, conn, &req.group_id, OP_DELETE) {
        return OffsetDeleteResponse {
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            throttle_time_ms: 0,
            topics: Vec::new(),
        };
    }
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();

    // Pre-check group state before committing Raft command
    {
        let coord = inner.group_coordinator.read();
        if let Some(g) = coord.describe_classic_group(&req.group_id)
            && !g.members.is_empty()
        {
            return OffsetDeleteResponse {
                error_code: ErrorCode::NonEmptyGroup.code(),
                throttle_time_ms: 0,
                topics: Vec::new(),
            };
        }
        if let Some(g) = coord.describe_kip848_group(&req.group_id)
            && !g.members.is_empty()
        {
            return OffsetDeleteResponse {
                error_code: ErrorCode::NonEmptyGroup.code(),
                throttle_time_ms: 0,
                topics: Vec::new(),
            };
        }
    }

    let mut allowed_tps = Vec::new();
    let mut topic_auths = Vec::with_capacity(req.topics.len());
    for t in &req.topics {
        let ok = inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &t.name,
            OP_DESCRIBE,
            &meta.acls,
        );
        topic_auths.push(ok);
        if ok {
            for p in &t.partitions {
                allowed_tps.push(TopicPartition::new(&t.name, p.partition_index));
            }
        }
    }

    // Commit Raft BEFORE mutating in-memory coordinator state
    let del_code = if allowed_tps.is_empty() {
        ErrorCode::None
    } else {
        match inner
            .raft
            .propose(MetadataCommand::DeleteGroupOffsets {
                group_id: req.group_id.clone(),
                partitions: allowed_tps.clone(),
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) | Ok(_) => inner
                .group_coordinator
                .write()
                .delete_offsets(&req.group_id, &allowed_tps),
            Err(_) => ErrorCode::CoordinatorNotAvailable,
        }
    };

    let topics = req
        .topics
        .into_iter()
        .zip(topic_auths)
        .map(|(t, ok)| OffsetDeleteResponseTopic {
            name: t.name,
            partitions: t
                .partitions
                .into_iter()
                .map(|p| OffsetDeleteResponsePartition {
                    partition_index: p.partition_index,
                    error_code: if ok {
                        del_code.code()
                    } else {
                        ErrorCode::TopicAuthorizationFailed.code()
                    },
                })
                .collect(),
        })
        .collect();
    OffsetDeleteResponse {
        error_code: ErrorCode::None.code(),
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
                        .map(|m| {
                            let selected_meta = m
                                .protocols
                                .iter()
                                .find(|(n, _)| n == &g.protocol_name)
                                .or_else(|| m.protocols.first())
                                .map(|(_, b)| b.clone())
                                .unwrap_or_default();
                            DescribedGroupMember {
                                member_id: m.member_id.clone(),
                                group_instance_id: m.group_instance_id.clone(),
                                client_id: m.client_id.clone(),
                                client_host: m.client_host.clone(),
                                member_metadata: selected_meta,
                                member_assignment: m.assignment.clone(),
                                ..Default::default()
                            }
                        })
                        .collect(),
                    authorized_operations: -2_147_483_648,
                    ..Default::default()
                },
                None => {
                    // Per Kafka spec: if group_id belongs to a non-classic protocol (KIP-848/Share/Streams),
                    // DescribeGroups returns GroupIdNotFound rather than masking it as a Dead classic group.
                    let is_other_group = coord.describe_kip848_group(&gid).is_some()
                        || inner.share_coordinator.read().describe_group(&gid).is_some()
                        || inner.streams_coordinator.read().describe_group(&gid).is_some();
                    if is_other_group {
                        DescribedGroup {
                            error_code: ErrorCode::GroupIdNotFound.code(),
                            error_message: Some(format!(
                                "group '{gid}' is not a classic consumer group"
                            )),
                            group_id: gid,
                            ..Default::default()
                        }
                    } else {
                        DescribedGroup {
                            error_code: ErrorCode::None.code(),
                            group_id: gid,
                            group_state: "Dead".into(),
                            ..Default::default()
                        }
                    }
                }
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
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        let results = req
            .groups_names
            .into_iter()
            .map(|gid| DeletableGroupResult {
                group_id: gid,
                error_code: ec.code(),
                error_message: Some(ec.to_string()),
                ..Default::default()
            })
            .collect();
        return DeleteGroupsResponse {
            throttle_time_ms: 0,
            results,
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let mut results = Vec::with_capacity(req.groups_names.len());

    for gid in req.groups_names {
        if !group_allowed(inner, conn, &gid, OP_DELETE) {
            results.push(DeletableGroupResult {
                group_id: gid,
                error_code: ErrorCode::GroupAuthorizationFailed.code(),
                error_message: Some("not authorized to delete group".into()),
                ..Default::default()
            });
            continue;
        }
        // Determine group kind and verify it is empty before proposing Raft deletion
        let (is_classic_or_848, is_streams, is_share, non_empty) = {
            let gc = inner.group_coordinator.read();
            let sc = inner.streams_coordinator.read();
            let shc = inner.share_coordinator.read();
            let has_gc = gc.describe_classic_group(&gid).is_some()
                || gc.describe_kip848_group(&gid).is_some()
                || !gc.fetch_offsets(&gid, None).is_empty();
            let gc_busy = gc
                .describe_classic_group(&gid)
                .is_some_and(|g| !g.members.is_empty())
                || gc
                    .describe_kip848_group(&gid)
                    .is_some_and(|g| !g.members.is_empty());
            let has_st = sc.describe_group(&gid).is_some();
            let st_busy = sc
                .describe_group(&gid)
                .is_some_and(|g| !g.members.is_empty());
            let has_sh = shc.describe_group(&gid).is_some();
            let sh_busy = has_sh && !shc.is_group_empty(&gid);
            (has_gc, has_st, has_sh, gc_busy || st_busy || sh_busy)
        };
        if non_empty {
            results.push(DeletableGroupResult {
                group_id: gid,
                error_code: ErrorCode::NonEmptyGroup.code(),
                error_message: Some(ErrorCode::NonEmptyGroup.to_string()),
                ..Default::default()
            });
            continue;
        }
        if !is_classic_or_848 && !is_streams && !is_share {
            results.push(DeletableGroupResult {
                group_id: gid,
                error_code: ErrorCode::GroupIdNotFound.code(),
                error_message: Some(ErrorCode::GroupIdNotFound.to_string()),
                ..Default::default()
            });
            continue;
        }
        let mut err = ErrorCode::None;
        if is_classic_or_848 {
            if inner
                .raft
                .propose(MetadataCommand::DeleteReplicatedGroup {
                    group_id: gid.clone(),
                })
                .await
                .is_err()
            {
                err = ErrorCode::CoordinatorNotAvailable;
            } else {
                let _ = inner.group_coordinator.write().delete_group(&gid);
            }
        }
        if err == ErrorCode::None && is_streams {
            if inner
                .raft
                .propose(MetadataCommand::DeleteStreamsGroup {
                    group_id: gid.clone(),
                })
                .await
                .is_err()
            {
                err = ErrorCode::CoordinatorNotAvailable;
            } else {
                let _ = inner.streams_coordinator.write().delete_group(&gid);
            }
        }
        if err == ErrorCode::None && is_share {
            let share_tps: Vec<TopicPartition> = inner
                .share_coordinator
                .read()
                .list_group_partitions(&gid)
                .into_iter()
                .map(|(tp, _)| tp)
                .collect();
            for tp in share_tps {
                if inner
                    .raft
                    .propose(MetadataCommand::DeleteSharePartitionState {
                        group_id: gid.clone(),
                        topic: tp.topic,
                        partition: tp.partition,
                    })
                    .await
                    .is_err()
                {
                    err = ErrorCode::CoordinatorNotAvailable;
                    break;
                }
            }
            if err == ErrorCode::None {
                let _ = inner.share_coordinator.write().delete_group(&gid);
            }
        }
        if err == ErrorCode::None {
            inner.purgatory.remove_group(&gid);
        }
        results.push(DeletableGroupResult {
            group_id: gid,
            error_code: err.code(),
            error_message: (err != ErrorCode::None).then(|| err.to_string()),
            ..Default::default()
        });
    }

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
