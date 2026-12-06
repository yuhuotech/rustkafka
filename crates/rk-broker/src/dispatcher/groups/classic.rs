use std::sync::Arc;
use std::time::Duration;

use rk_common::{ErrorCode, TopicPartition};
use rk_coordinator::{JoinBarrierAction, JoinGroupInput};
use rk_metadata::{ClusterMetadata, MetadataCommand};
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
use rk_protocol::messages::sync_group_request::SyncGroupRequest;
use rk_protocol::messages::sync_group_response::SyncGroupResponse;
use rk_security::{OP_DELETE, OP_DESCRIBE, OP_READ};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{
    AUTHORIZED_OPS_NOT_REQUESTED, authorize_group, authorize_txn, ensure_is_coordinator,
};

fn find_coordinator_key_auth_error(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    key_type: i8,
    key: &str,
    meta: &ClusterMetadata,
) -> Option<ErrorCode> {
    if key_type == 1 {
        if !authorize_txn(inner, conn, meta, key, OP_DESCRIBE) {
            return Some(ErrorCode::TransactionalIdAuthorizationFailed);
        }
    } else if !authorize_group(inner, conn, meta, key, OP_DESCRIBE) {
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
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return JoinGroupResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            generation_id: -1,
            member_id: req.member_id,
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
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
                let _ =
                    crate::purgatory::Purgatory::wait_changed_with_timeout(&mut join_rx, rem).await;
            }
            let (out, notify_peers) = inner.group_coordinator.write().finish_rebalance_join(
                &group_id,
                rebalance_epoch,
                &member_id,
                timed_out,
            );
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
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        return SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let mut sync_rx = inner.purgatory.subscribe_group_sync(&req.group_id);
    let is_follower_wait = req.assignments.is_empty()
        && inner.group_coordinator.read().should_wait_for_sync_leader(
            &req.group_id,
            req.generation_id,
            &req.member_id,
        );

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

pub async fn handle_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: HeartbeatRequest,
) -> HeartbeatResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return HeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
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

pub async fn handle_leave_group(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: LeaveGroupRequest,
) -> LeaveGroupResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return LeaveGroupResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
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

pub fn handle_list_groups(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ListGroupsRequest,
) -> ListGroupsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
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
            authorize_group(inner, conn, &meta, gid, OP_DESCRIBE)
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
        .map(
            |(group_id, protocol_type, group_state, group_type)| ListedGroup {
                group_id,
                protocol_type,
                group_state,
                group_type,
                ..Default::default()
            },
        )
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
    let meta = inner.metadata_cache.load();
    let coord = inner.group_coordinator.read();
    let groups = req
        .groups
        .into_iter()
        .map(|gid| {
            if !authorize_group(inner, conn, &meta, &gid, OP_DESCRIBE) {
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
                    authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
                    ..Default::default()
                },
                None => {
                    // Per Kafka spec: if group_id belongs to a non-classic protocol (KIP-848/Share/Streams),
                    // DescribeGroups returns GroupIdNotFound rather than masking it as a Dead classic group.
                    let is_other_group = coord.describe_kip848_group(&gid).is_some()
                        || inner
                            .share_coordinator
                            .read()
                            .describe_group(&gid)
                            .is_some()
                        || inner
                            .streams_coordinator
                            .read()
                            .describe_group(&gid)
                            .is_some();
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
    if let Err(ec) = ensure_is_coordinator(inner).await {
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
    let meta = inner.metadata_cache.load();
    let mut results = Vec::with_capacity(req.groups_names.len());

    for gid in req.groups_names {
        if !authorize_group(inner, conn, &meta, &gid, OP_DELETE) {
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
