use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_coordinator::{
    StreamsEndpoint, StreamsHeartbeatInput, StreamsSubtopology, StreamsTaskOffset,
    StreamsTopicInfo, StreamsTopology, StreamsTopologyDescGlobalStore, StreamsTopologyDescNode,
    StreamsTopologyDescSubtopology, StreamsTopologyDescription,
};
use rk_metadata::MetadataCommand;
use rk_protocol::messages::streams_group_describe_request::StreamsGroupDescribeRequest;
use rk_protocol::messages::streams_group_describe_response::{
    Assignment as ProtoStreamsAssignment, DescribedGroup as ProtoDescribedStreamsGroup,
    Endpoint as ProtoDescEndpoint, KeyValue as ProtoDescKv, Member as ProtoStreamsMember,
    StreamsGroupDescribeResponse, Subtopology as ProtoDescSubtopology,
    TaskIds as ProtoDescTaskIds, TaskOffset as ProtoDescTaskOffset,
    TopicInfo as ProtoDescTopicInfo, Topology as ProtoDescTopology,
    TopologyDescription as ProtoDescTopologyDescription,
    TopologyDescriptionGlobalStore as ProtoDescGlobalStore,
    TopologyDescriptionNode as ProtoDescNode,
    TopologyDescriptionSubtopology as ProtoDescTopoSubtopology,
};
use rk_protocol::messages::streams_group_heartbeat_request::StreamsGroupHeartbeatRequest;
use rk_protocol::messages::streams_group_heartbeat_response::{
    Endpoint as ProtoHbEndpoint, EndpointToPartitions, Status as ProtoStreamsStatus,
    StreamsGroupHeartbeatResponse, TaskIds as ProtoHbTaskIds,
    TopicPartition as ProtoHbTopicPartition,
};
use rk_protocol::messages::streams_group_topology_description_update_request::{
    StreamsGroupTopologyDescriptionUpdateRequest, TopologyDescriptionNode as ProtoUpdNode,
};
use rk_protocol::messages::streams_group_topology_description_update_response::StreamsGroupTopologyDescriptionUpdateResponse;
use rk_security::{OP_DESCRIBE, OP_READ, RESOURCE_GROUP, RESOURCE_TOPIC};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

async fn persist_streams_group(inner: &Arc<BrokerInner>, group_id: &str) -> ErrorCode {
    let payload = {
        let sc = inner.streams_coordinator.read();
        sc.export_group(group_id)
            .and_then(|g| serde_json::to_vec(g).ok())
    };
    if let Some(bytes) = payload {
        match inner
            .raft
            .propose(MetadataCommand::UpsertStreamsGroup {
                group_id: group_id.to_string(),
                payload: bytes,
            })
            .await
        {
            Ok(_) => ErrorCode::None,
            Err(_) => ErrorCode::CoordinatorNotAvailable,
        }
    } else {
        ErrorCode::None
    }
}

pub async fn handle_streams_group_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    req: StreamsGroupHeartbeatRequest,
) -> StreamsGroupHeartbeatResponse {
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return StreamsGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            heartbeat_interval_ms: 5_000,
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_READ,
        &meta.acls,
    ) {
        return StreamsGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to access streams group".into()),
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            heartbeat_interval_ms: 5_000,
            ..Default::default()
        };
    }
    // Enforce Topic READ ACL on declared topology source topics
    if let Some(ref topo) = req.topology {
        for st in &topo.subtopologies {
            for src in &st.source_topics {
                if !inner.authorizer.is_allowed(
                    &conn.principal,
                    &conn.peer_host,
                    RESOURCE_TOPIC,
                    src,
                    OP_READ,
                    &meta.acls,
                ) {
                    return StreamsGroupHeartbeatResponse {
                        throttle_time_ms: 0,
                        error_code: ErrorCode::TopicAuthorizationFailed.code(),
                        error_message: Some(format!("not authorized to read source topic '{src}'")),
                        member_id: req.member_id,
                        member_epoch: req.member_epoch,
                        heartbeat_interval_ms: 5_000,
                        ..Default::default()
                    };
                }
            }
        }
    }

    let topology = req.topology.map(|t| StreamsTopology {
        epoch: t.epoch,
        subtopologies: t
            .subtopologies
            .into_iter()
            .map(|st| StreamsSubtopology {
                subtopology_id: st.subtopology_id,
                source_topics: st.source_topics,
                source_topic_regex: st.source_topic_regex,
                state_changelog_topics: st
                    .state_changelog_topics
                    .into_iter()
                    .map(|ti| StreamsTopicInfo {
                        name: ti.name,
                        partitions: ti.partitions,
                        replication_factor: ti.replication_factor,
                        topic_configs: ti
                            .topic_configs
                            .into_iter()
                            .map(|kv| (kv.key, kv.value))
                            .collect(),
                    })
                    .collect(),
                repartition_sink_topics: st.repartition_sink_topics,
                repartition_source_topics: st
                    .repartition_source_topics
                    .into_iter()
                    .map(|ti| StreamsTopicInfo {
                        name: ti.name,
                        partitions: ti.partitions,
                        replication_factor: ti.replication_factor,
                        topic_configs: ti
                            .topic_configs
                            .into_iter()
                            .map(|kv| (kv.key, kv.value))
                            .collect(),
                    })
                    .collect(),
            })
            .collect(),
    });

    let user_endpoint = req.user_endpoint.map(|ep| StreamsEndpoint {
        host: ep.host,
        port: ep.port,
    });
    let client_tags = req
        .client_tags
        .map(|tags| tags.into_iter().map(|kv| (kv.key, kv.value)).collect::<BTreeMap<_, _>>());
    let task_offsets = req.task_offsets.map(|v| {
        v.into_iter()
            .map(|o| StreamsTaskOffset {
                subtopology_id: o.subtopology_id,
                partition: o.partition,
                offset: o.offset,
            })
            .collect()
    });
    let task_end_offsets = req.task_end_offsets.map(|v| {
        v.into_iter()
            .map(|o| StreamsTaskOffset {
                subtopology_id: o.subtopology_id,
                partition: o.partition,
                offset: o.offset,
            })
            .collect()
    });

    let owned_active_tasks = req.active_tasks.map(|v| {
        v.into_iter()
            .map(|t| (t.subtopology_id, t.partitions))
            .collect::<BTreeMap<_, _>>()
    });

    let group_id = req.group_id.clone();
    let mut out = inner.streams_coordinator.write().heartbeat(
        StreamsHeartbeatInput {
            group_id: req.group_id,
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            endpoint_information_epoch: req.endpoint_information_epoch,
            instance_id: req.instance_id,
            rack_id: req.rack_id,
            rebalance_timeout_ms: req.rebalance_timeout_ms,
            topology,
            process_id: req.process_id,
            user_endpoint,
            client_tags,
            task_offsets,
            task_end_offsets,
            owned_active_tasks,
            shutdown_application: req.shutdown_application,
            client_id: client_id.unwrap_or_default().to_string(),
            client_host: conn.peer_host.clone(),
            now_ms: inner.clock.now_ms(),
        },
        &meta,
    );

    if out.error_code == ErrorCode::None {
        let persist_ec = persist_streams_group(inner, &group_id).await;
        if persist_ec != ErrorCode::None {
            out.error_code = persist_ec;
            out.error_message = Some(persist_ec.to_string());
        }
    }

    let (active_tasks, standby_tasks, warmup_tasks) = match out.assignment {
        Some(a) => (
            Some(
                a.active_tasks
                    .into_iter()
                    .map(|(subtopology_id, partitions)| ProtoHbTaskIds {
                        subtopology_id,
                        partitions,
                        ..Default::default()
                    })
                    .collect(),
            ),
            Some(
                a.standby_tasks
                    .into_iter()
                    .map(|(subtopology_id, partitions)| ProtoHbTaskIds {
                        subtopology_id,
                        partitions,
                        ..Default::default()
                    })
                    .collect(),
            ),
            Some(
                a.warmup_tasks
                    .into_iter()
                    .map(|(subtopology_id, partitions)| ProtoHbTaskIds {
                        subtopology_id,
                        partitions,
                        ..Default::default()
                    })
                    .collect(),
            ),
        ),
        None => (None, None, None),
    };

    let partitions_by_user_endpoint = out.partitions_by_user_endpoint.map(|eps| {
        eps.into_iter()
            .map(|e| EndpointToPartitions {
                user_endpoint: ProtoHbEndpoint {
                    host: e.endpoint.host,
                    port: e.endpoint.port,
                    ..Default::default()
                },
                active_partitions: e
                    .active_partitions
                    .into_iter()
                    .map(|(topic, partitions)| ProtoHbTopicPartition {
                        topic,
                        partitions,
                        ..Default::default()
                    })
                    .collect(),
                standby_partitions: e
                    .standby_partitions
                    .into_iter()
                    .map(|(topic, partitions)| ProtoHbTopicPartition {
                        topic,
                        partitions,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect()
    });

    StreamsGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: out.error_code.code(),
        error_message: out.error_message,
        member_id: out.member_id,
        member_epoch: out.member_epoch,
        heartbeat_interval_ms: out.heartbeat_interval_ms,
        acceptable_recovery_lag_legacy: out.acceptable_recovery_lag.min(i64::from(i32::MAX)) as i32,
        task_offset_interval_ms: out.task_offset_interval_ms,
        acceptable_recovery_lag: out.acceptable_recovery_lag,
        status: if out.statuses.is_empty() {
            None
        } else {
            Some(
                out.statuses
                    .into_iter()
                    .map(|(status_code, status_detail)| ProtoStreamsStatus {
                        status_code,
                        status_detail,
                        ..Default::default()
                    })
                    .collect(),
            )
        },
        active_tasks,
        standby_tasks,
        warmup_tasks,
        topology_description_required: out.topology_description_required,
        endpoint_information_epoch: out.endpoint_information_epoch,
        partitions_by_user_endpoint,
        ..Default::default()
    }
}

fn to_proto_desc_node(n: &StreamsTopologyDescNode) -> ProtoDescNode {
    ProtoDescNode {
        name: n.name.clone(),
        node_type: n.node_type,
        source_topics: n.source_topics.clone(),
        sink_topic: n.sink_topic.clone(),
        stores: n.stores.clone(),
        successors: n.successors.clone(),
        ..Default::default()
    }
}

pub fn handle_streams_group_describe(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: StreamsGroupDescribeRequest,
) -> StreamsGroupDescribeResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let sc = inner.streams_coordinator.read();
    let mut groups = Vec::with_capacity(req.group_ids.len());

    for gid in req.group_ids {
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_GROUP,
            &gid,
            OP_DESCRIBE,
            &meta.acls,
        ) {
            groups.push(ProtoDescribedStreamsGroup {
                error_code: ErrorCode::GroupAuthorizationFailed.code(),
                error_message: Some("not authorized to describe streams group".into()),
                group_id: gid,
                ..Default::default()
            });
            continue;
        }
        let Some(g) = sc.describe_group(&gid) else {
            groups.push(ProtoDescribedStreamsGroup {
                error_code: ErrorCode::GroupIdNotFound.code(),
                error_message: Some(format!("streams group '{gid}' not found")),
                group_id: gid,
                group_state: "Dead".into(),
                ..Default::default()
            });
            continue;
        };
        let topology = g.topology.as_ref().map(|t| ProtoDescTopology {
            epoch: t.epoch,
            subtopologies: Some(
                t.subtopologies
                    .iter()
                    .map(|st| ProtoDescSubtopology {
                        subtopology_id: st.subtopology_id.clone(),
                        source_topics: st.source_topics.clone(),
                        repartition_sink_topics: st.repartition_sink_topics.clone(),
                        state_changelog_topics: st
                            .state_changelog_topics
                            .iter()
                            .map(|ti| ProtoDescTopicInfo {
                                name: ti.name.clone(),
                                partitions: ti.partitions,
                                replication_factor: ti.replication_factor,
                                topic_configs: ti
                                    .topic_configs
                                    .iter()
                                    .map(|(k, v)| ProtoDescKv {
                                        key: k.clone(),
                                        value: v.clone(),
                                        ..Default::default()
                                    })
                                    .collect(),
                                ..Default::default()
                            })
                            .collect(),
                        repartition_source_topics: st
                            .repartition_source_topics
                            .iter()
                            .map(|ti| ProtoDescTopicInfo {
                                name: ti.name.clone(),
                                partitions: ti.partitions,
                                replication_factor: ti.replication_factor,
                                topic_configs: ti
                                    .topic_configs
                                    .iter()
                                    .map(|(k, v)| ProtoDescKv {
                                        key: k.clone(),
                                        value: v.clone(),
                                        ..Default::default()
                                    })
                                    .collect(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        });

        let topology_description = if req.include_topology_description {
            g.topology_description.as_ref().map(|td| ProtoDescTopologyDescription {
                subtopologies: td
                    .subtopologies
                    .iter()
                    .map(|st| ProtoDescTopoSubtopology {
                        subtopology_id: st.subtopology_id.clone(),
                        nodes: st.nodes.iter().map(to_proto_desc_node).collect(),
                        ..Default::default()
                    })
                    .collect(),
                global_stores: td
                    .global_stores
                    .iter()
                    .map(|gs| ProtoDescGlobalStore {
                        source: to_proto_desc_node(&gs.source),
                        processor: to_proto_desc_node(&gs.processor),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
        } else {
            None
        };

        let members = g
            .members
            .values()
            .map(|m| ProtoStreamsMember {
                member_id: m.member_id.clone(),
                member_epoch: m.member_epoch,
                instance_id: m.instance_id.clone(),
                rack_id: m.rack_id.clone(),
                client_id: m.client_id.clone(),
                client_host: m.client_host.clone(),
                topology_epoch: m.topology_epoch,
                process_id: m.process_id.clone(),
                user_endpoint: m.user_endpoint.as_ref().map(|ep| ProtoDescEndpoint {
                    host: ep.host.clone(),
                    port: ep.port,
                    ..Default::default()
                }),
                client_tags: m
                    .client_tags
                    .iter()
                    .map(|(k, v)| ProtoDescKv {
                        key: k.clone(),
                        value: v.clone(),
                        ..Default::default()
                    })
                    .collect(),
                task_offsets: m
                    .task_offsets
                    .iter()
                    .map(|o| ProtoDescTaskOffset {
                        subtopology_id: o.subtopology_id.clone(),
                        partition: o.partition,
                        offset: o.offset,
                        ..Default::default()
                    })
                    .collect(),
                task_end_offsets: m
                    .task_end_offsets
                    .iter()
                    .map(|o| ProtoDescTaskOffset {
                        subtopology_id: o.subtopology_id.clone(),
                        partition: o.partition,
                        offset: o.offset,
                        ..Default::default()
                    })
                    .collect(),
                assignment: ProtoStreamsAssignment {
                    active_tasks: m
                        .assignment
                        .active_tasks
                        .iter()
                        .map(|(sid, pids)| ProtoDescTaskIds {
                            subtopology_id: sid.clone(),
                            partitions: pids.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    standby_tasks: m
                        .assignment
                        .standby_tasks
                        .iter()
                        .map(|(sid, pids)| ProtoDescTaskIds {
                            subtopology_id: sid.clone(),
                            partitions: pids.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    warmup_tasks: m
                        .assignment
                        .warmup_tasks
                        .iter()
                        .map(|(sid, pids)| ProtoDescTaskIds {
                            subtopology_id: sid.clone(),
                            partitions: pids.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
                target_assignment: ProtoStreamsAssignment {
                    active_tasks: m
                        .target_assignment
                        .active_tasks
                        .iter()
                        .map(|(sid, pids)| ProtoDescTaskIds {
                            subtopology_id: sid.clone(),
                            partitions: pids.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    standby_tasks: m
                        .target_assignment
                        .standby_tasks
                        .iter()
                        .map(|(sid, pids)| ProtoDescTaskIds {
                            subtopology_id: sid.clone(),
                            partitions: pids.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    warmup_tasks: m
                        .target_assignment
                        .warmup_tasks
                        .iter()
                        .map(|(sid, pids)| ProtoDescTaskIds {
                            subtopology_id: sid.clone(),
                            partitions: pids.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
                is_classic: false,
                ..Default::default()
            })
            .collect();

        groups.push(ProtoDescribedStreamsGroup {
            error_code: ErrorCode::None.code(),
            error_message: None,
            group_id: g.group_id.clone(),
            group_state: g.state_name().to_string(),
            group_epoch: g.group_epoch,
            assignment_epoch: g.assignment_epoch,
            topology,
            members,
            authorized_operations: i32::MIN,
            topology_description,
            topology_description_status: g.topology_description_status,
            assignor_name: Some(g.assignor_name.clone()),
            ..Default::default()
        });
    }

    StreamsGroupDescribeResponse {
        throttle_time_ms: 0,
        groups,
        ..Default::default()
    }
}

fn from_proto_upd_node(n: ProtoUpdNode) -> StreamsTopologyDescNode {
    StreamsTopologyDescNode {
        name: n.name,
        node_type: n.node_type,
        source_topics: n.source_topics,
        sink_topic: n.sink_topic,
        stores: n.stores,
        successors: n.successors,
    }
}

pub async fn handle_streams_group_topology_description_update(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: StreamsGroupTopologyDescriptionUpdateRequest,
) -> StreamsGroupTopologyDescriptionUpdateResponse {
    if let Err(ec) = super::ensure_is_coordinator(inner).await {
        return StreamsGroupTopologyDescriptionUpdateResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_READ,
        &meta.acls,
    ) {
        return StreamsGroupTopologyDescriptionUpdateResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to update streams topology description".into()),
            ..Default::default()
        };
    }

    let desc = StreamsTopologyDescription {
        subtopologies: req
            .topology_description
            .subtopologies
            .into_iter()
            .map(|st| StreamsTopologyDescSubtopology {
                subtopology_id: st.subtopology_id,
                nodes: st.nodes.into_iter().map(from_proto_upd_node).collect(),
            })
            .collect(),
        global_stores: req
            .topology_description
            .global_stores
            .into_iter()
            .map(|gs| StreamsTopologyDescGlobalStore {
                source: from_proto_upd_node(gs.source),
                processor: from_proto_upd_node(gs.processor),
            })
            .collect(),
    };

    let res = inner.streams_coordinator.write().update_topology_description(
        &req.group_id,
        &req.member_id,
        req.topology_epoch,
        desc,
    );
    match res {
        Ok(()) => {
            let persist_ec = persist_streams_group(inner, &req.group_id).await;
            StreamsGroupTopologyDescriptionUpdateResponse {
                throttle_time_ms: 0,
                error_code: persist_ec.code(),
                error_message: (persist_ec != ErrorCode::None).then(|| persist_ec.to_string()),
                ..Default::default()
            }
        }
        Err((code, msg)) => StreamsGroupTopologyDescriptionUpdateResponse {
            throttle_time_ms: 0,
            error_code: code.code(),
            error_message: Some(msg),
            ..Default::default()
        },
    }
}
