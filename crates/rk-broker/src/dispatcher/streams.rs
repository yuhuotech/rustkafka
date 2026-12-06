use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_coordinator::{
    StreamsAssignment, StreamsEndpoint, StreamsHeartbeatInput, StreamsSubtopology,
    StreamsTaskOffset, StreamsTopicInfo, StreamsTopology, StreamsTopologyDescGlobalStore,
    StreamsTopologyDescNode, StreamsTopologyDescSubtopology, StreamsTopologyDescription,
};
use rk_metadata::MetadataCommand;
use rk_protocol::messages::streams_group_describe_request::StreamsGroupDescribeRequest;
use rk_protocol::messages::streams_group_describe_response::{
    Assignment as ProtoStreamsAssignment, DescribedGroup as ProtoDescribedStreamsGroup,
    Endpoint as ProtoDescEndpoint, KeyValue as ProtoDescKv, Member as ProtoStreamsMember,
    StreamsGroupDescribeResponse, Subtopology as ProtoDescSubtopology, TaskIds as ProtoDescTaskIds,
    TaskOffset as ProtoDescTaskOffset, TopicInfo as ProtoDescTopicInfo,
    Topology as ProtoDescTopology, TopologyDescription as ProtoDescTopologyDescription,
    TopologyDescriptionGlobalStore as ProtoDescGlobalStore,
    TopologyDescriptionNode as ProtoDescNode,
    TopologyDescriptionSubtopology as ProtoDescTopoSubtopology,
};
use rk_protocol::messages::streams_group_heartbeat_request::{
    StreamsGroupHeartbeatRequest, TaskOffset as ProtoHbReqTaskOffset,
    TopicInfo as ProtoHbReqTopicInfo,
};
use rk_protocol::messages::streams_group_heartbeat_response::{
    Endpoint as ProtoHbEndpoint, EndpointToPartitions, Status as ProtoStreamsStatus,
    StreamsGroupHeartbeatResponse, TaskIds as ProtoHbTaskIds,
    TopicPartition as ProtoHbTopicPartition,
};
use rk_protocol::messages::streams_group_topology_description_update_request::{
    StreamsGroupTopologyDescriptionUpdateRequest, TopologyDescriptionNode as ProtoUpdNode,
};
use rk_protocol::messages::streams_group_topology_description_update_response::StreamsGroupTopologyDescriptionUpdateResponse;
use rk_security::{OP_DESCRIBE, OP_READ};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

use super::helpers::{
    AUTHORIZED_OPS_NOT_REQUESTED, authorize_group, authorize_topic, ensure_is_coordinator,
};

async fn persist_streams_group(inner: &Arc<BrokerInner>, group_id: &str) -> ErrorCode {
    let encoded = {
        let sc = inner.streams_coordinator.read();
        match sc.export_group(group_id) {
            Some(group) => match serde_json::to_vec(group) {
                Ok(bytes) => Some(bytes),
                Err(err) => {
                    tracing::error!(
                        group_id = %group_id,
                        %err,
                        "failed to serialize streams group state for Raft persistence"
                    );
                    return ErrorCode::UnknownServerError;
                }
            },
            None => None,
        }
    };
    let Some(bytes) = encoded else {
        return ErrorCode::None;
    };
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
}

fn from_proto_topic_infos(infos: Vec<ProtoHbReqTopicInfo>) -> Vec<StreamsTopicInfo> {
    infos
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
        .collect()
}

fn from_proto_task_offsets(
    offsets: Option<Vec<ProtoHbReqTaskOffset>>,
) -> Option<Vec<StreamsTaskOffset>> {
    offsets.map(|v| {
        v.into_iter()
            .map(|o| StreamsTaskOffset {
                subtopology_id: o.subtopology_id,
                partition: o.partition,
                offset: o.offset,
            })
            .collect()
    })
}

fn to_proto_hb_task_ids(tasks: BTreeMap<String, Vec<i32>>) -> Vec<ProtoHbTaskIds> {
    tasks
        .into_iter()
        .map(|(subtopology_id, partitions)| ProtoHbTaskIds {
            subtopology_id,
            partitions,
            ..Default::default()
        })
        .collect()
}

fn to_proto_hb_topic_partitions(parts: BTreeMap<String, Vec<i32>>) -> Vec<ProtoHbTopicPartition> {
    parts
        .into_iter()
        .map(|(topic, partitions)| ProtoHbTopicPartition {
            topic,
            partitions,
            ..Default::default()
        })
        .collect()
}

fn to_proto_desc_topic_infos(infos: &[StreamsTopicInfo]) -> Vec<ProtoDescTopicInfo> {
    infos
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
        .collect()
}

fn to_proto_desc_task_offsets(offsets: &[StreamsTaskOffset]) -> Vec<ProtoDescTaskOffset> {
    offsets
        .iter()
        .map(|o| ProtoDescTaskOffset {
            subtopology_id: o.subtopology_id.clone(),
            partition: o.partition,
            offset: o.offset,
            ..Default::default()
        })
        .collect()
}

fn to_proto_desc_task_ids(tasks: &BTreeMap<String, Vec<i32>>) -> Vec<ProtoDescTaskIds> {
    tasks
        .iter()
        .map(|(sid, pids)| ProtoDescTaskIds {
            subtopology_id: sid.clone(),
            partitions: pids.clone(),
            ..Default::default()
        })
        .collect()
}

fn to_proto_streams_assignment(assign: &StreamsAssignment) -> ProtoStreamsAssignment {
    ProtoStreamsAssignment {
        active_tasks: to_proto_desc_task_ids(&assign.active_tasks),
        standby_tasks: to_proto_desc_task_ids(&assign.standby_tasks),
        warmup_tasks: to_proto_desc_task_ids(&assign.warmup_tasks),
        ..Default::default()
    }
}

fn streams_hb_error(
    error_code: ErrorCode,
    message: String,
    member_id: String,
    member_epoch: i32,
) -> StreamsGroupHeartbeatResponse {
    StreamsGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: error_code.code(),
        error_message: Some(message),
        member_id,
        member_epoch,
        heartbeat_interval_ms: 5_000,
        ..Default::default()
    }
}

pub async fn handle_streams_group_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    req: StreamsGroupHeartbeatRequest,
) -> StreamsGroupHeartbeatResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return streams_hb_error(ec, ec.to_string(), req.member_id, req.member_epoch);
    }
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        return streams_hb_error(
            ErrorCode::GroupAuthorizationFailed,
            "not authorized to access streams group".into(),
            req.member_id,
            req.member_epoch,
        );
    }
    // Enforce Topic READ ACL on declared topology source topics
    if let Some(ref topo) = req.topology {
        for st in &topo.subtopologies {
            for src in &st.source_topics {
                if !authorize_topic(inner, conn, &meta, src, OP_READ) {
                    return streams_hb_error(
                        ErrorCode::TopicAuthorizationFailed,
                        format!("not authorized to read source topic '{src}'"),
                        req.member_id,
                        req.member_epoch,
                    );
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
                state_changelog_topics: from_proto_topic_infos(st.state_changelog_topics),
                repartition_sink_topics: st.repartition_sink_topics,
                repartition_source_topics: from_proto_topic_infos(st.repartition_source_topics),
            })
            .collect(),
    });

    let user_endpoint = req.user_endpoint.map(|ep| StreamsEndpoint {
        host: ep.host,
        port: ep.port,
    });
    let client_tags = req.client_tags.map(|tags| {
        tags.into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect::<BTreeMap<_, _>>()
    });
    let task_offsets = from_proto_task_offsets(req.task_offsets);
    let task_end_offsets = from_proto_task_offsets(req.task_end_offsets);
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
            Some(to_proto_hb_task_ids(a.active_tasks)),
            Some(to_proto_hb_task_ids(a.standby_tasks)),
            Some(to_proto_hb_task_ids(a.warmup_tasks)),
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
                active_partitions: to_proto_hb_topic_partitions(e.active_partitions),
                standby_partitions: to_proto_hb_topic_partitions(e.standby_partitions),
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
        if !authorize_group(inner, conn, &meta, &gid, OP_DESCRIBE) {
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
                        state_changelog_topics: to_proto_desc_topic_infos(
                            &st.state_changelog_topics,
                        ),
                        repartition_source_topics: to_proto_desc_topic_infos(
                            &st.repartition_source_topics,
                        ),
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        });

        let topology_description = if req.include_topology_description {
            g.topology_description
                .as_ref()
                .map(|td| ProtoDescTopologyDescription {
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
                task_offsets: to_proto_desc_task_offsets(&m.task_offsets),
                task_end_offsets: to_proto_desc_task_offsets(&m.task_end_offsets),
                assignment: to_proto_streams_assignment(&m.assignment),
                target_assignment: to_proto_streams_assignment(&m.target_assignment),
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
            authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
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
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return StreamsGroupTopologyDescriptionUpdateResponse {
            throttle_time_ms: 0,
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            ..Default::default()
        };
    }
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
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

    let res = inner
        .streams_coordinator
        .write()
        .update_topology_description(&req.group_id, &req.member_id, req.topology_epoch, desc);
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
