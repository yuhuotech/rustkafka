use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_metadata::{MetadataCommand, is_valid_topic_name};
use rk_protocol::messages::api_versions_request::ApiVersionsRequest;
use rk_protocol::messages::api_versions_response::{
    ApiVersion, ApiVersionsResponse, FinalizedFeatureKey, SupportedFeatureKey,
};
use rk_protocol::messages::describe_cluster_request::DescribeClusterRequest;
use rk_protocol::messages::describe_cluster_response::{
    DescribeClusterBroker, DescribeClusterResponse,
};
use rk_protocol::messages::describe_log_dirs_request::DescribeLogDirsRequest;
use rk_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResponse, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use rk_protocol::messages::describe_quorum_response::{
    DescribeQuorumResponse, Listener, Node, PartitionData as QuorumPartData,
    ReplicaState as QuorumReplica, TopicData as QuorumTopicData,
};
use rk_protocol::messages::describe_topic_partitions_request::DescribeTopicPartitionsRequest;
use rk_protocol::messages::describe_topic_partitions_response::{
    Cursor as DescribeTopicCursor, DescribeTopicPartitionsResponse,
    DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
};
use rk_protocol::messages::metadata_request::MetadataRequest;
use rk_protocol::messages::metadata_response::{
    MetadataResponse, MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use rk_security::{OP_CREATE, OP_DESCRIBE};
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

use super::SUPPORTED_APIS;
use super::helpers::{
    AUTHORIZED_OPS_NOT_REQUESTED, active_controller_id, authorize_cluster, authorize_topic,
};

pub fn build_api_versions_response() -> ApiVersionsResponse {
    let api_keys = SUPPORTED_APIS
        .iter()
        .map(|&k| {
            let (min_v, max_v) = k.valid_versions();
            ApiVersion {
                api_key: k.code(),
                min_version: min_v,
                max_version: max_v,
                ..Default::default()
            }
        })
        .collect();
    ApiVersionsResponse {
        error_code: ErrorCode::None.code(),
        api_keys,
        throttle_time_ms: 0,
        ..Default::default()
    }
}

pub(super) fn handle_api_versions(
    inner: &Arc<BrokerInner>,
    api_version: i16,
    req: ApiVersionsRequest,
) -> ApiVersionsResponse {
    let meta = inner.metadata_cache.load();
    // KIP-1242 (ApiVersions v5+): validate optional cluster_id / node_id and signal RebootstrapRequired on mismatch
    if api_version >= 5 {
        let cluster_mismatch = req
            .cluster_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .is_some_and(|cid| cid != meta.cluster_id);
        let node_mismatch = req.node_id >= 0 && req.node_id != inner.config.node_id;
        if cluster_mismatch || node_mismatch {
            return ApiVersionsResponse {
                error_code: ErrorCode::RebootstrapRequired.code(),
                ..Default::default()
            };
        }
    }
    let mut resp = build_api_versions_response();
    resp.finalized_features_epoch = meta.metadata_version as i64;
    resp.supported_features = meta
        .feature_versions
        .iter()
        .map(|(name, &level)| SupportedFeatureKey {
            name: name.clone(),
            min_version: 0,
            max_version: level.max(1),
            ..Default::default()
        })
        .collect();
    resp.finalized_features = meta
        .feature_versions
        .iter()
        .map(|(name, &level)| FinalizedFeatureKey {
            name: name.clone(),
            min_version_level: level,
            max_version_level: level,
            ..Default::default()
        })
        .collect();
    resp
}

pub(super) async fn handle_metadata(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: MetadataRequest,
) -> MetadataResponse {
    // Auto-create requested topics when enabled (only for valid topic names)
    if req.allow_auto_topic_creation
        && inner.config.defaults.auto_create_topics
        && let Some(topics) = &req.topics
    {
        let meta = inner.metadata_cache.load();
        let cluster_create_ok = authorize_cluster(inner, conn, &meta, OP_CREATE);
        let active_count = meta.active_brokers().len().max(1) as i16;
        let rf = inner.config.defaults.replication_factor.min(active_count);
        for t in topics {
            if let Some(name) = &t.name
                && is_valid_topic_name(name)
                && !meta.topics.contains_key(name)
            {
                let topic_create_ok =
                    cluster_create_ok || authorize_topic(inner, conn, &meta, name, OP_CREATE);
                if !topic_create_ok {
                    continue;
                }
                let _ = inner
                    .raft
                    .propose(MetadataCommand::CreateTopic {
                        name: name.clone(),
                        topic_id: Uuid::new_v4(),
                        num_partitions: inner.config.defaults.num_partitions,
                        replication_factor: rf,
                        manual_assignments: None,
                        configs: BTreeMap::new(),
                        is_internal: false,
                    })
                    .await;
            }
        }
    }

    let meta = inner.metadata_cache.load();
    let controller_id = active_controller_id(inner, &meta).await;

    let brokers: Vec<MetadataResponseBroker> = meta
        .active_brokers()
        .into_iter()
        .map(|b| MetadataResponseBroker {
            node_id: b.node_id,
            host: b.host.clone(),
            port: b.port,
            rack: b.rack.clone(),
            ..Default::default()
        })
        .collect();

    // Per Kafka spec: v0 treats an empty array as "all topics"; v1+ uses null for "all topics"
    // and empty array for "no topics".
    let (all_topics_query, requested): (bool, Vec<(Option<String>, Uuid)>) = match req.topics {
        None => (
            true,
            meta.topics
                .values()
                .filter(|t| !t.is_internal)
                .map(|t| (Some(t.name.clone()), t.topic_id))
                .collect(),
        ),
        Some(list) if list.is_empty() && api_version == 0 => (
            true,
            meta.topics
                .values()
                .filter(|t| !t.is_internal)
                .map(|t| (Some(t.name.clone()), t.topic_id))
                .collect(),
        ),
        Some(list) if list.is_empty() => (false, Vec::new()),
        Some(list) => (
            false,
            list.into_iter().map(|t| (t.name, t.topic_id)).collect(),
        ),
    };

    let mut topic_responses = Vec::with_capacity(requested.len());
    for (opt_name, tid) in requested {
        let found = if !tid.is_nil() {
            meta.topic_by_id(&tid)
        } else if let Some(name) = opt_name.as_deref().filter(|s| !s.is_empty()) {
            meta.topics.get(name)
        } else {
            None
        };

        match found {
            Some(tmeta) => {
                if !authorize_topic(inner, conn, &meta, &tmeta.name, OP_DESCRIBE) {
                    // For "all topics" queries, silently omit unauthorized topics instead of leaking names
                    if !all_topics_query {
                        topic_responses.push(MetadataResponseTopic {
                            error_code: ErrorCode::TopicAuthorizationFailed.code(),
                            name: Some(tmeta.name.clone()),
                            topic_id: tmeta.topic_id,
                            ..Default::default()
                        });
                    }
                    continue;
                }
                let partitions = tmeta
                    .partitions
                    .values()
                    .map(|p| MetadataResponsePartition {
                        error_code: if p.leader >= 0 {
                            ErrorCode::None.code()
                        } else {
                            ErrorCode::LeaderNotAvailable.code()
                        },
                        partition_index: p.partition_id,
                        leader_id: p.leader,
                        leader_epoch: p.leader_epoch,
                        replica_nodes: p.replicas.clone(),
                        isr_nodes: p.isr.clone(),
                        offline_replicas: p.offline_replicas.clone(),
                        ..Default::default()
                    })
                    .collect();
                topic_responses.push(MetadataResponseTopic {
                    error_code: ErrorCode::None.code(),
                    name: Some(tmeta.name.clone()),
                    topic_id: tmeta.topic_id,
                    is_internal: tmeta.is_internal,
                    partitions,
                    topic_authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
                    ..Default::default()
                });
            }
            None => {
                let err = if !tid.is_nil() {
                    ErrorCode::UnknownTopicId
                } else if opt_name.as_deref().is_some_and(|n| !is_valid_topic_name(n)) {
                    ErrorCode::InvalidTopicException
                } else {
                    ErrorCode::UnknownTopicOrPartition
                };
                // MetadataResponseTopic.name is nullable only in v12+; avoid wire encode error on v0-v11
                let safe_name = if api_version < 12 {
                    Some(opt_name.unwrap_or_default())
                } else {
                    opt_name
                };
                topic_responses.push(MetadataResponseTopic {
                    error_code: err.code(),
                    name: safe_name,
                    topic_id: tid,
                    ..Default::default()
                });
            }
        }
    }

    MetadataResponse {
        throttle_time_ms: 0,
        brokers,
        cluster_id: Some(meta.cluster_id.clone()),
        controller_id,
        topics: topic_responses,
        cluster_authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
        ..Default::default()
    }
}

pub(super) async fn handle_describe_cluster(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeClusterRequest,
) -> DescribeClusterResponse {
    if !matches!(req.endpoint_type, 0..=2) {
        return DescribeClusterResponse {
            error_code: ErrorCode::UnsupportedEndpointType.code(),
            error_message: Some(format!("unsupported endpoint_type {}", req.endpoint_type)),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE) {
        return DescribeClusterResponse {
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe cluster".into()),
            ..Default::default()
        };
    }
    let controller_id = active_controller_id(inner, &meta).await;
    let brokers = meta
        .brokers
        .values()
        .filter(|b| req.include_fenced_brokers || !b.fenced)
        .map(|b| DescribeClusterBroker {
            broker_id: b.node_id,
            host: b.host.clone(),
            port: b.port,
            rack: b.rack.clone(),
            is_fenced: b.fenced,
            ..Default::default()
        })
        .collect();
    DescribeClusterResponse {
        error_code: ErrorCode::None.code(),
        cluster_id: meta.cluster_id.clone(),
        controller_id,
        brokers,
        endpoint_type: if req.endpoint_type > 0 {
            req.endpoint_type
        } else {
            1
        },
        cluster_authorized_operations: AUTHORIZED_OPS_NOT_REQUESTED,
        ..Default::default()
    }
}

pub(super) async fn handle_describe_quorum(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
) -> DescribeQuorumResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE) {
        return DescribeQuorumResponse {
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe quorum".into()),
            ..Default::default()
        };
    }
    let status = inner.raft.quorum_status();
    let leader_id = status.leader_id.unwrap_or(meta.controller_id);
    let voters: Vec<QuorumReplica> = status
        .voters
        .into_iter()
        .map(|v| QuorumReplica {
            replica_id: v.node_id,
            log_end_offset: v.log_end_offset,
            last_fetch_timestamp: v.last_fetch_timestamp_ms,
            last_caught_up_timestamp: v.last_caught_up_timestamp_ms,
            ..Default::default()
        })
        .collect();
    let nodes = meta
        .brokers
        .values()
        .map(|b| {
            let (ctrl_host, ctrl_port) = b
                .cluster_addr
                .rsplit_once(':')
                .and_then(|(h, p)| p.parse::<u16>().ok().map(|port| (h.to_string(), port)))
                .unwrap_or_else(|| (b.host.clone(), b.port as u16));
            Node {
                node_id: b.node_id,
                listeners: vec![Listener {
                    name: "CONTROLLER".into(),
                    host: ctrl_host,
                    port: ctrl_port,
                    ..Default::default()
                }],
                ..Default::default()
            }
        })
        .collect();

    DescribeQuorumResponse {
        error_code: ErrorCode::None.code(),
        topics: vec![QuorumTopicData {
            topic_name: rk_common::INTERNAL_CLUSTER_METADATA_TOPIC.into(),
            partitions: vec![QuorumPartData {
                partition_index: 0,
                error_code: ErrorCode::None.code(),
                leader_id,
                leader_epoch: status.leader_epoch,
                high_watermark: status.high_watermark,
                current_voters: voters,
                observers: Vec::new(),
                ..Default::default()
            }],
            ..Default::default()
        }],
        nodes,
        ..Default::default()
    }
}

pub(super) fn handle_describe_log_dirs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeLogDirsRequest,
) -> DescribeLogDirsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE) {
        return DescribeLogDirsResponse {
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let configured_dirs = inner.storage.data_dirs();
    let default_dir = configured_dirs
        .first()
        .cloned()
        .unwrap_or_else(|| std::path::PathBuf::from("./data"));

    // Group partitions by their actual JBOD log directory so DescribeLogDirs reflects
    // multi-dir placement and live AlterReplicaLogDirs moves.
    let mut by_dir: BTreeMap<std::path::PathBuf, BTreeMap<String, Vec<DescribeLogDirsPartition>>> =
        BTreeMap::new();
    for dir in configured_dirs {
        by_dir.entry(dir.clone()).or_default();
    }
    if by_dir.is_empty() {
        by_dir.entry(default_dir.clone()).or_default();
    }

    for tp in inner.storage.list_partitions() {
        if let Some(filter) = &req.topics
            && !filter
                .iter()
                .any(|f| f.topic == tp.topic && f.partitions.contains(&tp.partition))
        {
            continue;
        }
        let dir = inner
            .storage
            .partition_dir(&tp)
            .unwrap_or_else(|| default_dir.clone());
        let size = inner
            .storage
            .get_partition(&tp)
            .map(|l| l.read().total_size_bytes() as i64)
            .unwrap_or(0);
        by_dir
            .entry(dir)
            .or_default()
            .entry(tp.topic)
            .or_default()
            .push(DescribeLogDirsPartition {
                partition_index: tp.partition,
                partition_size: size,
                offset_lag: 0,
                is_future_key: false,
                ..Default::default()
            });
    }

    let results: Vec<DescribeLogDirsResult> = by_dir
        .into_iter()
        .map(|(dir, by_topic)| {
            let err_code = if inner.storage.is_dir_offline(&dir) {
                ErrorCode::KafkaStorageError.code()
            } else {
                ErrorCode::None.code()
            };
            let topics = by_topic
                .into_iter()
                .map(|(name, partitions)| DescribeLogDirsTopic {
                    name,
                    partitions,
                    ..Default::default()
                })
                .collect();
            DescribeLogDirsResult {
                error_code: err_code,
                log_dir: dir.display().to_string(),
                topics,
                total_bytes: -1,
                usable_bytes: -1,
                ..Default::default()
            }
        })
        .collect();

    DescribeLogDirsResponse {
        error_code: ErrorCode::None.code(),
        results,
        ..Default::default()
    }
}

pub(super) fn handle_describe_topic_partitions(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeTopicPartitionsRequest,
) -> DescribeTopicPartitionsResponse {
    let meta = inner.metadata_cache.load();
    let all_topics_query = req.topics.is_empty();
    let mut names: Vec<String> = if all_topics_query {
        meta.topics.keys().cloned().collect()
    } else {
        req.topics.into_iter().map(|t| t.name).collect()
    };
    names.sort();
    names.dedup();

    let limit = if req.response_partition_limit > 0 {
        req.response_partition_limit as usize
    } else {
        usize::MAX
    };
    let cursor_topic = req.cursor.as_ref().map(|c| c.topic_name.clone());
    let cursor_part = req.cursor.as_ref().map(|c| c.partition_index).unwrap_or(0);

    let mut topics = Vec::new();
    let mut returned_partitions = 0usize;
    let mut next_cursor: Option<DescribeTopicCursor> = None;

    'outer: for name in names {
        if let Some(ref ct) = cursor_topic
            && name < *ct
        {
            continue;
        }
        if !authorize_topic(inner, conn, &meta, &name, OP_DESCRIBE) {
            if !all_topics_query {
                topics.push(DescribeTopicPartitionsResponseTopic {
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
                    name: Some(name),
                    ..Default::default()
                });
            }
            continue;
        }
        if let Some(tmeta) = meta.topics.get(&name) {
            let min_pid = if cursor_topic.as_deref() == Some(name.as_str()) {
                cursor_part
            } else {
                0
            };
            let mut partitions = Vec::new();
            for (&pid, p) in &tmeta.partitions {
                if pid < min_pid {
                    continue;
                }
                if returned_partitions >= limit {
                    next_cursor = Some(DescribeTopicCursor {
                        topic_name: name.clone(),
                        partition_index: pid,
                        ..Default::default()
                    });
                    if !partitions.is_empty() {
                        topics.push(DescribeTopicPartitionsResponseTopic {
                            error_code: ErrorCode::None.code(),
                            name: Some(tmeta.name.clone()),
                            topic_id: tmeta.topic_id,
                            is_internal: tmeta.is_internal,
                            partitions,
                            ..Default::default()
                        });
                    }
                    break 'outer;
                }
                partitions.push(DescribeTopicPartitionsResponsePartition {
                    error_code: if p.leader >= 0 {
                        ErrorCode::None.code()
                    } else {
                        ErrorCode::LeaderNotAvailable.code()
                    },
                    partition_index: p.partition_id,
                    leader_id: p.leader,
                    leader_epoch: p.leader_epoch,
                    replica_nodes: p.replicas.clone(),
                    isr_nodes: p.isr.clone(),
                    eligible_leader_replicas: Some(p.elr.clone()),
                    last_known_elr: Some(p.last_known_elr.clone()),
                    offline_replicas: p.offline_replicas.clone(),
                    ..Default::default()
                });
                returned_partitions += 1;
            }
            topics.push(DescribeTopicPartitionsResponseTopic {
                error_code: ErrorCode::None.code(),
                name: Some(tmeta.name.clone()),
                topic_id: tmeta.topic_id,
                is_internal: tmeta.is_internal,
                partitions,
                ..Default::default()
            });
        } else if !all_topics_query {
            topics.push(DescribeTopicPartitionsResponseTopic {
                error_code: ErrorCode::UnknownTopicOrPartition.code(),
                name: Some(name),
                ..Default::default()
            });
        }
    }

    DescribeTopicPartitionsResponse {
        throttle_time_ms: 0,
        topics,
        next_cursor,
        ..Default::default()
    }
}
