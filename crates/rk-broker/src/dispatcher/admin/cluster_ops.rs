use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use rk_common::{ErrorCode, TopicPartition};
use rk_metadata::MetadataCommand;
use rk_protocol::messages::add_raft_voter_request::AddRaftVoterRequest;
use rk_protocol::messages::add_raft_voter_response::AddRaftVoterResponse;
use rk_protocol::messages::alter_replica_log_dirs_request::AlterReplicaLogDirsRequest;
use rk_protocol::messages::alter_replica_log_dirs_response::{
    AlterReplicaLogDirPartitionResult, AlterReplicaLogDirTopicResult, AlterReplicaLogDirsResponse,
};
use rk_protocol::messages::list_client_metrics_resources_request::ListClientMetricsResourcesRequest;
use rk_protocol::messages::list_client_metrics_resources_response::{
    ClientMetricsResource, ListClientMetricsResourcesResponse,
};
use rk_protocol::messages::remove_raft_voter_request::RemoveRaftVoterRequest;
use rk_protocol::messages::remove_raft_voter_response::RemoveRaftVoterResponse;
use rk_protocol::messages::unregister_broker_request::UnregisterBrokerRequest;
use rk_protocol::messages::unregister_broker_response::UnregisterBrokerResponse;
use rk_protocol::messages::unregister_controller_request::UnregisterControllerRequest;
use rk_protocol::messages::unregister_controller_response::UnregisterControllerResponse;
use rk_protocol::messages::update_features_request::UpdateFeaturesRequest;
use rk_protocol::messages::update_features_response::{
    UpdatableFeatureResult, UpdateFeaturesResponse,
};
use rk_security::{OP_ALTER, OP_DESCRIBE_CONFIGS};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

use super::configs::{
    CONFIG_TYPE_BROKER, CONFIG_TYPE_BROKER_LOGGER, CONFIG_TYPE_CLIENT_METRICS, CONFIG_TYPE_GROUP,
    CONFIG_TYPE_TOPIC,
};

pub fn handle_list_client_metrics_resources(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: ListClientMetricsResourcesRequest,
) -> ListClientMetricsResourcesResponse {
    const ALL_SUPPORTED: [i8; 5] = [
        CONFIG_TYPE_TOPIC,
        CONFIG_TYPE_BROKER,
        CONFIG_TYPE_BROKER_LOGGER,
        CONFIG_TYPE_CLIENT_METRICS,
        CONFIG_TYPE_GROUP,
    ];

    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE_CONFIGS) {
        return ListClientMetricsResourcesResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            client_metrics_resources: Vec::new(),
            ..Default::default()
        };
    }

    let wanted: BTreeSet<i8> = if api_version == 0 {
        BTreeSet::from([CONFIG_TYPE_CLIENT_METRICS])
    } else if req.resource_types.is_empty() {
        BTreeSet::from(ALL_SUPPORTED)
    } else {
        for &rt in &req.resource_types {
            if !ALL_SUPPORTED.contains(&rt) {
                return ListClientMetricsResourcesResponse {
                    throttle_time_ms: 0,
                    error_code: ErrorCode::InvalidRequest.code(),
                    client_metrics_resources: Vec::new(),
                    ..Default::default()
                };
            }
        }
        req.resource_types.into_iter().collect()
    };

    let mut resources: Vec<ClientMetricsResource> = Vec::new();
    if wanted.contains(&CONFIG_TYPE_CLIENT_METRICS) {
        for name in meta.client_metrics_configs.keys() {
            resources.push(ClientMetricsResource {
                name: name.clone(),
                resource_type: CONFIG_TYPE_CLIENT_METRICS,
                ..Default::default()
            });
        }
    }
    if wanted.contains(&CONFIG_TYPE_TOPIC) {
        for name in meta.topics.keys() {
            resources.push(ClientMetricsResource {
                name: name.clone(),
                resource_type: CONFIG_TYPE_TOPIC,
                ..Default::default()
            });
        }
    }
    if wanted.contains(&CONFIG_TYPE_BROKER) {
        for bid in meta.brokers.keys() {
            resources.push(ClientMetricsResource {
                name: bid.to_string(),
                resource_type: CONFIG_TYPE_BROKER,
                ..Default::default()
            });
        }
    }
    if wanted.contains(&CONFIG_TYPE_BROKER_LOGGER) {
        for bid in meta.brokers.keys() {
            resources.push(ClientMetricsResource {
                name: bid.to_string(),
                resource_type: CONFIG_TYPE_BROKER_LOGGER,
                ..Default::default()
            });
        }
    }
    if wanted.contains(&CONFIG_TYPE_GROUP) {
        let mut group_ids: BTreeSet<String> = meta.group_configs.keys().cloned().collect();
        group_ids.extend(meta.group_offsets.keys().cloned());
        group_ids.extend(meta.share_states.keys().cloned());
        group_ids.extend(meta.streams_groups.keys().cloned());
        group_ids.extend(
            inner
                .group_coordinator
                .read()
                .list_groups()
                .into_iter()
                .map(|(gid, _, _, _)| gid),
        );
        group_ids.extend(inner.share_coordinator.read().list_group_ids());
        group_ids.extend(
            inner
                .streams_coordinator
                .read()
                .list_groups()
                .into_iter()
                .map(|(gid, _)| gid),
        );
        for gid in group_ids {
            resources.push(ClientMetricsResource {
                name: gid,
                resource_type: CONFIG_TYPE_GROUP,
                ..Default::default()
            });
        }
    }

    ListClientMetricsResourcesResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        client_metrics_resources: resources,
        ..Default::default()
    }
}

pub async fn handle_update_features(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: UpdateFeaturesRequest,
) -> UpdateFeaturesResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return UpdateFeaturesResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to update cluster features".into()),
            results: Vec::new(),
            ..Default::default()
        };
    }

    type ValidatedFeatureUpdate = (String, i16, Option<(ErrorCode, String)>);
    // Pre-validate all feature updates first so v2 atomic batches fail cleanly without partial mutation.
    let mut validated: Vec<ValidatedFeatureUpdate> = Vec::with_capacity(req.feature_updates.len());
    for upd in req.feature_updates {
        let current = meta
            .feature_versions
            .get(&upd.feature)
            .copied()
            .unwrap_or(0);
        let invalid_upgrade_type = api_version >= 1 && !matches!(upd.upgrade_type, 1..=3);
        let allow_downgrade = if api_version == 0 {
            upd.allow_downgrade
        } else {
            upd.upgrade_type == 2 || upd.upgrade_type == 3
        };
        let err = if upd.feature.is_empty() {
            Some((
                ErrorCode::InvalidRequest,
                "feature name cannot be empty".into(),
            ))
        } else if invalid_upgrade_type {
            Some((
                ErrorCode::InvalidRequest,
                format!("invalid upgrade_type {}", upd.upgrade_type),
            ))
        } else if upd.max_version_level < 0 {
            Some((
                ErrorCode::InvalidUpdateVersion,
                format!("negative feature version {}", upd.max_version_level),
            ))
        } else if upd.max_version_level < current && !allow_downgrade {
            Some((
                ErrorCode::InvalidUpdateVersion,
                format!(
                    "cannot downgrade feature from {current} to {} without downgrade permission",
                    upd.max_version_level
                ),
            ))
        } else {
            None
        };
        validated.push((upd.feature, upd.max_version_level, err));
    }

    let any_validation_err = validated
        .iter()
        .find_map(|(_, _, e)| e.as_ref().map(|(c, m)| (c.code(), Some(m.clone()))));
    if api_version >= 2
        && let Some((top_err, top_msg)) = any_validation_err
    {
        let results = validated
            .into_iter()
            .map(|(feature, _, err)| match err {
                Some((c, m)) => UpdatableFeatureResult {
                    feature,
                    error_code: c.code(),
                    error_message: Some(m),
                    ..Default::default()
                },
                None => UpdatableFeatureResult {
                    feature,
                    error_code: ErrorCode::None.code(),
                    error_message: None,
                    ..Default::default()
                },
            })
            .collect();
        return UpdateFeaturesResponse {
            throttle_time_ms: 0,
            error_code: top_err,
            error_message: top_msg,
            results,
            ..Default::default()
        };
    }

    let mut results = Vec::with_capacity(validated.len());
    for (feature, max_version_level, err) in validated {
        if let Some((c, m)) = err {
            results.push(UpdatableFeatureResult {
                feature,
                error_code: c.code(),
                error_message: Some(m),
                ..Default::default()
            });
            continue;
        }
        if req.validate_only {
            results.push(UpdatableFeatureResult {
                feature,
                error_code: ErrorCode::None.code(),
                error_message: None,
                ..Default::default()
            });
            continue;
        }
        match inner
            .propose_unit(MetadataCommand::UpdateFeature {
                name: feature.clone(),
                max_version: max_version_level,
            })
            .await
        {
            Ok(()) => results.push(UpdatableFeatureResult {
                feature,
                error_code: ErrorCode::None.code(),
                error_message: None,
                ..Default::default()
            }),
            Err((code, msg)) => results.push(UpdatableFeatureResult {
                feature,
                error_code: code.code(),
                error_message: Some(msg),
                ..Default::default()
            }),
        }
    }

    let (top_err, top_msg) = if api_version >= 2 {
        match results
            .iter()
            .find(|r| r.error_code != ErrorCode::None.code())
        {
            Some(first_err) => (first_err.error_code, first_err.error_message.clone()),
            None => (ErrorCode::None.code(), None),
        }
    } else {
        (ErrorCode::None.code(), None)
    };

    UpdateFeaturesResponse {
        throttle_time_ms: 0,
        error_code: top_err,
        error_message: top_msg,
        results,
        ..Default::default()
    }
}

pub async fn handle_unregister_broker(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: UnregisterBrokerRequest,
) -> UnregisterBrokerResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to unregister broker".into()),
            ..Default::default()
        };
    }
    match inner
        .propose_unit(MetadataCommand::UnregisterBroker {
            node_id: req.broker_id,
        })
        .await
    {
        Ok(()) => UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        },
        Err((code, msg)) => UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: code.code(),
            error_message: Some(msg),
            ..Default::default()
        },
    }
}

pub async fn handle_alter_replica_log_dirs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterReplicaLogDirsRequest,
) -> AlterReplicaLogDirsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let cluster_ok = authorize_cluster(inner, conn, &meta, OP_ALTER);

    let mut seen: BTreeSet<(String, i32)> = BTreeSet::new();
    let mut by_topic: BTreeMap<String, Vec<AlterReplicaLogDirPartitionResult>> = BTreeMap::new();
    for dir_req in req.dirs {
        let target_path = PathBuf::from(&dir_req.path);
        for t in dir_req.topics {
            let tmeta = meta.topics.get(&t.name);
            for pid in t.partitions {
                let code = if !cluster_ok {
                    ErrorCode::ClusterAuthorizationFailed.code()
                } else if !seen.insert((t.name.clone(), pid)) {
                    ErrorCode::InvalidRequest.code()
                } else {
                    match tmeta.and_then(|tm| tm.partitions.get(&pid)) {
                        None => ErrorCode::UnknownTopicOrPartition.code(),
                        Some(pmeta) if !pmeta.replicas.contains(&inner.config.node_id) => {
                            ErrorCode::NotLeaderOrFollower.code()
                        }
                        Some(_) => {
                            let storage = inner.storage.clone();
                            let tp = TopicPartition::new(&t.name, pid);
                            let dest = target_path.clone();
                            match tokio::task::spawn_blocking(move || {
                                storage.alter_replica_log_dir(&tp, &dest)
                            })
                            .await
                            {
                                Ok(Ok(())) => ErrorCode::None.code(),
                                Ok(Err(err)) => err.to_error_code().code(),
                                Err(_) => ErrorCode::UnknownServerError.code(),
                            }
                        }
                    }
                };
                by_topic.entry(t.name.clone()).or_default().push(
                    AlterReplicaLogDirPartitionResult {
                        partition_index: pid,
                        error_code: code,
                        ..Default::default()
                    },
                );
            }
        }
    }

    let results = by_topic
        .into_iter()
        .map(|(topic_name, partitions)| AlterReplicaLogDirTopicResult {
            topic_name,
            partitions,
            ..Default::default()
        })
        .collect();
    AlterReplicaLogDirsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub async fn handle_add_raft_voter(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AddRaftVoterRequest,
) -> AddRaftVoterResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return AddRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to add raft voter".into()),
            ..Default::default()
        };
    }
    if let Some(cid) = &req.cluster_id
        && !cid.is_empty()
        && cid != &meta.cluster_id
    {
        return AddRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InconsistentClusterId.code(),
            error_message: Some(format!("cluster_id mismatch: got {cid}")),
            ..Default::default()
        };
    }
    let Some(listener) = req.listeners.first() else {
        return AddRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some("AddRaftVoter requires at least one listener".into()),
            ..Default::default()
        };
    };
    let addr = format!("{}:{}", listener.host, listener.port);
    match inner.raft.add_raft_voter(req.voter_id, addr).await {
        Ok(()) => AddRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        },
        Err(err) => AddRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: err.to_error_code().code(),
            error_message: Some(err.to_string()),
            ..Default::default()
        },
    }
}

pub async fn handle_remove_raft_voter(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: RemoveRaftVoterRequest,
) -> RemoveRaftVoterResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return RemoveRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to remove raft voter".into()),
            ..Default::default()
        };
    }
    if let Some(cid) = &req.cluster_id
        && !cid.is_empty()
        && cid != &meta.cluster_id
    {
        return RemoveRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InconsistentClusterId.code(),
            error_message: Some(format!("cluster_id mismatch: got {cid}")),
            ..Default::default()
        };
    }
    match inner.raft.remove_raft_voter(req.voter_id).await {
        Ok(()) => RemoveRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        },
        Err(err) => RemoveRaftVoterResponse {
            throttle_time_ms: 0,
            error_code: err.to_error_code().code(),
            error_message: Some(err.to_string()),
            ..Default::default()
        },
    }
}

pub async fn handle_unregister_controller(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: UnregisterControllerRequest,
) -> UnregisterControllerResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to unregister controller".into()),
            ..Default::default()
        };
    }
    if inner.raft.current_leader_id().await == Some(req.controller_id)
        || inner.raft.voter_ids().contains(&req.controller_id)
    {
        return UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some(format!(
                "controller {} is still an active Raft voter/leader; remove voter first",
                req.controller_id
            )),
            ..Default::default()
        };
    }
    match inner
        .propose_unit(MetadataCommand::UnregisterController {
            controller_id: req.controller_id,
        })
        .await
    {
        Ok(()) => UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        },
        Err((code, msg)) => UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: code.code(),
            error_message: Some(msg),
            ..Default::default()
        },
    }
}
