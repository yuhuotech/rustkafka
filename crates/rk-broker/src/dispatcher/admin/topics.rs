use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rk_common::{ErrorCode, TopicPartition};
use rk_metadata::{
    MAX_TOPIC_PARTITIONS, MetadataApplyResult, MetadataCommand, is_valid_topic_name,
};
use rk_protocol::messages::create_partitions_request::CreatePartitionsRequest;
use rk_protocol::messages::create_partitions_response::{
    CreatePartitionsResponse, CreatePartitionsTopicResult,
};
use rk_protocol::messages::create_topics_request::CreateTopicsRequest;
use rk_protocol::messages::create_topics_response::{CreatableTopicResult, CreateTopicsResponse};
use rk_protocol::messages::delete_topics_request::DeleteTopicsRequest;
use rk_protocol::messages::delete_topics_response::{DeletableTopicResult, DeleteTopicsResponse};
use rk_security::{OP_ALTER, OP_CREATE, OP_DELETE};
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_cluster, authorize_topic};

pub async fn handle_create_topics(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreateTopicsRequest,
) -> CreateTopicsResponse {
    let meta = inner.metadata_cache.load();
    let cluster_ok = authorize_cluster(inner, conn, &meta, OP_CREATE);
    let active_count = meta.active_brokers().len().max(1) as i16;
    let mut results = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let topic_ok = cluster_ok || authorize_topic(inner, conn, &meta, &t.name, OP_CREATE);
        if !topic_ok {
            results.push(CreatableTopicResult {
                name: t.name,
                error_code: ErrorCode::TopicAuthorizationFailed.code(),
                error_message: Some("not authorized to create topic".into()),
                ..Default::default()
            });
            continue;
        }
        let num_partitions = if t.num_partitions == -1 && t.assignments.is_empty() {
            inner.config.defaults.num_partitions
        } else {
            t.num_partitions
        };
        let rf = if t.replication_factor == -1 && t.assignments.is_empty() {
            inner.config.defaults.replication_factor.min(active_count)
        } else {
            t.replication_factor
        };
        let manual = if t.assignments.is_empty() {
            None
        } else {
            let mut m = BTreeMap::new();
            for a in t.assignments {
                m.insert(a.partition_index, a.broker_ids);
            }
            Some(m)
        };
        let mut configs = BTreeMap::new();
        for c in t.configs {
            if let Some(val) = c.value {
                configs.insert(c.name, val);
            }
        }

        if req.validate_only {
            let err = if !is_valid_topic_name(&t.name) {
                ErrorCode::InvalidTopicException
            } else if meta.topics.contains_key(&t.name) {
                ErrorCode::TopicAlreadyExists
            } else if manual.is_none()
                && (num_partitions <= 0 || num_partitions > MAX_TOPIC_PARTITIONS)
            {
                ErrorCode::InvalidPartitions
            } else if manual.is_none() && (rf <= 0 || rf > active_count) {
                ErrorCode::InvalidReplicationFactor
            } else if let Some(ref m) = manual {
                if m.is_empty() || m.len() as i32 > MAX_TOPIC_PARTITIONS {
                    ErrorCode::InvalidReplicaAssignment
                } else {
                    let expected_rf = m.values().next().map(Vec::len).unwrap_or(0);
                    let valid = expected_rf > 0
                        && m.iter().all(|(&pid, reps)| {
                            if pid < 0 || reps.len() != expected_rf {
                                return false;
                            }
                            let mut seen = BTreeSet::new();
                            reps.iter()
                                .all(|bid| meta.brokers.contains_key(bid) && seen.insert(*bid))
                        });
                    if valid {
                        ErrorCode::None
                    } else {
                        ErrorCode::InvalidReplicaAssignment
                    }
                }
            } else {
                ErrorCode::None
            };
            results.push(CreatableTopicResult {
                name: t.name,
                error_code: err.code(),
                num_partitions,
                replication_factor: rf,
                ..Default::default()
            });
            continue;
        }

        let tid = Uuid::new_v4();
        let is_internal = cluster_ok
            && matches!(
                t.name.as_str(),
                "__consumer_offsets" | "__transaction_state"
            );
        let cmd = MetadataCommand::CreateTopic {
            name: t.name.clone(),
            topic_id: tid,
            num_partitions,
            replication_factor: rf,
            manual_assignments: manual,
            configs,
            is_internal,
        };
        match inner.raft.propose(cmd).await {
            Ok(MetadataApplyResult::TopicCreated(created_id)) => {
                // Pre-create local partition log directories for immediate readiness
                let updated = inner.metadata_cache.load();
                if let Some(tmeta) = updated.topics.get(&t.name) {
                    for p in tmeta.partitions.values() {
                        if p.replicas.contains(&inner.config.node_id) {
                            let _ = inner.get_or_create_topic_partition(
                                &TopicPartition::new(&t.name, p.partition_id),
                                Some(created_id),
                            );
                        }
                    }
                }
                results.push(CreatableTopicResult {
                    name: t.name,
                    topic_id: created_id,
                    error_code: ErrorCode::None.code(),
                    num_partitions,
                    replication_factor: rf,
                    ..Default::default()
                });
            }
            Ok(MetadataApplyResult::Error(code, msg)) => {
                results.push(CreatableTopicResult {
                    name: t.name,
                    error_code: code.code(),
                    error_message: Some(msg),
                    ..Default::default()
                });
            }
            Ok(_) => {
                results.push(CreatableTopicResult {
                    name: t.name,
                    topic_id: tid,
                    error_code: ErrorCode::None.code(),
                    num_partitions,
                    replication_factor: rf,
                    ..Default::default()
                });
            }
            Err(e) => {
                results.push(CreatableTopicResult {
                    name: t.name,
                    error_code: e.to_error_code().code(),
                    error_message: Some(e.to_string()),
                    ..Default::default()
                });
            }
        }
    }

    CreateTopicsResponse {
        throttle_time_ms: 0,
        topics: results,
        ..Default::default()
    }
}

pub async fn handle_delete_topics(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteTopicsRequest,
) -> DeleteTopicsResponse {
    let meta = inner.metadata_cache.load();
    let targets: Vec<(Option<String>, Uuid)> = if !req.topics.is_empty() {
        req.topics
            .into_iter()
            .map(|t| (t.name, t.topic_id))
            .collect()
    } else {
        req.topic_names
            .into_iter()
            .map(|n| (Some(n), Uuid::nil()))
            .collect()
    };

    let mut responses = Vec::with_capacity(targets.len());
    for (opt_name, tid) in targets {
        let opt_non_empty = opt_name.clone().filter(|s| !s.is_empty());
        if opt_non_empty.is_none() && tid.is_nil() {
            responses.push(DeletableTopicResult {
                name: opt_name,
                topic_id: tid,
                error_code: ErrorCode::InvalidTopicException.code(),
                error_message: Some("topic name or non-nil topic_id is required".into()),
                ..Default::default()
            });
            continue;
        }
        let resolved_name = opt_non_empty
            .clone()
            .or_else(|| meta.topic_by_id(&tid).map(|t| t.name.clone()));
        let Some(name) = resolved_name else {
            let err = if !tid.is_nil() {
                ErrorCode::UnknownTopicId
            } else {
                ErrorCode::UnknownTopicOrPartition
            };
            responses.push(DeletableTopicResult {
                name: opt_name,
                topic_id: tid,
                error_code: err.code(),
                ..Default::default()
            });
            continue;
        };

        if !authorize_topic(inner, conn, &meta, &name, OP_DELETE) {
            responses.push(DeletableTopicResult {
                name: Some(name),
                topic_id: tid,
                error_code: ErrorCode::TopicAuthorizationFailed.code(),
                ..Default::default()
            });
            continue;
        }

        let old_parts: Vec<i32> = meta
            .topics
            .get(&name)
            .map(|t| t.partitions.keys().copied().collect())
            .unwrap_or_default();
        let resolved_id = meta.topics.get(&name).map(|t| t.topic_id).unwrap_or(tid);

        match inner
            .propose_unit(MetadataCommand::DeleteTopic { name: name.clone() })
            .await
        {
            Ok(()) => {
                for pid in old_parts {
                    inner.purge_local_partition(&TopicPartition::new(&name, pid));
                }
                responses.push(DeletableTopicResult {
                    name: Some(name),
                    topic_id: resolved_id,
                    error_code: ErrorCode::None.code(),
                    ..Default::default()
                });
            }
            Err((code, msg)) => {
                responses.push(DeletableTopicResult {
                    name: Some(name),
                    topic_id: resolved_id,
                    error_code: code.code(),
                    error_message: Some(msg),
                    ..Default::default()
                });
            }
        }
    }

    DeleteTopicsResponse {
        throttle_time_ms: 0,
        responses,
        ..Default::default()
    }
}

pub async fn handle_create_partitions(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreatePartitionsRequest,
) -> CreatePartitionsResponse {
    let meta = inner.metadata_cache.load();
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        if !authorize_topic(inner, conn, &meta, &t.name, OP_ALTER) {
            results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: ErrorCode::TopicAuthorizationFailed.code(),
                error_message: Some("not authorized to alter topic partitions".into()),
                ..Default::default()
            });
            continue;
        }
        let custom_assignments: Option<Vec<Vec<i32>>> = t.assignments.and_then(|list| {
            if list.is_empty() {
                None
            } else {
                Some(list.into_iter().map(|a| a.broker_ids).collect())
            }
        });
        if req.validate_only {
            let (code, msg) = match meta.topics.get(&t.name) {
                None => (
                    ErrorCode::UnknownTopicOrPartition,
                    Some(format!("unknown topic '{}'", t.name)),
                ),
                Some(tm) => {
                    let current_count = tm.partitions.len() as i32;
                    let rf = tm
                        .partitions
                        .values()
                        .next()
                        .map(|p| p.replicas.len())
                        .unwrap_or(1);
                    if t.count <= current_count || t.count > MAX_TOPIC_PARTITIONS {
                        (
                            ErrorCode::InvalidPartitions,
                            Some(format!(
                                "new partition count {} must be in ({current_count}, {MAX_TOPIC_PARTITIONS}]",
                                t.count
                            )),
                        )
                    } else if let Some(ref manual) = custom_assignments {
                        let added = (t.count - current_count) as usize;
                        if manual.len() != added {
                            (
                                ErrorCode::InvalidReplicaAssignment,
                                Some(format!(
                                    "assignments count {} does not match added partitions {added}",
                                    manual.len()
                                )),
                            )
                        } else {
                            let mut err = None;
                            for (idx, replicas) in manual.iter().enumerate() {
                                if replicas.len() != rf {
                                    err = Some(format!(
                                        "assignment for partition {} has {} replicas, expected {rf}",
                                        current_count + idx as i32,
                                        replicas.len()
                                    ));
                                    break;
                                }
                                let mut uniq = BTreeSet::new();
                                for &bid in replicas {
                                    if !meta.brokers.contains_key(&bid) {
                                        err = Some(format!(
                                            "unknown broker id {bid} in partition assignment"
                                        ));
                                        break;
                                    }
                                    if !uniq.insert(bid) {
                                        err = Some(format!(
                                            "duplicate broker id {bid} in partition assignment"
                                        ));
                                        break;
                                    }
                                }
                                if err.is_some() {
                                    break;
                                }
                            }
                            if let Some(m) = err {
                                (ErrorCode::InvalidReplicaAssignment, Some(m))
                            } else {
                                (ErrorCode::None, None)
                            }
                        }
                    } else {
                        (ErrorCode::None, None)
                    }
                }
            };
            results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: code.code(),
                error_message: msg,
                ..Default::default()
            });
            continue;
        }
        match inner
            .propose_unit(MetadataCommand::CreatePartitions {
                topic: t.name.clone(),
                new_total_count: t.count,
                assignments: custom_assignments,
            })
            .await
        {
            Ok(()) => results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: ErrorCode::None.code(),
                ..Default::default()
            }),
            Err((code, msg)) => results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: code.code(),
                error_message: Some(msg),
                ..Default::default()
            }),
        }
    }
    CreatePartitionsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}
