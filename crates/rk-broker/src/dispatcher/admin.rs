use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use rand::RngCore;
use rk_common::{ErrorCode, TopicPartition};
use rk_metadata::{
    AclBinding, AclFilter, ClientQuotaEntry, DelegationTokenRecord, MetadataApplyResult,
    MetadataCommand,
};
use rk_protocol::messages::add_raft_voter_request::AddRaftVoterRequest;
use rk_protocol::messages::add_raft_voter_response::AddRaftVoterResponse;
use rk_protocol::messages::alter_client_quotas_request::AlterClientQuotasRequest;
use rk_protocol::messages::alter_client_quotas_response::{
    AlterClientQuotasResponse, EntityData as AlterQuotaEntity, EntryData as AlterQuotaEntryResp,
};
use rk_protocol::messages::alter_configs_request::AlterConfigsRequest;
use rk_protocol::messages::alter_configs_response::{
    AlterConfigsResourceResponse, AlterConfigsResponse,
};
use rk_protocol::messages::alter_partition_reassignments_request::AlterPartitionReassignmentsRequest;
use rk_protocol::messages::alter_partition_reassignments_response::{
    AlterPartitionReassignmentsResponse, ReassignablePartitionResponse, ReassignableTopicResponse,
};
use rk_protocol::messages::alter_replica_log_dirs_request::AlterReplicaLogDirsRequest;
use rk_protocol::messages::alter_replica_log_dirs_response::{
    AlterReplicaLogDirPartitionResult, AlterReplicaLogDirTopicResult, AlterReplicaLogDirsResponse,
};
use rk_protocol::messages::alter_user_scram_credentials_request::AlterUserScramCredentialsRequest;
use rk_protocol::messages::alter_user_scram_credentials_response::{
    AlterUserScramCredentialsResponse, AlterUserScramCredentialsResult,
};
use rk_protocol::messages::create_acls_request::CreateAclsRequest;
use rk_protocol::messages::create_acls_response::{AclCreationResult, CreateAclsResponse};
use rk_protocol::messages::create_delegation_token_request::CreateDelegationTokenRequest;
use rk_protocol::messages::create_delegation_token_response::CreateDelegationTokenResponse;
use rk_protocol::messages::create_partitions_request::CreatePartitionsRequest;
use rk_protocol::messages::create_partitions_response::{
    CreatePartitionsResponse, CreatePartitionsTopicResult,
};
use rk_protocol::messages::create_topics_request::CreateTopicsRequest;
use rk_protocol::messages::create_topics_response::{CreatableTopicResult, CreateTopicsResponse};
use rk_protocol::messages::delete_acls_request::DeleteAclsRequest;
use rk_protocol::messages::delete_acls_response::{
    DeleteAclsFilterResult, DeleteAclsMatchingAcl, DeleteAclsResponse,
};
use rk_protocol::messages::delete_topics_request::DeleteTopicsRequest;
use rk_protocol::messages::delete_topics_response::{DeletableTopicResult, DeleteTopicsResponse};
use rk_protocol::messages::describe_acls_request::DescribeAclsRequest;
use rk_protocol::messages::describe_acls_response::{
    AclDescription, DescribeAclsResource, DescribeAclsResponse,
};
use rk_protocol::messages::describe_client_quotas_request::DescribeClientQuotasRequest;
use rk_protocol::messages::describe_client_quotas_response::{
    DescribeClientQuotasResponse, EntityData as DescQuotaEntity, EntryData as DescQuotaEntry,
    ValueData as DescQuotaValue,
};
use rk_protocol::messages::describe_configs_request::DescribeConfigsRequest;
use rk_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
};
use rk_protocol::messages::describe_delegation_token_request::DescribeDelegationTokenRequest;
use rk_protocol::messages::describe_delegation_token_response::{
    DescribeDelegationTokenResponse, DescribedDelegationToken, DescribedDelegationTokenRenewer,
};
use rk_protocol::messages::describe_user_scram_credentials_request::DescribeUserScramCredentialsRequest;
use rk_protocol::messages::describe_user_scram_credentials_response::{
    CredentialInfo, DescribeUserScramCredentialsResponse, DescribeUserScramCredentialsResult,
};
use rk_protocol::messages::elect_leaders_request::ElectLeadersRequest;
use rk_protocol::messages::elect_leaders_response::{
    ElectLeadersResponse, PartitionResult as ElectPartRes, ReplicaElectionResult,
};
use rk_protocol::messages::expire_delegation_token_request::ExpireDelegationTokenRequest;
use rk_protocol::messages::expire_delegation_token_response::ExpireDelegationTokenResponse;
use rk_protocol::messages::incremental_alter_configs_request::IncrementalAlterConfigsRequest;
use rk_protocol::messages::incremental_alter_configs_response::{
    AlterConfigsResourceResponse as IncAlterRes, IncrementalAlterConfigsResponse,
};
use rk_protocol::messages::list_client_metrics_resources_request::ListClientMetricsResourcesRequest;
use rk_protocol::messages::list_client_metrics_resources_response::{
    ClientMetricsResource, ListClientMetricsResourcesResponse,
};
use rk_protocol::messages::list_partition_reassignments_response::{
    ListPartitionReassignmentsResponse, OngoingPartitionReassignment, OngoingTopicReassignment,
};
use rk_protocol::messages::remove_raft_voter_request::RemoveRaftVoterRequest;
use rk_protocol::messages::remove_raft_voter_response::RemoveRaftVoterResponse;
use rk_protocol::messages::renew_delegation_token_request::RenewDelegationTokenRequest;
use rk_protocol::messages::renew_delegation_token_response::RenewDelegationTokenResponse;
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_authenticate_response::SaslAuthenticateResponse;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::messages::sasl_handshake_response::SaslHandshakeResponse;
use rk_protocol::messages::unregister_broker_request::UnregisterBrokerRequest;
use rk_protocol::messages::unregister_broker_response::UnregisterBrokerResponse;
use rk_protocol::messages::unregister_controller_request::UnregisterControllerRequest;
use rk_protocol::messages::unregister_controller_response::UnregisterControllerResponse;
use rk_protocol::messages::update_features_request::UpdateFeaturesRequest;
use rk_protocol::messages::update_features_response::{
    UpdatableFeatureResult, UpdateFeaturesResponse,
};
use rk_security::{
    OP_ALTER, OP_ALTER_CONFIGS, OP_CREATE, OP_DELETE, OP_DESCRIBE, OP_DESCRIBE_CONFIGS,
    RESOURCE_CLUSTER, RESOURCE_TOPIC, SaslMechanism, ScramServerSession, authenticate_plain,
    build_scram_credential_from_salted,
};
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

pub async fn handle_create_topics(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreateTopicsRequest,
) -> CreateTopicsResponse {
    let meta = inner.metadata_cache.load();
    let cluster_ok = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CREATE,
        &meta.acls,
    );
    let active_count = meta.active_brokers().len().max(1) as i16;
    let mut results = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        if !cluster_ok {
            results.push(CreatableTopicResult {
                name: t.name,
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to create topics".into()),
                ..Default::default()
            });
            continue;
        }
        let num_partitions = if t.num_partitions <= 0 && t.assignments.is_empty() {
            inner.config.defaults.num_partitions
        } else {
            t.num_partitions
        };
        let rf = if t.replication_factor <= 0 && t.assignments.is_empty() {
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
            let err = if t.name.is_empty()
                || t.name == "."
                || t.name == ".."
                || !t.name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
            {
                ErrorCode::InvalidTopicException
            } else if meta.topics.contains_key(&t.name) {
                ErrorCode::TopicAlreadyExists
            } else if manual.is_none() && num_partitions <= 0 {
                ErrorCode::InvalidPartitions
            } else if manual.is_none() && (rf <= 0 || rf > active_count) {
                ErrorCode::InvalidReplicationFactor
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
        let cmd = MetadataCommand::CreateTopic {
            name: t.name.clone(),
            topic_id: tid,
            num_partitions,
            replication_factor: rf,
            manual_assignments: manual,
            configs,
            is_internal: t.name.starts_with("__"),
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
        req.topics.into_iter().map(|t| (t.name, t.topic_id)).collect()
    } else {
        req.topic_names
            .into_iter()
            .map(|n| (Some(n), Uuid::nil()))
            .collect()
    };

    let mut responses = Vec::with_capacity(targets.len());
    for (opt_name, tid) in targets {
        let resolved_name = opt_name
            .clone()
            .or_else(|| meta.topic_by_id(&tid).map(|t| t.name.clone()));
        let Some(name) = resolved_name else {
            responses.push(DeletableTopicResult {
                name: opt_name,
                topic_id: tid,
                error_code: ErrorCode::UnknownTopicOrPartition.code(),
                ..Default::default()
            });
            continue;
        };

        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &name,
            OP_DELETE,
            &meta.acls,
        ) {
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
        let resolved_id = meta
            .topics
            .get(&name)
            .map(|t| t.topic_id)
            .unwrap_or(tid);

        match inner
            .raft
            .propose(MetadataCommand::DeleteTopic { name: name.clone() })
            .await
        {
            Ok(MetadataApplyResult::Ok) => {
                for pid in old_parts {
                    let tp = TopicPartition::new(&name, pid);
                    let _ = inner.storage.delete_partition(&tp);
                    inner.leader_states.remove(&tp);
                    inner.producer_states.remove(&tp);
                }
                responses.push(DeletableTopicResult {
                    name: Some(name),
                    topic_id: resolved_id,
                    error_code: ErrorCode::None.code(),
                    ..Default::default()
                });
            }
            Ok(MetadataApplyResult::Error(code, msg)) => {
                responses.push(DeletableTopicResult {
                    name: Some(name),
                    topic_id: resolved_id,
                    error_code: code.code(),
                    error_message: Some(msg),
                    ..Default::default()
                });
            }
            _ => {
                responses.push(DeletableTopicResult {
                    name: Some(name),
                    topic_id: resolved_id,
                    error_code: ErrorCode::UnknownServerError.code(),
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
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &t.name,
            OP_ALTER,
            &meta.acls,
        ) {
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
                    if t.count <= current_count {
                        (
                            ErrorCode::InvalidPartitions,
                            Some(format!(
                                "new partition count {} must exceed current {current_count}",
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
            .raft
            .propose(MetadataCommand::CreatePartitions {
                topic: t.name.clone(),
                new_total_count: t.count,
                assignments: custom_assignments,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: ErrorCode::None.code(),
                ..Default::default()
            }),
            Ok(MetadataApplyResult::Error(code, msg)) => results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: code.code(),
                error_message: Some(msg),
                ..Default::default()
            }),
            Err(e) => results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: e.to_error_code().code(),
                error_message: Some(e.to_string()),
                ..Default::default()
            }),
            _ => results.push(CreatePartitionsTopicResult {
                name: t.name,
                error_code: ErrorCode::None.code(),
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

pub fn handle_describe_configs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeConfigsRequest,
) -> DescribeConfigsResponse {
    let meta = inner.metadata_cache.load();
    let mut results = Vec::with_capacity(req.resources.len());
    for r in req.resources {
        let auth_err = match r.resource_type {
            2 if !inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &r.resource_name,
                OP_DESCRIBE_CONFIGS,
                &meta.acls,
            ) =>
            {
                Some(ErrorCode::TopicAuthorizationFailed)
            }
            4 if !inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_CLUSTER,
                "kafka-cluster",
                OP_DESCRIBE_CONFIGS,
                &meta.acls,
            ) =>
            {
                Some(ErrorCode::ClusterAuthorizationFailed)
            }
            _ => None,
        };
        if let Some(ec) = auth_err {
            results.push(DescribeConfigsResult {
                error_code: ec.code(),
                error_message: Some("not authorized to describe configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let map_opt: Option<&BTreeMap<String, String>> = match r.resource_type {
            2 => meta.topics.get(&r.resource_name).map(|t| &t.configs),
            4 => r
                .resource_name
                .parse::<i32>()
                .ok()
                .and_then(|id| meta.broker_configs.get(&id)),
            _ => None,
        };
        let configs = match map_opt {
            Some(map) => map
                .iter()
                .filter(|(k, _)| {
                    r.configuration_keys
                        .as_ref()
                        .is_none_or(|keys| keys.iter().any(|wanted| wanted == *k))
                })
                .map(|(k, v)| DescribeConfigsResourceResult {
                    name: k.clone(),
                    value: Some(v.clone()),
                    read_only: false,
                    is_default: false,
                    config_source: 1,
                    is_sensitive: false,
                    ..Default::default()
                })
                .collect(),
            None => Vec::new(),
        };
        let err = if r.resource_type == 2 && !meta.topics.contains_key(&r.resource_name) {
            ErrorCode::UnknownTopicOrPartition.code()
        } else {
            ErrorCode::None.code()
        };
        results.push(DescribeConfigsResult {
            error_code: err,
            resource_type: r.resource_type,
            resource_name: r.resource_name,
            configs,
            ..Default::default()
        });
    }
    DescribeConfigsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub async fn handle_alter_configs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterConfigsRequest,
) -> AlterConfigsResponse {
    let meta = inner.metadata_cache.load();
    let mut responses = Vec::with_capacity(req.resources.len());
    for r in req.resources {
        if let Some(ec) = check_alter_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name)
        {
            responses.push(AlterConfigsResourceResponse {
                error_code: ec.code(),
                error_message: Some("not authorized to alter configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let mut updates = BTreeMap::new();
        for c in r.configs {
            if let Some(v) = c.value {
                updates.insert(c.name, v);
            }
        }
        let code = if req.validate_only {
            validate_config_target(&meta, r.resource_type, &r.resource_name)
        } else {
            apply_config_cmd(inner, r.resource_type, &r.resource_name, updates, vec![]).await
        };
        responses.push(AlterConfigsResourceResponse {
            error_code: code,
            resource_type: r.resource_type,
            resource_name: r.resource_name,
            ..Default::default()
        });
    }
    AlterConfigsResponse {
        throttle_time_ms: 0,
        responses,
        ..Default::default()
    }
}

pub async fn handle_incremental_alter_configs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: IncrementalAlterConfigsRequest,
) -> IncrementalAlterConfigsResponse {
    let meta = inner.metadata_cache.load();
    let mut responses = Vec::with_capacity(req.resources.len());
    for r in req.resources {
        if let Some(ec) = check_alter_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name)
        {
            responses.push(IncAlterRes {
                error_code: ec.code(),
                error_message: Some("not authorized to alter configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let target_err = validate_config_target(&meta, r.resource_type, &r.resource_name);
        if target_err != ErrorCode::None.code() {
            responses.push(IncAlterRes {
                error_code: target_err,
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let existing: BTreeMap<String, String> = match r.resource_type {
            2 => meta
                .topics
                .get(&r.resource_name)
                .map(|t| t.configs.clone())
                .unwrap_or_default(),
            4 => r
                .resource_name
                .parse::<i32>()
                .ok()
                .and_then(|id| meta.broker_configs.get(&id))
                .cloned()
                .unwrap_or_default(),
            _ => BTreeMap::new(),
        };

        let mut working = existing;
        let mut updates = BTreeMap::new();
        let mut deletes = Vec::new();
        let mut invalid_op = false;
        for c in r.configs {
            match c.config_operation {
                0 => {
                    // SET
                    if let Some(v) = c.value {
                        working.insert(c.name.clone(), v.clone());
                        updates.insert(c.name, v);
                    } else {
                        invalid_op = true;
                        break;
                    }
                }
                1 => {
                    // DELETE
                    working.remove(&c.name);
                    updates.remove(&c.name);
                    deletes.push(c.name);
                }
                2 => {
                    // APPEND (comma-separated list)
                    let Some(add_raw) = c.value else {
                        invalid_op = true;
                        break;
                    };
                    let mut items: Vec<String> = working
                        .get(&c.name)
                        .map(|cur| {
                            cur.split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    for item in add_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        if !items.iter().any(|x| x == item) {
                            items.push(item.to_string());
                        }
                    }
                    let merged = items.join(",");
                    working.insert(c.name.clone(), merged.clone());
                    updates.insert(c.name, merged);
                }
                3 => {
                    // SUBTRACT (comma-separated list)
                    let Some(rem_raw) = c.value else {
                        invalid_op = true;
                        break;
                    };
                    let to_remove: Vec<&str> = rem_raw
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .collect();
                    let items: Vec<String> = working
                        .get(&c.name)
                        .map(|cur| {
                            cur.split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty() && !to_remove.contains(s))
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    let merged = items.join(",");
                    working.insert(c.name.clone(), merged.clone());
                    updates.insert(c.name, merged);
                }
                _ => {
                    invalid_op = true;
                    break;
                }
            }
        }
        let code = if invalid_op {
            ErrorCode::InvalidRequest.code()
        } else if req.validate_only {
            ErrorCode::None.code()
        } else {
            apply_config_cmd(inner, r.resource_type, &r.resource_name, updates, deletes).await
        };
        responses.push(IncAlterRes {
            error_code: code,
            resource_type: r.resource_type,
            resource_name: r.resource_name,
            ..Default::default()
        });
    }
    IncrementalAlterConfigsResponse {
        throttle_time_ms: 0,
        responses,
        ..Default::default()
    }
}

fn check_alter_config_auth(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &rk_metadata::ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
) -> Option<ErrorCode> {
    match resource_type {
        2 if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            resource_name,
            OP_ALTER_CONFIGS,
            &meta.acls,
        ) =>
        {
            Some(ErrorCode::TopicAuthorizationFailed)
        }
        4 if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_ALTER_CONFIGS,
            &meta.acls,
        ) =>
        {
            Some(ErrorCode::ClusterAuthorizationFailed)
        }
        _ => None,
    }
}

fn validate_config_target(
    meta: &rk_metadata::ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
) -> i16 {
    match resource_type {
        2 => {
            if meta.topics.contains_key(resource_name) {
                ErrorCode::None.code()
            } else {
                ErrorCode::UnknownTopicOrPartition.code()
            }
        }
        4 => {
            if resource_name.is_empty() || resource_name.parse::<i32>().is_ok() {
                ErrorCode::None.code()
            } else {
                ErrorCode::InvalidRequest.code()
            }
        }
        _ => ErrorCode::InvalidRequest.code(),
    }
}

async fn apply_config_cmd(
    inner: &Arc<BrokerInner>,
    resource_type: i8,
    resource_name: &str,
    updates: BTreeMap<String, String>,
    deletes: Vec<String>,
) -> i16 {
    let cmd = match resource_type {
        2 => MetadataCommand::UpdateTopicConfigs {
            topic: resource_name.to_string(),
            updates,
            deletes,
        },
        4 => MetadataCommand::UpdateBrokerConfigs {
            node_id: resource_name.parse().unwrap_or(inner.config.node_id),
            updates,
            deletes,
        },
        _ => return ErrorCode::InvalidRequest.code(),
    };
    match inner.raft.propose(cmd).await {
        Ok(MetadataApplyResult::Ok) => ErrorCode::None.code(),
        Ok(MetadataApplyResult::Error(code, _)) => code.code(),
        Err(e) => e.to_error_code().code(),
        _ => ErrorCode::None.code(),
    }
}

pub async fn handle_elect_leaders(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ElectLeadersRequest,
) -> ElectLeadersResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        return ElectLeadersResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    let preferred_only = req.election_type == 0;
    let allow_unclean = req.election_type == 1;
    let mut results = Vec::new();
    if let Some(topics) = req.topic_partitions {
        for t in topics {
            let mut pres = Vec::with_capacity(t.partitions.len());
            for pid in t.partitions {
                let code = match inner
                    .raft
                    .propose(MetadataCommand::ElectLeader {
                        topic: t.topic.clone(),
                        partition: pid,
                        preferred_only,
                        allow_unclean,
                    })
                    .await
                {
                    Ok(MetadataApplyResult::Ok) => ErrorCode::None.code(),
                    Ok(MetadataApplyResult::Error(c, _)) => c.code(),
                    Err(e) => e.to_error_code().code(),
                    _ => ErrorCode::None.code(),
                };
                pres.push(ElectPartRes {
                    partition_id: pid,
                    error_code: code,
                    ..Default::default()
                });
            }
            results.push(ReplicaElectionResult {
                topic: t.topic,
                partition_result: pres,
                ..Default::default()
            });
        }
    }
    ElectLeadersResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        replica_election_results: results,
        ..Default::default()
    }
}

pub async fn handle_alter_partition_reassignments(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterPartitionReassignmentsRequest,
) -> AlterPartitionReassignmentsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        return AlterPartitionReassignmentsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to alter partition reassignments".into()),
            ..Default::default()
        };
    }
    let allow_rf_change = req.allow_replication_factor_change;
    let mut responses = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let mut pres = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let code = if let Some(replicas) = p.replicas {
                let current_rf = meta
                    .topics
                    .get(&t.name)
                    .and_then(|tm| tm.partitions.get(&p.partition_index))
                    .map(|pm| pm.replicas.len());
                if !allow_rf_change
                    && let Some(rf) = current_rf
                    && replicas.len() != rf
                {
                    ErrorCode::InvalidReplicaAssignment.code()
                } else {
                    match inner
                        .raft
                        .propose(MetadataCommand::ReassignPartition {
                            topic: t.name.clone(),
                            partition: p.partition_index,
                            new_replicas: replicas,
                        })
                        .await
                    {
                        Ok(MetadataApplyResult::Ok) => ErrorCode::None.code(),
                        Ok(MetadataApplyResult::Error(c, _)) => c.code(),
                        Err(e) => e.to_error_code().code(),
                        _ => ErrorCode::None.code(),
                    }
                }
            } else {
                match inner
                    .raft
                    .propose(MetadataCommand::CancelPartitionReassignment {
                        topic: t.name.clone(),
                        partition: p.partition_index,
                    })
                    .await
                {
                    Ok(MetadataApplyResult::Ok) => ErrorCode::None.code(),
                    Ok(MetadataApplyResult::Error(c, _)) => c.code(),
                    Err(e) => e.to_error_code().code(),
                    _ => ErrorCode::None.code(),
                }
            };
            pres.push(ReassignablePartitionResponse {
                partition_index: p.partition_index,
                error_code: code,
                ..Default::default()
            });
        }
        responses.push(ReassignableTopicResponse {
            name: t.name,
            partitions: pres,
            ..Default::default()
        });
    }
    AlterPartitionReassignmentsResponse {
        throttle_time_ms: 0,
        allow_replication_factor_change: allow_rf_change,
        error_code: ErrorCode::None.code(),
        responses,
        ..Default::default()
    }
}

pub fn handle_list_partition_reassignments(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
) -> ListPartitionReassignmentsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    ) {
        return ListPartitionReassignmentsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to list partition reassignments".into()),
            ..Default::default()
        };
    }
    let mut topics = Vec::new();
    for t in meta.topics.values() {
        let ongoing: Vec<OngoingPartitionReassignment> = t
            .partitions
            .values()
            .filter(|p| !p.adding_replicas.is_empty() || !p.removing_replicas.is_empty())
            .map(|p| OngoingPartitionReassignment {
                partition_index: p.partition_id,
                replicas: p.replicas.clone(),
                adding_replicas: p.adding_replicas.clone(),
                removing_replicas: p.removing_replicas.clone(),
                ..Default::default()
            })
            .collect();
        if !ongoing.is_empty() {
            topics.push(OngoingTopicReassignment {
                name: t.name.clone(),
                partitions: ongoing,
                ..Default::default()
            });
        }
    }
    ListPartitionReassignmentsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        topics,
        ..Default::default()
    }
}

pub fn handle_sasl_handshake(
    _inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    req: SaslHandshakeRequest,
) -> SaslHandshakeResponse {
    let supported = vec![
        "PLAIN".to_string(),
        "SCRAM-SHA-256".to_string(),
        "SCRAM-SHA-512".to_string(),
        "OAUTHBEARER".to_string(),
        "GSSAPI".to_string(),
    ];
    match SaslMechanism::parse(&req.mechanism) {
        Ok(mech) => {
            conn.negotiated_mechanism = Some(mech);
            SaslHandshakeResponse {
                error_code: ErrorCode::None.code(),
                mechanisms: supported,
            }
        }
        Err(e) => SaslHandshakeResponse {
            error_code: e.to_error_code().code(),
            mechanisms: supported,
        },
    }
}

pub async fn handle_sasl_authenticate(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    req: SaslAuthenticateRequest,
) -> SaslAuthenticateResponse {
    let Some(mech) = conn.negotiated_mechanism else {
        return SaslAuthenticateResponse {
            error_code: ErrorCode::IllegalSaslState.code(),
            error_message: Some("SaslHandshake required before SaslAuthenticate".into()),
            ..Default::default()
        };
    };

    match mech {
        SaslMechanism::Plain => {
            match authenticate_plain(&req.auth_bytes, &inner.config.security.static_users) {
                Ok(principal) => {
                    conn.principal = principal;
                    conn.authenticated = true;
                    SaslAuthenticateResponse {
                        error_code: ErrorCode::None.code(),
                        auth_bytes: Bytes::new(),
                        session_lifetime_ms: 0,
                        ..Default::default()
                    }
                }
                Err(e) => SaslAuthenticateResponse {
                    error_code: e.to_error_code().code(),
                    error_message: Some(e.to_string()),
                    ..Default::default()
                },
            }
        }
        SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
            if let Some(session) = conn.scram_session.take() {
                match session.finish(&req.auth_bytes) {
                    Ok((principal, server_final)) => {
                        conn.principal = principal;
                        conn.authenticated = true;
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(server_final),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => SaslAuthenticateResponse {
                        error_code: e.to_error_code().code(),
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    },
                }
            } else {
                let meta = inner.metadata_cache.load();
                match ScramServerSession::start(mech, &req.auth_bytes, |user, m| {
                    meta.scram_credentials
                        .get(user)
                        .and_then(|map| map.get(m))
                        .cloned()
                }) {
                    Ok((session, server_first)) => {
                        conn.scram_session = Some(session);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(server_first),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => SaslAuthenticateResponse {
                        error_code: e.to_error_code().code(),
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    },
                }
            }
        }
        SaslMechanism::OAuthBearer => {
            match inner
                .jwks_validator
                .authenticate(&req.auth_bytes, inner.clock.now_ms())
                .await
            {
                Ok(principal) => {
                    conn.principal = principal;
                    conn.authenticated = true;
                    SaslAuthenticateResponse {
                        error_code: ErrorCode::None.code(),
                        auth_bytes: Bytes::new(),
                        session_lifetime_ms: 0,
                        ..Default::default()
                    }
                }
                Err(e) => SaslAuthenticateResponse {
                    error_code: e.to_error_code().code(),
                    error_message: Some(e.to_string()),
                    ..Default::default()
                },
            }
        }
        SaslMechanism::Gssapi => {
            let Some(krb) = &inner.kerberos_auth else {
                return SaslAuthenticateResponse {
                    error_code: ErrorCode::SaslAuthenticationFailed.code(),
                    error_message: Some(
                        "Kerberos/GSSAPI is not configured (set security.kerberos_keytab_path)"
                            .into(),
                    ),
                    ..Default::default()
                };
            };
            if let Some(mut sess) = conn.gssapi_session.take() {
                match krb.continue_session(&mut sess, &req.auth_bytes) {
                    Ok((Some(principal), resp_bytes)) => {
                        conn.principal = principal;
                        conn.authenticated = true;
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(resp_bytes),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Ok((None, challenge)) => {
                        conn.gssapi_session = Some(sess);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(challenge),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => SaslAuthenticateResponse {
                        error_code: e.to_error_code().code(),
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    },
                }
            } else {
                match krb.start_session(&req.auth_bytes, inner.clock.now_ms()) {
                    Ok((sess, challenge)) => {
                        conn.gssapi_session = Some(sess);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(challenge),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => SaslAuthenticateResponse {
                        error_code: e.to_error_code().code(),
                        error_message: Some(e.to_string()),
                        ..Default::default()
                    },
                }
            }
        }
    }
}

pub fn handle_describe_acls(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeAclsRequest,
) -> DescribeAclsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    ) {
        return DescribeAclsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe ACLs".into()),
            ..Default::default()
        };
    }
    let mut grouped: BTreeMap<(i8, String, i8), Vec<AclDescription>> = BTreeMap::new();
    for a in &meta.acls {
        let matches = (req.resource_type_filter == 1 || a.resource_type == req.resource_type_filter)
            && req
                .resource_name_filter
                .as_ref()
                .is_none_or(|n| &a.resource_name == n)
            && (req.pattern_type_filter == 1 || a.pattern_type == req.pattern_type_filter)
            && req
                .principal_filter
                .as_ref()
                .is_none_or(|p| &a.principal == p)
            && req.host_filter.as_ref().is_none_or(|h| &a.host == h)
            && (req.operation == 1 || a.operation == req.operation)
            && (req.permission_type == 1 || a.permission_type == req.permission_type);
        if matches {
            grouped
                .entry((a.resource_type, a.resource_name.clone(), a.pattern_type))
                .or_default()
                .push(AclDescription {
                    principal: a.principal.clone(),
                    host: a.host.clone(),
                    operation: a.operation,
                    permission_type: a.permission_type,
                    ..Default::default()
                });
        }
    }
    let resources = grouped
        .into_iter()
        .map(|((rt, rn, pt), acls)| DescribeAclsResource {
            resource_type: rt,
            resource_name: rn,
            pattern_type: pt,
            acls,
            ..Default::default()
        })
        .collect();
    DescribeAclsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        resources,
        ..Default::default()
    }
}

pub async fn handle_create_acls(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreateAclsRequest,
) -> CreateAclsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        let results = req
            .creations
            .into_iter()
            .map(|_| AclCreationResult {
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to create ACLs".into()),
                ..Default::default()
            })
            .collect();
        return CreateAclsResponse {
            throttle_time_ms: 0,
            results,
            ..Default::default()
        };
    }
    let mut results = Vec::with_capacity(req.creations.len());
    for c in req.creations {
        let cmd = MetadataCommand::CreateAcl(AclBinding {
            resource_type: c.resource_type,
            resource_name: c.resource_name,
            pattern_type: c.resource_pattern_type,
            principal: c.principal,
            host: c.host,
            operation: c.operation,
            permission_type: c.permission_type,
        });
        let code = match inner.raft.propose(cmd).await {
            Ok(MetadataApplyResult::Ok) => ErrorCode::None.code(),
            Ok(MetadataApplyResult::Error(e, _)) => e.code(),
            Err(e) => e.to_error_code().code(),
            _ => ErrorCode::None.code(),
        };
        results.push(AclCreationResult {
            error_code: code,
            ..Default::default()
        });
    }
    CreateAclsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub async fn handle_delete_acls(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteAclsRequest,
) -> DeleteAclsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        let filter_results = req
            .filters
            .into_iter()
            .map(|_| DeleteAclsFilterResult {
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to delete ACLs".into()),
                ..Default::default()
            })
            .collect();
        return DeleteAclsResponse {
            throttle_time_ms: 0,
            filter_results,
            ..Default::default()
        };
    }
    let mut filter_results = Vec::with_capacity(req.filters.len());
    for f in req.filters {
        let cmd = MetadataCommand::DeleteAcls {
            filter: AclFilter {
                resource_type: f.resource_type_filter,
                resource_name: f.resource_name_filter,
                pattern_type: f.pattern_type_filter,
                principal: f.principal_filter,
                host: f.host_filter,
                operation: f.operation,
                permission_type: f.permission_type,
            },
        };
        match inner.raft.propose(cmd).await {
            Ok(MetadataApplyResult::AclsDeleted(deleted)) => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: ErrorCode::None.code(),
                    matching_acls: deleted
                        .into_iter()
                        .map(|a| DeleteAclsMatchingAcl {
                            error_code: ErrorCode::None.code(),
                            resource_type: a.resource_type,
                            resource_name: a.resource_name,
                            pattern_type: a.pattern_type,
                            principal: a.principal,
                            host: a.host,
                            operation: a.operation,
                            permission_type: a.permission_type,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                });
            }
            _ => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: ErrorCode::None.code(),
                    ..Default::default()
                });
            }
        }
    }
    DeleteAclsResponse {
        throttle_time_ms: 0,
        filter_results,
        ..Default::default()
    }
}

pub fn handle_describe_client_quotas(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeClientQuotasRequest,
) -> DescribeClientQuotasResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE_CONFIGS,
        &meta.acls,
    ) {
        return DescribeClientQuotasResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe client quotas".into()),
            ..Default::default()
        };
    }
    let entries: Vec<DescQuotaEntry> = meta
        .client_quotas
        .iter()
        .filter(|q| {
            req.components.is_empty()
                || req.components.iter().any(|c| {
                    c.entity_type == q.entity_type
                        && (c.match_type == 2 || c.r#match == q.entity_name)
                })
        })
        .map(|q| DescQuotaEntry {
            entity: vec![DescQuotaEntity {
                entity_type: q.entity_type.clone(),
                entity_name: q.entity_name.clone(),
                ..Default::default()
            }],
            values: vec![DescQuotaValue {
                key: q.key.clone(),
                value: q.value(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .collect();
    DescribeClientQuotasResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        entries: Some(entries),
        ..Default::default()
    }
}

pub async fn handle_alter_client_quotas(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterClientQuotasRequest,
) -> AlterClientQuotasResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER_CONFIGS,
        &meta.acls,
    ) {
        let entries = req
            .entries
            .into_iter()
            .map(|e| AlterQuotaEntryResp {
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to alter client quotas".into()),
                entity: e
                    .entity
                    .into_iter()
                    .map(|en| AlterQuotaEntity {
                        entity_type: en.entity_type,
                        entity_name: en.entity_name,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return AlterClientQuotasResponse {
            throttle_time_ms: 0,
            entries,
            ..Default::default()
        };
    }
    let mut entries = Vec::with_capacity(req.entries.len());
    for e in req.entries {
        let primary = e.entity.first();
        let etype = primary
            .map(|p| p.entity_type.clone())
            .unwrap_or_else(|| "client-id".into());
        let ename = primary.and_then(|p| p.entity_name.clone());
        if !req.validate_only {
            for op in e.ops {
                let _ = inner
                    .raft
                    .propose(MetadataCommand::AlterClientQuota {
                        entry: ClientQuotaEntry {
                            entity_type: etype.clone(),
                            entity_name: ename.clone(),
                            key: op.key,
                            value_bits: op.value.to_bits(),
                        },
                        remove: op.remove,
                    })
                    .await;
            }
        }
        entries.push(AlterQuotaEntryResp {
            error_code: ErrorCode::None.code(),
            entity: e
                .entity
                .into_iter()
                .map(|en| AlterQuotaEntity {
                    entity_type: en.entity_type,
                    entity_name: en.entity_name,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
    }
    AlterClientQuotasResponse {
        throttle_time_ms: 0,
        entries,
        ..Default::default()
    }
}

pub fn handle_describe_scram(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeUserScramCredentialsRequest,
) -> DescribeUserScramCredentialsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    ) {
        return DescribeUserScramCredentialsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe SCRAM credentials".into()),
            ..Default::default()
        };
    }
    let users: Vec<String> = match req.users {
        Some(list) if !list.is_empty() => list.into_iter().map(|u| u.name).collect(),
        _ => meta.scram_credentials.keys().cloned().collect(),
    };
    let results = users
        .into_iter()
        .map(|user| match meta.scram_credentials.get(&user) {
            Some(mechs) => DescribeUserScramCredentialsResult {
                user,
                error_code: ErrorCode::None.code(),
                credential_infos: mechs
                    .values()
                    .map(|c| CredentialInfo {
                        mechanism: if c.mechanism == "SCRAM-SHA-512" { 2 } else { 1 },
                        iterations: c.iterations,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            None => DescribeUserScramCredentialsResult {
                user,
                error_code: ErrorCode::ResourceNotFound.code(),
                ..Default::default()
            },
        })
        .collect();
    DescribeUserScramCredentialsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        results,
        ..Default::default()
    }
}

pub async fn handle_alter_scram(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterUserScramCredentialsRequest,
) -> AlterUserScramCredentialsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        let mut results = Vec::new();
        for d in req.deletions {
            results.push(AlterUserScramCredentialsResult {
                user: d.name,
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to alter SCRAM credentials".into()),
                ..Default::default()
            });
        }
        for u in req.upsertions {
            results.push(AlterUserScramCredentialsResult {
                user: u.name,
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to alter SCRAM credentials".into()),
                ..Default::default()
            });
        }
        return AlterUserScramCredentialsResponse {
            throttle_time_ms: 0,
            results,
            ..Default::default()
        };
    }
    let mut results = Vec::new();
    for d in req.deletions {
        let mech = if d.mechanism == 2 {
            "SCRAM-SHA-512"
        } else {
            "SCRAM-SHA-256"
        };
        let _ = inner
            .raft
            .propose(MetadataCommand::DeleteScram {
                user: d.name.clone(),
                mechanism: mech.to_string(),
            })
            .await;
        results.push(AlterUserScramCredentialsResult {
            user: d.name,
            error_code: ErrorCode::None.code(),
            ..Default::default()
        });
    }
    for u in req.upsertions {
        let sha512 = u.mechanism == 2;
        let record = build_scram_credential_from_salted(
            &u.salted_password,
            u.salt.to_vec(),
            u.iterations,
            sha512,
        );
        let _ = inner
            .raft
            .propose(MetadataCommand::UpsertScram {
                user: u.name.clone(),
                record,
            })
            .await;
        results.push(AlterUserScramCredentialsResult {
            user: u.name,
            error_code: ErrorCode::None.code(),
            ..Default::default()
        });
    }
    AlterUserScramCredentialsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub async fn handle_create_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreateDelegationTokenRequest,
) -> CreateDelegationTokenResponse {
    let now_ms = inner.clock.now_ms();
    let max_life = if req.max_lifetime_ms > 0 {
        req.max_lifetime_ms
    } else {
        7 * 86_400_000
    };
    let token_id = Uuid::new_v4().to_string();
    let mut hmac_bytes = vec![0u8; 32];
    rand::thread_rng().fill_bytes(&mut hmac_bytes);

    let owner_type = req
        .owner_principal_type
        .unwrap_or_else(|| "User".to_string());
    let owner_name = req
        .owner_principal_name
        .unwrap_or_else(|| conn.principal.trim_start_matches("User:").to_string());
    let requested_owner = format!("{owner_type}:{owner_name}");
    if requested_owner != conn.principal {
        let meta = inner.metadata_cache.load();
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_ALTER,
            &meta.acls,
        ) {
            return CreateDelegationTokenResponse {
                error_code: ErrorCode::DelegationTokenAuthorizationFailed.code(),
                throttle_time_ms: 0,
                ..Default::default()
            };
        }
    }

    let record = DelegationTokenRecord {
        token_id: token_id.clone(),
        owner_principal_type: owner_type.clone(),
        owner_principal_name: owner_name.clone(),
        renewers: req
            .renewers
            .into_iter()
            .map(|r| (r.principal_type, r.principal_name))
            .collect(),
        issue_timestamp_ms: now_ms,
        expiry_timestamp_ms: now_ms + max_life,
        max_timestamp_ms: now_ms + max_life,
        hmac: hmac_bytes.clone(),
    };
    let _ = inner
        .raft
        .propose(MetadataCommand::CreateDelegationToken(record))
        .await;

    CreateDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        principal_type: owner_type.clone(),
        principal_name: owner_name.clone(),
        token_requester_principal_type: owner_type,
        token_requester_principal_name: owner_name,
        issue_timestamp_ms: now_ms,
        expiry_timestamp_ms: now_ms + max_life,
        max_timestamp_ms: now_ms + max_life,
        token_id,
        hmac: Bytes::from(hmac_bytes),
        throttle_time_ms: 0,
        ..Default::default()
    }
}

pub async fn handle_renew_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: RenewDelegationTokenRequest,
) -> RenewDelegationTokenResponse {
    let meta = inner.metadata_cache.load();
    let found = meta
        .delegation_tokens
        .values()
        .find(|t| t.hmac.as_slice() == req.hmac.as_ref());
    let Some(tok) = found else {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenNotFound.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let is_owner = format!("{}:{}", tok.owner_principal_type, tok.owner_principal_name) == conn.principal;
    let is_renewer = tok
        .renewers
        .iter()
        .any(|(pt, pn)| format!("{pt}:{pn}") == conn.principal);
    if !is_owner
        && !is_renewer
        && !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_ALTER,
            &meta.acls,
        )
    {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenAuthorizationFailed.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    }
    let new_exp = (inner.clock.now_ms() + req.renew_period_ms).min(tok.max_timestamp_ms);
    let _ = inner
        .raft
        .propose(MetadataCommand::RenewDelegationToken {
            token_id: tok.token_id.clone(),
            new_expiry_ms: new_exp,
        })
        .await;
    RenewDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        expiry_timestamp_ms: new_exp,
        throttle_time_ms: 0,
        ..Default::default()
    }
}

pub async fn handle_expire_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ExpireDelegationTokenRequest,
) -> ExpireDelegationTokenResponse {
    let meta = inner.metadata_cache.load();
    let found = meta
        .delegation_tokens
        .values()
        .find(|t| t.hmac.as_slice() == req.hmac.as_ref());
    let Some(tok) = found else {
        return ExpireDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenNotFound.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let is_owner = format!("{}:{}", tok.owner_principal_type, tok.owner_principal_name) == conn.principal;
    let is_renewer = tok
        .renewers
        .iter()
        .any(|(pt, pn)| format!("{pt}:{pn}") == conn.principal);
    if !is_owner
        && !is_renewer
        && !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_ALTER,
            &meta.acls,
        )
    {
        return ExpireDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenAuthorizationFailed.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    }
    let _ = inner
        .raft
        .propose(MetadataCommand::ExpireDelegationToken {
            token_id: tok.token_id.clone(),
        })
        .await;
    ExpireDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        expiry_timestamp_ms: inner.clock.now_ms(),
        throttle_time_ms: 0,
        ..Default::default()
    }
}

pub fn handle_describe_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeDelegationTokenRequest,
) -> DescribeDelegationTokenResponse {
    let meta = inner.metadata_cache.load();
    let cluster_desc_ok = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    );
    let tokens = meta
        .delegation_tokens
        .values()
        .filter(|t| {
            let is_owner =
                format!("{}:{}", t.owner_principal_type, t.owner_principal_name) == conn.principal;
            let is_renewer = t
                .renewers
                .iter()
                .any(|(pt, pn)| format!("{pt}:{pn}") == conn.principal);
            (cluster_desc_ok || is_owner || is_renewer)
                && req.owners.as_ref().is_none_or(|owners| {
                    owners.is_empty()
                        || owners.iter().any(|o| {
                            o.principal_type == t.owner_principal_type
                                && o.principal_name == t.owner_principal_name
                        })
                })
        })
        .map(|t| DescribedDelegationToken {
            principal_type: t.owner_principal_type.clone(),
            principal_name: t.owner_principal_name.clone(),
            token_requester_principal_type: t.owner_principal_type.clone(),
            token_requester_principal_name: t.owner_principal_name.clone(),
            issue_timestamp: t.issue_timestamp_ms,
            expiry_timestamp: t.expiry_timestamp_ms,
            max_timestamp: t.max_timestamp_ms,
            token_id: t.token_id.clone(),
            hmac: Bytes::from(t.hmac.clone()),
            renewers: t
                .renewers
                .iter()
                .map(|(pt, pn)| DescribedDelegationTokenRenewer {
                    principal_type: pt.clone(),
                    principal_name: pn.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect();
    DescribeDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        tokens,
        throttle_time_ms: 0,
        ..Default::default()
    }
}

pub fn handle_list_client_metrics_resources(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: ListClientMetricsResourcesRequest,
) -> ListClientMetricsResourcesResponse {
    const CONFIG_TYPE_TOPIC: i8 = 2;
    const CONFIG_TYPE_BROKER: i8 = 4;
    const CONFIG_TYPE_BROKER_LOGGER: i8 = 8;
    const CONFIG_TYPE_CLIENT_METRICS: i8 = 16;
    const CONFIG_TYPE_GROUP: i8 = 32;

    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE_CONFIGS,
        &meta.acls,
    ) {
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
        BTreeSet::from([
            CONFIG_TYPE_TOPIC,
            CONFIG_TYPE_BROKER,
            CONFIG_TYPE_BROKER_LOGGER,
            CONFIG_TYPE_CLIENT_METRICS,
            CONFIG_TYPE_GROUP,
        ])
    } else {
        let supported = [
            CONFIG_TYPE_TOPIC,
            CONFIG_TYPE_BROKER,
            CONFIG_TYPE_BROKER_LOGGER,
            CONFIG_TYPE_CLIENT_METRICS,
            CONFIG_TYPE_GROUP,
        ];
        for &rt in &req.resource_types {
            if !supported.contains(&rt) {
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
        for gid in meta.group_offsets.keys() {
            group_ids.insert(gid.clone());
        }
        for (gid, _, _, _) in inner.group_coordinator.read().list_groups() {
            group_ids.insert(gid);
        }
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        return UpdateFeaturesResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to update cluster features".into()),
            results: Vec::new(),
            ..Default::default()
        };
    }

    let mut results = Vec::with_capacity(req.feature_updates.len());
    for upd in req.feature_updates {
        let current = meta.feature_versions.get(&upd.feature).copied().unwrap_or(0);
        let allow_downgrade = if api_version == 0 {
            upd.allow_downgrade
        } else {
            upd.upgrade_type == 2 || upd.upgrade_type == 3
        };
        if upd.feature.is_empty() {
            results.push(UpdatableFeatureResult {
                feature: upd.feature,
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("feature name cannot be empty".into()),
                ..Default::default()
            });
            continue;
        }
        if upd.max_version_level < current && !allow_downgrade {
            results.push(UpdatableFeatureResult {
                feature: upd.feature,
                error_code: ErrorCode::InvalidUpdateVersion.code(),
                error_message: Some(format!(
                    "cannot downgrade feature from {current} to {} without downgrade permission",
                    upd.max_version_level
                )),
                ..Default::default()
            });
            continue;
        }
        if req.validate_only {
            results.push(UpdatableFeatureResult {
                feature: upd.feature,
                error_code: ErrorCode::None.code(),
                error_message: None,
                ..Default::default()
            });
            continue;
        }
        match inner
            .raft
            .propose(MetadataCommand::UpdateFeature {
                name: upd.feature.clone(),
                max_version: upd.max_version_level,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => results.push(UpdatableFeatureResult {
                feature: upd.feature,
                error_code: ErrorCode::None.code(),
                error_message: None,
                ..Default::default()
            }),
            Ok(MetadataApplyResult::Error(code, msg)) => results.push(UpdatableFeatureResult {
                feature: upd.feature,
                error_code: code.code(),
                error_message: Some(msg),
                ..Default::default()
            }),
            _ => results.push(UpdatableFeatureResult {
                feature: upd.feature,
                error_code: ErrorCode::UnknownServerError.code(),
                error_message: Some("raft proposal failed".into()),
                ..Default::default()
            }),
        }
    }

    let (top_err, top_msg) = if api_version >= 2 {
        match results.iter().find(|r| r.error_code != ErrorCode::None.code()) {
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        return UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to unregister broker".into()),
            ..Default::default()
        };
    }
    match inner
        .raft
        .propose(MetadataCommand::UnregisterBroker {
            node_id: req.broker_id,
        })
        .await
    {
        Ok(MetadataApplyResult::Ok) => UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        },
        Ok(MetadataApplyResult::Error(code, msg)) => UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: code.code(),
            error_message: Some(msg),
            ..Default::default()
        },
        _ => UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::UnknownServerError.code(),
            error_message: Some("raft proposal failed".into()),
            ..Default::default()
        },
    }
}

pub fn handle_alter_replica_log_dirs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterReplicaLogDirsRequest,
) -> AlterReplicaLogDirsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let cluster_ok = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    );

    let mut by_topic: BTreeMap<String, Vec<AlterReplicaLogDirPartitionResult>> = BTreeMap::new();
    for dir_req in req.dirs {
        let target_path = Path::new(&dir_req.path);
        for t in dir_req.topics {
            let tmeta = meta.topics.get(&t.name);
            for pid in t.partitions {
                let code = if !cluster_ok {
                    ErrorCode::ClusterAuthorizationFailed.code()
                } else {
                    match tmeta.and_then(|tm| tm.partitions.get(&pid)) {
                        None => ErrorCode::UnknownTopicOrPartition.code(),
                        Some(pmeta) if !pmeta.replicas.contains(&inner.config.node_id) => {
                            ErrorCode::NotLeaderOrFollower.code()
                        }
                        Some(_) => {
                            let tp = TopicPartition::new(&t.name, pid);
                            match inner.storage.alter_replica_log_dir(&tp, target_path) {
                                Ok(()) => ErrorCode::None.code(),
                                Err(err) => err.to_error_code().code(),
                            }
                        }
                    }
                };
                by_topic
                    .entry(t.name.clone())
                    .or_default()
                    .push(AlterReplicaLogDirPartitionResult {
                        partition_index: pid,
                        error_code: code,
                        ..Default::default()
                    });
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_ALTER,
        &meta.acls,
    ) {
        return UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to unregister controller".into()),
            ..Default::default()
        };
    }
    if inner.raft.voter_ids().contains(&req.controller_id) {
        return UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some(format!(
                "controller {} is still an active Raft voter; remove voter first",
                req.controller_id
            )),
            ..Default::default()
        };
    }
    match inner
        .raft
        .propose(MetadataCommand::UnregisterController {
            controller_id: req.controller_id,
        })
        .await
    {
        Ok(MetadataApplyResult::Ok) => UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        },
        Ok(MetadataApplyResult::Error(code, msg)) => UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: code.code(),
            error_message: Some(msg),
            ..Default::default()
        },
        _ => UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::UnknownServerError.code(),
            error_message: Some("raft proposal failed".into()),
            ..Default::default()
        },
    }
}
