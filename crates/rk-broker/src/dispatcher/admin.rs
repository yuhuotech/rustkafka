use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use rand::RngCore;
use rk_common::{ErrorCode, TopicPartition};
use rk_config::AuthMode;
use rk_metadata::{
    AclBinding, AclFilter, ClientQuotaEntry, DelegationTokenRecord, MAX_TOPIC_PARTITIONS,
    MetadataApplyResult, MetadataCommand, is_valid_topic_name,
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
use rk_protocol::messages::list_partition_reassignments_request::ListPartitionReassignmentsRequest;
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
    RESOURCE_CLUSTER, RESOURCE_GROUP, RESOURCE_TOPIC, SaslMechanism, ScramServerSession,
    authenticate_plain, build_scram_credential_from_salted, constant_time_token_eq,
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
        let topic_ok = cluster_ok
            || inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &t.name,
                OP_CREATE,
                &meta.acls,
            );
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
            && matches!(t.name.as_str(), "__consumer_offsets" | "__transaction_state");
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
        req.topics.into_iter().map(|t| (t.name, t.topic_id)).collect()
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
                    inner.purgatory.remove_partition(&tp);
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
            Err(e) => {
                responses.push(DeletableTopicResult {
                    name: Some(name),
                    topic_id: resolved_id,
                    error_code: e.to_error_code().code(),
                    error_message: Some(e.to_string()),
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
        if let Some(ec) = check_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name, false)
        {
            results.push(DescribeConfigsResult {
                error_code: ec.code(),
                error_message: Some("not authorized to describe configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let target_err = validate_config_target(&meta, r.resource_type, &r.resource_name);
        if target_err != ErrorCode::None.code() {
            results.push(DescribeConfigsResult {
                error_code: target_err,
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let mut entries: BTreeMap<String, (String, i8)> = BTreeMap::new();
        match r.resource_type {
            2 => {
                if let Some(t) = meta.topics.get(&r.resource_name) {
                    for (k, v) in &t.configs {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            4 => {
                for (k, v) in &meta.cluster_broker_configs {
                    entries.insert(k.clone(), (v.clone(), 2));
                }
                if !r.resource_name.is_empty()
                    && let Ok(id) = r.resource_name.parse::<i32>()
                    && let Some(map) = meta.broker_configs.get(&id)
                {
                    for (k, v) in map {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            16 => {
                if let Some(map) = meta.client_metrics_configs.get(&r.resource_name) {
                    for (k, v) in map {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            32 => {
                if let Some(map) = meta.group_configs.get(&r.resource_name) {
                    for (k, v) in map {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            _ => {}
        }
        let configs = entries
            .into_iter()
            .filter(|(k, _)| {
                r.configuration_keys
                    .as_ref()
                    .is_none_or(|keys| keys.iter().any(|wanted| wanted == k))
            })
            .map(|(k, (v, source))| DescribeConfigsResourceResult {
                name: k,
                value: Some(v),
                read_only: false,
                is_default: false,
                config_source: source,
                is_sensitive: false,
                ..Default::default()
            })
            .collect();
        results.push(DescribeConfigsResult {
            error_code: ErrorCode::None.code(),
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
        if let Some(ec) = check_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name, true)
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
        let target_err = validate_config_target(&meta, r.resource_type, &r.resource_name);
        if target_err != ErrorCode::None.code() {
            responses.push(AlterConfigsResourceResponse {
                error_code: target_err,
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
        // Apache Kafka AlterConfigs semantics: full replacement (keys omitted from the request are deleted).
        let existing = existing_configs_for(&meta, r.resource_type, &r.resource_name);
        let deletes: Vec<String> = existing
            .keys()
            .filter(|k| !updates.contains_key(*k))
            .cloned()
            .collect();
        let code = if req.validate_only {
            ErrorCode::None.code()
        } else {
            apply_config_cmd(inner, r.resource_type, &r.resource_name, updates, deletes).await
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
        if let Some(ec) = check_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name, true)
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
        let existing = existing_configs_for(&meta, r.resource_type, &r.resource_name);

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

fn check_config_auth(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &rk_metadata::ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
    is_alter: bool,
) -> Option<ErrorCode> {
    let op = if is_alter {
        OP_ALTER_CONFIGS
    } else {
        OP_DESCRIBE_CONFIGS
    };
    match resource_type {
        2 => {
            if !inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                resource_name,
                op,
                &meta.acls,
            ) {
                Some(ErrorCode::TopicAuthorizationFailed)
            } else {
                None
            }
        }
        32 => {
            if !inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_GROUP,
                resource_name,
                op,
                &meta.acls,
            ) {
                Some(ErrorCode::GroupAuthorizationFailed)
            } else {
                None
            }
        }
        // Broker (4), BrokerLogger (8), ClientMetrics (16), and any unknown config resource type
        // require Cluster-level config permissions so unknown types can never bypass ACL checks.
        _ => {
            if !inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_CLUSTER,
                "kafka-cluster",
                op,
                &meta.acls,
            ) {
                Some(ErrorCode::ClusterAuthorizationFailed)
            } else {
                None
            }
        }
    }
}

fn existing_configs_for(
    meta: &rk_metadata::ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
) -> BTreeMap<String, String> {
    match resource_type {
        2 => meta
            .topics
            .get(resource_name)
            .map(|t| t.configs.clone())
            .unwrap_or_default(),
        4 => {
            if resource_name.is_empty() {
                meta.cluster_broker_configs.clone()
            } else {
                resource_name
                    .parse::<i32>()
                    .ok()
                    .and_then(|id| meta.broker_configs.get(&id))
                    .cloned()
                    .unwrap_or_default()
            }
        }
        16 => meta
            .client_metrics_configs
            .get(resource_name)
            .cloned()
            .unwrap_or_default(),
        32 => meta
            .group_configs
            .get(resource_name)
            .cloned()
            .unwrap_or_default(),
        _ => BTreeMap::new(),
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
        16 | 32 => {
            if resource_name.is_empty() {
                ErrorCode::InvalidRequest.code()
            } else {
                ErrorCode::None.code()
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
        4 => {
            if resource_name.is_empty() {
                MetadataCommand::UpdateClusterBrokerConfigs { updates, deletes }
            } else {
                let Ok(node_id) = resource_name.parse::<i32>() else {
                    return ErrorCode::InvalidRequest.code();
                };
                MetadataCommand::UpdateBrokerConfigs {
                    node_id,
                    updates,
                    deletes,
                }
            }
        }
        16 => MetadataCommand::UpdateClientMetricsConfigs {
            resource_name: resource_name.to_string(),
            updates,
            deletes,
        },
        32 => MetadataCommand::UpdateGroupConfigs {
            group_id: resource_name.to_string(),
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
    if req.election_type != 0 && req.election_type != 1 {
        return ElectLeadersResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            ..Default::default()
        };
    }
    let preferred_only = req.election_type == 0;
    let allow_unclean = req.election_type == 1;
    let targets: Vec<(String, Vec<i32>)> = match req.topic_partitions {
        Some(topics) => topics
            .into_iter()
            .map(|t| (t.topic, t.partitions))
            .collect(),
        None => meta
            .topics
            .iter()
            .map(|(name, tm)| (name.clone(), tm.partitions.keys().copied().collect()))
            .collect(),
    };
    let mut results = Vec::with_capacity(targets.len());
    for (topic, partitions) in targets {
        let mut pres = Vec::with_capacity(partitions.len());
        for pid in partitions {
            let code = match inner
                .raft
                .propose(MetadataCommand::ElectLeader {
                    topic: topic.clone(),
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
            topic,
            partition_result: pres,
            ..Default::default()
        });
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
    req: ListPartitionReassignmentsRequest,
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
    let filter: Option<BTreeMap<String, BTreeSet<i32>>> = req.topics.map(|list| {
        let mut map: BTreeMap<String, BTreeSet<i32>> = BTreeMap::new();
        for t in list {
            map.entry(t.name).or_default().extend(t.partition_indexes);
        }
        map
    });
    let mut topics = Vec::new();
    for t in meta.topics.values() {
        let part_filter = match &filter {
            None => None,
            Some(map) => match map.get(&t.name) {
                Some(pids) => Some(pids),
                None => continue,
            },
        };
        let ongoing: Vec<OngoingPartitionReassignment> = t
            .partitions
            .values()
            .filter(|p| {
                (!p.adding_replicas.is_empty() || !p.removing_replicas.is_empty())
                    && part_filter.is_none_or(|pids| pids.contains(&p.partition_id))
            })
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

fn enabled_sasl_mechanisms(inner: &BrokerInner) -> Vec<String> {
    let sec = &inner.config.security;
    if sec.auth == AuthMode::None {
        return Vec::new();
    }
    let meta = inner.metadata_cache.load();
    let mut mechs = Vec::new();
    if sec.auth == AuthMode::Plain || !sec.static_users.is_empty() {
        mechs.push("PLAIN".to_string());
    }
    if sec.auth == AuthMode::Scram || !meta.scram_credentials.is_empty() {
        mechs.push("SCRAM-SHA-256".to_string());
        mechs.push("SCRAM-SHA-512".to_string());
    }
    if sec.auth == AuthMode::Oauth
        || sec.oauth_shared_secret.is_some()
        || sec.oauth_jwks_endpoint_url.is_some()
    {
        mechs.push("OAUTHBEARER".to_string());
    }
    if sec.auth == AuthMode::Gssapi || inner.kerberos_auth.is_some() {
        mechs.push("GSSAPI".to_string());
    }
    mechs
}

pub fn handle_sasl_handshake(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    req: SaslHandshakeRequest,
) -> SaslHandshakeResponse {
    // Reset any partially completed SASL session state before starting a new handshake.
    conn.negotiated_mechanism = None;
    conn.scram_session = None;
    conn.gssapi_session = None;

    let supported = enabled_sasl_mechanisms(inner);
    if !supported.iter().any(|m| m == &req.mechanism) {
        return SaslHandshakeResponse {
            error_code: ErrorCode::UnsupportedSaslMechanism.code(),
            mechanisms: supported,
        };
    }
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
        conn.close_after_response = true;
        return SaslAuthenticateResponse {
            error_code: ErrorCode::IllegalSaslState.code(),
            error_message: Some("SaslHandshake required before SaslAuthenticate".into()),
            ..Default::default()
        };
    };

    let fail_auth = |conn: &mut ConnectionContext, code: i16, msg: String| {
        conn.negotiated_mechanism = None;
        conn.scram_session = None;
        conn.gssapi_session = None;
        conn.close_after_response = true;
        SaslAuthenticateResponse {
            error_code: code,
            error_message: Some(msg),
            ..Default::default()
        }
    };

    match mech {
        SaslMechanism::Plain => {
            match authenticate_plain(&req.auth_bytes, &inner.config.security.static_users) {
                Ok(principal) => {
                    conn.principal = principal;
                    conn.authenticated = true;
                    conn.negotiated_mechanism = None;
                    conn.session_expiry_ms = None;
                    SaslAuthenticateResponse {
                        error_code: ErrorCode::None.code(),
                        auth_bytes: Bytes::new(),
                        session_lifetime_ms: 0,
                        ..Default::default()
                    }
                }
                Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
            }
        }
        SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
            if let Some(session) = conn.scram_session.take() {
                match session.finish(&req.auth_bytes) {
                    Ok((principal, server_final)) => {
                        conn.principal = principal;
                        conn.authenticated = true;
                        conn.negotiated_mechanism = None;
                        conn.session_expiry_ms = None;
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(server_final),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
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
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
                }
            }
        }
        SaslMechanism::OAuthBearer => {
            let now_ms = inner.clock.now_ms();
            match inner
                .jwks_validator
                .authenticate_with_expiry(&req.auth_bytes, now_ms)
                .await
            {
                Ok((principal, exp_ms)) => {
                    conn.principal = principal;
                    conn.authenticated = true;
                    conn.negotiated_mechanism = None;
                    conn.session_expiry_ms = Some(exp_ms);
                    let lifetime_ms = exp_ms.saturating_sub(now_ms).max(0);
                    SaslAuthenticateResponse {
                        error_code: ErrorCode::None.code(),
                        auth_bytes: Bytes::new(),
                        session_lifetime_ms: lifetime_ms,
                        ..Default::default()
                    }
                }
                Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
            }
        }
        SaslMechanism::Gssapi => {
            let Some(krb) = &inner.kerberos_auth else {
                return fail_auth(
                    conn,
                    ErrorCode::SaslAuthenticationFailed.code(),
                    "Kerberos/GSSAPI is not configured (set security.kerberos_keytab_path)".into(),
                );
            };
            if let Some(mut sess) = conn.gssapi_session.take() {
                match krb.continue_session(&mut sess, &req.auth_bytes) {
                    Ok((Some(principal), resp_bytes)) => {
                        let exp_ms = sess.ticket_endtime_ms();
                        let lifetime_ms = exp_ms.saturating_sub(inner.clock.now_ms()).max(0);
                        conn.principal = principal;
                        conn.authenticated = true;
                        conn.negotiated_mechanism = None;
                        conn.session_expiry_ms = Some(exp_ms);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(resp_bytes),
                            session_lifetime_ms: lifetime_ms,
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
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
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
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
                }
            }
        }
    }
}

fn is_valid_acl_filter(
    resource_type: i8,
    pattern_type: i8,
    operation: i8,
    permission_type: i8,
) -> bool {
    (1..=7).contains(&resource_type)
        && (1..=4).contains(&pattern_type)
        && (1..=13).contains(&operation)
        && (1..=3).contains(&permission_type)
}

fn is_valid_acl_creation(
    resource_type: i8,
    resource_name: &str,
    pattern_type: i8,
    principal: &str,
    host: &str,
    operation: i8,
    permission_type: i8,
) -> bool {
    let valid_principal = principal
        .split_once(':')
        .is_some_and(|(t, n)| !t.is_empty() && !n.is_empty());
    (2..=7).contains(&resource_type)
        && !resource_name.is_empty()
        && matches!(pattern_type, 3 | 4)
        && valid_principal
        && !host.is_empty()
        && (2..=13).contains(&operation)
        && matches!(permission_type, 2 | 3)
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
    if !is_valid_acl_filter(
        req.resource_type_filter,
        req.pattern_type_filter,
        req.operation,
        req.permission_type,
    ) {
        return DescribeAclsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some("invalid ACL filter field value".into()),
            ..Default::default()
        };
    }
    let filter = AclFilter {
        resource_type: req.resource_type_filter,
        resource_name: req.resource_name_filter,
        pattern_type: req.pattern_type_filter,
        principal: req.principal_filter,
        host: req.host_filter,
        operation: req.operation,
        permission_type: req.permission_type,
    };
    let mut grouped: BTreeMap<(i8, String, i8), Vec<AclDescription>> = BTreeMap::new();
    for a in &meta.acls {
        if filter.matches(a) {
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
        if !is_valid_acl_creation(
            c.resource_type,
            &c.resource_name,
            c.resource_pattern_type,
            &c.principal,
            &c.host,
            c.operation,
            c.permission_type,
        ) {
            results.push(AclCreationResult {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid ACL creation binding".into()),
                ..Default::default()
            });
            continue;
        }
        let cmd = MetadataCommand::CreateAcl(AclBinding {
            resource_type: c.resource_type,
            resource_name: c.resource_name,
            pattern_type: c.resource_pattern_type,
            principal: c.principal,
            host: c.host,
            operation: c.operation,
            permission_type: c.permission_type,
        });
        let (code, msg) = match inner.raft.propose(cmd).await {
            Ok(MetadataApplyResult::Ok) => (ErrorCode::None.code(), None),
            Ok(MetadataApplyResult::Error(e, m)) => (e.code(), Some(m)),
            Err(e) => (e.to_error_code().code(), Some(e.to_string())),
            _ => (ErrorCode::None.code(), None),
        };
        results.push(AclCreationResult {
            error_code: code,
            error_message: msg,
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
        if !is_valid_acl_filter(
            f.resource_type_filter,
            f.pattern_type_filter,
            f.operation,
            f.permission_type,
        ) {
            filter_results.push(DeleteAclsFilterResult {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid ACL delete filter".into()),
                ..Default::default()
            });
            continue;
        }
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
            Ok(MetadataApplyResult::Error(code, msg)) => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: code.code(),
                    error_message: Some(msg),
                    ..Default::default()
                });
            }
            Err(e) => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: e.to_error_code().code(),
                    error_message: Some(e.to_string()),
                    ..Default::default()
                });
            }
            _ => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: ErrorCode::UnknownServerError.code(),
                    error_message: Some("unexpected metadata result deleting ACLs".into()),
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
    for c in &req.components {
        if !matches!(c.match_type, 0..=2)
            || (c.match_type == 0 && c.r#match.is_none())
            || (c.match_type != 0 && c.r#match.is_some())
        {
            return DescribeClientQuotasResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid client quota filter component".into()),
                entries: None,
                ..Default::default()
            };
        }
    }
    let mut grouped: BTreeMap<(String, Option<String>), Vec<DescQuotaValue>> = BTreeMap::new();
    for q in &meta.client_quotas {
        grouped
            .entry((q.entity_type.clone(), q.entity_name.clone()))
            .or_default()
            .push(DescQuotaValue {
                key: q.key.clone(),
                value: q.value(),
                ..Default::default()
            });
    }
    let entries: Vec<DescQuotaEntry> = grouped
        .into_iter()
        .filter(|((etype, ename), _)| {
            if req.strict && req.components.len() != 1 {
                return false;
            }
            req.components.iter().all(|c| {
                c.entity_type == *etype
                    && match c.match_type {
                        0 => c.r#match == *ename,
                        1 => ename.is_none(),
                        2 => true,
                        _ => false,
                    }
            })
        })
        .map(|((etype, ename), values)| DescQuotaEntry {
            entity: vec![DescQuotaEntity {
                entity_type: etype,
                entity_name: ename,
                ..Default::default()
            }],
            values,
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
        let entity_resp: Vec<AlterQuotaEntity> = e
            .entity
            .iter()
            .map(|en| AlterQuotaEntity {
                entity_type: en.entity_type.clone(),
                entity_name: en.entity_name.clone(),
                ..Default::default()
            })
            .collect();
        let Some(primary) = e.entity.first() else {
            entries.push(AlterQuotaEntryResp {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("quota entity cannot be empty".into()),
                entity: entity_resp,
                ..Default::default()
            });
            continue;
        };
        if !matches!(
            primary.entity_type.as_str(),
            "user" | "client-id" | "ip" | "group"
        ) {
            entries.push(AlterQuotaEntryResp {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some(format!("unsupported quota entity type '{}'", primary.entity_type)),
                entity: entity_resp,
                ..Default::default()
            });
            continue;
        }
        let invalid_op = e
            .ops
            .iter()
            .any(|op| op.key.is_empty() || (!op.remove && (!op.value.is_finite() || op.value < 0.0)));
        if invalid_op {
            entries.push(AlterQuotaEntryResp {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid client quota operation".into()),
                entity: entity_resp,
                ..Default::default()
            });
            continue;
        }
        let etype = primary.entity_type.clone();
        let ename = primary.entity_name.clone();
        let mut entry_err: Option<(i16, Option<String>)> = None;
        if !req.validate_only {
            for op in e.ops {
                match inner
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
                    .await
                {
                    Ok(MetadataApplyResult::Ok) => {}
                    Ok(MetadataApplyResult::Error(code, msg)) => {
                        entry_err = Some((code.code(), Some(msg)));
                        break;
                    }
                    Err(err) => {
                        entry_err = Some((err.to_error_code().code(), Some(err.to_string())));
                        break;
                    }
                    _ => {}
                }
            }
        }
        let (code, msg) = entry_err.unwrap_or((ErrorCode::None.code(), None));
        entries.push(AlterQuotaEntryResp {
            error_code: code,
            error_message: msg,
            entity: entity_resp,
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
        if d.name.is_empty() {
            results.push(AlterUserScramCredentialsResult {
                user: d.name,
                error_code: ErrorCode::UnacceptableCredential.code(),
                error_message: Some("SCRAM user name cannot be empty".into()),
                ..Default::default()
            });
            continue;
        }
        let mech = match d.mechanism {
            1 => "SCRAM-SHA-256",
            2 => "SCRAM-SHA-512",
            other => {
                results.push(AlterUserScramCredentialsResult {
                    user: d.name,
                    error_code: ErrorCode::UnsupportedSaslMechanism.code(),
                    error_message: Some(format!("unsupported SCRAM mechanism code {other}")),
                    ..Default::default()
                });
                continue;
            }
        };
        let (code, msg) = match inner
            .raft
            .propose(MetadataCommand::DeleteScram {
                user: d.name.clone(),
                mechanism: mech.to_string(),
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => (ErrorCode::None.code(), None),
            Ok(MetadataApplyResult::Error(c, m)) => (c.code(), Some(m)),
            Err(e) => (e.to_error_code().code(), Some(e.to_string())),
            _ => (ErrorCode::None.code(), None),
        };
        results.push(AlterUserScramCredentialsResult {
            user: d.name,
            error_code: code,
            error_message: msg,
            ..Default::default()
        });
    }
    for u in req.upsertions {
        let (sha512, expected_len) = match u.mechanism {
            1 => (false, 32usize),
            2 => (true, 64usize),
            other => {
                results.push(AlterUserScramCredentialsResult {
                    user: u.name,
                    error_code: ErrorCode::UnsupportedSaslMechanism.code(),
                    error_message: Some(format!("unsupported SCRAM mechanism code {other}")),
                    ..Default::default()
                });
                continue;
            }
        };
        if u.name.is_empty()
            || !(4096..=1_000_000).contains(&u.iterations)
            || u.salt.is_empty()
            || u.salted_password.len() != expected_len
        {
            results.push(AlterUserScramCredentialsResult {
                user: u.name,
                error_code: ErrorCode::UnacceptableCredential.code(),
                error_message: Some(
                    "invalid SCRAM credential (requires non-empty user/salt, iterations in 4096..=1000000, and exact digest length)"
                        .into(),
                ),
                ..Default::default()
            });
            continue;
        }
        let record = build_scram_credential_from_salted(
            &u.salted_password,
            u.salt.to_vec(),
            u.iterations,
            sha512,
        );
        let (code, msg) = match inner
            .raft
            .propose(MetadataCommand::UpsertScram {
                user: u.name.clone(),
                record,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => (ErrorCode::None.code(), None),
            Ok(MetadataApplyResult::Error(c, m)) => (c.code(), Some(m)),
            Err(e) => (e.to_error_code().code(), Some(e.to_string())),
            _ => (ErrorCode::None.code(), None),
        };
        results.push(AlterUserScramCredentialsResult {
            user: u.name,
            error_code: code,
            error_message: msg,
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
    if inner.config.security.acl_enabled && conn.principal == "User:ANONYMOUS" {
        return CreateDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenAuthorizationFailed.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
    }
    let now_ms = inner.clock.now_ms();
    let max_life = if req.max_lifetime_ms == -1 {
        7 * 86_400_000
    } else if req.max_lifetime_ms > 0 {
        req.max_lifetime_ms
    } else {
        return CreateDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let Some(max_ts) = now_ms.checked_add(max_life) else {
        return CreateDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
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

    let (req_type, req_name) = conn
        .principal
        .split_once(':')
        .map(|(t, n)| (t.to_string(), n.to_string()))
        .unwrap_or_else(|| ("User".to_string(), conn.principal.clone()));

    let record = DelegationTokenRecord {
        token_id: token_id.clone(),
        owner_principal_type: owner_type.clone(),
        owner_principal_name: owner_name.clone(),
        requester_principal_type: Some(req_type.clone()),
        requester_principal_name: Some(req_name.clone()),
        renewers: req
            .renewers
            .into_iter()
            .map(|r| (r.principal_type, r.principal_name))
            .collect(),
        issue_timestamp_ms: now_ms,
        expiry_timestamp_ms: max_ts,
        max_timestamp_ms: max_ts,
        hmac: hmac_bytes.clone(),
    };
    match inner
        .raft
        .propose(MetadataCommand::CreateDelegationToken(record))
        .await
    {
        Ok(MetadataApplyResult::Ok) => {}
        Ok(MetadataApplyResult::Error(code, _)) => {
            return CreateDelegationTokenResponse {
                error_code: code.code(),
                throttle_time_ms: 0,
                ..Default::default()
            };
        }
        Err(e) => {
            return CreateDelegationTokenResponse {
                error_code: e.to_error_code().code(),
                throttle_time_ms: 0,
                ..Default::default()
            };
        }
        _ => {}
    }

    CreateDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        principal_type: owner_type,
        principal_name: owner_name,
        token_requester_principal_type: req_type,
        token_requester_principal_name: req_name,
        issue_timestamp_ms: now_ms,
        expiry_timestamp_ms: max_ts,
        max_timestamp_ms: max_ts,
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
        .find(|t| constant_time_token_eq(&t.hmac, req.hmac.as_ref()));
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
    let now_ms = inner.clock.now_ms();
    if tok.expiry_timestamp_ms <= now_ms {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenExpired.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    }
    let renew_period = if req.renew_period_ms == -1 {
        86_400_000
    } else if req.renew_period_ms > 0 {
        req.renew_period_ms
    } else {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let Some(candidate) = now_ms.checked_add(renew_period) else {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let new_exp = candidate.min(tok.max_timestamp_ms);
    match inner
        .raft
        .propose(MetadataCommand::RenewDelegationToken {
            token_id: tok.token_id.clone(),
            new_expiry_ms: new_exp,
        })
        .await
    {
        Ok(MetadataApplyResult::Ok) => RenewDelegationTokenResponse {
            error_code: ErrorCode::None.code(),
            expiry_timestamp_ms: new_exp,
            throttle_time_ms: 0,
            ..Default::default()
        },
        Ok(MetadataApplyResult::Error(code, _)) => RenewDelegationTokenResponse {
            error_code: code.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        },
        Err(e) => RenewDelegationTokenResponse {
            error_code: e.to_error_code().code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        },
        _ => RenewDelegationTokenResponse {
            error_code: ErrorCode::None.code(),
            expiry_timestamp_ms: new_exp,
            throttle_time_ms: 0,
            ..Default::default()
        },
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
        .find(|t| constant_time_token_eq(&t.hmac, req.hmac.as_ref()));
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
    let now_ms = inner.clock.now_ms();
    if req.expiry_time_period_ms <= 0 {
        match inner
            .raft
            .propose(MetadataCommand::ExpireDelegationToken {
                token_id: tok.token_id.clone(),
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => ExpireDelegationTokenResponse {
                error_code: ErrorCode::None.code(),
                expiry_timestamp_ms: now_ms,
                throttle_time_ms: 0,
                ..Default::default()
            },
            Ok(MetadataApplyResult::Error(code, _)) => ExpireDelegationTokenResponse {
                error_code: code.code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            },
            Err(e) => ExpireDelegationTokenResponse {
                error_code: e.to_error_code().code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            },
            _ => ExpireDelegationTokenResponse {
                error_code: ErrorCode::None.code(),
                expiry_timestamp_ms: now_ms,
                throttle_time_ms: 0,
                ..Default::default()
            },
        }
    } else {
        let Some(candidate) = now_ms.checked_add(req.expiry_time_period_ms) else {
            return ExpireDelegationTokenResponse {
                error_code: ErrorCode::InvalidRequest.code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            };
        };
        let new_exp = candidate.min(tok.expiry_timestamp_ms);
        match inner
            .raft
            .propose(MetadataCommand::RenewDelegationToken {
                token_id: tok.token_id.clone(),
                new_expiry_ms: new_exp,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => ExpireDelegationTokenResponse {
                error_code: ErrorCode::None.code(),
                expiry_timestamp_ms: new_exp,
                throttle_time_ms: 0,
                ..Default::default()
            },
            Ok(MetadataApplyResult::Error(code, _)) => ExpireDelegationTokenResponse {
                error_code: code.code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            },
            Err(e) => ExpireDelegationTokenResponse {
                error_code: e.to_error_code().code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            },
            _ => ExpireDelegationTokenResponse {
                error_code: ErrorCode::None.code(),
                expiry_timestamp_ms: new_exp,
                throttle_time_ms: 0,
                ..Default::default()
            },
        }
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
            token_requester_principal_type: t
                .requester_principal_type
                .clone()
                .unwrap_or_else(|| t.owner_principal_type.clone()),
            token_requester_principal_name: t
                .requester_principal_name
                .clone()
                .unwrap_or_else(|| t.owner_principal_name.clone()),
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
        for gid in meta.share_states.keys() {
            group_ids.insert(gid.clone());
        }
        for gid in meta.streams_groups.keys() {
            group_ids.insert(gid.clone());
        }
        for (gid, _, _, _) in inner.group_coordinator.read().list_groups() {
            group_ids.insert(gid);
        }
        for gid in inner.share_coordinator.read().list_group_ids() {
            group_ids.insert(gid);
        }
        for (gid, _) in inner.streams_coordinator.read().list_groups() {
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

    type ValidatedFeatureUpdate = (String, i16, Option<(ErrorCode, String)>);
    // Pre-validate all feature updates first so v2 atomic batches fail cleanly without partial mutation.
    let mut validated: Vec<ValidatedFeatureUpdate> =
        Vec::with_capacity(req.feature_updates.len());
    for upd in req.feature_updates {
        let current = meta.feature_versions.get(&upd.feature).copied().unwrap_or(0);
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
    if api_version >= 2 && let Some((top_err, top_msg)) = any_validation_err {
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
            .raft
            .propose(MetadataCommand::UpdateFeature {
                name: feature.clone(),
                max_version: max_version_level,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => results.push(UpdatableFeatureResult {
                feature,
                error_code: ErrorCode::None.code(),
                error_message: None,
                ..Default::default()
            }),
            Ok(MetadataApplyResult::Error(code, msg)) => results.push(UpdatableFeatureResult {
                feature,
                error_code: code.code(),
                error_message: Some(msg),
                ..Default::default()
            }),
            Err(e) => results.push(UpdatableFeatureResult {
                feature,
                error_code: e.to_error_code().code(),
                error_message: Some(e.to_string()),
                ..Default::default()
            }),
            _ => results.push(UpdatableFeatureResult {
                feature,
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
        Err(e) => UnregisterBrokerResponse {
            throttle_time_ms: 0,
            error_code: e.to_error_code().code(),
            error_message: Some(e.to_string()),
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

pub async fn handle_alter_replica_log_dirs(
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
        Err(e) => UnregisterControllerResponse {
            throttle_time_ms: 0,
            error_code: e.to_error_code().code(),
            error_message: Some(e.to_string()),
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
