pub mod admin;
pub mod data;
pub mod groups;
pub mod share;
pub mod streams;
pub mod txn;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use rk_common::{ErrorCode, RkResult};
use rk_metadata::{MetadataCommand, is_valid_topic_name};
use rk_protocol::messages::api_versions_response::{
    ApiVersion, ApiVersionsResponse, FinalizedFeatureKey, SupportedFeatureKey,
};
use rk_protocol::messages::describe_cluster_response::{
    DescribeClusterBroker, DescribeClusterResponse,
};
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
use rk_protocol::{ApiKey, DecodedRequest, RequestBody, ResponseBody};
use rk_security::{OP_CREATE, OP_DESCRIBE, RESOURCE_CLUSTER, RESOURCE_TOPIC};
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

/// Verifies this broker is currently the active Control Plane Raft Leader (authoritative Coordinator).
/// On a single-node broker this is always `Ok(())`; in a multi-node cluster, stale/follower nodes
/// return `NotCoordinator (16)` (or `CoordinatorNotAvailable (15)` during election) so clients
/// re-discover the live Coordinator via `FindCoordinator`.
pub(crate) async fn ensure_is_coordinator(inner: &BrokerInner) -> Result<(), ErrorCode> {
    match inner.raft.current_leader_id().await {
        Some(leader_id) if leader_id == inner.config.node_id => Ok(()),
        Some(_) => Err(ErrorCode::NotCoordinator),
        None => Err(ErrorCode::CoordinatorNotAvailable),
    }
}

/// Complete list of Kafka API Keys implemented end-to-end by RustKafka.
pub const SUPPORTED_APIS: &[ApiKey] = &[
    ApiKey::Produce,
    ApiKey::Fetch,
    ApiKey::ListOffsets,
    ApiKey::Metadata,
    ApiKey::OffsetCommit,
    ApiKey::OffsetFetch,
    ApiKey::FindCoordinator,
    ApiKey::JoinGroup,
    ApiKey::Heartbeat,
    ApiKey::LeaveGroup,
    ApiKey::SyncGroup,
    ApiKey::DescribeGroups,
    ApiKey::ListGroups,
    ApiKey::SaslHandshake,
    ApiKey::ApiVersions,
    ApiKey::CreateTopics,
    ApiKey::DeleteTopics,
    ApiKey::DeleteRecords,
    ApiKey::InitProducerId,
    ApiKey::OffsetForLeaderEpoch,
    ApiKey::AddPartitionsToTxn,
    ApiKey::AddOffsetsToTxn,
    ApiKey::EndTxn,
    ApiKey::WriteTxnMarkers,
    ApiKey::TxnOffsetCommit,
    ApiKey::DescribeAcls,
    ApiKey::CreateAcls,
    ApiKey::DeleteAcls,
    ApiKey::DescribeConfigs,
    ApiKey::AlterConfigs,
    ApiKey::AlterReplicaLogDirs,
    ApiKey::DescribeLogDirs,
    ApiKey::SaslAuthenticate,
    ApiKey::CreatePartitions,
    ApiKey::CreateDelegationToken,
    ApiKey::RenewDelegationToken,
    ApiKey::ExpireDelegationToken,
    ApiKey::DescribeDelegationToken,
    ApiKey::DeleteGroups,
    ApiKey::ElectLeaders,
    ApiKey::IncrementalAlterConfigs,
    ApiKey::AlterPartitionReassignments,
    ApiKey::ListPartitionReassignments,
    ApiKey::OffsetDelete,
    ApiKey::DescribeClientQuotas,
    ApiKey::AlterClientQuotas,
    ApiKey::DescribeUserScramCredentials,
    ApiKey::AlterUserScramCredentials,
    ApiKey::DescribeQuorum,
    ApiKey::UpdateFeatures,
    ApiKey::DescribeCluster,
    ApiKey::DescribeProducers,
    ApiKey::UnregisterBroker,
    ApiKey::DescribeTransactions,
    ApiKey::ListTransactions,
    ApiKey::ConsumerGroupHeartbeat,
    ApiKey::ConsumerGroupDescribe,
    ApiKey::DescribeTopicPartitions,
    ApiKey::ListClientMetricsResources,
    ApiKey::ShareGroupHeartbeat,
    ApiKey::ShareGroupDescribe,
    ApiKey::ShareFetch,
    ApiKey::ShareAcknowledge,
    ApiKey::AddRaftVoter,
    ApiKey::RemoveRaftVoter,
    ApiKey::InitializeShareGroupState,
    ApiKey::ReadShareGroupState,
    ApiKey::WriteShareGroupState,
    ApiKey::DeleteShareGroupState,
    ApiKey::ReadShareGroupStateSummary,
    ApiKey::StreamsGroupHeartbeat,
    ApiKey::StreamsGroupDescribe,
    ApiKey::DescribeShareGroupOffsets,
    ApiKey::AlterShareGroupOffsets,
    ApiKey::DeleteShareGroupOffsets,
    ApiKey::StreamsGroupTopologyDescriptionUpdate,
    ApiKey::UnregisterController,
];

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

fn handle_api_versions(
    inner: &Arc<BrokerInner>,
    api_version: i16,
    req: rk_protocol::messages::api_versions_request::ApiVersionsRequest,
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

pub async fn dispatch_request(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    req: DecodedRequest,
) -> RkResult<Option<Box<ResponseBody>>> {
    let start = std::time::Instant::now();
    inner.metrics.requests_total.fetch_add(1, Ordering::Relaxed);

    // Enforce SASL authentication before any non-handshake request when auth is enabled
    if !conn.authenticated
        && !matches!(
            req.api_key,
            ApiKey::ApiVersions | ApiKey::SaslHandshake | ApiKey::SaslAuthenticate
        )
    {
        return Err(rk_common::RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "SASL authentication required before sending requests",
        ));
    }

    let client_id = req.client_id.clone();
    let api_key = req.api_key;
    let api_version = req.api_version;
    let mut excluded_wait = std::time::Duration::ZERO;

    let res = match req.body {
        // Metadata & Cluster
        RequestBody::ApiVersions(r) => Ok(Some(ResponseBody::ApiVersions(
            handle_api_versions(inner, api_version, r),
        ))),
        RequestBody::Metadata(m) => Ok(Some(ResponseBody::Metadata(
            Box::pin(handle_metadata(inner, conn, api_version, m)).await,
        ))),
        RequestBody::DescribeCluster(r) => Ok(Some(ResponseBody::DescribeCluster(
            Box::pin(handle_describe_cluster(inner, conn, r)).await,
        ))),
        RequestBody::DescribeQuorum(_) => Ok(Some(ResponseBody::DescribeQuorum(
            Box::pin(handle_describe_quorum(inner, conn)).await,
        ))),
        RequestBody::DescribeLogDirs(r) => Ok(Some(ResponseBody::DescribeLogDirs(
            handle_describe_log_dirs(inner, conn, r),
        ))),
        RequestBody::DescribeTopicPartitions(r) => Ok(Some(ResponseBody::DescribeTopicPartitions(
            handle_describe_topic_partitions(inner, conn, r),
        ))),

        // Data Plane
        RequestBody::Produce(p) => {
            Box::pin(data::handle_produce(inner, conn, client_id.as_deref(), api_version, p)).await
        }
        RequestBody::Fetch(f) => {
            let (resp, wait) =
                Box::pin(data::handle_fetch(inner, conn, client_id.as_deref(), api_version, f))
                    .await;
            excluded_wait = wait;
            Ok(Some(ResponseBody::Fetch(resp)))
        }
        RequestBody::ListOffsets(l) => Ok(Some(ResponseBody::ListOffsets(
            data::handle_list_offsets(inner, conn, l),
        ))),
        RequestBody::OffsetForLeaderEpoch(o) => Ok(Some(ResponseBody::OffsetForLeaderEpoch(
            data::handle_offset_for_leader_epoch(inner, conn, o),
        ))),
        RequestBody::DeleteRecords(d) => Ok(Some(ResponseBody::DeleteRecords(
            data::handle_delete_records(inner, conn, d).await,
        ))),

        // Consumer Groups (Classic + KIP-848)
        RequestBody::FindCoordinator(r) => Ok(Some(ResponseBody::FindCoordinator(
            Box::pin(groups::handle_find_coordinator(inner, conn, r)).await,
        ))),
        RequestBody::JoinGroup(r) => Ok(Some(ResponseBody::JoinGroup(
            Box::pin(groups::handle_join_group(
                inner,
                conn,
                client_id.as_deref(),
                api_version,
                r,
            ))
            .await,
        ))),
        RequestBody::SyncGroup(r) => Ok(Some(ResponseBody::SyncGroup(
            Box::pin(groups::handle_sync_group(inner, conn, r)).await,
        ))),
        RequestBody::Heartbeat(r) => Ok(Some(ResponseBody::Heartbeat(
            groups::handle_heartbeat(inner, conn, r),
        ))),
        RequestBody::LeaveGroup(r) => Ok(Some(ResponseBody::LeaveGroup(
            groups::handle_leave_group(inner, conn, r),
        ))),
        RequestBody::OffsetCommit(r) => Ok(Some(ResponseBody::OffsetCommit(
            Box::pin(groups::handle_offset_commit(inner, conn, api_version, r)).await,
        ))),
        RequestBody::OffsetFetch(r) => Ok(Some(ResponseBody::OffsetFetch(
            groups::handle_offset_fetch(inner, conn, api_version, r),
        ))),
        RequestBody::OffsetDelete(r) => Ok(Some(ResponseBody::OffsetDelete(
            groups::handle_offset_delete(inner, conn, r).await,
        ))),
        RequestBody::ListGroups(r) => Ok(Some(ResponseBody::ListGroups(
            groups::handle_list_groups(inner, conn, r),
        ))),
        RequestBody::DescribeGroups(r) => Ok(Some(ResponseBody::DescribeGroups(
            groups::handle_describe_groups(inner, conn, r),
        ))),
        RequestBody::DeleteGroups(r) => Ok(Some(ResponseBody::DeleteGroups(
            groups::handle_delete_groups(inner, conn, r).await,
        ))),
        RequestBody::ConsumerGroupHeartbeat(r) => Ok(Some(ResponseBody::ConsumerGroupHeartbeat(
            groups::handle_kip848_heartbeat(inner, conn, client_id.as_deref(), r),
        ))),
        RequestBody::ConsumerGroupDescribe(r) => Ok(Some(ResponseBody::ConsumerGroupDescribe(
            groups::handle_kip848_describe(inner, conn, r),
        ))),
        RequestBody::ShareGroupHeartbeat(r) => Ok(Some(ResponseBody::ShareGroupHeartbeat(
            share::handle_share_group_heartbeat(inner, conn, client_id.as_deref(), r),
        ))),
        RequestBody::ShareGroupDescribe(r) => Ok(Some(ResponseBody::ShareGroupDescribe(
            share::handle_share_group_describe(inner, conn, r),
        ))),
        RequestBody::ShareFetch(r) => Ok(Some(ResponseBody::ShareFetch(
            Box::pin(share::handle_share_fetch(inner, conn, api_version, r)).await,
        ))),
        RequestBody::ShareAcknowledge(r) => Ok(Some(ResponseBody::ShareAcknowledge(
            Box::pin(share::handle_share_acknowledge(inner, conn, api_version, r)).await,
        ))),
        RequestBody::InitializeShareGroupState(r) => Ok(Some(
            ResponseBody::InitializeShareGroupState(
                share::handle_initialize_share_group_state(inner, conn, r).await,
            ),
        )),
        RequestBody::ReadShareGroupState(r) => Ok(Some(ResponseBody::ReadShareGroupState(
            share::handle_read_share_group_state(inner, conn, r),
        ))),
        RequestBody::WriteShareGroupState(r) => Ok(Some(ResponseBody::WriteShareGroupState(
            share::handle_write_share_group_state(inner, conn, r).await,
        ))),
        RequestBody::DeleteShareGroupState(r) => Ok(Some(ResponseBody::DeleteShareGroupState(
            share::handle_delete_share_group_state(inner, conn, r).await,
        ))),
        RequestBody::ReadShareGroupStateSummary(r) => Ok(Some(
            ResponseBody::ReadShareGroupStateSummary(
                share::handle_read_share_group_state_summary(inner, conn, r),
            ),
        )),
        RequestBody::DescribeShareGroupOffsets(r) => Ok(Some(
            ResponseBody::DescribeShareGroupOffsets(
                share::handle_describe_share_group_offsets(inner, conn, r),
            ),
        )),
        RequestBody::AlterShareGroupOffsets(r) => Ok(Some(ResponseBody::AlterShareGroupOffsets(
            share::handle_alter_share_group_offsets(inner, conn, r).await,
        ))),
        RequestBody::DeleteShareGroupOffsets(r) => Ok(Some(ResponseBody::DeleteShareGroupOffsets(
            share::handle_delete_share_group_offsets(inner, conn, r).await,
        ))),

        // KIP-1071 Streams Groups
        RequestBody::StreamsGroupHeartbeat(r) => Ok(Some(ResponseBody::StreamsGroupHeartbeat(
            streams::handle_streams_group_heartbeat(inner, conn, client_id.as_deref(), r).await,
        ))),
        RequestBody::StreamsGroupDescribe(r) => Ok(Some(ResponseBody::StreamsGroupDescribe(
            streams::handle_streams_group_describe(inner, conn, r),
        ))),
        RequestBody::StreamsGroupTopologyDescriptionUpdate(r) => Ok(Some(
            ResponseBody::StreamsGroupTopologyDescriptionUpdate(
                streams::handle_streams_group_topology_description_update(inner, conn, r).await,
            ),
        )),

        // Transactions & Idempotency (EOS)
        RequestBody::InitProducerId(r) => Ok(Some(ResponseBody::InitProducerId(
            txn::handle_init_producer_id(inner, conn, r).await,
        ))),
        RequestBody::AddPartitionsToTxn(r) => Ok(Some(ResponseBody::AddPartitionsToTxn(
            txn::handle_add_partitions_to_txn(inner, conn, api_version, r).await,
        ))),
        RequestBody::AddOffsetsToTxn(r) => Ok(Some(ResponseBody::AddOffsetsToTxn(
            txn::handle_add_offsets_to_txn(inner, conn, api_version, r).await,
        ))),
        RequestBody::TxnOffsetCommit(r) => Ok(Some(ResponseBody::TxnOffsetCommit(
            Box::pin(txn::handle_txn_offset_commit(inner, conn, api_version, r)).await,
        ))),
        RequestBody::EndTxn(r) => Ok(Some(ResponseBody::EndTxn(
            Box::pin(txn::handle_end_txn(inner, conn, api_version, r)).await,
        ))),
        RequestBody::WriteTxnMarkers(r) => Ok(Some(ResponseBody::WriteTxnMarkers(
            txn::handle_write_txn_markers(inner, conn, r).await,
        ))),
        RequestBody::DescribeTransactions(r) => Ok(Some(ResponseBody::DescribeTransactions(
            txn::handle_describe_transactions(inner, conn, r),
        ))),
        RequestBody::ListTransactions(r) => Ok(Some(ResponseBody::ListTransactions(
            txn::handle_list_transactions(inner, conn, r),
        ))),
        RequestBody::DescribeProducers(r) => Ok(Some(ResponseBody::DescribeProducers(
            txn::handle_describe_producers(inner, conn, r),
        ))),

        // Admin, Configs, Security, ACLs, Quotas, SCRAM, Tokens
        RequestBody::CreateTopics(r) => Ok(Some(ResponseBody::CreateTopics(
            Box::pin(admin::handle_create_topics(inner, conn, r)).await,
        ))),
        RequestBody::DeleteTopics(r) => Ok(Some(ResponseBody::DeleteTopics(
            Box::pin(admin::handle_delete_topics(inner, conn, r)).await,
        ))),
        RequestBody::CreatePartitions(r) => Ok(Some(ResponseBody::CreatePartitions(
            Box::pin(admin::handle_create_partitions(inner, conn, r)).await,
        ))),
        RequestBody::DescribeConfigs(r) => Ok(Some(ResponseBody::DescribeConfigs(
            admin::handle_describe_configs(inner, conn, r),
        ))),
        RequestBody::AlterConfigs(r) => Ok(Some(ResponseBody::AlterConfigs(
            Box::pin(admin::handle_alter_configs(inner, conn, r)).await,
        ))),
        RequestBody::IncrementalAlterConfigs(r) => Ok(Some(
            ResponseBody::IncrementalAlterConfigs(
                Box::pin(admin::handle_incremental_alter_configs(inner, conn, r)).await,
            ),
        )),
        RequestBody::ElectLeaders(r) => Ok(Some(ResponseBody::ElectLeaders(
            Box::pin(admin::handle_elect_leaders(inner, conn, r)).await,
        ))),
        RequestBody::AlterPartitionReassignments(r) => Ok(Some(
            ResponseBody::AlterPartitionReassignments(
                Box::pin(admin::handle_alter_partition_reassignments(inner, conn, r)).await,
            ),
        )),
        RequestBody::ListPartitionReassignments(r) => Ok(Some(
            ResponseBody::ListPartitionReassignments(
                admin::handle_list_partition_reassignments(inner, conn, r),
            ),
        )),
        RequestBody::SaslHandshake(r) => Ok(Some(ResponseBody::SaslHandshake(
            admin::handle_sasl_handshake(inner, conn, r),
        ))),
        RequestBody::SaslAuthenticate(r) => Ok(Some(ResponseBody::SaslAuthenticate(
            Box::pin(admin::handle_sasl_authenticate(inner, conn, r)).await,
        ))),
        RequestBody::DescribeAcls(r) => Ok(Some(ResponseBody::DescribeAcls(
            admin::handle_describe_acls(inner, conn, r),
        ))),
        RequestBody::CreateAcls(r) => Ok(Some(ResponseBody::CreateAcls(
            admin::handle_create_acls(inner, conn, r).await,
        ))),
        RequestBody::DeleteAcls(r) => Ok(Some(ResponseBody::DeleteAcls(
            admin::handle_delete_acls(inner, conn, r).await,
        ))),
        RequestBody::DescribeClientQuotas(r) => Ok(Some(ResponseBody::DescribeClientQuotas(
            admin::handle_describe_client_quotas(inner, conn, r),
        ))),
        RequestBody::AlterClientQuotas(r) => Ok(Some(ResponseBody::AlterClientQuotas(
            admin::handle_alter_client_quotas(inner, conn, r).await,
        ))),
        RequestBody::DescribeUserScramCredentials(r) => Ok(Some(
            ResponseBody::DescribeUserScramCredentials(admin::handle_describe_scram(
                inner, conn, r,
            )),
        )),
        RequestBody::AlterUserScramCredentials(r) => Ok(Some(
            ResponseBody::AlterUserScramCredentials(
                admin::handle_alter_scram(inner, conn, r).await,
            ),
        )),
        RequestBody::CreateDelegationToken(r) => Ok(Some(ResponseBody::CreateDelegationToken(
            admin::handle_create_delegation_token(inner, conn, r).await,
        ))),
        RequestBody::RenewDelegationToken(r) => Ok(Some(ResponseBody::RenewDelegationToken(
            admin::handle_renew_delegation_token(inner, conn, r).await,
        ))),
        RequestBody::ExpireDelegationToken(r) => Ok(Some(ResponseBody::ExpireDelegationToken(
            admin::handle_expire_delegation_token(inner, conn, r).await,
        ))),
        RequestBody::DescribeDelegationToken(r) => Ok(Some(ResponseBody::DescribeDelegationToken(
            admin::handle_describe_delegation_token(inner, conn, r),
        ))),
        RequestBody::ListClientMetricsResources(r) => Ok(Some(
            ResponseBody::ListClientMetricsResources(
                admin::handle_list_client_metrics_resources(inner, conn, api_version, r),
            ),
        )),
        RequestBody::UpdateFeatures(r) => Ok(Some(ResponseBody::UpdateFeatures(
            admin::handle_update_features(inner, conn, api_version, r).await,
        ))),
        RequestBody::UnregisterBroker(r) => Ok(Some(ResponseBody::UnregisterBroker(
            admin::handle_unregister_broker(inner, conn, r).await,
        ))),
        RequestBody::AlterReplicaLogDirs(r) => Ok(Some(ResponseBody::AlterReplicaLogDirs(
            Box::pin(admin::handle_alter_replica_log_dirs(inner, conn, r)).await,
        ))),
        RequestBody::AddRaftVoter(r) => Ok(Some(ResponseBody::AddRaftVoter(
            admin::handle_add_raft_voter(inner, conn, r).await,
        ))),
        RequestBody::RemoveRaftVoter(r) => Ok(Some(ResponseBody::RemoveRaftVoter(
            admin::handle_remove_raft_voter(inner, conn, r).await,
        ))),
        RequestBody::UnregisterController(r) => Ok(Some(ResponseBody::UnregisterController(
            admin::handle_unregister_controller(inner, conn, r).await,
        ))),
        other => Err(rk_common::RkError::kafka(
            ErrorCode::UnsupportedVersion,
            format!("API {:?} not enabled on broker", other.api_key()),
        )),
    };

    let processing = start.elapsed().saturating_sub(excluded_wait);
    inner
        .metrics
        .record_latency_us(processing.as_micros() as u64);
    if processing >= std::time::Duration::from_millis(200) {
        tracing::warn!(
            ?api_key,
            api_version,
            elapsed_ms = processing.as_millis() as u64,
            "slow broker request"
        );
    }
    if res.is_err() {
        inner
            .metrics
            .request_errors_total
            .fetch_add(1, Ordering::Relaxed);
    }
    res.map(|opt| opt.map(Box::new))
}

async fn handle_metadata(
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
        let cluster_create_ok = inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            OP_CREATE,
            &meta.acls,
        );
        let active_count = meta.active_brokers().len().max(1) as i16;
        let rf = inner.config.defaults.replication_factor.min(active_count);
        for t in topics {
            if let Some(name) = &t.name
                && is_valid_topic_name(name)
                && !meta.topics.contains_key(name)
            {
                let topic_create_ok = cluster_create_ok
                    || inner.authorizer.is_allowed(
                        &conn.principal,
                        &conn.peer_host,
                        RESOURCE_TOPIC,
                        name,
                        OP_CREATE,
                        &meta.acls,
                    );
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
    let controller_id = inner
        .raft
        .current_leader_id()
        .await
        .filter(|id| meta.brokers.get(id).is_some_and(|b| !b.fenced))
        .unwrap_or(-1);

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
        Some(list) => (false, list.into_iter().map(|t| (t.name, t.topic_id)).collect()),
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
                if !inner.authorizer.is_allowed(
                    &conn.principal,
                    &conn.peer_host,
                    RESOURCE_TOPIC,
                    &tmeta.name,
                    OP_DESCRIBE,
                    &meta.acls,
                ) {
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
                    topic_authorized_operations: -2_147_483_648,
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
        cluster_authorized_operations: -2_147_483_648,
        ..Default::default()
    }
}

async fn handle_describe_cluster(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: rk_protocol::messages::describe_cluster_request::DescribeClusterRequest,
) -> DescribeClusterResponse {
    if !matches!(req.endpoint_type, 0..=2) {
        return DescribeClusterResponse {
            error_code: ErrorCode::UnsupportedEndpointType.code(),
            error_message: Some(format!("unsupported endpoint_type {}", req.endpoint_type)),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    ) {
        return DescribeClusterResponse {
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe cluster".into()),
            ..Default::default()
        };
    }
    let controller_id = inner
        .raft
        .current_leader_id()
        .await
        .filter(|id| meta.brokers.get(id).is_some_and(|b| !b.fenced))
        .unwrap_or(-1);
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
        endpoint_type: if req.endpoint_type > 0 { req.endpoint_type } else { 1 },
        cluster_authorized_operations: -2_147_483_648,
        ..Default::default()
    }
}

async fn handle_describe_quorum(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
) -> DescribeQuorumResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    ) {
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

fn handle_describe_log_dirs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: rk_protocol::messages::describe_log_dirs_request::DescribeLogDirsRequest,
) -> DescribeLogDirsResponse {
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_DESCRIBE,
        &meta.acls,
    ) {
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

    let all_tps = inner.storage.list_partitions();
    for tp in all_tps {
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

fn handle_describe_topic_partitions(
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
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &name,
            OP_DESCRIBE,
            &meta.acls,
        ) {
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
