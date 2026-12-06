pub mod admin;
pub mod data;
pub mod groups;
pub(crate) mod helpers;
mod metadata;
pub mod share;
pub mod streams;
pub mod txn;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use rk_common::{ErrorCode, RkResult};
use rk_protocol::{ApiKey, DecodedRequest, RequestBody, ResponseBody};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

pub use metadata::build_api_versions_response;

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
            metadata::handle_api_versions(inner, api_version, r),
        ))),
        RequestBody::Metadata(m) => Ok(Some(ResponseBody::Metadata(
            Box::pin(metadata::handle_metadata(inner, conn, api_version, m)).await,
        ))),
        RequestBody::DescribeCluster(r) => Ok(Some(ResponseBody::DescribeCluster(
            Box::pin(metadata::handle_describe_cluster(inner, conn, r)).await,
        ))),
        RequestBody::DescribeQuorum(_) => Ok(Some(ResponseBody::DescribeQuorum(
            Box::pin(metadata::handle_describe_quorum(inner, conn)).await,
        ))),
        RequestBody::DescribeLogDirs(r) => Ok(Some(ResponseBody::DescribeLogDirs(
            metadata::handle_describe_log_dirs(inner, conn, r),
        ))),
        RequestBody::DescribeTopicPartitions(r) => Ok(Some(ResponseBody::DescribeTopicPartitions(
            metadata::handle_describe_topic_partitions(inner, conn, r),
        ))),

        // Data Plane
        RequestBody::Produce(p) => {
            Box::pin(data::handle_produce(
                inner,
                conn,
                client_id.as_deref(),
                api_version,
                p,
            ))
            .await
        }
        RequestBody::Fetch(f) => {
            let (resp, wait) = Box::pin(data::handle_fetch(
                inner,
                conn,
                client_id.as_deref(),
                api_version,
                f,
            ))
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
            groups::handle_heartbeat(inner, conn, r).await,
        ))),
        RequestBody::LeaveGroup(r) => Ok(Some(ResponseBody::LeaveGroup(
            groups::handle_leave_group(inner, conn, r).await,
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
            groups::handle_kip848_heartbeat(inner, conn, client_id.as_deref(), r).await,
        ))),
        RequestBody::ConsumerGroupDescribe(r) => Ok(Some(ResponseBody::ConsumerGroupDescribe(
            groups::handle_kip848_describe(inner, conn, r),
        ))),

        // KIP-932 Share Groups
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
        RequestBody::InitializeShareGroupState(r) => {
            Ok(Some(ResponseBody::InitializeShareGroupState(
                share::handle_initialize_share_group_state(inner, conn, r).await,
            )))
        }
        RequestBody::ReadShareGroupState(r) => Ok(Some(ResponseBody::ReadShareGroupState(
            share::handle_read_share_group_state(inner, conn, r),
        ))),
        RequestBody::WriteShareGroupState(r) => Ok(Some(ResponseBody::WriteShareGroupState(
            share::handle_write_share_group_state(inner, conn, r).await,
        ))),
        RequestBody::DeleteShareGroupState(r) => Ok(Some(ResponseBody::DeleteShareGroupState(
            share::handle_delete_share_group_state(inner, conn, r).await,
        ))),
        RequestBody::ReadShareGroupStateSummary(r) => {
            Ok(Some(ResponseBody::ReadShareGroupStateSummary(
                share::handle_read_share_group_state_summary(inner, conn, r),
            )))
        }
        RequestBody::DescribeShareGroupOffsets(r) => {
            Ok(Some(ResponseBody::DescribeShareGroupOffsets(
                share::handle_describe_share_group_offsets(inner, conn, r),
            )))
        }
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
        RequestBody::StreamsGroupTopologyDescriptionUpdate(r) => {
            Ok(Some(ResponseBody::StreamsGroupTopologyDescriptionUpdate(
                streams::handle_streams_group_topology_description_update(inner, conn, r).await,
            )))
        }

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
        RequestBody::IncrementalAlterConfigs(r) => Ok(Some(ResponseBody::IncrementalAlterConfigs(
            Box::pin(admin::handle_incremental_alter_configs(inner, conn, r)).await,
        ))),
        RequestBody::ElectLeaders(r) => Ok(Some(ResponseBody::ElectLeaders(
            Box::pin(admin::handle_elect_leaders(inner, conn, r)).await,
        ))),
        RequestBody::AlterPartitionReassignments(r) => {
            Ok(Some(ResponseBody::AlterPartitionReassignments(
                Box::pin(admin::handle_alter_partition_reassignments(inner, conn, r)).await,
            )))
        }
        RequestBody::ListPartitionReassignments(r) => {
            Ok(Some(ResponseBody::ListPartitionReassignments(
                admin::handle_list_partition_reassignments(inner, conn, r),
            )))
        }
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
        RequestBody::DescribeUserScramCredentials(r) => {
            Ok(Some(ResponseBody::DescribeUserScramCredentials(
                admin::handle_describe_scram(inner, conn, r),
            )))
        }
        RequestBody::AlterUserScramCredentials(r) => {
            Ok(Some(ResponseBody::AlterUserScramCredentials(
                admin::handle_alter_scram(inner, conn, r).await,
            )))
        }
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
        RequestBody::ListClientMetricsResources(r) => {
            Ok(Some(ResponseBody::ListClientMetricsResources(
                admin::handle_list_client_metrics_resources(inner, conn, api_version, r),
            )))
        }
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
