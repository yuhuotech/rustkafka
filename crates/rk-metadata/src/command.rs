//! Raft-replicated metadata commands and apply result definitions.

use std::collections::BTreeMap;

use rk_common::{
    ErrorCode, LeaderEpoch, NodeId, PartitionId, RkError, RkResult, TimestampMs, TopicId,
    TopicPartition,
};
use serde::{Deserialize, Serialize};

use crate::acl::AclFilter;
use crate::model::{
    AclBinding, BrokerInfo, ClientQuotaEntry, DelegationTokenRecord, RemoteSegmentMetadata,
    ReplicatedOffsetRecord, ReplicatedSharePartitionState, ReplicatedTxnRecord,
    ScramCredentialRecord,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataCommand {
    SetClusterId(String),
    RegisterBroker(BrokerInfo),
    BrokerHeartbeat {
        node_id: NodeId,
        now_ms: TimestampMs,
    },
    FenceBroker {
        node_id: NodeId,
    },
    CreateTopic {
        name: String,
        topic_id: TopicId,
        num_partitions: i32,
        replication_factor: i16,
        manual_assignments: Option<BTreeMap<PartitionId, Vec<NodeId>>>,
        configs: BTreeMap<String, String>,
        is_internal: bool,
    },
    DeleteTopic {
        name: String,
    },
    CreatePartitions {
        topic: String,
        new_total_count: i32,
        #[serde(default)]
        assignments: Option<Vec<Vec<NodeId>>>,
    },
    AlterPartition {
        topic: String,
        partition: PartitionId,
        leader_epoch: LeaderEpoch,
        new_isr: Vec<NodeId>,
    },
    ElectLeader {
        topic: String,
        partition: PartitionId,
        preferred_only: bool,
        allow_unclean: bool,
    },
    ReassignPartition {
        topic: String,
        partition: PartitionId,
        new_replicas: Vec<NodeId>,
    },
    CancelPartitionReassignment {
        topic: String,
        partition: PartitionId,
    },
    UpdateTopicConfigs {
        topic: String,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    },
    UpdateBrokerConfigs {
        node_id: NodeId,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    },
    CreateAcl(AclBinding),
    DeleteAcls {
        filter: AclFilter,
    },
    UpsertScram {
        user: String,
        record: ScramCredentialRecord,
    },
    DeleteScram {
        user: String,
        mechanism: String,
    },
    AlterClientQuota {
        entry: ClientQuotaEntry,
        remove: bool,
    },
    CreateDelegationToken(DelegationTokenRecord),
    RenewDelegationToken {
        token_id: String,
        new_expiry_ms: TimestampMs,
    },
    ExpireDelegationToken {
        token_id: String,
    },
    AllocateProducerIdBlock {
        block_size: i64,
    },
    AddRemoteSegment(RemoteSegmentMetadata),
    DeleteRemoteSegment {
        topic: String,
        partition: PartitionId,
        segment_id: String,
    },
    CommitGroupOffsets {
        group_id: String,
        offsets: Vec<(TopicPartition, ReplicatedOffsetRecord)>,
    },
    DeleteGroupOffsets {
        group_id: String,
        partitions: Vec<TopicPartition>,
    },
    DeleteReplicatedGroup {
        group_id: String,
    },
    UpsertTransaction(ReplicatedTxnRecord),
    UpsertSharePartitionState {
        group_id: String,
        topic: String,
        partition: PartitionId,
        state: ReplicatedSharePartitionState,
    },
    DeleteSharePartitionState {
        group_id: String,
        topic: String,
        partition: PartitionId,
    },
    UnregisterBroker {
        node_id: NodeId,
    },
    UnregisterController {
        controller_id: NodeId,
    },
    UpsertStreamsGroup {
        group_id: String,
        payload: Vec<u8>,
    },
    DeleteStreamsGroup {
        group_id: String,
    },
    UpdateFeature {
        name: String,
        max_version: i16,
    },
    UpdateGroupConfigs {
        group_id: String,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    },
    UpdateClientMetricsConfigs {
        resource_name: String,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    },
    UpdateClusterBrokerConfigs {
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    },
    ExpireTransactions {
        cutoff_ms: TimestampMs,
    },
    ExpireGroupOffsets {
        cutoff_ms: TimestampMs,
    },
    ExpireDelegationTokens {
        now_ms: TimestampMs,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataApplyResult {
    Ok,
    TopicCreated(TopicId),
    ProducerIdBlock {
        first_producer_id: i64,
        block_size: i64,
    },
    AclsDeleted(Vec<AclBinding>),
    Error(ErrorCode, String),
}

impl MetadataApplyResult {
    pub fn into_result(self) -> RkResult<Self> {
        match self {
            Self::Error(code, msg) => Err(RkError::kafka(code, msg)),
            other => Ok(other),
        }
    }
}
