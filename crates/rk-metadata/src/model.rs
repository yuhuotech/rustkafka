//! Core deterministic cluster metadata data models and query helpers.

use std::collections::{BTreeMap, BTreeSet};

use rk_common::{
    ErrorCode, LeaderEpoch, NodeId, Offset, PartitionId, ProducerEpoch, ProducerId, RkError,
    RkResult, TimestampMs, TopicId, TopicPartition,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_TOPIC_PARTITIONS: i32 = 10_000;
pub const MAX_PRODUCER_ID_BLOCK: i64 = 100_000;

/// Validates a Kafka topic name per Apache Kafka Topic.validate rules (prevents path traversal).
pub fn is_valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub node_id: NodeId,
    pub host: String,
    pub port: i32,
    pub cluster_addr: String,
    pub rack: Option<String>,
    pub epoch: i64,
    pub fenced: bool,
    pub last_heartbeat_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionMetadata {
    pub partition_id: PartitionId,
    pub leader: NodeId,
    pub leader_epoch: LeaderEpoch,
    pub replicas: Vec<NodeId>,
    pub isr: Vec<NodeId>,
    /// Eligible Leader Replicas (KIP-966) preserving safe candidates when ISR shrinks.
    pub elr: Vec<NodeId>,
    pub last_known_elr: Vec<NodeId>,
    pub adding_replicas: Vec<NodeId>,
    pub removing_replicas: Vec<NodeId>,
    pub offline_replicas: Vec<NodeId>,
}

impl PartitionMetadata {
    pub(crate) fn initial(partition_id: PartitionId, replicas: Vec<NodeId>) -> Self {
        let leader = replicas.first().copied().unwrap_or(rk_common::NO_LEADER);
        Self {
            partition_id,
            leader,
            leader_epoch: 0,
            isr: replicas.clone(),
            replicas,
            elr: Vec::new(),
            last_known_elr: Vec::new(),
            adding_replicas: Vec::new(),
            removing_replicas: Vec::new(),
            offline_replicas: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicMetadata {
    pub topic_id: TopicId,
    pub name: String,
    pub is_internal: bool,
    pub configs: BTreeMap<String, String>,
    pub partitions: BTreeMap<PartitionId, PartitionMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclBinding {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScramCredentialRecord {
    pub mechanism: String,
    pub iterations: i32,
    pub salt: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientQuotaEntry {
    pub entity_type: String,
    pub entity_name: Option<String>,
    pub key: String,
    pub value_bits: u64, // f64::to_bits so Eq works cleanly
}

impl ClientQuotaEntry {
    pub fn value(&self) -> f64 {
        f64::from_bits(self.value_bits)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationTokenRecord {
    pub token_id: String,
    pub owner_principal_type: String,
    pub owner_principal_name: String,
    pub renewers: Vec<(String, String)>,
    pub issue_timestamp_ms: TimestampMs,
    pub expiry_timestamp_ms: TimestampMs,
    pub max_timestamp_ms: TimestampMs,
    pub hmac: Vec<u8>,
    #[serde(default)]
    pub requester_principal_type: Option<String>,
    #[serde(default)]
    pub requester_principal_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedAbortedTxn {
    pub producer_id: ProducerId,
    pub first_offset: Offset,
    pub last_offset: Offset,
    pub last_stable_offset: Offset,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteSegmentMetadata {
    pub segment_id: String,
    pub topic: String,
    pub partition: PartitionId,
    pub base_offset: Offset,
    /// Exclusive end offset (`next_offset`) of this offloaded segment.
    pub end_offset: Offset,
    pub max_timestamp: TimestampMs,
    pub size_bytes: u64,
    pub object_key: String,
    #[serde(default)]
    pub aborted_txns: Vec<ReplicatedAbortedTxn>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedOffsetRecord {
    pub offset: Offset,
    pub leader_epoch: LeaderEpoch,
    pub metadata: Option<String>,
    pub commit_timestamp_ms: TimestampMs,
}

/// Active transaction state codes stored in [`ReplicatedTxnRecord::state_code`].
pub const TXN_STATE_ONGOING: u8 = 1;
pub const TXN_STATE_PREPARE_ABORT: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedTxnRecord {
    pub transactional_id: String,
    pub producer_id: ProducerId,
    pub producer_epoch: ProducerEpoch,
    pub txn_timeout_ms: i32,
    /// Encoded TxnState: 0=Empty, 1=Ongoing, 2=PrepareCommit, 3=PrepareAbort, 4=CompleteCommit, 5=CompleteAbort, 6=Dead
    pub state_code: u8,
    pub partitions: Vec<TopicPartition>,
    pub pending_group_offsets: BTreeMap<String, Vec<(TopicPartition, ReplicatedOffsetRecord)>>,
    pub txn_start_ms: TimestampMs,
    pub last_update_ms: TimestampMs,
    /// Strictly monotonic per-transaction version preventing stale Raft snapshots or
    /// out-of-order concurrent proposals from ever clobbering newer transaction state.
    #[serde(default)]
    pub state_version: u64,
}

/// Durable KIP-932 Share Partition state replicated through Control Plane Raft.
/// State codes per offset: 0 = Available, 2 = Acknowledged, 3 = Archived.
/// Any ephemeral `Acquired` lock collapses back to `Available` on failover/restart while
/// retaining `delivery_counts` and permanently completed `start_offset` / `Acknowledged` / `Archived`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedSharePartitionState {
    #[serde(default)]
    pub state_epoch: i32,
    pub start_offset: Offset,
    pub next_acquire_offset: Offset,
    #[serde(default)]
    pub delivery_complete_count: i32,
    pub record_states: BTreeMap<Offset, u8>,
    pub delivery_counts: BTreeMap<Offset, i16>,
    pub max_delivery_count: i16,
    pub lock_duration_ms: i64,
}

/// Complete deterministic cluster metadata state replicated via Control Plane Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMetadata {
    pub cluster_id: String,
    pub metadata_version: u64,
    pub controller_id: NodeId,
    pub brokers: BTreeMap<NodeId, BrokerInfo>,
    pub topics: BTreeMap<String, TopicMetadata>,
    pub topic_id_to_name: BTreeMap<TopicId, String>,
    pub broker_configs: BTreeMap<NodeId, BTreeMap<String, String>>,
    #[serde(default)]
    pub cluster_broker_configs: BTreeMap<String, String>,
    #[serde(default)]
    pub group_configs: BTreeMap<String, BTreeMap<String, String>>,
    #[serde(default)]
    pub client_metrics_configs: BTreeMap<String, BTreeMap<String, String>>,
    #[serde(default)]
    pub feature_versions: BTreeMap<String, i16>,
    pub acls: Vec<AclBinding>,
    pub scram_credentials: BTreeMap<String, BTreeMap<String, ScramCredentialRecord>>,
    pub client_quotas: Vec<ClientQuotaEntry>,
    pub delegation_tokens: BTreeMap<String, DelegationTokenRecord>,
    #[serde(default)]
    pub remote_segments: BTreeMap<String, BTreeMap<PartitionId, Vec<RemoteSegmentMetadata>>>,
    #[serde(default)]
    pub group_offsets:
        BTreeMap<String, BTreeMap<String, BTreeMap<PartitionId, ReplicatedOffsetRecord>>>,
    #[serde(default)]
    pub transactions: BTreeMap<String, ReplicatedTxnRecord>,
    #[serde(default)]
    pub share_states:
        BTreeMap<String, BTreeMap<String, BTreeMap<PartitionId, ReplicatedSharePartitionState>>>,
    #[serde(default)]
    pub streams_groups: BTreeMap<String, Vec<u8>>,
    pub next_producer_id: i64,
}

impl Default for ClusterMetadata {
    fn default() -> Self {
        Self::new(Uuid::new_v4().to_string())
    }
}

impl ClusterMetadata {
    pub fn new(cluster_id: impl Into<String>) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            metadata_version: 0,
            controller_id: 1,
            brokers: BTreeMap::new(),
            topics: BTreeMap::new(),
            topic_id_to_name: BTreeMap::new(),
            broker_configs: BTreeMap::new(),
            cluster_broker_configs: BTreeMap::new(),
            group_configs: BTreeMap::new(),
            client_metrics_configs: BTreeMap::new(),
            feature_versions: BTreeMap::from([("metadata.version".to_string(), 20)]),
            acls: Vec::new(),
            scram_credentials: BTreeMap::new(),
            client_quotas: Vec::new(),
            delegation_tokens: BTreeMap::new(),
            remote_segments: BTreeMap::new(),
            group_offsets: BTreeMap::new(),
            transactions: BTreeMap::new(),
            share_states: BTreeMap::new(),
            streams_groups: BTreeMap::new(),
            next_producer_id: 1000,
        }
    }

    pub fn active_brokers(&self) -> Vec<&BrokerInfo> {
        self.brokers.values().filter(|b| !b.fenced).collect()
    }

    pub fn active_broker_ids(&self) -> BTreeSet<NodeId> {
        self.brokers
            .values()
            .filter(|b| !b.fenced)
            .map(|b| b.node_id)
            .collect()
    }

    pub fn remote_segments_for(&self, tp: &TopicPartition) -> Option<&[RemoteSegmentMetadata]> {
        self.remote_segments
            .get(&tp.topic)
            .and_then(|m| m.get(&tp.partition))
            .map(Vec::as_slice)
    }

    pub fn topic_by_id(&self, id: &TopicId) -> Option<&TopicMetadata> {
        let name = self.topic_id_to_name.get(id)?;
        self.topics.get(name)
    }

    /// Resolves a topic reference that may supply a topic name, a non-nil `topic_id`, or both.
    pub fn resolve_topic_ref<'a>(
        &'a self,
        name: &'a str,
        topic_id: TopicId,
        prefer_id: bool,
    ) -> Option<&'a TopicMetadata> {
        if prefer_id && !topic_id.is_nil() {
            return self.topic_by_id(&topic_id);
        }
        if !name.is_empty()
            && let Some(t) = self.topics.get(name)
        {
            return Some(t);
        }
        if !topic_id.is_nil() {
            return self.topic_by_id(&topic_id);
        }
        None
    }

    /// Rack-aware balanced replica assignment algorithm.
    pub fn assign_replicas_rack_aware(
        &self,
        num_partitions: i32,
        replication_factor: i16,
    ) -> RkResult<BTreeMap<PartitionId, Vec<NodeId>>> {
        let active = self.active_brokers();
        if active.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::BrokerNotAvailable,
                "no active brokers available for partition assignment",
            ));
        }
        let rf = usize::try_from(replication_factor).ok().filter(|&r| r > 0);
        let Some(rf) = rf.filter(|&r| r <= active.len()) else {
            return Err(RkError::kafka(
                ErrorCode::InvalidReplicationFactor,
                format!(
                    "replication factor {replication_factor} invalid for {} active broker(s)",
                    active.len()
                ),
            ));
        };

        // Group brokers by rack and interleave them so consecutive entries lie in different racks
        let mut by_rack: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
        for b in &active {
            by_rack
                .entry(b.rack.clone().unwrap_or_default())
                .or_default()
                .push(b.node_id);
        }
        let mut ordered = Vec::with_capacity(active.len());
        let max_len = by_rack.values().map(Vec::len).max().unwrap_or(0);
        for round in 0..max_len {
            for ids in by_rack.values() {
                if let Some(&id) = ids.get(round) {
                    ordered.push(id);
                }
            }
        }

        let n = ordered.len();
        let mut assignments = BTreeMap::new();
        for p in 0..num_partitions {
            let start = (p as usize) % n;
            let mut replicas = Vec::with_capacity(rf);
            for r in 0..rf {
                replicas.push(ordered[(start + r) % n]);
            }
            assignments.insert(p, replicas);
        }
        Ok(assignments)
    }
}
