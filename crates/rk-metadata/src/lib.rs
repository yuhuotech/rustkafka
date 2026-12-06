use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arc_swap::ArcSwap;
use rk_common::{
    ErrorCode, LeaderEpoch, NodeId, Offset, PartitionId, ProducerEpoch, ProducerId, RkError,
    RkResult, TimestampMs, TopicId, TopicPartition,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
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
    pub topic_id_to_name: HashMap<TopicId, String>,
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
    pub group_offsets: BTreeMap<String, BTreeMap<String, BTreeMap<PartitionId, ReplicatedOffsetRecord>>>,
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
            topic_id_to_name: HashMap::new(),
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
        let rf = replication_factor as usize;
        if rf == 0 || rf > active.len() {
            return Err(RkError::kafka(
                ErrorCode::InvalidReplicationFactor,
                format!(
                    "replication factor {rf} invalid for {} active broker(s)",
                    active.len()
                ),
            ));
        }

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

    fn recover_offline_leaders_for_broker(&mut self, node_id: NodeId) {
        for topic in self.topics.values_mut() {
            for part in topic.partitions.values_mut() {
                if part.leader == rk_common::NO_LEADER {
                    if part.isr.contains(&node_id) {
                        part.leader = node_id;
                        part.leader_epoch += 1;
                    } else if part.elr.contains(&node_id) {
                        part.leader = node_id;
                        part.leader_epoch += 1;
                        if !part.isr.contains(&node_id) {
                            part.isr.push(node_id);
                        }
                        part.elr.retain(|&id| id != node_id);
                    }
                }
            }
        }
    }

    /// Applies a single deterministic Raft-committed metadata command.
    pub fn apply(&mut self, cmd: MetadataCommand) -> MetadataApplyResult {
        self.metadata_version += 1;
        match cmd {
            MetadataCommand::SetClusterId(cid) => {
                self.cluster_id = cid;
                MetadataApplyResult::Ok
            }
            MetadataCommand::RegisterBroker(info) => {
                if let Some(existing) = self.brokers.get(&info.node_id)
                    && info.epoch < existing.epoch
                {
                    return MetadataApplyResult::Error(
                        ErrorCode::StaleBrokerEpoch,
                        format!(
                            "stale broker epoch {} < current {} for broker {}",
                            info.epoch, existing.epoch, info.node_id
                        ),
                    );
                }
                let node_id = info.node_id;
                let was_fenced = self.brokers.get(&node_id).is_some_and(|b| b.fenced);
                let now_active = !info.fenced;
                if self.brokers.is_empty() || (now_active && self.controller_id < 0) {
                    self.controller_id = node_id;
                }
                self.brokers.insert(node_id, info);
                if was_fenced && now_active {
                    self.recover_offline_leaders_for_broker(node_id);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::BrokerHeartbeat { node_id, now_ms } => {
                let was_fenced = match self.brokers.get_mut(&node_id) {
                    Some(b) => {
                        let prev = b.fenced;
                        b.last_heartbeat_ms = now_ms;
                        b.fenced = false;
                        prev
                    }
                    None => {
                        return MetadataApplyResult::Error(
                            ErrorCode::BrokerIdNotRegistered,
                            format!("broker {node_id} not registered"),
                        );
                    }
                };
                if self.controller_id < 0 {
                    self.controller_id = node_id;
                }
                if was_fenced {
                    self.recover_offline_leaders_for_broker(node_id);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::FenceBroker { node_id } => {
                if let Some(b) = self.brokers.get_mut(&node_id) {
                    b.fenced = true;
                }
                if self.controller_id == node_id {
                    self.controller_id = self
                        .active_brokers()
                        .first()
                        .map(|b| b.node_id)
                        .unwrap_or(-1);
                }
                // Trigger automatic leader failover for partitions led by the fenced broker
                let active_ids: BTreeSet<NodeId> =
                    self.active_brokers().iter().map(|b| b.node_id).collect();
                for topic in self.topics.values_mut() {
                    for part in topic.partitions.values_mut() {
                        if part.isr.contains(&node_id) {
                            if part.isr.len() == 1 && !part.elr.contains(&node_id) {
                                part.elr.push(node_id);
                                part.last_known_elr = vec![node_id];
                            }
                            part.isr.retain(|&id| id != node_id);
                        }
                        if part.leader == node_id {
                            if let Some(&new_leader) =
                                part.isr.iter().find(|id| active_ids.contains(id))
                            {
                                part.leader = new_leader;
                                part.leader_epoch += 1;
                            } else if let Some(&elr_leader) =
                                part.elr.iter().find(|id| active_ids.contains(id))
                            {
                                part.leader = elr_leader;
                                part.leader_epoch += 1;
                                part.isr.push(elr_leader);
                                part.elr.retain(|&id| id != elr_leader);
                            } else {
                                part.leader = rk_common::NO_LEADER;
                                part.leader_epoch += 1;
                            }
                        }
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::CreateTopic {
                name,
                topic_id,
                num_partitions,
                replication_factor,
                manual_assignments,
                configs,
                is_internal,
            } => {
                if !is_valid_topic_name(&name) {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidTopicException,
                        format!("invalid topic name '{name}'"),
                    );
                }
                if self.topics.contains_key(&name) {
                    return MetadataApplyResult::Error(
                        ErrorCode::TopicAlreadyExists,
                        format!("topic '{name}' already exists"),
                    );
                }
                if self.topic_id_to_name.contains_key(&topic_id) {
                    return MetadataApplyResult::Error(
                        ErrorCode::InconsistentTopicId,
                        format!("duplicate topic_id '{topic_id}'"),
                    );
                }
                let assignments = if let Some(manual) = manual_assignments {
                    if manual.is_empty() || manual.len() > MAX_TOPIC_PARTITIONS as usize {
                        return MetadataApplyResult::Error(
                            ErrorCode::InvalidPartitions,
                            format!(
                                "manual partition assignment count {} invalid (must be 1..={MAX_TOPIC_PARTITIONS})",
                                manual.len()
                            ),
                        );
                    }
                    let expected_len = manual.len() as i32;
                    for expected_pid in 0..expected_len {
                        let Some(replicas) = manual.get(&expected_pid) else {
                            return MetadataApplyResult::Error(
                                ErrorCode::InvalidReplicaAssignment,
                                format!("non-contiguous partition ids: missing partition {expected_pid}"),
                            );
                        };
                        if replicas.is_empty() {
                            return MetadataApplyResult::Error(
                                ErrorCode::InvalidReplicaAssignment,
                                format!("empty replica list for partition {expected_pid}"),
                            );
                        }
                        let mut uniq = BTreeSet::new();
                        for &bid in replicas {
                            if !self.brokers.get(&bid).is_some_and(|b| !b.fenced) {
                                return MetadataApplyResult::Error(
                                    ErrorCode::InvalidReplicaAssignment,
                                    format!("unknown or fenced broker id {bid} in partition {expected_pid}"),
                                );
                            }
                            if !uniq.insert(bid) {
                                return MetadataApplyResult::Error(
                                    ErrorCode::InvalidReplicaAssignment,
                                    format!("duplicate broker id {bid} in partition {expected_pid}"),
                                );
                            }
                        }
                    }
                    manual
                } else {
                    if num_partitions <= 0 || num_partitions > MAX_TOPIC_PARTITIONS {
                        return MetadataApplyResult::Error(
                            ErrorCode::InvalidPartitions,
                            format!("invalid num_partitions {num_partitions} (must be 1..={MAX_TOPIC_PARTITIONS})"),
                        );
                    }
                    match self.assign_replicas_rack_aware(num_partitions, replication_factor) {
                        Ok(a) => a,
                        Err(e) => return MetadataApplyResult::Error(e.to_error_code(), e.to_string()),
                    }
                };

                let mut partitions = BTreeMap::new();
                for (pid, replicas) in assignments {
                    let leader = replicas.first().copied().unwrap_or(rk_common::NO_LEADER);
                    partitions.insert(
                        pid,
                        PartitionMetadata {
                            partition_id: pid,
                            leader,
                            leader_epoch: 0,
                            isr: replicas.clone(),
                            replicas,
                            elr: Vec::new(),
                            last_known_elr: Vec::new(),
                            adding_replicas: Vec::new(),
                            removing_replicas: Vec::new(),
                            offline_replicas: Vec::new(),
                        },
                    );
                }

                let meta = TopicMetadata {
                    topic_id,
                    name: name.clone(),
                    is_internal,
                    configs,
                    partitions,
                };
                self.topic_id_to_name.insert(topic_id, name.clone());
                self.topics.insert(name, meta);
                MetadataApplyResult::TopicCreated(topic_id)
            }
            MetadataCommand::DeleteTopic { name } => {
                if let Some(removed) = self.topics.remove(&name) {
                    self.topic_id_to_name.remove(&removed.topic_id);
                    // Purge topic-scoped remote segments, committed offsets, and share states
                    // so recreating a topic with the same name never inherits stale generations.
                    self.remote_segments.remove(&name);
                    for gmap in self.group_offsets.values_mut() {
                        gmap.remove(&name);
                    }
                    self.group_offsets.retain(|_, gmap| !gmap.is_empty());
                    for smap in self.share_states.values_mut() {
                        smap.remove(&name);
                    }
                    self.share_states.retain(|_, smap| !smap.is_empty());
                    for txn in self.transactions.values_mut() {
                        txn.partitions.retain(|tp| tp.topic != name);
                        for pending in txn.pending_group_offsets.values_mut() {
                            pending.retain(|(tp, _)| tp.topic != name);
                        }
                        txn.pending_group_offsets.retain(|_, v| !v.is_empty());
                    }
                    MetadataApplyResult::Ok
                } else {
                    MetadataApplyResult::Error(
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown topic '{name}'"),
                    )
                }
            }
            MetadataCommand::CreatePartitions {
                topic,
                new_total_count,
                assignments,
            } => {
                let (current_count, rf) = match self.topics.get(&topic) {
                    Some(t) => {
                        let c = t.partitions.len() as i32;
                        let rf = t
                            .partitions
                            .values()
                            .next()
                            .map(|p| p.replicas.len() as i16)
                            .unwrap_or(1);
                        (c, rf)
                    }
                    None => {
                        return MetadataApplyResult::Error(
                            ErrorCode::UnknownTopicOrPartition,
                            format!("unknown topic '{topic}'"),
                        );
                    }
                };
                if new_total_count <= current_count || new_total_count > MAX_TOPIC_PARTITIONS {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidPartitions,
                        format!(
                            "new partition count {new_total_count} must be in ({current_count}..={MAX_TOPIC_PARTITIONS}]"
                        ),
                    );
                }
                let added_count = (new_total_count - current_count) as usize;
                let extra: BTreeMap<PartitionId, Vec<NodeId>> = if let Some(manual) = assignments {
                    if manual.len() != added_count {
                        return MetadataApplyResult::Error(
                            ErrorCode::InvalidReplicaAssignment,
                            format!(
                                "assignments count {} does not match added partitions {added_count}",
                                manual.len()
                            ),
                        );
                    }
                    let mut map = BTreeMap::new();
                    for (idx, replicas) in manual.into_iter().enumerate() {
                        if replicas.len() != rf as usize {
                            return MetadataApplyResult::Error(
                                ErrorCode::InvalidReplicaAssignment,
                                format!(
                                    "assignment for partition {} has {} replicas, expected {rf}",
                                    current_count + idx as i32,
                                    replicas.len()
                                ),
                            );
                        }
                        let mut uniq = BTreeSet::new();
                        for &bid in &replicas {
                            if !self.brokers.get(&bid).is_some_and(|b| !b.fenced) {
                                return MetadataApplyResult::Error(
                                    ErrorCode::InvalidReplicaAssignment,
                                    format!("unknown or fenced broker id {bid} in partition assignment"),
                                );
                            }
                            if !uniq.insert(bid) {
                                return MetadataApplyResult::Error(
                                    ErrorCode::InvalidReplicaAssignment,
                                    format!("duplicate broker id {bid} in partition assignment"),
                                );
                            }
                        }
                        map.insert(current_count + idx as i32, replicas);
                    }
                    map
                } else {
                    match self.assign_replicas_rack_aware(new_total_count, rf) {
                        Ok(a) => a,
                        Err(e) => {
                            return MetadataApplyResult::Error(e.to_error_code(), e.to_string());
                        }
                    }
                };
                if let Some(t) = self.topics.get_mut(&topic) {
                    for pid in current_count..new_total_count {
                        let replicas = extra.get(&pid).cloned().unwrap_or_default();
                        let leader = replicas.first().copied().unwrap_or(rk_common::NO_LEADER);
                        t.partitions.insert(
                            pid,
                            PartitionMetadata {
                                partition_id: pid,
                                leader,
                                leader_epoch: 0,
                                isr: replicas.clone(),
                                replicas,
                                elr: Vec::new(),
                                last_known_elr: Vec::new(),
                                adding_replicas: Vec::new(),
                                removing_replicas: Vec::new(),
                                offline_replicas: Vec::new(),
                            },
                        );
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::AlterPartition {
                topic,
                partition,
                leader_epoch,
                new_isr,
            } => {
                if new_isr.is_empty() {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidUpdateVersion,
                        "new_isr cannot be empty".into(),
                    );
                }
                let unique_isr: BTreeSet<NodeId> = new_isr.iter().copied().collect();
                if unique_isr.len() != new_isr.len() {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidRequest,
                        "duplicate broker ids in new_isr".into(),
                    );
                }
                let active_ids: BTreeSet<NodeId> =
                    self.active_brokers().iter().map(|b| b.node_id).collect();
                let Some(part) = self
                    .topics
                    .get_mut(&topic)
                    .and_then(|t| t.partitions.get_mut(&partition))
                else {
                    return MetadataApplyResult::Error(
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown partition {topic}-{partition}"),
                    );
                };
                if part.leader_epoch != leader_epoch {
                    return MetadataApplyResult::Error(
                        ErrorCode::FencedLeaderEpoch,
                        format!(
                            "fenced leader epoch {leader_epoch}, current {}",
                            part.leader_epoch
                        ),
                    );
                }
                if !new_isr.contains(&part.leader)
                    || new_isr.iter().any(|id| !part.replicas.contains(id))
                    || new_isr.iter().any(|id| !active_ids.contains(id))
                {
                    return MetadataApplyResult::Error(
                        ErrorCode::IneligibleReplica,
                        format!("invalid new_isr {new_isr:?} for {topic}-{partition}"),
                    );
                }
                // Per KIP-966: preserve removed ISR member in ELR when ISR shrinks to 1, and
                // clear stale ELR completely once ISR recovers to >= 2 replicas.
                if new_isr.len() == 1 {
                    for &old in &part.isr {
                        if !new_isr.contains(&old) && !part.elr.contains(&old) {
                            part.elr.push(old);
                        }
                    }
                    part.last_known_elr = part.elr.clone();
                } else {
                    part.elr.clear();
                    part.last_known_elr.clear();
                }
                part.isr = new_isr;
                // Phase 3 of 3-phase partition reassignment: once all target replicas have
                // caught up and joined ISR, transfer leadership if needed and drop removing replicas.
                if !part.adding_replicas.is_empty() || !part.removing_replicas.is_empty() {
                    let target_replicas: Vec<NodeId> = part
                        .replicas
                        .iter()
                        .copied()
                        .filter(|id| !part.removing_replicas.contains(id))
                        .collect();
                    if !target_replicas.is_empty()
                        && target_replicas.iter().all(|id| part.isr.contains(id))
                    {
                        if !target_replicas.contains(&part.leader) {
                            part.leader = target_replicas
                                .iter()
                                .copied()
                                .find(|id| active_ids.contains(id))
                                .unwrap_or(target_replicas[0]);
                            part.leader_epoch += 1;
                        }
                        part.replicas = target_replicas;
                        part.isr.retain(|id| part.replicas.contains(id));
                        part.elr.retain(|id| part.replicas.contains(id));
                        part.adding_replicas.clear();
                        part.removing_replicas.clear();
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::ElectLeader {
                topic,
                partition,
                preferred_only,
                allow_unclean,
            } => {
                let active_ids: BTreeSet<NodeId> =
                    self.active_brokers().iter().map(|b| b.node_id).collect();
                let Some(part) = self
                    .topics
                    .get_mut(&topic)
                    .and_then(|t| t.partitions.get_mut(&partition))
                else {
                    return MetadataApplyResult::Error(
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown partition {topic}-{partition}"),
                    );
                };
                let preferred = part.replicas.first().copied();
                if preferred_only {
                    if let Some(pref) = preferred
                        && part.leader != pref
                        && part.isr.contains(&pref)
                        && active_ids.contains(&pref)
                    {
                        part.leader = pref;
                        part.leader_epoch += 1;
                        return MetadataApplyResult::Ok;
                    }
                    return MetadataApplyResult::Error(
                        ErrorCode::ElectionNotNeeded,
                        "preferred leader already active or unavailable".into(),
                    );
                }
                if let Some(&cand) = part
                    .isr
                    .iter()
                    .find(|id| **id != part.leader && active_ids.contains(id))
                {
                    part.leader = cand;
                    part.leader_epoch += 1;
                    MetadataApplyResult::Ok
                } else if let Some(&elr_cand) =
                    part.elr.iter().find(|id| active_ids.contains(id))
                {
                    part.leader = elr_cand;
                    part.leader_epoch += 1;
                    if !part.isr.contains(&elr_cand) {
                        part.isr.push(elr_cand);
                    }
                    part.elr.retain(|&id| id != elr_cand);
                    MetadataApplyResult::Ok
                } else if allow_unclean
                    && let Some(&unclean) = part.replicas.iter().find(|id| active_ids.contains(id))
                {
                    part.leader = unclean;
                    part.leader_epoch += 1;
                    part.isr = vec![unclean];
                    MetadataApplyResult::Ok
                } else {
                    MetadataApplyResult::Error(
                        ErrorCode::EligibleLeadersNotAvailable,
                        format!("no eligible leader for {topic}-{partition}"),
                    )
                }
            }
            MetadataCommand::ReassignPartition {
                topic,
                partition,
                new_replicas,
            } => {
                if new_replicas.is_empty() {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidReplicaAssignment,
                        "new_replicas cannot be empty".into(),
                    );
                }
                let unique: BTreeSet<NodeId> = new_replicas.iter().copied().collect();
                if unique.len() != new_replicas.len() {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidReplicaAssignment,
                        "duplicate replica ids in reassignment".into(),
                    );
                }
                if new_replicas
                    .iter()
                    .any(|id| !self.brokers.get(id).is_some_and(|b| !b.fenced))
                {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidReplicaAssignment,
                        "reassignment references unknown or fenced broker id".into(),
                    );
                }
                let active_ids: BTreeSet<NodeId> =
                    self.active_brokers().iter().map(|b| b.node_id).collect();
                let Some(part) = self
                    .topics
                    .get_mut(&topic)
                    .and_then(|t| t.partitions.get_mut(&partition))
                else {
                    return MetadataApplyResult::Error(
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown partition {topic}-{partition}"),
                    );
                };

                // Preserve true original OAR when updating an already-in-progress reassignment
                // by excluding previously uncompleted `adding_replicas`.
                let oar: Vec<NodeId> = part
                    .replicas
                    .iter()
                    .copied()
                    .filter(|id| !part.adding_replicas.contains(id))
                    .collect();
                if oar == new_replicas {
                    part.replicas = oar;
                    part.isr.retain(|id| part.replicas.contains(id));
                    part.adding_replicas.clear();
                    part.removing_replicas.clear();
                    return MetadataApplyResult::Ok;
                }

                // If every target replica is ALREADY in ISR (e.g. shrinking RF or reordering
                // among caught-up replicas), complete safely right away without losing data.
                if new_replicas.iter().all(|id| part.isr.contains(id)) {
                    part.replicas = new_replicas.clone();
                    part.isr.retain(|id| new_replicas.contains(id));
                    part.elr.retain(|id| new_replicas.contains(id));
                    if !new_replicas.contains(&part.leader) {
                        part.leader = new_replicas
                            .iter()
                            .copied()
                            .find(|id| active_ids.contains(id))
                            .unwrap_or(new_replicas[0]);
                        part.leader_epoch += 1;
                    }
                    part.adding_replicas.clear();
                    part.removing_replicas.clear();
                    return MetadataApplyResult::Ok;
                }

                // Phase 1 (KIP-455 safe reassignment): expand replicas to RAR U OAR, preserve
                // current leader & ISR, and let adding_replicas replicate & join ISR before
                // Phase 3 transfers leadership and removes old replicas.
                let adding: Vec<NodeId> = new_replicas
                    .iter()
                    .copied()
                    .filter(|id| !oar.contains(id))
                    .collect();
                let removing: Vec<NodeId> = oar
                    .iter()
                    .copied()
                    .filter(|id| !new_replicas.contains(id))
                    .collect();
                let mut union = new_replicas;
                for &old_id in &oar {
                    if !union.contains(&old_id) {
                        union.push(old_id);
                    }
                }
                part.replicas = union;
                part.adding_replicas = adding;
                part.removing_replicas = removing;
                MetadataApplyResult::Ok
            }
            MetadataCommand::CancelPartitionReassignment { topic, partition } => {
                let active_ids: BTreeSet<NodeId> =
                    self.active_brokers().iter().map(|b| b.node_id).collect();
                let Some(part) = self
                    .topics
                    .get_mut(&topic)
                    .and_then(|t| t.partitions.get_mut(&partition))
                else {
                    return MetadataApplyResult::Error(
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown partition {topic}-{partition}"),
                    );
                };
                if part.adding_replicas.is_empty() && part.removing_replicas.is_empty() {
                    return MetadataApplyResult::Error(
                        ErrorCode::NoReassignmentInProgress,
                        format!("no reassignment in progress for {topic}-{partition}"),
                    );
                }
                let adding: BTreeSet<NodeId> = part.adding_replicas.iter().copied().collect();
                part.replicas.retain(|id| !adding.contains(id));
                part.isr.retain(|id| part.replicas.contains(id));
                part.elr.retain(|id| part.replicas.contains(id));
                if !part.replicas.contains(&part.leader) {
                    part.leader = part
                        .isr
                        .iter()
                        .copied()
                        .find(|id| active_ids.contains(id))
                        .or_else(|| part.elr.iter().copied().find(|id| active_ids.contains(id)))
                        .unwrap_or(rk_common::NO_LEADER);
                    part.leader_epoch += 1;
                }
                part.adding_replicas.clear();
                part.removing_replicas.clear();
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpdateTopicConfigs {
                topic,
                updates,
                deletes,
            } => {
                let Some(t) = self.topics.get_mut(&topic) else {
                    return MetadataApplyResult::Error(
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown topic '{topic}'"),
                    );
                };
                for (k, v) in updates {
                    t.configs.insert(k, v);
                }
                for k in deletes {
                    t.configs.remove(&k);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpdateBrokerConfigs {
                node_id,
                updates,
                deletes,
            } => {
                let entry = self.broker_configs.entry(node_id).or_default();
                for (k, v) in updates {
                    entry.insert(k, v);
                }
                for k in deletes {
                    entry.remove(&k);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::CreateAcl(acl) => {
                if !self.acls.contains(&acl) {
                    self.acls.push(acl);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteAcls { filter } => {
                let mut removed = Vec::new();
                self.acls.retain(|a| {
                    if filter.matches(a) {
                        removed.push(a.clone());
                        false
                    } else {
                        true
                    }
                });
                MetadataApplyResult::AclsDeleted(removed)
            }
            MetadataCommand::UpsertScram { user, record } => {
                self.scram_credentials
                    .entry(user)
                    .or_default()
                    .insert(record.mechanism.clone(), record);
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteScram { user, mechanism } => {
                if let Some(mechs) = self.scram_credentials.get_mut(&user) {
                    mechs.remove(&mechanism);
                    if mechs.is_empty() {
                        self.scram_credentials.remove(&user);
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::AlterClientQuota { entry, remove } => {
                self.client_quotas.retain(|q| {
                    !(q.entity_type == entry.entity_type
                        && q.entity_name == entry.entity_name
                        && q.key == entry.key)
                });
                if !remove {
                    self.client_quotas.push(entry);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::CreateDelegationToken(tok) => {
                self.delegation_tokens.insert(tok.token_id.clone(), tok);
                MetadataApplyResult::Ok
            }
            MetadataCommand::RenewDelegationToken {
                token_id,
                new_expiry_ms,
            } => {
                if let Some(tok) = self.delegation_tokens.get_mut(&token_id) {
                    tok.expiry_timestamp_ms = new_expiry_ms.min(tok.max_timestamp_ms);
                    MetadataApplyResult::Ok
                } else {
                    MetadataApplyResult::Error(
                        ErrorCode::DelegationTokenNotFound,
                        format!("delegation token '{token_id}' not found"),
                    )
                }
            }
            MetadataCommand::ExpireDelegationToken { token_id } => {
                if self.delegation_tokens.remove(&token_id).is_some() {
                    MetadataApplyResult::Ok
                } else {
                    MetadataApplyResult::Error(
                        ErrorCode::DelegationTokenNotFound,
                        format!("delegation token '{token_id}' not found"),
                    )
                }
            }
            MetadataCommand::AllocateProducerIdBlock { block_size } => {
                let first = self.next_producer_id;
                let size = block_size.clamp(1, MAX_PRODUCER_ID_BLOCK);
                let Some(next) = self.next_producer_id.checked_add(size) else {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidRequest,
                        "producer id space exhausted".into(),
                    );
                };
                self.next_producer_id = next;
                MetadataApplyResult::ProducerIdBlock {
                    first_producer_id: first,
                    block_size: size,
                }
            }
            MetadataCommand::AddRemoteSegment(seg) => {
                let list = self
                    .remote_segments
                    .entry(seg.topic.clone())
                    .or_default()
                    .entry(seg.partition)
                    .or_default();
                if !list.iter().any(|s| s.base_offset == seg.base_offset) {
                    list.push(seg);
                    list.sort_by_key(|s| s.base_offset);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteRemoteSegment {
                topic,
                partition,
                segment_id,
            } => {
                if let Some(parts) = self.remote_segments.get_mut(&topic) {
                    if let Some(list) = parts.get_mut(&partition) {
                        list.retain(|s| s.segment_id != segment_id);
                        if list.is_empty() {
                            parts.remove(&partition);
                        }
                    }
                    if parts.is_empty() {
                        self.remote_segments.remove(&topic);
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::CommitGroupOffsets { group_id, offsets } => {
                let group_map = self.group_offsets.entry(group_id).or_default();
                for (tp, rec) in offsets {
                    group_map
                        .entry(tp.topic)
                        .or_default()
                        .insert(tp.partition, rec);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteGroupOffsets {
                group_id,
                partitions,
            } => {
                if let Some(group_map) = self.group_offsets.get_mut(&group_id) {
                    for tp in partitions {
                        if let Some(pmap) = group_map.get_mut(&tp.topic) {
                            pmap.remove(&tp.partition);
                            if pmap.is_empty() {
                                group_map.remove(&tp.topic);
                            }
                        }
                    }
                    if group_map.is_empty() {
                        self.group_offsets.remove(&group_id);
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteReplicatedGroup { group_id } => {
                self.group_offsets.remove(&group_id);
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpsertTransaction(txn) => {
                if txn.producer_id >= self.next_producer_id {
                    self.next_producer_id = txn.producer_id + 1;
                }
                self.transactions.insert(txn.transactional_id.clone(), txn);
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpsertSharePartitionState {
                group_id,
                topic,
                partition,
                state,
            } => {
                self.share_states
                    .entry(group_id)
                    .or_default()
                    .entry(topic)
                    .or_default()
                    .insert(partition, state);
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteSharePartitionState {
                group_id,
                topic,
                partition,
            } => {
                if let Some(tmap) = self.share_states.get_mut(&group_id) {
                    if let Some(pmap) = tmap.get_mut(&topic) {
                        pmap.remove(&partition);
                        if pmap.is_empty() {
                            tmap.remove(&topic);
                        }
                    }
                    if tmap.is_empty() {
                        self.share_states.remove(&group_id);
                    }
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::UnregisterBroker { node_id } => {
                let Some(b) = self.brokers.get(&node_id) else {
                    return MetadataApplyResult::Error(
                        ErrorCode::BrokerIdNotRegistered,
                        format!("broker {node_id} not registered"),
                    );
                };
                if !b.fenced {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidRequest,
                        format!("broker {node_id} is still active/unfenced; fence before unregistering"),
                    );
                }
                let still_assigned = self.topics.values().any(|t| {
                    t.partitions.values().any(|p| {
                        p.leader == node_id
                            || p.replicas.contains(&node_id)
                            || p.isr.contains(&node_id)
                            || p.elr.contains(&node_id)
                    })
                });
                if still_assigned {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidRequest,
                        format!("broker {node_id} still owns partition replicas; reassign partitions before unregistering"),
                    );
                }
                self.brokers.remove(&node_id);
                self.broker_configs.remove(&node_id);
                MetadataApplyResult::Ok
            }
            MetadataCommand::UnregisterController { controller_id } => {
                let Some(b) = self.brokers.get(&controller_id) else {
                    return MetadataApplyResult::Error(
                        ErrorCode::ControllerIdNotRegistered,
                        format!("controller {controller_id} not registered"),
                    );
                };
                if !b.fenced {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidRequest,
                        format!("controller {controller_id} is still active; remove/fence before unregistering"),
                    );
                }
                self.brokers.remove(&controller_id);
                self.broker_configs.remove(&controller_id);
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpsertStreamsGroup { group_id, payload } => {
                self.streams_groups.insert(group_id, payload);
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteStreamsGroup { group_id } => {
                self.streams_groups.remove(&group_id);
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpdateFeature { name, max_version } => {
                if name.is_empty() {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidRequest,
                        "feature name cannot be empty".into(),
                    );
                }
                if max_version <= 0 {
                    self.feature_versions.remove(&name);
                } else {
                    self.feature_versions.insert(name, max_version);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpdateGroupConfigs {
                group_id,
                updates,
                deletes,
            } => {
                let entry = self.group_configs.entry(group_id).or_default();
                for (k, v) in updates {
                    entry.insert(k, v);
                }
                for k in deletes {
                    entry.remove(&k);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpdateClientMetricsConfigs {
                resource_name,
                updates,
                deletes,
            } => {
                let entry = self
                    .client_metrics_configs
                    .entry(resource_name)
                    .or_default();
                for (k, v) in updates {
                    entry.insert(k, v);
                }
                for k in deletes {
                    entry.remove(&k);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpdateClusterBrokerConfigs { updates, deletes } => {
                for (k, v) in updates {
                    self.cluster_broker_configs.insert(k, v);
                }
                for k in deletes {
                    self.cluster_broker_configs.remove(&k);
                }
                MetadataApplyResult::Ok
            }
            MetadataCommand::ExpireTransactions { cutoff_ms } => {
                // Only prune terminal/empty transactions older than cutoff_ms; active Ongoing/Prepare*
                // transactions are handled by timeout abort / recovery loops.
                self.transactions.retain(|_, txn| {
                    matches!(txn.state_code, 1..=3) || txn.last_update_ms >= cutoff_ms
                });
                MetadataApplyResult::Ok
            }
            MetadataCommand::ExpireGroupOffsets { cutoff_ms } => {
                for gmap in self.group_offsets.values_mut() {
                    for pmap in gmap.values_mut() {
                        pmap.retain(|_, rec| rec.commit_timestamp_ms >= cutoff_ms);
                    }
                    gmap.retain(|_, pmap| !pmap.is_empty());
                }
                self.group_offsets.retain(|_, gmap| !gmap.is_empty());
                MetadataApplyResult::Ok
            }
            MetadataCommand::ExpireDelegationTokens { now_ms } => {
                self.delegation_tokens
                    .retain(|_, tok| tok.expiry_timestamp_ms > now_ms);
                MetadataApplyResult::Ok
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclFilter {
    pub resource_type: i8,
    pub resource_name: Option<String>,
    pub pattern_type: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission_type: i8,
}

impl AclFilter {
    /// Evaluates Apache Kafka KIP-290 `AclBindingFilter.matches(AclBinding)`.
    /// PatternType codes: 0=UNKNOWN, 1=ANY, 2=MATCH, 3=LITERAL, 4=PREFIXED.
    pub fn matches(&self, a: &AclBinding) -> bool {
        if self.resource_type != 1 && a.resource_type != self.resource_type {
            return false;
        }
        let pattern_matches = match self.pattern_type {
            1 => self
                .resource_name
                .as_ref()
                .is_none_or(|n| &a.resource_name == n),
            2 => match self.resource_name.as_deref() {
                None => true,
                Some(target) => match a.pattern_type {
                    3 => a.resource_name == "*" || a.resource_name == target,
                    4 => target.starts_with(&a.resource_name),
                    _ => false,
                },
            },
            3 | 4 => {
                a.pattern_type == self.pattern_type
                    && self
                        .resource_name
                        .as_ref()
                        .is_none_or(|n| &a.resource_name == n)
            }
            _ => false,
        };
        if !pattern_matches {
            return false;
        }
        self.principal.as_ref().is_none_or(|p| &a.principal == p)
            && self.host.as_ref().is_none_or(|h| &a.host == h)
            && (self.operation == 1 || a.operation == self.operation)
            && (self.permission_type == 1 || a.permission_type == self.permission_type)
    }
}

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

/// Lock-free hot-path metadata snapshot publisher backed by `ArcSwap`.
#[derive(Debug)]
pub struct MetadataCache {
    inner: ArcSwap<ClusterMetadata>,
    version_tx: watch::Sender<u64>,
}

impl MetadataCache {
    pub fn new(initial: ClusterMetadata) -> Arc<Self> {
        let ver = initial.metadata_version;
        let (version_tx, _) = watch::channel(ver);
        Arc::new(Self {
            inner: ArcSwap::from_pointee(initial),
            version_tx,
        })
    }

    pub fn load(&self) -> Arc<ClusterMetadata> {
        self.inner.load_full()
    }

    pub fn publish(&self, next: ClusterMetadata) {
        let ver = next.metadata_version;
        self.inner.store(Arc::new(next));
        let _ = self.version_tx.send(ver);
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version_tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broker(id: NodeId, rack: Option<&str>) -> BrokerInfo {
        BrokerInfo {
            node_id: id,
            host: format!("10.0.0.{id}"),
            port: 9092,
            cluster_addr: format!("10.0.0.{id}:9093"),
            rack: rack.map(ToString::to_string),
            epoch: 1,
            fenced: false,
            last_heartbeat_ms: 1000,
        }
    }

    #[test]
    fn rack_aware_topic_creation_failover_and_elr() {
        let mut meta = ClusterMetadata::new("cluster-test");
        meta.apply(MetadataCommand::RegisterBroker(broker(1, Some("az-a"))));
        meta.apply(MetadataCommand::RegisterBroker(broker(2, Some("az-b"))));
        meta.apply(MetadataCommand::RegisterBroker(broker(3, Some("az-c"))));

        let tid = Uuid::new_v4();
        let res = meta.apply(MetadataCommand::CreateTopic {
            name: "orders".into(),
            topic_id: tid,
            num_partitions: 3,
            replication_factor: 3,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        });
        assert_eq!(res, MetadataApplyResult::TopicCreated(tid));
        assert_eq!(meta.topic_by_id(&tid).unwrap().name, "orders");

        // All 3 replicas of partition 0 span distinct racks
        let p0 = &meta.topics["orders"].partitions[&0];
        let racks: BTreeSet<_> = p0
            .replicas
            .iter()
            .map(|id| meta.brokers[id].rack.clone())
            .collect();
        assert_eq!(racks.len(), 3);

        // Shrink ISR to leader only -> removed followers enter ELR (KIP-966)
        let leader = p0.leader;
        assert_eq!(
            meta.apply(MetadataCommand::AlterPartition {
                topic: "orders".into(),
                partition: 0,
                leader_epoch: 0,
                new_isr: vec![leader],
            }),
            MetadataApplyResult::Ok
        );
        assert_eq!(meta.topics["orders"].partitions[&0].elr.len(), 2);

        // Fence leader -> automatic ELR failover elects a clean leader with epoch+1!
        meta.apply(MetadataCommand::FenceBroker { node_id: leader });
        let after = &meta.topics["orders"].partitions[&0];
        assert_ne!(after.leader, leader);
        assert_ne!(after.leader, rk_common::NO_LEADER);
        assert_eq!(after.leader_epoch, 1);

        // Recover fenced broker via heartbeat, then expand partitions
        assert_eq!(
            meta.apply(MetadataCommand::BrokerHeartbeat {
                node_id: leader,
                now_ms: 2000,
            }),
            MetadataApplyResult::Ok
        );
        assert_eq!(
            meta.apply(MetadataCommand::CreatePartitions {
                topic: "orders".into(),
                new_total_count: 5,
                assignments: None,
            }),
            MetadataApplyResult::Ok
        );
        assert_eq!(meta.topics["orders"].partitions.len(), 5);

        // Preferred leader election, reassignment, broker config update, and error branches
        assert_eq!(
            meta.apply(MetadataCommand::ReassignPartition {
                topic: "orders".into(),
                partition: 0,
                new_replicas: vec![2, 3, 1],
            }),
            MetadataApplyResult::Ok
        );
        assert_eq!(meta.topics["orders"].partitions[&0].replicas, vec![2, 3, 1]);

        let _ = meta.apply(MetadataCommand::ElectLeader {
            topic: "orders".into(),
            partition: 0,
            preferred_only: true,
            allow_unclean: false,
        });
        let _ = meta.apply(MetadataCommand::ElectLeader {
            topic: "orders".into(),
            partition: 0,
            preferred_only: false,
            allow_unclean: true,
        });
        assert_eq!(
            meta.apply(MetadataCommand::UpdateBrokerConfigs {
                node_id: 1,
                updates: BTreeMap::from([("max.connections".into(), "8192".into())]),
                deletes: vec![],
            }),
            MetadataApplyResult::Ok
        );
        assert_eq!(meta.broker_configs[&1]["max.connections"], "8192");

        // Error validation branches
        assert!(matches!(
            meta.apply(MetadataCommand::CreateTopic {
                name: "..".into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 1,
                replication_factor: 1,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            }),
            MetadataApplyResult::Error(ErrorCode::InvalidTopicException, _)
        ));
        assert!(matches!(
            meta.apply(MetadataCommand::CreateTopic {
                name: "orders".into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 1,
                replication_factor: 1,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            }),
            MetadataApplyResult::Error(ErrorCode::TopicAlreadyExists, _)
        ));
        assert!(matches!(
            meta.apply(MetadataCommand::DeleteTopic {
                name: "nonexistent".into(),
            }),
            MetadataApplyResult::Error(ErrorCode::UnknownTopicOrPartition, _)
        ));
    }

    #[test]
    fn configs_acls_scram_quotas_tokens_and_pid_blocks() {
        let mut meta = ClusterMetadata::new("c1");
        meta.apply(MetadataCommand::RegisterBroker(broker(1, None)));
        meta.apply(MetadataCommand::CreateTopic {
            name: "t1".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 1,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        });

        meta.apply(MetadataCommand::UpdateTopicConfigs {
            topic: "t1".into(),
            updates: BTreeMap::from([("retention.ms".into(), "60000".into())]),
            deletes: vec![],
        });
        assert_eq!(meta.topics["t1"].configs["retention.ms"], "60000");

        let acl = AclBinding {
            resource_type: 2,
            resource_name: "t1".into(),
            pattern_type: 3,
            principal: "User:alice".into(),
            host: "*".into(),
            operation: 3,
            permission_type: 3,
        };
        meta.apply(MetadataCommand::CreateAcl(acl.clone()));
        assert_eq!(meta.acls.len(), 1);
        let del = meta.apply(MetadataCommand::DeleteAcls {
            filter: AclFilter {
                resource_type: 1,
                resource_name: None,
                pattern_type: 1,
                principal: Some("User:alice".into()),
                host: None,
                operation: 1,
                permission_type: 1,
            },
        });
        assert_eq!(del, MetadataApplyResult::AclsDeleted(vec![acl]));
        assert!(meta.acls.is_empty());

        meta.apply(MetadataCommand::UpsertScram {
            user: "alice".into(),
            record: ScramCredentialRecord {
                mechanism: "SCRAM-SHA-256".into(),
                iterations: 4096,
                salt: vec![1, 2, 3],
                stored_key: vec![4, 5],
                server_key: vec![6, 7],
            },
        });
        assert!(meta.scram_credentials["alice"].contains_key("SCRAM-SHA-256"));
        meta.apply(MetadataCommand::DeleteScram {
            user: "alice".into(),
            mechanism: "SCRAM-SHA-256".into(),
        });
        assert!(!meta.scram_credentials.contains_key("alice"));

        let q = ClientQuotaEntry {
            entity_type: "client-id".into(),
            entity_name: Some("c1".into()),
            key: "producer_byte_rate".into(),
            value_bits: 1024.0_f64.to_bits(),
        };
        meta.apply(MetadataCommand::AlterClientQuota {
            entry: q.clone(),
            remove: false,
        });
        assert_eq!(meta.client_quotas[0].value(), 1024.0);
        meta.apply(MetadataCommand::AlterClientQuota {
            entry: q,
            remove: true,
        });
        assert!(meta.client_quotas.is_empty());

        meta.apply(MetadataCommand::CreateDelegationToken(
            DelegationTokenRecord {
                token_id: "tok-1".into(),
                owner_principal_type: "User".into(),
                owner_principal_name: "alice".into(),
                requester_principal_type: Some("User".into()),
                requester_principal_name: Some("alice".into()),
                renewers: vec![],
                issue_timestamp_ms: 100,
                expiry_timestamp_ms: 200,
                max_timestamp_ms: 500,
                hmac: vec![9, 9],
            },
        ));
        meta.apply(MetadataCommand::RenewDelegationToken {
            token_id: "tok-1".into(),
            new_expiry_ms: 400,
        });
        assert_eq!(meta.delegation_tokens["tok-1"].expiry_timestamp_ms, 400);
        meta.apply(MetadataCommand::ExpireDelegationToken {
            token_id: "tok-1".into(),
        });
        assert!(meta.delegation_tokens.is_empty());

        let blk = meta.apply(MetadataCommand::AllocateProducerIdBlock { block_size: 1000 });
        assert_eq!(
            blk,
            MetadataApplyResult::ProducerIdBlock {
                first_producer_id: 1000,
                block_size: 1000
            }
        );

        let cache = MetadataCache::new(meta.clone());
        let rx = cache.subscribe();
        meta.apply(MetadataCommand::DeleteTopic { name: "t1".into() });
        cache.publish(meta.clone());
        assert!(rx.has_changed().unwrap());
        assert!(!cache.load().topics.contains_key("t1"));

        // Verify JSON persistence roundtrip for remote segments, group offsets & transactions
        meta.apply(MetadataCommand::AddRemoteSegment(RemoteSegmentMetadata {
            segment_id: "seg-1".into(),
            topic: "orders".into(),
            partition: 0,
            base_offset: 0,
            end_offset: 10,
            max_timestamp: 5000,
            size_bytes: 1024,
            object_key: "segments/orders-0/00000000000000000000-seg-1.log".into(),
            aborted_txns: Vec::new(),
        }));
        assert_eq!(
            meta.remote_segments_for(&TopicPartition::new("orders", 0))
                .unwrap()
                .len(),
            1
        );
        meta.apply(MetadataCommand::CommitGroupOffsets {
            group_id: "g-json".into(),
            offsets: vec![(
                TopicPartition::new("orders", 0),
                ReplicatedOffsetRecord {
                    offset: 42,
                    leader_epoch: 1,
                    metadata: Some("m".into()),
                    commit_timestamp_ms: 6000,
                },
            )],
        });
        meta.apply(MetadataCommand::UpsertTransaction(ReplicatedTxnRecord {
            transactional_id: "tx-json".into(),
            producer_id: 2001,
            producer_epoch: 0,
            txn_timeout_ms: 60_000,
            state_code: 1,
            partitions: vec![TopicPartition::new("orders", 0)],
            pending_group_offsets: BTreeMap::new(),
            txn_start_ms: 6000,
            last_update_ms: 6000,
        }));
        let json = serde_json::to_vec(&meta).expect("ClusterMetadata must serialize cleanly to JSON");
        let restored: ClusterMetadata = serde_json::from_slice(&json).unwrap();
        assert_eq!(restored, meta);
        meta.apply(MetadataCommand::DeleteGroupOffsets {
            group_id: "g-json".into(),
            partitions: vec![TopicPartition::new("orders", 0)],
        });
        meta.apply(MetadataCommand::DeleteReplicatedGroup {
            group_id: "g-json".into(),
        });
        meta.apply(MetadataCommand::DeleteRemoteSegment {
            topic: "orders".into(),
            partition: 0,
            segment_id: "seg-1".into(),
        });
        assert!(meta.remote_segments.is_empty());
    }

    #[test]
    fn metadata_enterprise_guards_elr_unfence_cancel_and_gc() {
        let mut meta = ClusterMetadata::new("c-ent");
        meta.apply(MetadataCommand::RegisterBroker(broker(1, None)));
        meta.apply(MetadataCommand::RegisterBroker(broker(2, None)));
        meta.apply(MetadataCommand::RegisterBroker(broker(3, None)));

        // Path traversal / invalid topic name rejected
        for bad in ["", ".", "..", "../etc", "a/b", "a b"] {
            assert!(matches!(
                meta.apply(MetadataCommand::CreateTopic {
                    name: bad.into(),
                    topic_id: Uuid::new_v4(),
                    num_partitions: 1,
                    replication_factor: 1,
                    manual_assignments: None,
                    configs: BTreeMap::new(),
                    is_internal: false,
                }),
                MetadataApplyResult::Error(ErrorCode::InvalidTopicException, _)
            ));
        }

        // Invalid manual assignment (unknown broker / duplicate replica) rejected
        assert!(matches!(
            meta.apply(MetadataCommand::CreateTopic {
                name: "bad-assign".into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 1,
                replication_factor: 2,
                manual_assignments: Some(BTreeMap::from([(0, vec![1, 1])])),
                configs: BTreeMap::new(),
                is_internal: false,
            }),
            MetadataApplyResult::Error(ErrorCode::InvalidReplicaAssignment, _)
        ));

        // Create RF=3 topic, shrink ISR to [leader], then expand back to >= 2 -> ELR must be cleared
        meta.apply(MetadataCommand::CreateTopic {
            name: "elr-t".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 3,
            manual_assignments: Some(BTreeMap::from([(0, vec![1, 2, 3])])),
            configs: BTreeMap::new(),
            is_internal: false,
        });
        assert_eq!(
            meta.apply(MetadataCommand::AlterPartition {
                topic: "elr-t".into(),
                partition: 0,
                leader_epoch: 0,
                new_isr: vec![1],
            }),
            MetadataApplyResult::Ok
        );
        assert_eq!(meta.topics["elr-t"].partitions[&0].elr, vec![2, 3]);
        assert_eq!(
            meta.apply(MetadataCommand::AlterPartition {
                topic: "elr-t".into(),
                partition: 0,
                leader_epoch: 0,
                new_isr: vec![1, 2],
            }),
            MetadataApplyResult::Ok
        );
        assert!(
            meta.topics["elr-t"].partitions[&0].elr.is_empty(),
            "KIP-966: ELR must clear once ISR recovers to >= 2"
        );

        // Single-replica topic: fencing leaves NO_LEADER, unfencing auto-recovers leader
        meta.apply(MetadataCommand::CreateTopic {
            name: "rf1-t".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 1,
            manual_assignments: Some(BTreeMap::from([(0, vec![3])])),
            configs: BTreeMap::new(),
            is_internal: false,
        });
        meta.apply(MetadataCommand::FenceBroker { node_id: 3 });
        assert_eq!(meta.topics["rf1-t"].partitions[&0].leader, rk_common::NO_LEADER);
        meta.apply(MetadataCommand::BrokerHeartbeat {
            node_id: 3,
            now_ms: 9000,
        });
        assert_eq!(meta.topics["rf1-t"].partitions[&0].leader, 3);

        // KIP-455 CancelPartitionReassignment re-elects leader if leader was in adding_replicas
        let p = meta.topics.get_mut("elr-t").unwrap().partitions.get_mut(&0).unwrap();
        p.replicas = vec![1, 2, 3];
        p.isr = vec![3, 1];
        p.leader = 3;
        p.adding_replicas = vec![3];
        p.removing_replicas = vec![2];
        assert_eq!(
            meta.apply(MetadataCommand::CancelPartitionReassignment {
                topic: "elr-t".into(),
                partition: 0,
            }),
            MetadataApplyResult::Ok
        );
        let p = &meta.topics["elr-t"].partitions[&0];
        assert_eq!(p.replicas, vec![1, 2]);
        assert_ne!(p.leader, 3, "cancelled adding replica must not remain leader");
        assert!(p.replicas.contains(&p.leader));

        // UnregisterBroker rejected while hosting replicas
        assert!(matches!(
            meta.apply(MetadataCommand::UnregisterBroker { node_id: 3 }),
            MetadataApplyResult::Error(ErrorCode::InvalidRequest, _)
        ));

        // GC commands clean up expired offsets, completed txns, and delegation tokens
        meta.apply(MetadataCommand::CommitGroupOffsets {
            group_id: "old-grp".into(),
            offsets: vec![(
                TopicPartition::new("elr-t", 0),
                ReplicatedOffsetRecord {
                    offset: 10,
                    leader_epoch: 0,
                    metadata: None,
                    commit_timestamp_ms: 100,
                },
            )],
        });
        meta.apply(MetadataCommand::ExpireGroupOffsets { cutoff_ms: 500 });
        assert!(meta.group_offsets.is_empty());

        meta.apply(MetadataCommand::UpsertTransaction(ReplicatedTxnRecord {
            transactional_id: "done-tx".into(),
            producer_id: 1001,
            producer_epoch: 0,
            txn_timeout_ms: 1000,
            state_code: 4, // CompleteCommit
            partitions: vec![],
            pending_group_offsets: BTreeMap::new(),
            txn_start_ms: 100,
            last_update_ms: 100,
        }));
        meta.apply(MetadataCommand::ExpireTransactions { cutoff_ms: 500 });
        assert!(meta.transactions.is_empty());

        meta.apply(MetadataCommand::CreateDelegationToken(
            DelegationTokenRecord {
                token_id: "exp-tok".into(),
                owner_principal_type: "User".into(),
                owner_principal_name: "u".into(),
                requester_principal_type: None,
                requester_principal_name: None,
                renewers: vec![],
                issue_timestamp_ms: 100,
                expiry_timestamp_ms: 200,
                max_timestamp_ms: 500,
                hmac: vec![1],
            },
        ));
        meta.apply(MetadataCommand::ExpireDelegationTokens { now_ms: 300 });
        assert!(meta.delegation_tokens.is_empty());
    }
}
