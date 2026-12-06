//! Deterministic `ClusterMetadata::apply` command router and shared state-transition helpers.

mod broker;
mod config;
mod partition;
mod runtime_state;
mod security;
mod topic;

use std::collections::BTreeSet;

use rk_common::{ErrorCode, NodeId, PartitionId};

use crate::command::{MetadataApplyResult, MetadataCommand};
use crate::model::{ClusterMetadata, PartitionMetadata};

impl ClusterMetadata {
    pub(super) fn partition_mut(
        &mut self,
        topic: &str,
        partition: PartitionId,
    ) -> Result<&mut PartitionMetadata, MetadataApplyResult> {
        self.topics
            .get_mut(topic)
            .and_then(|t| t.partitions.get_mut(&partition))
            .ok_or_else(|| {
                MetadataApplyResult::Error(
                    ErrorCode::UnknownTopicOrPartition,
                    format!("unknown partition {topic}-{partition}"),
                )
            })
    }

    pub(super) fn validate_active_unique_replicas(
        &self,
        replicas: &[NodeId],
        context: &str,
    ) -> Result<(), MetadataApplyResult> {
        if replicas.is_empty() {
            return Err(MetadataApplyResult::Error(
                ErrorCode::InvalidReplicaAssignment,
                format!("empty replica list for {context}"),
            ));
        }
        let mut uniq = BTreeSet::new();
        for &bid in replicas {
            if !self.brokers.get(&bid).is_some_and(|b| !b.fenced) {
                return Err(MetadataApplyResult::Error(
                    ErrorCode::InvalidReplicaAssignment,
                    format!("unknown or fenced broker id {bid} in {context}"),
                ));
            }
            if !uniq.insert(bid) {
                return Err(MetadataApplyResult::Error(
                    ErrorCode::InvalidReplicaAssignment,
                    format!("duplicate broker id {bid} in {context}"),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn promote_elr_leader(part: &mut PartitionMetadata, candidate: NodeId) {
        part.leader = candidate;
        part.leader_epoch += 1;
        if !part.isr.contains(&candidate) {
            part.isr.push(candidate);
        }
        part.elr.retain(|&id| id != candidate);
    }

    /// Applies a single deterministic Raft-committed metadata command.
    pub fn apply(&mut self, cmd: MetadataCommand) -> MetadataApplyResult {
        self.metadata_version += 1;
        match cmd {
            MetadataCommand::SetClusterId(cid) => {
                self.cluster_id = cid;
                MetadataApplyResult::Ok
            }
            MetadataCommand::RegisterBroker(info) => self.apply_register_broker(info),
            MetadataCommand::BrokerHeartbeat { node_id, now_ms } => {
                self.apply_broker_heartbeat(node_id, now_ms)
            }
            MetadataCommand::FenceBroker { node_id } => self.apply_fence_broker(node_id),
            MetadataCommand::UnregisterBroker { node_id } => self.apply_unregister_broker(node_id),
            MetadataCommand::UnregisterController { controller_id } => {
                self.apply_unregister_controller(controller_id)
            }
            MetadataCommand::CreateTopic {
                name,
                topic_id,
                num_partitions,
                replication_factor,
                manual_assignments,
                configs,
                is_internal,
            } => self.apply_create_topic(
                name,
                topic_id,
                num_partitions,
                replication_factor,
                manual_assignments,
                configs,
                is_internal,
            ),
            MetadataCommand::DeleteTopic { name } => self.apply_delete_topic(name),
            MetadataCommand::CreatePartitions {
                topic,
                new_total_count,
                assignments,
            } => self.apply_create_partitions(topic, new_total_count, assignments),
            MetadataCommand::AlterPartition {
                topic,
                partition,
                leader_epoch,
                new_isr,
            } => self.apply_alter_partition(topic, partition, leader_epoch, new_isr),
            MetadataCommand::ElectLeader {
                topic,
                partition,
                preferred_only,
                allow_unclean,
            } => self.apply_elect_leader(topic, partition, preferred_only, allow_unclean),
            MetadataCommand::ReassignPartition {
                topic,
                partition,
                new_replicas,
            } => self.apply_reassign_partition(topic, partition, new_replicas),
            MetadataCommand::CancelPartitionReassignment { topic, partition } => {
                self.apply_cancel_reassignment(topic, partition)
            }
            MetadataCommand::UpdateTopicConfigs {
                topic,
                updates,
                deletes,
            } => self.apply_update_topic_configs(topic, updates, deletes),
            MetadataCommand::UpdateBrokerConfigs {
                node_id,
                updates,
                deletes,
            } => self.apply_update_broker_configs(node_id, updates, deletes),
            MetadataCommand::UpdateGroupConfigs {
                group_id,
                updates,
                deletes,
            } => self.apply_update_group_configs(group_id, updates, deletes),
            MetadataCommand::UpdateClientMetricsConfigs {
                resource_name,
                updates,
                deletes,
            } => self.apply_update_client_metrics_configs(resource_name, updates, deletes),
            MetadataCommand::UpdateClusterBrokerConfigs { updates, deletes } => {
                self.apply_update_cluster_broker_configs(updates, deletes)
            }
            MetadataCommand::UpdateFeature { name, max_version } => {
                self.apply_update_feature(name, max_version)
            }
            MetadataCommand::CreateAcl(acl) => self.apply_create_acl(acl),
            MetadataCommand::DeleteAcls { filter } => self.apply_delete_acls(filter),
            MetadataCommand::UpsertScram { user, record } => self.apply_upsert_scram(user, record),
            MetadataCommand::DeleteScram { user, mechanism } => {
                self.apply_delete_scram(user, mechanism)
            }
            MetadataCommand::AlterClientQuota { entry, remove } => {
                self.apply_alter_client_quota(entry, remove)
            }
            MetadataCommand::CreateDelegationToken(tok) => self.apply_create_delegation_token(tok),
            MetadataCommand::RenewDelegationToken {
                token_id,
                new_expiry_ms,
            } => self.apply_renew_delegation_token(token_id, new_expiry_ms),
            MetadataCommand::ExpireDelegationToken { token_id } => {
                self.apply_expire_delegation_token(token_id)
            }
            MetadataCommand::ExpireDelegationTokens { now_ms } => {
                self.apply_expire_delegation_tokens(now_ms)
            }
            MetadataCommand::AllocateProducerIdBlock { block_size } => {
                self.apply_allocate_pid_block(block_size)
            }
            MetadataCommand::AddRemoteSegment(seg) => self.apply_add_remote_segment(seg),
            MetadataCommand::DeleteRemoteSegment {
                topic,
                partition,
                segment_id,
            } => self.apply_delete_remote_segment(topic, partition, segment_id),
            MetadataCommand::CommitGroupOffsets { group_id, offsets } => {
                self.apply_commit_group_offsets(group_id, offsets)
            }
            MetadataCommand::DeleteGroupOffsets {
                group_id,
                partitions,
            } => self.apply_delete_group_offsets(group_id, partitions),
            MetadataCommand::DeleteReplicatedGroup { group_id } => {
                self.group_offsets.remove(&group_id);
                MetadataApplyResult::Ok
            }
            MetadataCommand::UpsertTransaction(txn) => self.apply_upsert_transaction(txn),
            MetadataCommand::UpsertSharePartitionState {
                group_id,
                topic,
                partition,
                state,
            } => self.apply_upsert_share_state(group_id, topic, partition, state),
            MetadataCommand::DeleteSharePartitionState {
                group_id,
                topic,
                partition,
            } => self.apply_delete_share_state(group_id, topic, partition),
            MetadataCommand::UpsertStreamsGroup { group_id, payload } => {
                self.streams_groups.insert(group_id, payload);
                MetadataApplyResult::Ok
            }
            MetadataCommand::DeleteStreamsGroup { group_id } => {
                self.streams_groups.remove(&group_id);
                MetadataApplyResult::Ok
            }
            MetadataCommand::ExpireTransactions { cutoff_ms } => {
                self.apply_expire_transactions(cutoff_ms)
            }
            MetadataCommand::ExpireGroupOffsets { cutoff_ms } => {
                self.apply_expire_group_offsets(cutoff_ms)
            }
        }
    }
}
