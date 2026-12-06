//! Topic creation, deletion (with cascading cleanup), and partition expansion handlers.

use std::collections::BTreeMap;

use rk_common::{ErrorCode, NodeId, PartitionId, TopicId};

use crate::command::MetadataApplyResult;
use crate::model::{
    ClusterMetadata, MAX_TOPIC_PARTITIONS, PartitionMetadata, TopicMetadata, is_valid_topic_name,
};

impl ClusterMetadata {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_create_topic(
        &mut self,
        name: String,
        topic_id: TopicId,
        num_partitions: i32,
        replication_factor: i16,
        manual_assignments: Option<BTreeMap<PartitionId, Vec<NodeId>>>,
        configs: BTreeMap<String, String>,
        is_internal: bool,
    ) -> MetadataApplyResult {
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
                if let Err(err) = self
                    .validate_active_unique_replicas(replicas, &format!("partition {expected_pid}"))
                {
                    return err;
                }
            }
            manual
        } else {
            if num_partitions <= 0 || num_partitions > MAX_TOPIC_PARTITIONS {
                return MetadataApplyResult::Error(
                    ErrorCode::InvalidPartitions,
                    format!(
                        "invalid num_partitions {num_partitions} (must be 1..={MAX_TOPIC_PARTITIONS})"
                    ),
                );
            }
            match self.assign_replicas_rack_aware(num_partitions, replication_factor) {
                Ok(a) => a,
                Err(e) => return MetadataApplyResult::Error(e.to_error_code(), e.to_string()),
            }
        };

        let partitions = assignments
            .into_iter()
            .map(|(pid, replicas)| (pid, PartitionMetadata::initial(pid, replicas)))
            .collect();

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

    pub(super) fn apply_delete_topic(&mut self, name: String) -> MetadataApplyResult {
        let Some(removed) = self.topics.remove(&name) else {
            return MetadataApplyResult::Error(
                ErrorCode::UnknownTopicOrPartition,
                format!("unknown topic '{name}'"),
            );
        };
        self.topic_id_to_name.remove(&removed.topic_id);
        // Purge topic-scoped remote segments, committed offsets, share states, and txns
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
    }

    pub(super) fn apply_create_partitions(
        &mut self,
        topic: String,
        new_total_count: i32,
        assignments: Option<Vec<Vec<NodeId>>>,
    ) -> MetadataApplyResult {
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
                let pid = current_count + idx as i32;
                if replicas.len() != rf as usize {
                    return MetadataApplyResult::Error(
                        ErrorCode::InvalidReplicaAssignment,
                        format!(
                            "assignment for partition {pid} has {} replicas, expected {rf}",
                            replicas.len()
                        ),
                    );
                }
                if let Err(err) =
                    self.validate_active_unique_replicas(&replicas, "partition assignment")
                {
                    return err;
                }
                map.insert(pid, replicas);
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
                t.partitions
                    .insert(pid, PartitionMetadata::initial(pid, replicas));
            }
        }
        MetadataApplyResult::Ok
    }
}
