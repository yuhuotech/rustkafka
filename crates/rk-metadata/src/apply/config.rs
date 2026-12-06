//! Dynamic topic, broker, group, client-metrics configuration and cluster feature handlers.

use std::collections::BTreeMap;

use rk_common::{ErrorCode, NodeId};

use crate::command::MetadataApplyResult;
use crate::model::ClusterMetadata;

fn apply_config_mutation(
    target: &mut BTreeMap<String, String>,
    updates: BTreeMap<String, String>,
    deletes: Vec<String>,
) {
    for (k, v) in updates {
        target.insert(k, v);
    }
    for k in deletes {
        target.remove(&k);
    }
}

impl ClusterMetadata {
    pub(super) fn apply_update_topic_configs(
        &mut self,
        topic: String,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    ) -> MetadataApplyResult {
        let Some(t) = self.topics.get_mut(&topic) else {
            return MetadataApplyResult::Error(
                ErrorCode::UnknownTopicOrPartition,
                format!("unknown topic '{topic}'"),
            );
        };
        apply_config_mutation(&mut t.configs, updates, deletes);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_update_broker_configs(
        &mut self,
        node_id: NodeId,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    ) -> MetadataApplyResult {
        let entry = self.broker_configs.entry(node_id).or_default();
        apply_config_mutation(entry, updates, deletes);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_update_group_configs(
        &mut self,
        group_id: String,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    ) -> MetadataApplyResult {
        let entry = self.group_configs.entry(group_id).or_default();
        apply_config_mutation(entry, updates, deletes);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_update_client_metrics_configs(
        &mut self,
        resource_name: String,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    ) -> MetadataApplyResult {
        let entry = self
            .client_metrics_configs
            .entry(resource_name)
            .or_default();
        apply_config_mutation(entry, updates, deletes);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_update_cluster_broker_configs(
        &mut self,
        updates: BTreeMap<String, String>,
        deletes: Vec<String>,
    ) -> MetadataApplyResult {
        apply_config_mutation(&mut self.cluster_broker_configs, updates, deletes);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_update_feature(
        &mut self,
        name: String,
        max_version: i16,
    ) -> MetadataApplyResult {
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
}
