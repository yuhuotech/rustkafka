//! Controlled graceful-shutdown partition leadership transfer planning.

use std::collections::BTreeSet;

use rk_common::{NodeId, TopicPartition};
use rk_metadata::ClusterMetadata;

/// Plans controlled leadership transfers away from a broker prior to graceful shutdown.
pub fn plan_controlled_shutdown_transfers(
    meta: &ClusterMetadata,
    shutting_down_node: NodeId,
) -> Vec<(TopicPartition, NodeId)> {
    let active_others: BTreeSet<NodeId> = meta
        .active_brokers()
        .into_iter()
        .map(|b| b.node_id)
        .filter(|&id| id != shutting_down_node)
        .collect();
    let mut plan = Vec::new();
    for topic in meta.topics.values() {
        for part in topic.partitions.values() {
            if part.leader == shutting_down_node {
                let next_leader = part
                    .isr
                    .iter()
                    .find(|id| active_others.contains(id))
                    .or_else(|| part.elr.iter().find(|id| active_others.contains(id)))
                    .copied();
                if let Some(target) = next_leader {
                    plan.push((TopicPartition::new(&topic.name, part.partition_id), target));
                }
            }
        }
    }
    plan
}
