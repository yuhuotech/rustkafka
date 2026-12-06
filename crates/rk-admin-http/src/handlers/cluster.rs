use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use rk_broker::BrokerInner;
use rk_common::TopicPartition;

use crate::dto::OverviewResponse;

pub(crate) async fn api_overview(State(broker): State<Arc<BrokerInner>>) -> Json<OverviewResponse> {
    let meta = broker.metadata_cache.load();
    let controller_id = broker
        .raft
        .current_leader_id()
        .await
        .unwrap_or(meta.controller_id);

    let topic_count = meta.topics.len();
    let mut partition_count = 0usize;
    let mut urp = 0usize;
    let mut total_messages = 0i64;
    let mut total_storage_bytes = 0u64;

    for t in meta.topics.values() {
        for p in t.partitions.values() {
            partition_count += 1;
            if p.isr.len() < p.replicas.len() {
                urp += 1;
            }
            let tp = TopicPartition::new(&t.name, p.partition_id);
            if let Some(l) = broker.storage.get_partition(&tp) {
                let g = l.read();
                total_messages += g.log_end_offset().saturating_sub(g.log_start_offset());
                total_storage_bytes += g.total_size_bytes();
            }
        }
    }

    let active_txns_count = broker.txn_coordinator.read().list().len();
    let share_groups_count = broker.share_coordinator.read().list_group_ids().len();

    let now_ms = broker.clock.now_ms();
    let brokers = meta
        .brokers
        .values()
        .cloned()
        .map(|mut b| {
            if b.node_id == broker.config.node_id && !b.fenced {
                b.last_heartbeat_ms = now_ms;
            }
            b
        })
        .collect();

    Json(OverviewResponse {
        version: env!("CARGO_PKG_VERSION").to_string(),
        mode: format!("{:?}", broker.config.mode),
        flush_policy: format!("{:?}", broker.config.advanced.flush_policy),
        listen_addr: broker.config.listen_addr.clone(),
        cluster_addr: broker.config.cluster_addr.clone(),
        http_addr: broker.config.http_addr.clone(),
        cluster_id: meta.cluster_id.clone(),
        node_id: broker.config.node_id,
        controller_id,
        topic_count,
        partition_count,
        under_replicated_partitions: urp,
        total_messages,
        total_storage_bytes,
        active_txns_count,
        share_groups_count,
        brokers,
        metrics: broker.metrics.snapshot(
            broker.reported_memory_allocated_bytes(),
            broker.memory_budget.limit_bytes(),
        ),
    })
}

pub(crate) async fn api_runtime_config(
    State(broker): State<Arc<BrokerInner>>,
) -> Json<serde_json::Value> {
    let redacted = broker.config.redacted();
    Json(serde_json::to_value(redacted).unwrap_or_else(|_| serde_json::json!({})))
}
