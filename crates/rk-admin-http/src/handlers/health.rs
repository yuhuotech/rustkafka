use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse};
use rk_broker::BrokerInner;

const DASHBOARD_HTML: &str = include_str!("../index.html");
const FAVICON_SVG: &str = include_str!("../logo.svg");

pub(crate) async fn dashboard_index() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

pub(crate) async fn favicon_svg() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")],
        FAVICON_SVG,
    )
}

pub(crate) async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok" }))
}

pub(crate) async fn readyz(State(broker): State<Arc<BrokerInner>>) -> impl IntoResponse {
    let leader = broker.raft.current_leader_id().await;
    let meta = broker.metadata_cache.load();
    let self_entry = meta.brokers.get(&broker.config.node_id);
    let self_registered = self_entry.is_some();
    let self_fenced = self_entry.is_some_and(|b| b.fenced);
    let storage_healthy = broker.storage.has_healthy_data_dir();
    let offline_partitions = broker.storage.offline_partitions();
    let ready = leader.is_some()
        && self_registered
        && !self_fenced
        && storage_healthy
        && offline_partitions.is_empty();

    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(serde_json::json!({
            "ready": ready,
            "controller_leader": leader,
            "registered": self_registered,
            "fenced": self_fenced,
            "storage_healthy": storage_healthy,
            "offline_partitions": offline_partitions.len(),
        })),
    )
}

pub(crate) async fn prometheus_metrics(
    State(broker): State<Arc<BrokerInner>>,
) -> impl IntoResponse {
    let meta = broker.metadata_cache.load();
    let topic_count = meta.topics.len();
    let mut part_count = 0usize;
    let mut urp = 0usize;
    for t in meta.topics.values() {
        for p in t.partitions.values() {
            part_count += 1;
            if p.isr.len() < p.replicas.len() {
                urp += 1;
            }
        }
    }
    let body = broker.metrics.render_prometheus(
        broker.reported_memory_allocated_bytes(),
        broker.memory_budget.limit_bytes(),
        topic_count,
        part_count,
        urp,
    );
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}
