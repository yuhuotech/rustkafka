use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use rk_broker::{BrokerInner, MetricsSnapshot};
use rk_common::{RkResult, TopicPartition};
use rk_metadata::{BrokerInfo, MetadataApplyResult, MetadataCommand};
use rk_protocol::decode_batch_records;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use uuid::Uuid;

const DASHBOARD_HTML: &str = include_str!("index.html");

#[derive(Debug, Serialize)]
pub struct OverviewResponse {
    pub cluster_id: String,
    pub node_id: i32,
    pub controller_id: i32,
    pub brokers: Vec<BrokerInfo>,
    pub metrics: MetricsSnapshot,
}

#[derive(Debug, Serialize)]
pub struct PartitionSummary {
    pub partition_id: i32,
    pub leader: i32,
    pub leader_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub elr: Vec<i32>,
    pub log_end_offset: i64,
    pub high_watermark: i64,
}

#[derive(Debug, Serialize)]
pub struct TopicSummary {
    pub name: String,
    pub topic_id: String,
    pub replication_factor: usize,
    pub total_messages: i64,
    pub partitions: Vec<PartitionSummary>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTopicBody {
    pub name: String,
    #[serde(default = "default_one")]
    pub num_partitions: i32,
    #[serde(default)]
    pub replication_factor: Option<i16>,
}

fn default_one() -> i32 {
    1
}

#[derive(Debug, Serialize)]
pub struct GroupSummary {
    pub group_id: String,
    pub protocol_type: String,
    pub state: String,
    pub group_type: String,
}

#[derive(Debug, Serialize)]
pub struct PreviewMessage {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: Option<String>,
}

pub struct AdminHttpServer {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl AdminHttpServer {
    pub async fn start(bind_addr: &str, broker: Arc<BrokerInner>) -> RkResult<Self> {
        let app = build_router(broker);
        let listener = TcpListener::bind(bind_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });
        Ok(Self {
            addr,
            shutdown_tx: Some(shutdown_tx),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

pub fn build_router(broker: Arc<BrokerInner>) -> Router {
    let mut r = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(prometheus_metrics))
        .route("/api/v1/overview", get(api_overview))
        .route("/api/v1/topics", get(api_list_topics))
        .route("/api/v1/topics", post(api_create_topic))
        .route("/api/v1/topics/{topic}/messages", get(api_preview_messages))
        .route("/api/v1/groups", get(api_list_groups));

    if broker.config.advanced.enable_web_ui {
        r = r.route("/", get(dashboard_index));
    }
    r.with_state(broker)
}

async fn dashboard_index() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn readyz(State(broker): State<Arc<BrokerInner>>) -> impl IntoResponse {
    let leader = broker.raft.current_leader_id().await;
    if leader.is_some() {
        (
            StatusCode::OK,
            Json(serde_json::json!({ "ready": true, "controller_leader": leader })),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "ready": false })),
        )
    }
}

async fn prometheus_metrics(State(broker): State<Arc<BrokerInner>>) -> impl IntoResponse {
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
        broker.memory_budget.allocated_bytes(),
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

async fn api_overview(State(broker): State<Arc<BrokerInner>>) -> Json<OverviewResponse> {
    let meta = broker.metadata_cache.load();
    let controller_id = broker
        .raft
        .current_leader_id()
        .await
        .unwrap_or(meta.controller_id);
    Json(OverviewResponse {
        cluster_id: meta.cluster_id.clone(),
        node_id: broker.config.node_id,
        controller_id,
        brokers: meta.brokers.values().cloned().collect(),
        metrics: broker.metrics.snapshot(
            broker.memory_budget.allocated_bytes(),
            broker.memory_budget.limit_bytes(),
        ),
    })
}

async fn api_list_topics(State(broker): State<Arc<BrokerInner>>) -> Json<Vec<TopicSummary>> {
    let meta = broker.metadata_cache.load();
    let mut out = Vec::new();
    for t in meta.topics.values() {
        let mut parts = Vec::new();
        let mut total_msgs = 0i64;
        let mut rf = 0usize;
        for p in t.partitions.values() {
            rf = rf.max(p.replicas.len());
            let tp = TopicPartition::new(&t.name, p.partition_id);
            let (leo, hw) = broker
                .storage
                .get_partition(&tp)
                .map(|l| {
                    let g = l.read();
                    (g.log_end_offset(), g.high_watermark())
                })
                .unwrap_or((0, 0));
            total_msgs += leo;
            parts.push(PartitionSummary {
                partition_id: p.partition_id,
                leader: p.leader,
                leader_epoch: p.leader_epoch,
                replicas: p.replicas.clone(),
                isr: p.isr.clone(),
                elr: p.elr.clone(),
                log_end_offset: leo,
                high_watermark: hw,
            });
        }
        out.push(TopicSummary {
            name: t.name.clone(),
            topic_id: t.topic_id.to_string(),
            replication_factor: rf,
            total_messages: total_msgs,
            partitions: parts,
        });
    }
    Json(out)
}

async fn api_create_topic(
    State(broker): State<Arc<BrokerInner>>,
    Json(body): Json<CreateTopicBody>,
) -> impl IntoResponse {
    let meta = broker.metadata_cache.load();
    let active = meta.active_brokers().len().max(1) as i16;
    let rf = body
        .replication_factor
        .unwrap_or_else(|| broker.config.defaults.replication_factor.min(active));
    let res = broker
        .raft
        .propose(MetadataCommand::CreateTopic {
            name: body.name.clone(),
            topic_id: Uuid::new_v4(),
            num_partitions: body.num_partitions.max(1),
            replication_factor: rf,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        })
        .await;
    match res {
        Ok(MetadataApplyResult::TopicCreated(id)) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "name": body.name, "topic_id": id.to_string() })),
        ),
        Ok(MetadataApplyResult::Error(code, msg)) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error_code": code.code(), "message": msg })),
        ),
        Ok(_) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "name": body.name })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn api_preview_messages(
    State(broker): State<Arc<BrokerInner>>,
    Path(topic): Path<String>,
) -> Json<Vec<PreviewMessage>> {
    let meta = broker.metadata_cache.load();
    let mut msgs = Vec::new();
    if let Some(tmeta) = meta.topics.get(&topic) {
        for &pid in tmeta.partitions.keys() {
            let tp = TopicPartition::new(&topic, pid);
            if let Some(log_arc) = broker.storage.get_partition(&tp) {
                let log = log_arc.read();
                let start = log.log_end_offset().saturating_sub(20).max(log.log_start_offset());
                if let Ok(fr) = log.read(start, 256 * 1024, false, false) {
                    for (_, frame) in fr.batches {
                        if let Ok((hdr, recs)) = decode_batch_records(&frame)
                            && !hdr.is_control()
                        {
                            for r in recs {
                                msgs.push(PreviewMessage {
                                    partition: pid,
                                    offset: hdr.base_offset + i64::from(r.offset_delta),
                                    timestamp: hdr.base_timestamp + r.timestamp_delta,
                                    key: r.key.map(|b| String::from_utf8_lossy(&b).into_owned()),
                                    value: r.value.map(|b| String::from_utf8_lossy(&b).into_owned()),
                                });
                            }
                        }
                    }
                }
            }
        }
    }
    Json(msgs)
}

async fn api_list_groups(State(broker): State<Arc<BrokerInner>>) -> Json<Vec<GroupSummary>> {
    let list = broker
        .group_coordinator
        .read()
        .list_groups()
        .into_iter()
        .map(|(group_id, protocol_type, state, group_type)| GroupSummary {
            group_id,
            protocol_type,
            state,
            group_type,
        })
        .collect();
    Json(list)
}

#[cfg(test)]
mod tests {
    use rk_broker::Broker;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    async fn http_get(addr: SocketAddr, path: &str) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.unwrap();
        resp
    }

    async fn http_post(addr: SocketAddr, path: &str, body: &str) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[tokio::test]
    async fn admin_http_endpoints_and_web_ui_serve_live_broker() {
        let broker = Broker::start_ephemeral().await.unwrap();
        let http = AdminHttpServer::start("127.0.0.1:0", Arc::clone(broker.inner()))
            .await
            .unwrap();

        let html = http_get(http.addr(), "/").await;
        assert!(html.contains("200 OK"));
        assert!(html.contains("RustKafka Console"));

        let health = http_get(http.addr(), "/healthz").await;
        assert!(health.contains("\"status\":\"ok\""));

        let ready = http_get(http.addr(), "/readyz").await;
        assert!(ready.contains("\"ready\":true"));

        // Create topic via REST API, append a real message, then verify topics list, preview, and Prometheus
        let created = http_post(
            http.addr(),
            "/api/v1/topics",
            r#"{"name":"ui-orders","num_partitions":2}"#,
        )
        .await;
        assert!(created.contains("201 Created"));

        // Duplicate topic returns 400
        let dup = http_post(
            http.addr(),
            "/api/v1/topics",
            r#"{"name":"ui-orders","num_partitions":2}"#,
        )
        .await;
        assert!(dup.contains("400 Bad Request"));

        let tp = TopicPartition::new("ui-orders", 0);
        let log = broker.inner().storage.get_or_create_partition(&tp).unwrap();
        let mut rb = rk_protocol::RecordBatchBuilder::new(0, 1_700_000_000_000);
        rb.push_record(
            Some(bytes::Bytes::from_static(b"k-ui")),
            Some(bytes::Bytes::from_static(b"hello-dashboard")),
        );
        log.write()
            .append_raw(rb.build().unwrap(), 0, 1_700_000_000_000, true)
            .unwrap();

        let preview = http_get(http.addr(), "/api/v1/topics/ui-orders/messages").await;
        assert!(preview.contains("hello-dashboard"));

        let prom = http_get(http.addr(), "/metrics").await;
        assert!(prom.contains("rustkafka_requests_total"));
        assert!(prom.contains("rustkafka_topics 1"));

        let overview = http_get(http.addr(), "/api/v1/overview").await;
        assert!(overview.contains("\"node_id\":1"));

        let topics = http_get(http.addr(), "/api/v1/topics").await;
        assert!(topics.contains("ui-orders"));

        let groups = http_get(http.addr(), "/api/v1/groups").await;
        assert!(groups.contains("200 OK"));

        http.shutdown();
        broker.shutdown().await.unwrap();
    }
}
