use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{ConnectInfo, Extension, Path, Query, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine;
use bytes::Bytes;
use rk_broker::{BrokerInner, MetricsSnapshot};
use rk_common::{RkResult, TopicPartition};
use rk_config::AuthMode;
use rk_metadata::{BrokerInfo, MAX_TOPIC_PARTITIONS, MetadataApplyResult, MetadataCommand};
use rk_protocol::{Record, RecordBatchBuilder, RecordHeader, decode_batch_records};
use rk_security::{
    OP_ALTER, OP_DESCRIBE, OP_READ, RESOURCE_CLUSTER, RESOURCE_TOPIC, build_scram_credential,
    constant_time_token_eq,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Debug, Clone)]
struct AdminCaller {
    principal: String,
    peer_host: String,
}

const DASHBOARD_HTML: &str = include_str!("index.html");
const FAVICON_SVG: &str = include_str!("logo.svg");

#[derive(Debug, Serialize)]
pub struct OverviewResponse {
    pub version: String,
    pub mode: String,
    pub flush_policy: String,
    pub listen_addr: String,
    pub cluster_addr: String,
    pub http_addr: String,
    pub cluster_id: String,
    pub node_id: i32,
    pub controller_id: i32,
    pub topic_count: usize,
    pub partition_count: usize,
    pub under_replicated_partitions: usize,
    pub total_messages: i64,
    pub total_storage_bytes: u64,
    pub active_txns_count: usize,
    pub share_groups_count: usize,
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
    pub log_start_offset: i64,
    pub log_end_offset: i64,
    pub high_watermark: i64,
    pub size_bytes: u64,
    pub segment_count: usize,
}

#[derive(Debug, Serialize)]
pub struct TopicSummary {
    pub name: String,
    pub topic_id: String,
    pub is_internal: bool,
    pub replication_factor: usize,
    pub total_messages: i64,
    pub size_bytes: u64,
    pub configs: BTreeMap<String, String>,
    pub partitions: Vec<PartitionSummary>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTopicBody {
    pub name: String,
    #[serde(default = "default_one")]
    pub num_partitions: i32,
    #[serde(default)]
    pub replication_factor: Option<i16>,
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
pub struct ScalePartitionsBody {
    pub new_total_count: i32,
}

fn default_one() -> i32 {
    1
}

#[derive(Debug, Serialize)]
pub struct GroupMemberSummary {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub instance_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct GroupOffsetSummary {
    pub topic: String,
    pub partition: i32,
    pub committed_offset: i64,
    pub log_end_offset: i64,
    pub lag: i64,
}

#[derive(Debug, Serialize)]
pub struct GroupSummary {
    pub group_id: String,
    pub protocol_type: String,
    pub state: String,
    pub group_type: String,
    pub member_count: usize,
    pub total_lag: i64,
    pub members: Vec<GroupMemberSummary>,
    pub offsets: Vec<GroupOffsetSummary>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MessageHeaderDto {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PreviewMessage {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: Vec<MessageHeaderDto>,
    pub size_bytes: usize,
}

#[derive(Debug, Deserialize)]
pub struct MessagesQuery {
    pub partition: Option<i32>,
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    pub search: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ProduceMessageBody {
    pub partition: Option<i32>,
    pub key: Option<String>,
    pub value: Option<String>,
    #[serde(default)]
    pub headers: Vec<MessageHeaderDto>,
}

#[derive(Debug, Serialize)]
pub struct TxnSummary {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub state: String,
    pub partitions_count: usize,
    pub txn_timeout_ms: i32,
    pub last_update_ms: i64,
}

#[derive(Debug, Serialize)]
pub struct ShareGroupSummary {
    pub group_id: String,
    pub state: String,
    pub member_count: usize,
    pub group_epoch: i32,
}

#[derive(Debug, Serialize)]
pub struct TransactionsResponse {
    pub transactions: Vec<TxnSummary>,
    pub share_groups: Vec<ShareGroupSummary>,
}

pub struct AdminHttpServer {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_handle: Option<JoinHandle<()>>,
}

impl AdminHttpServer {
    pub async fn start(bind_addr: &str, broker: Arc<BrokerInner>) -> RkResult<Self> {
        let app = build_router(broker);
        let listener = TcpListener::bind(bind_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });
        Ok(Self {
            addr,
            shutdown_tx: Some(shutdown_tx),
            server_handle: Some(server_handle),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Triggers graceful shutdown synchronously (non-blocking).
    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }

    /// Triggers graceful shutdown and waits for in-flight HTTP requests to drain (up to 5s).
    pub async fn shutdown_async(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.server_handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }
    }
}

pub fn build_router(broker: Arc<BrokerInner>) -> Router {
    let mut r = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(prometheus_metrics));

    let expose_api =
        broker.config.advanced.enable_web_ui || broker.config.security.admin_http_token.is_some();
    if expose_api {
        let api_routes = Router::new()
            .route("/api/v1/overview", get(api_overview))
            .route("/api/v1/topics", get(api_list_topics).post(api_create_topic))
            .route("/api/v1/topics/{topic}", delete(api_delete_topic))
            .route(
                "/api/v1/topics/{topic}/partitions",
                post(api_scale_partitions),
            )
            .route(
                "/api/v1/topics/{topic}/messages",
                get(api_preview_messages).post(api_produce_message),
            )
            .route("/api/v1/groups", get(api_list_groups))
            .route("/api/v1/transactions", get(api_list_transactions))
            .route("/api/v1/config", get(api_runtime_config))
            .route_layer(middleware::from_fn_with_state(
                Arc::clone(&broker),
                require_admin_auth,
            ));
        r = r.merge(api_routes);
    }

    if broker.config.advanced.enable_web_ui {
        r = r
            .route("/", get(dashboard_index))
            .route("/favicon.svg", get(favicon_svg));
    }
    r.layer(middleware::from_fn(add_security_headers))
        .with_state(broker)
}

async fn add_security_headers(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'",
        ),
    );
    resp
}

async fn require_admin_auth(
    State(broker): State<Arc<BrokerInner>>,
    mut req: Request,
    next: Next,
) -> Response {
    let peer_host = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip().to_string())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let sec = &broker.config.security;
    let is_sensitive = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    ) || req.uri().path().ends_with("/messages")
        || req.uri().path() == "/api/v1/config";
    let auth_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    // 1. Bearer token check when `security.admin_http_token` is configured.
    if let Some(expected_token) = &sec.admin_http_token {
        if let Some(bearer) = auth_header.as_deref().and_then(|h| h.strip_prefix("Bearer "))
            && constant_time_token_eq(bearer.as_bytes(), expected_token.as_bytes())
        {
            let principal = sec
                .super_users
                .first()
                .cloned()
                .unwrap_or_else(|| "User:admin".to_string());
            req.extensions_mut().insert(AdminCaller {
                principal,
                peer_host,
            });
            return next.run(req).await;
        }
        // Also allow Basic super-user / ACL-authorized user if provided.
        if let Some(res) =
            verify_basic_admin(&broker, auth_header.as_deref(), &peer_host, is_sensitive)
        {
            match res {
                Ok(principal) => {
                    req.extensions_mut().insert(AdminCaller {
                        principal,
                        peer_host,
                    });
                    return next.run(req).await;
                }
                Err(status) => {
                    return (
                        status,
                        Json(serde_json::json!({ "error": "admin authorization failed" })),
                    )
                        .into_response();
                }
            }
        }
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer realm=\"rustkafka-admin\"")],
            Json(serde_json::json!({ "error": "missing or invalid admin bearer token" })),
        )
            .into_response();
    }

    // 2. When broker security (SASL auth or ACLs) is enabled, require authenticated Basic
    //    credentials authorized on Cluster (OP_ALTER for mutations/messages/config, OP_DESCRIBE otherwise).
    if sec.auth != AuthMode::None || sec.acl_enabled {
        match verify_basic_admin(&broker, auth_header.as_deref(), &peer_host, is_sensitive) {
            Some(Ok(principal)) => {
                req.extensions_mut().insert(AdminCaller {
                    principal,
                    peer_host,
                });
                return next.run(req).await;
            }
            Some(Err(StatusCode::FORBIDDEN)) => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(serde_json::json!({ "error": "principal lacks cluster admin permission" })),
                )
                    .into_response();
            }
            _ => {
                return (
                    StatusCode::UNAUTHORIZED,
                    [(header::WWW_AUTHENTICATE, "Basic realm=\"rustkafka-admin\"")],
                    Json(serde_json::json!({ "error": "admin authentication required when broker security is enabled" })),
                )
                    .into_response();
            }
        }
    }

    // 3. No auth configured: reject ALL /api/v1/* routes if bound non-loopback
    //    (health probes /healthz, /readyz, /metrics remain accessible outside api_routes).
    if let Ok(bind_addr) = broker.config.http_addr.parse::<SocketAddr>()
        && !bind_addr.ip().is_loopback()
    {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "admin HTTP /api/v1/* routes require security.admin_http_token or SASL auth when http_addr is non-loopback"
            })),
        )
            .into_response();
    }

    req.extensions_mut().insert(AdminCaller {
        principal: "User:ANONYMOUS".to_string(),
        peer_host,
    });
    next.run(req).await
}

fn verify_basic_admin(
    broker: &BrokerInner,
    auth_header: Option<&str>,
    peer_host: &str,
    is_sensitive: bool,
) -> Option<Result<String, StatusCode>> {
    let b64 = auth_header?.strip_prefix("Basic ")?;
    let decoded = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    let creds = String::from_utf8(decoded).ok()?;
    let (user, pass) = creds.split_once(':')?;

    let meta = broker.metadata_cache.load();
    let mut password_valid = false;
    if let Some(expected) = broker.config.security.static_users.get(user) {
        password_valid = constant_time_token_eq(pass.as_bytes(), expected.as_bytes());
    } else if let Some(scram_map) = meta.scram_credentials.get(user) {
        // Support SCRAM-provisioned users over HTTP Basic auth by verifying PBKDF2 StoredKey.
        for rec in scram_map.values() {
            let sha512 = rec.mechanism == "SCRAM-SHA-512";
            let derived = build_scram_credential(pass, rec.salt.clone(), rec.iterations, sha512);
            if constant_time_token_eq(&derived.stored_key, &rec.stored_key) {
                password_valid = true;
                break;
            }
        }
    }
    if !password_valid {
        return Some(Err(StatusCode::UNAUTHORIZED));
    }

    let principal = format!("User:{user}");
    let op = if is_sensitive { OP_ALTER } else { OP_DESCRIBE };
    let allowed = if broker.config.security.acl_enabled {
        broker
            .authorizer
            .is_allowed(&principal, peer_host, RESOURCE_CLUSTER, "kafka-cluster", op, &meta.acls)
    } else {
        broker
            .config
            .security
            .super_users
            .iter()
            .any(|s| s == &principal)
    };
    if allowed {
        Some(Ok(principal))
    } else {
        Some(Err(StatusCode::FORBIDDEN))
    }
}

async fn dashboard_index() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn favicon_svg() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")], FAVICON_SVG)
}

async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn readyz(State(broker): State<Arc<BrokerInner>>) -> impl IntoResponse {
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

    if ready {
        (
            StatusCode::OK,
            Json(serde_json::json!({
                "ready": true,
                "controller_leader": leader,
                "registered": true,
                "fenced": false,
                "storage_healthy": true,
                "offline_partitions": 0,
            })),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "ready": false,
                "controller_leader": leader,
                "registered": self_registered,
                "fenced": self_fenced,
                "storage_healthy": storage_healthy,
                "offline_partitions": offline_partitions.len(),
            })),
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

async fn api_overview(State(broker): State<Arc<BrokerInner>>) -> Json<OverviewResponse> {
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

async fn api_list_topics(State(broker): State<Arc<BrokerInner>>) -> Json<Vec<TopicSummary>> {
    let meta = broker.metadata_cache.load();
    let mut out = Vec::new();
    for t in meta.topics.values() {
        let mut parts = Vec::new();
        let mut total_msgs = 0i64;
        let mut total_bytes = 0u64;
        let mut rf = 0usize;
        for p in t.partitions.values() {
            rf = rf.max(p.replicas.len());
            let tp = TopicPartition::new(&t.name, p.partition_id);
            let (lso, leo, hw, size_bytes, segment_count) = broker
                .storage
                .get_partition(&tp)
                .map(|l| {
                    let g = l.read();
                    (
                        g.log_start_offset(),
                        g.log_end_offset(),
                        g.high_watermark(),
                        g.total_size_bytes(),
                        g.segment_count(),
                    )
                })
                .unwrap_or((0, 0, 0, 0, 0));
            total_msgs += leo.saturating_sub(lso);
            total_bytes += size_bytes;
            parts.push(PartitionSummary {
                partition_id: p.partition_id,
                leader: p.leader,
                leader_epoch: p.leader_epoch,
                replicas: p.replicas.clone(),
                isr: p.isr.clone(),
                elr: p.elr.clone(),
                log_start_offset: lso,
                log_end_offset: leo,
                high_watermark: hw,
                size_bytes,
                segment_count,
            });
        }
        out.push(TopicSummary {
            name: t.name.clone(),
            topic_id: t.topic_id.to_string(),
            is_internal: t.is_internal,
            replication_factor: rf,
            total_messages: total_msgs,
            size_bytes: total_bytes,
            configs: t.configs.clone(),
            partitions: parts,
        });
    }
    Json(out)
}

async fn api_create_topic(
    State(broker): State<Arc<BrokerInner>>,
    Json(body): Json<CreateTopicBody>,
) -> impl IntoResponse {
    let name = body.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "topic name must not be empty" })),
        );
    }
    if !(1..=MAX_TOPIC_PARTITIONS).contains(&body.num_partitions) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!("num_partitions must be in 1..={MAX_TOPIC_PARTITIONS}")
            })),
        );
    }
    let meta = broker.metadata_cache.load();
    let active = meta.active_brokers().len().max(1) as i16;
    let rf = match body.replication_factor {
        Some(req_rf) => {
            if req_rf <= 0 || req_rf > active {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!("replication_factor {req_rf} must be in 1..={active}")
                    })),
                );
            }
            req_rf
        }
        None => broker.config.defaults.replication_factor.min(active).max(1),
    };
    let res = broker
        .raft
        .propose(MetadataCommand::CreateTopic {
            name: name.clone(),
            topic_id: Uuid::new_v4(),
            num_partitions: body.num_partitions,
            replication_factor: rf,
            manual_assignments: None,
            configs: body.configs,
            is_internal: false,
        })
        .await;
    match res {
        Ok(MetadataApplyResult::TopicCreated(id)) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "name": name, "topic_id": id.to_string() })),
        ),
        Ok(MetadataApplyResult::Error(code, msg)) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error_code": code.code(), "message": msg })),
        ),
        Ok(_) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "name": name })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn api_delete_topic(
    State(broker): State<Arc<BrokerInner>>,
    Path(topic): Path<String>,
) -> impl IntoResponse {
    let part_ids: Vec<i32> = broker
        .metadata_cache
        .load()
        .topics
        .get(&topic)
        .map(|t| t.partitions.keys().copied().collect())
        .unwrap_or_default();

    match broker
        .raft
        .propose(MetadataCommand::DeleteTopic {
            name: topic.clone(),
        })
        .await
    {
        Ok(MetadataApplyResult::Ok) => {
            for pid in part_ids {
                let _ = broker
                    .storage
                    .delete_partition(&TopicPartition::new(&topic, pid));
            }
            (
                StatusCode::OK,
                Json(serde_json::json!({ "deleted": topic })),
            )
        }
        Ok(MetadataApplyResult::Error(code, msg)) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error_code": code.code(), "message": msg })),
        ),
        Ok(_) => (
            StatusCode::OK,
            Json(serde_json::json!({ "deleted": topic })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn api_scale_partitions(
    State(broker): State<Arc<BrokerInner>>,
    Path(topic): Path<String>,
    Json(body): Json<ScalePartitionsBody>,
) -> impl IntoResponse {
    match broker
        .raft
        .propose(MetadataCommand::CreatePartitions {
            topic: topic.clone(),
            new_total_count: body.new_total_count,
            assignments: None,
        })
        .await
    {
        Ok(MetadataApplyResult::Ok) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "topic": topic,
                "new_total_count": body.new_total_count
            })),
        ),
        Ok(MetadataApplyResult::Error(code, msg)) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error_code": code.code(), "message": msg })),
        ),
        Ok(_) => (
            StatusCode::OK,
            Json(serde_json::json!({ "topic": topic })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn api_preview_messages(
    State(broker): State<Arc<BrokerInner>>,
    Extension(caller): Extension<AdminCaller>,
    Path(topic): Path<String>,
    Query(query): Query<MessagesQuery>,
) -> Response {
    let meta = broker.metadata_cache.load();
    if !broker.authorizer.is_allowed(
        &caller.principal,
        &caller.peer_host,
        RESOURCE_TOPIC,
        &topic,
        OP_READ,
        &meta.acls,
    ) {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "error": "not authorized to read topic messages" })),
        )
            .into_response();
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let search_lower = query
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    let mut msgs = Vec::new();
    if let Some(tmeta) = meta.topics.get(&topic) {
        let part_ids: Vec<i32> = match query.partition {
            Some(pid) if tmeta.partitions.contains_key(&pid) => vec![pid],
            Some(_) => Vec::new(),
            None => tmeta.partitions.keys().copied().collect(),
        };
        let per_part = if part_ids.len() == 1 {
            limit as i64
        } else {
            ((limit / part_ids.len().max(1)).max(15)) as i64
        };
        for pid in part_ids {
            let tp = TopicPartition::new(&topic, pid);
            if let Some(log_arc) = broker.storage.get_partition(&tp) {
                let log = log_arc.read();
                let log_start = log.log_start_offset();
                // Enforce read_committed isolation (LSO upper bound) so uncommitted / aborted
                // transactional records are never exposed in the Admin Web UI.
                let visible_end = log.last_stable_offset();
                if visible_end <= log_start {
                    continue;
                }
                let start = match query.offset {
                    Some(req_off) => req_off.clamp(log_start, visible_end),
                    None => visible_end.saturating_sub(per_part).max(log_start),
                };
                if let Ok(fr) = log.read(start, 1024 * 1024, true, false) {
                    let mut aborted_ranges: HashMap<i64, Vec<(i64, i64)>> = HashMap::new();
                    for at in &fr.aborted_txns {
                        aborted_ranges
                            .entry(at.producer_id)
                            .or_default()
                            .push((at.first_offset, at.last_offset));
                    }
                    for (_, frame) in fr.batches {
                        if let Ok((hdr, recs)) = decode_batch_records(&frame)
                            && !hdr.is_control()
                        {
                            if hdr.is_transactional()
                                && aborted_ranges.get(&hdr.producer_id).is_some_and(|ranges| {
                                    ranges.iter().any(|&(lo, hi)| {
                                        hdr.base_offset >= lo && hdr.base_offset <= hi
                                    })
                                })
                            {
                                continue;
                            }
                            for r in recs {
                                let off = hdr.base_offset + i64::from(r.offset_delta);
                                if off < start || off >= visible_end {
                                    continue;
                                }
                                let key_len = r.key.as_ref().map_or(0, Bytes::len);
                                let val_len = r.value.as_ref().map_or(0, Bytes::len);
                                let key = r.key.map(|b| String::from_utf8_lossy(&b).into_owned());
                                let value =
                                    r.value.map(|b| String::from_utf8_lossy(&b).into_owned());
                                if let Some(ref needle) = search_lower {
                                    let hit_k = key
                                        .as_deref()
                                        .is_some_and(|s| s.to_ascii_lowercase().contains(needle));
                                    let hit_v = value
                                        .as_deref()
                                        .is_some_and(|s| s.to_ascii_lowercase().contains(needle));
                                    if !hit_k && !hit_v {
                                        continue;
                                    }
                                }
                                let headers = r
                                    .headers
                                    .into_iter()
                                    .map(|h| MessageHeaderDto {
                                        key: h.key,
                                        value: h
                                            .value
                                            .map(|b| String::from_utf8_lossy(&b).into_owned()),
                                    })
                                    .collect();
                                msgs.push(PreviewMessage {
                                    partition: pid,
                                    offset: off,
                                    timestamp: hdr.base_timestamp + r.timestamp_delta,
                                    key,
                                    value,
                                    headers,
                                    size_bytes: key_len + val_len,
                                });
                            }
                        }
                    }
                }
            }
        }
    }
    msgs.sort_by(|a, b| {
        b.timestamp
            .cmp(&a.timestamp)
            .then_with(|| b.offset.cmp(&a.offset))
    });
    msgs.truncate(limit);
    Json(msgs).into_response()
}

async fn api_produce_message(
    State(broker): State<Arc<BrokerInner>>,
    Extension(caller): Extension<AdminCaller>,
    Path(topic): Path<String>,
    Json(body): Json<ProduceMessageBody>,
) -> impl IntoResponse {
    let meta = broker.metadata_cache.load();
    let Some(tmeta) = meta.topics.get(&topic) else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("topic '{topic}' not found") })),
        );
    };
    if tmeta.partitions.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "topic has no partitions" })),
        );
    }

    let pid = match body.partition {
        Some(p) if tmeta.partitions.contains_key(&p) => p,
        Some(p) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": format!("partition {p} not found") })),
            );
        }
        None => {
            if let Some(ref k) = body.key {
                let mut h: u32 = 2166136261;
                for b in k.as_bytes() {
                    h ^= u32::from(*b);
                    h = h.wrapping_mul(16777619);
                }
                (h as usize % tmeta.partitions.len()) as i32
            } else {
                0
            }
        }
    };

    let now_ms = broker.clock.now_ms();
    let mut rb = RecordBatchBuilder::new(0, now_ms);
    let rec = Record {
        offset_delta: 0,
        timestamp_delta: 0,
        key: body.key.map(Bytes::from),
        value: body.value.map(Bytes::from),
        headers: body
            .headers
            .into_iter()
            .filter(|h| !h.key.is_empty())
            .map(|h| RecordHeader {
                key: h.key,
                value: h.value.map(Bytes::from),
            })
            .collect(),
    };
    rb.push_full_record(rec);
    let raw = match rb.build() {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e.to_string() })),
            );
        }
    };

    // Route through the full Broker produce contract with the authenticated HTTP caller's real
    // principal and IP (enforcing Topic WRITE ACL, local leader replication & minISR check, or
    // Kafka RPC forward to the true partition leader).
    match broker
        .produce_single_record_as(&caller.principal, &caller.peer_host, &topic, pid, raw)
        .await
    {
        Ok(base_offset) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "topic": topic,
                "partition": pid,
                "offset": base_offset,
                "timestamp": now_ms
            })),
        ),
        Err(e) => {
            let status = match e.to_error_code() {
                rk_common::ErrorCode::TopicAuthorizationFailed
                | rk_common::ErrorCode::ClusterAuthorizationFailed => StatusCode::FORBIDDEN,
                rk_common::ErrorCode::UnknownTopicOrPartition => StatusCode::NOT_FOUND,
                rk_common::ErrorCode::NotLeaderOrFollower
                | rk_common::ErrorCode::LeaderNotAvailable
                | rk_common::ErrorCode::NotEnoughReplicas
                | rk_common::ErrorCode::NotEnoughReplicasAfterAppend => {
                    StatusCode::SERVICE_UNAVAILABLE
                }
                rk_common::ErrorCode::MessageTooLarge | rk_common::ErrorCode::InvalidRequest => {
                    StatusCode::BAD_REQUEST
                }
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (
                status,
                Json(serde_json::json!({
                    "error": e.to_string(),
                    "error_code": e.to_error_code().code(),
                })),
            )
        }
    }
}

async fn api_list_groups(State(broker): State<Arc<BrokerInner>>) -> Json<Vec<GroupSummary>> {
    let gc = broker.group_coordinator.read();
    let list = gc
        .list_groups()
        .into_iter()
        .map(|(group_id, protocol_type, state, group_type)| {
            let mut members = Vec::new();
            let mut offsets = Vec::new();
            let mut total_lag = 0i64;

            if group_type == "consumer" {
                if let Some(g) = gc.describe_kip848_group(&group_id) {
                    for m in g.members.values() {
                        members.push(GroupMemberSummary {
                            member_id: m.member_id.clone(),
                            client_id: m.client_id.clone(),
                            client_host: m.client_host.clone(),
                            instance_id: m.instance_id.clone(),
                        });
                    }
                    for (tp, co) in &g.offsets {
                        let leo = broker
                            .storage
                            .get_partition(tp)
                            .map(|l| l.read().log_end_offset())
                            .unwrap_or(co.offset);
                        let lag = (leo - co.offset).max(0);
                        total_lag += lag;
                        offsets.push(GroupOffsetSummary {
                            topic: tp.topic.clone(),
                            partition: tp.partition,
                            committed_offset: co.offset,
                            log_end_offset: leo,
                            lag,
                        });
                    }
                }
            } else if let Some(g) = gc.describe_classic_group(&group_id) {
                for m in g.members.values() {
                    members.push(GroupMemberSummary {
                        member_id: m.member_id.clone(),
                        client_id: m.client_id.clone(),
                        client_host: m.client_host.clone(),
                        instance_id: m.group_instance_id.clone(),
                    });
                }
                for (tp, co) in &g.offsets {
                    let leo = broker
                        .storage
                        .get_partition(tp)
                        .map(|l| l.read().log_end_offset())
                        .unwrap_or(co.offset);
                    let lag = (leo - co.offset).max(0);
                    total_lag += lag;
                    offsets.push(GroupOffsetSummary {
                        topic: tp.topic.clone(),
                        partition: tp.partition,
                        committed_offset: co.offset,
                        log_end_offset: leo,
                        lag,
                    });
                }
            }

            GroupSummary {
                group_id,
                protocol_type,
                state,
                group_type,
                member_count: members.len(),
                total_lag,
                members,
                offsets,
            }
        })
        .collect();
    Json(list)
}

async fn api_list_transactions(
    State(broker): State<Arc<BrokerInner>>,
) -> Json<TransactionsResponse> {
    let transactions = broker
        .txn_coordinator
        .read()
        .list()
        .into_iter()
        .map(|t| TxnSummary {
            transactional_id: t.transactional_id.clone(),
            producer_id: t.producer_id,
            producer_epoch: t.producer_epoch,
            state: t.state.as_kafka_str().to_string(),
            partitions_count: t.partitions.len(),
            txn_timeout_ms: t.txn_timeout_ms,
            last_update_ms: t.last_update_ms,
        })
        .collect();

    let sc = broker.share_coordinator.read();
    let share_groups = sc
        .list_group_ids()
        .into_iter()
        .filter_map(|gid| {
            sc.describe_group(&gid).map(|g| ShareGroupSummary {
                group_id: gid,
                state: g.state_str().to_string(),
                member_count: g.members.len(),
                group_epoch: g.group_epoch,
            })
        })
        .collect();

    Json(TransactionsResponse {
        transactions,
        share_groups,
    })
}

fn redact_url_userinfo(url: &str) -> String {
    if let Some((scheme, rest)) = url.split_once("://") {
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some((_, host_part)) = authority.rsplit_once('@') {
            return format!("{scheme}://***@{host_part}{}", &rest[authority_end..]);
        }
    }
    url.to_string()
}

async fn api_runtime_config(State(broker): State<Arc<BrokerInner>>) -> Json<serde_json::Value> {
    let mut cfg = broker.config.clone();
    // Redact sensitive credentials and embedded URL userinfo before returning config to the Web UI
    for v in cfg.security.static_users.values_mut() {
        *v = "***".to_string();
    }
    if cfg.security.oauth_shared_secret.is_some() {
        cfg.security.oauth_shared_secret = Some("***".to_string());
    }
    if let Some(ref url) = cfg.security.oauth_jwks_endpoint_url {
        cfg.security.oauth_jwks_endpoint_url = Some(redact_url_userinfo(url));
    }
    if cfg.security.admin_http_token.is_some() {
        cfg.security.admin_http_token = Some("***".to_string());
    }
    if cfg.security.inter_broker_password.is_some() {
        cfg.security.inter_broker_password = Some("***".to_string());
    }
    if cfg.security.cluster_auth_token.is_some() {
        cfg.security.cluster_auth_token = Some("***".to_string());
    }
    if cfg.tiered_storage.s3_access_key.is_some() {
        cfg.tiered_storage.s3_access_key = Some("***".to_string());
    }
    if cfg.tiered_storage.s3_secret_key.is_some() {
        cfg.tiered_storage.s3_secret_key = Some("***".to_string());
    }
    if let Some(ref ep) = cfg.tiered_storage.s3_endpoint {
        cfg.tiered_storage.s3_endpoint = Some(redact_url_userinfo(ep));
    }
    Json(serde_json::to_value(cfg).unwrap_or_else(|_| serde_json::json!({})))
}

#[cfg(test)]
mod tests {
    use rk_broker::Broker;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    async fn http_request(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let req = match body {
            Some(b) => format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                b.len()
            ),
            None => format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            ),
        };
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

        let html = http_request(http.addr(), "GET", "/", None).await;
        assert!(html.contains("200 OK"));
        assert!(html.contains("RustKafka Console"));

        let icon = http_request(http.addr(), "GET", "/favicon.svg", None).await;
        assert!(icon.contains("200 OK"));
        assert!(icon.contains("image/svg+xml"));

        let health = http_request(http.addr(), "GET", "/healthz", None).await;
        assert!(health.contains("\"status\":\"ok\""));

        let ready = http_request(http.addr(), "GET", "/readyz", None).await;
        assert!(ready.contains("\"ready\":true"));

        // Create topic via REST API, verify duplicate returns 400
        let created = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(r#"{"name":"ui-orders","num_partitions":2}"#),
        )
        .await;
        assert!(created.contains("201 Created"));

        let dup = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(r#"{"name":"ui-orders","num_partitions":2}"#),
        )
        .await;
        assert!(dup.contains("400 Bad Request"));

        // Scale partitions 2 -> 4
        let scaled = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics/ui-orders/partitions",
            Some(r#"{"new_total_count":4}"#),
        )
        .await;
        assert!(scaled.contains("200 OK"));

        // Produce message with headers directly via Admin HTTP API
        let produced = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics/ui-orders/messages",
            Some(r#"{"partition":0,"key":"k-ui","value":"hello-dashboard","headers":[{"key":"source","value":"web-ui"}]}"#),
        )
        .await;
        assert!(produced.contains("201 Created"));
        assert!(produced.contains("\"offset\":0"));

        // Preview & search messages
        let preview = http_request(
            http.addr(),
            "GET",
            "/api/v1/topics/ui-orders/messages?partition=0&search=dashboard",
            None,
        )
        .await;
        assert!(preview.contains("hello-dashboard"));
        assert!(preview.contains("web-ui"));

        let prom = http_request(http.addr(), "GET", "/metrics", None).await;
        assert!(prom.contains("rustkafka_requests_total"));
        assert!(prom.contains("rustkafka_topics 1"));

        let overview = http_request(http.addr(), "GET", "/api/v1/overview", None).await;
        assert!(overview.contains("\"node_id\":1"));
        assert!(overview.contains("\"partition_count\":4"));

        let topics = http_request(http.addr(), "GET", "/api/v1/topics", None).await;
        assert!(topics.contains("ui-orders"));

        let groups = http_request(http.addr(), "GET", "/api/v1/groups", None).await;
        assert!(groups.contains("200 OK"));

        let txns = http_request(http.addr(), "GET", "/api/v1/transactions", None).await;
        assert!(txns.contains("\"transactions\":[]"));

        let cfg = http_request(http.addr(), "GET", "/api/v1/config", None).await;
        assert!(cfg.contains("18080") || cfg.contains("http_addr"));

        // Delete topic
        let del = http_request(http.addr(), "DELETE", "/api/v1/topics/ui-orders", None).await;
        assert!(del.contains("200 OK"));

        http.shutdown();
        broker.shutdown().await.unwrap();
    }

    async fn http_request_with_auth(
        addr: SocketAddr,
        method: &str,
        path: &str,
        auth: Option<&str>,
        body: Option<&str>,
    ) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let auth_hdr = auth
            .map(|a| format!("Authorization: {a}\r\n"))
            .unwrap_or_default();
        let req = match body {
            Some(b) => format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_hdr}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                b.len()
            ),
            None => format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_hdr}Connection: close\r\n\r\n"
            ),
        };
        s.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[tokio::test]
    async fn admin_http_enforces_token_auth_web_ui_boundary_and_redaction() {
        // 1. Disabling Web UI without admin_http_token disables /api/v1/* while keeping probes
        let mut cfg_no_ui = rk_config::Config::ephemeral();
        cfg_no_ui.advanced.enable_web_ui = false;
        let b1 = Broker::start(cfg_no_ui).await.unwrap();
        let h1 = AdminHttpServer::start("127.0.0.1:0", Arc::clone(b1.inner()))
            .await
            .unwrap();
        assert!(http_request(h1.addr(), "GET", "/readyz", None).await.contains("200 OK"));
        assert!(http_request(h1.addr(), "GET", "/", None).await.contains("404"));
        assert!(
            http_request(
                h1.addr(),
                "POST",
                "/api/v1/topics",
                Some(r#"{"name":"blocked","num_partitions":1}"#),
            )
            .await
            .contains("404")
        );
        h1.shutdown();
        b1.shutdown().await.unwrap();

        // 2. With admin_http_token configured, anonymous access is rejected with 401 and has no side effects
        let mut cfg_tok = rk_config::Config::ephemeral();
        cfg_tok.security.admin_http_token = Some("super-secret-admin-token".into());
        let b2 = Broker::start(cfg_tok).await.unwrap();
        let h2 = AdminHttpServer::start("127.0.0.1:0", Arc::clone(b2.inner()))
            .await
            .unwrap();

        let unauth = http_request_with_auth(
            h2.addr(),
            "POST",
            "/api/v1/topics",
            None,
            Some(r#"{"name":"should-not-exist","num_partitions":1}"#),
        )
        .await;
        assert!(unauth.contains("401 Unauthorized"));
        assert!(!b2.inner().metadata_cache.load().topics.contains_key("should-not-exist"));

        let authed = http_request_with_auth(
            h2.addr(),
            "POST",
            "/api/v1/topics",
            Some("Bearer super-secret-admin-token"),
            Some(r#"{"name":"authorized-topic","num_partitions":1}"#),
        )
        .await;
        assert!(authed.contains("201 Created"));

        let cfg_resp = http_request_with_auth(
            h2.addr(),
            "GET",
            "/api/v1/config",
            Some("Bearer super-secret-admin-token"),
            None,
        )
        .await;
        assert!(cfg_resp.contains("200 OK"));
        assert!(!cfg_resp.contains("super-secret-admin-token"));
        assert!(cfg_resp.contains("\"admin_http_token\":\"***\""));

        h2.shutdown();
        b2.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn admin_http_produce_on_non_leader_forwards_to_true_leader() {
        let base = std::env::temp_dir().join(format!("rk-admin-http-test-{}", Uuid::new_v4()));
        let d1 = base.join("n1");
        let d2 = base.join("n2");
        std::fs::create_dir_all(&d1).unwrap();
        std::fs::create_dir_all(&d2).unwrap();
        let mut cfg1 = rk_config::Config::standalone();
        cfg1.mode = rk_config::RunMode::Cluster;
        cfg1.node_id = 1;
        cfg1.listen_addr = "127.0.0.1:0".into();
        cfg1.cluster_addr = "127.0.0.1:0".into();
        cfg1.http_addr = "127.0.0.1:0".into();
        cfg1.advertise_host = "127.0.0.1".into();
        cfg1.data_dirs = vec![d1];
        let b1 = Broker::start(cfg1).await.unwrap();
        let seed = b1.cluster_addr().to_string();

        let mut cfg2 = rk_config::Config::standalone();
        cfg2.mode = rk_config::RunMode::Cluster;
        cfg2.node_id = 2;
        cfg2.listen_addr = "127.0.0.1:0".into();
        cfg2.cluster_addr = "127.0.0.1:0".into();
        cfg2.http_addr = "127.0.0.1:0".into();
        cfg2.advertise_host = "127.0.0.1".into();
        cfg2.data_dirs = vec![d2];
        cfg2.seed_nodes = vec![seed];
        let b2 = Broker::start(cfg2).await.unwrap();

        // Create RF=1 topic pinned strictly to node 1 as leader/only replica
        let mut manual = BTreeMap::new();
        manual.insert(0, vec![1]);
        b1.inner()
            .raft
            .propose(MetadataCommand::CreateTopic {
                name: "http-routed".into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 1,
                replication_factor: 1,
                manual_assignments: Some(manual),
                configs: BTreeMap::new(),
                is_internal: false,
            })
            .await
            .unwrap();

        // Wait until node 2 observes the topic metadata
        for _ in 0..40 {
            if b2
                .inner()
                .metadata_cache
                .load()
                .topics
                .contains_key("http-routed")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        // Start Admin HTTP on non-leader / non-replica node 2 and POST a message to partition 0
        let h2 = AdminHttpServer::start("127.0.0.1:0", Arc::clone(b2.inner()))
            .await
            .unwrap();
        let resp = http_request_with_auth(
            h2.addr(),
            "POST",
            "/api/v1/topics/http-routed/messages",
            None,
            Some(r#"{"partition":0,"key":"k1","value":"via-node2-http"}"#),
        )
        .await;
        assert!(resp.contains("201 Created"), "got: {resp}");
        assert!(resp.contains("\"offset\":0"), "got: {resp}");

        let tp = TopicPartition::new("http-routed", 0);
        // Node 2 must NOT have written a phantom local partition log
        assert!(b2.inner().storage.get_partition(&tp).is_none());
        // Node 1 (the true leader) MUST hold the committed record at offset 0
        let leader_log = b1.inner().storage.get_partition(&tp).expect("leader log must exist");
        assert_eq!(leader_log.read().log_end_offset(), 1);
        assert_eq!(leader_log.read().high_watermark(), 1);

        h2.shutdown();
        b2.shutdown().await.unwrap();
        b1.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn overview_reports_resident_cache_memory_and_refreshes_local_heartbeat() {
        let broker = Broker::start(rk_config::Config::ephemeral()).await.unwrap();
        let http = AdminHttpServer::start("127.0.0.1:0", Arc::clone(broker.inner()))
            .await
            .unwrap();

        let _ = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(r#"{"name":"mem-hb-topic","num_partitions":1}"#),
        )
        .await;
        let post = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics/mem-hb-topic/messages",
            Some(r#"{"partition":0,"key":"k","value":"resident-hot-tail-payload-check"}"#),
        )
        .await;
        assert!(post.contains("201 Created"), "got: {post}");

        let ov1_raw = http_request(http.addr(), "GET", "/api/v1/overview", None).await;
        let ov1_body = ov1_raw.split("\r\n\r\n").nth(1).unwrap();
        let ov1: serde_json::Value = serde_json::from_str(ov1_body).unwrap();
        let mem1 = ov1["metrics"]["memory_allocated_bytes"].as_u64().unwrap();
        let hb1 = ov1["brokers"][0]["last_heartbeat_ms"].as_i64().unwrap();
        assert!(
            mem1 > 0,
            "memory_allocated_bytes should include resident hot-tail cache, got {mem1}"
        );

        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        let ov2_raw = http_request(http.addr(), "GET", "/api/v1/overview", None).await;
        let ov2_body = ov2_raw.split("\r\n\r\n").nth(1).unwrap();
        let ov2: serde_json::Value = serde_json::from_str(ov2_body).unwrap();
        let hb2 = ov2["brokers"][0]["last_heartbeat_ms"].as_i64().unwrap();
        assert!(
            hb2 > hb1,
            "local standalone broker last_heartbeat_ms should refresh (hb1={hb1}, hb2={hb2})"
        );

        let prom = http_request(http.addr(), "GET", "/metrics", None).await;
        assert!(prom.contains(&format!("rustkafka_memory_allocated_bytes {mem1}")));

        http.shutdown_async().await;
        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn admin_http_enterprise_security_headers_acl_ip_deny_scram_and_redaction() {
        let mut cfg = rk_config::Config::ephemeral();
        cfg.security.auth = AuthMode::Scram;
        cfg.security.acl_enabled = true;
        cfg.security.super_users = vec!["User:admin".into()];
        cfg.security.static_users.insert("admin".into(), "adminpw".into());
        cfg.tiered_storage.s3_access_key = Some("AKIAEXAMPLEKEY".into());
        cfg.tiered_storage.s3_secret_key = Some("SECRETEXAMPLE".into());
        cfg.tiered_storage.s3_endpoint = Some("https://user:pass@s3.internal:9000".into());
        let broker = Broker::start(cfg).await.unwrap();

        // Provision a SCRAM user "ops" with Cluster DESCRIBE + ALTER, Topic READ denied on 127.0.0.1
        let scram_cred = rk_security::build_scram_credential("opspw", b"0123456789abcdef".to_vec(), 4096, false);
        broker
            .inner()
            .raft
            .propose(MetadataCommand::UpsertScram {
                user: "ops".into(),
                record: scram_cred,
            })
            .await
            .unwrap();
        for op in [OP_DESCRIBE, OP_ALTER] {
            broker
                .inner()
                .raft
                .propose(MetadataCommand::CreateAcl(rk_metadata::AclBinding {
                    resource_type: RESOURCE_CLUSTER,
                    resource_name: "kafka-cluster".into(),
                    pattern_type: rk_security::PATTERN_LITERAL,
                    principal: "User:ops".into(),
                    host: "*".into(),
                    operation: op,
                    permission_type: rk_security::PERM_ALLOW,
                }))
                .await
                .unwrap();
        }
        // Explicitly DENY User:ops from 127.0.0.1 on Topic "secret-t" READ & WRITE
        broker
            .inner()
            .raft
            .propose(MetadataCommand::CreateAcl(rk_metadata::AclBinding {
                resource_type: RESOURCE_TOPIC,
                resource_name: "secret-t".into(),
                pattern_type: rk_security::PATTERN_LITERAL,
                principal: "User:ops".into(),
                host: "127.0.0.1".into(),
                operation: rk_security::OP_ALL,
                permission_type: rk_security::PERM_DENY,
            }))
            .await
            .unwrap();

        let http = AdminHttpServer::start("127.0.0.1:0", Arc::clone(broker.inner()))
            .await
            .unwrap();

        // 1. Security headers + zero dynamic inline onclick XSS templates in index.html
        let html = http_request(http.addr(), "GET", "/", None).await;
        assert!(html.contains("x-content-type-options: nosniff"));
        assert!(html.contains("x-frame-options: DENY"));
        assert!(html.contains("content-security-policy:"));
        assert!(!DASHBOARD_HTML.contains("onclick=\"openTopicDetail('${"));
        assert!(!DASHBOARD_HTML.contains("onclick=\"toggleGroupExpand('${"));

        // 2. SCRAM user Basic auth works on /api/v1/overview & /api/v1/config (with s3_access_key & URL userinfo redacted)
        let ops_basic = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("ops:opspw")
        );
        let ov = http_request_with_auth(http.addr(), "GET", "/api/v1/overview", Some(&ops_basic), None).await;
        assert!(ov.contains("200 OK"), "SCRAM user Basic auth failed: {ov}");

        let cfg_resp = http_request_with_auth(http.addr(), "GET", "/api/v1/config", Some(&ops_basic), None).await;
        assert!(cfg_resp.contains("200 OK"));
        assert!(!cfg_resp.contains("AKIAEXAMPLEKEY"));
        assert!(!cfg_resp.contains("user:pass"));
        assert!(cfg_resp.contains("https://***@s3.internal:9000"));

        // 3. Invalid num_partitions=0 or rf>active rejected with 400 (no silent clamp)
        let bad_parts = http_request_with_auth(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(&ops_basic),
            Some(r#"{"name":"bad-t","num_partitions":0}"#),
        )
        .await;
        assert!(bad_parts.contains("400 Bad Request"));
        let bad_rf = http_request_with_auth(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(&ops_basic),
            Some(r#"{"name":"bad-t","num_partitions":1,"replication_factor":3}"#),
        )
        .await;
        assert!(bad_rf.contains("400 Bad Request"));

        // 4. Create "secret-t" as admin, then verify User:ops from real IP 127.0.0.1 is DENIED on preview & produce
        let admin_basic = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("admin:adminpw")
        );
        let ct = http_request_with_auth(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(&admin_basic),
            Some(r#"{"name":"secret-t","num_partitions":1}"#),
        )
        .await;
        assert!(ct.contains("201 Created"), "got: {ct}");

        let preview_denied = http_request_with_auth(
            http.addr(),
            "GET",
            "/api/v1/topics/secret-t/messages",
            Some(&ops_basic),
            None,
        )
        .await;
        assert!(preview_denied.contains("403 Forbidden"), "expected 403 on IP-denied preview, got: {preview_denied}");

        let prod_denied = http_request_with_auth(
            http.addr(),
            "POST",
            "/api/v1/topics/secret-t/messages",
            Some(&ops_basic),
            Some(r#"{"partition":0,"value":"blocked"}"#),
        )
        .await;
        assert!(prod_denied.contains("403 Forbidden"), "expected 403 on IP-denied produce, got: {prod_denied}");

        http.shutdown_async().await;
        broker.shutdown().await.unwrap();
    }
}
