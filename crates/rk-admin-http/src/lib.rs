//! Embedded Axum Web Console, Kubernetes health probes (`/healthz`, `/readyz`),
//! Prometheus `/metrics`, and authenticated REST admin API (`/api/v1/*`) for RustKafka.

mod auth;
mod dto;
mod handlers;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::middleware;
use axum::routing::{delete, get, post};
use rk_broker::BrokerInner;
use rk_common::RkResult;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub use dto::{
    CreateTopicBody, GroupMemberSummary, GroupOffsetSummary, GroupSummary, MessageHeaderDto,
    MessagesQuery, OverviewResponse, PartitionSummary, PreviewMessage, ProduceMessageBody,
    ScalePartitionsBody, ShareGroupSummary, TopicSummary, TransactionsResponse, TxnSummary,
};

use auth::{add_security_headers, require_admin_auth};
use handlers::{cluster, groups, health, messages, topics};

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
        .route("/healthz", get(health::healthz))
        .route("/readyz", get(health::readyz))
        .route("/metrics", get(health::prometheus_metrics));

    let expose_api =
        broker.config.advanced.enable_web_ui || broker.config.security.admin_http_token.is_some();
    if expose_api {
        let api_routes = Router::new()
            .route("/api/v1/overview", get(cluster::api_overview))
            .route(
                "/api/v1/topics",
                get(topics::api_list_topics).post(topics::api_create_topic),
            )
            .route("/api/v1/topics/{topic}", delete(topics::api_delete_topic))
            .route(
                "/api/v1/topics/{topic}/partitions",
                post(topics::api_scale_partitions),
            )
            .route(
                "/api/v1/topics/{topic}/messages",
                get(messages::api_preview_messages).post(messages::api_produce_message),
            )
            .route("/api/v1/groups", get(groups::api_list_groups))
            .route("/api/v1/transactions", get(groups::api_list_transactions))
            .route("/api/v1/config", get(cluster::api_runtime_config))
            .route_layer(middleware::from_fn_with_state(
                Arc::clone(&broker),
                require_admin_auth,
            ));
        r = r.merge(api_routes);
    }

    if broker.config.advanced.enable_web_ui {
        r = r
            .route("/", get(health::dashboard_index))
            .route("/favicon.svg", get(health::favicon_svg));
    }
    r.layer(middleware::from_fn(add_security_headers))
        .with_state(broker)
}
