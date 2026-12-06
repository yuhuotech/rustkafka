use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use rk_broker::BrokerInner;
use rk_config::AuthMode;
use rk_security::{
    OP_ALTER, OP_DESCRIBE, RESOURCE_CLUSTER, build_scram_credential, constant_time_token_eq,
};

#[derive(Debug, Clone)]
pub(crate) struct AdminCaller {
    pub(crate) principal: String,
    pub(crate) peer_host: String,
}

pub(crate) async fn add_security_headers(req: Request, next: Next) -> Response {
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

pub(crate) async fn require_admin_auth(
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
        if let Some(bearer) = auth_header
            .as_deref()
            .and_then(|h| h.strip_prefix("Bearer "))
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
                    Json(
                        serde_json::json!({ "error": "principal lacks cluster admin permission" }),
                    ),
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
        broker.authorizer.is_allowed(
            &principal,
            peer_host,
            RESOURCE_CLUSTER,
            "kafka-cluster",
            op,
            &meta.acls,
        )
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
