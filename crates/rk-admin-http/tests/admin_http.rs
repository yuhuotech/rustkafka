use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use rk_admin_http::AdminHttpServer;
use rk_broker::Broker;
use rk_common::TopicPartition;
use rk_config::{AuthMode, Config, RunMode};
use rk_metadata::{AclBinding, MetadataCommand, ReplicatedOffsetRecord};
use rk_security::{
    OP_ALL, OP_ALTER, OP_DESCRIBE, PATTERN_LITERAL, PERM_ALLOW, PERM_DENY, RESOURCE_CLUSTER,
    RESOURCE_TOPIC,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

const DASHBOARD_HTML: &str = include_str!("../src/index.html");

async fn http_request(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> String {
    http_request_with_auth(addr, method, path, None, body).await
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

    // Delete topic and verify local runtime state is purged
    let del = http_request(http.addr(), "DELETE", "/api/v1/topics/ui-orders", None).await;
    assert!(del.contains("200 OK"));
    let tp0 = TopicPartition::new("ui-orders", 0);
    assert!(broker.inner().storage.get_partition(&tp0).is_none());
    assert!(!broker.inner().leader_states.contains_key(&tp0));
    assert!(!broker.inner().producer_states.contains_key(&tp0));

    http.shutdown();
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn admin_http_enforces_token_auth_web_ui_boundary_and_redaction() {
    // 1. Disabling Web UI without admin_http_token disables /api/v1/* while keeping probes
    let mut cfg_no_ui = Config::ephemeral();
    cfg_no_ui.advanced.enable_web_ui = false;
    let b1 = Broker::start(cfg_no_ui).await.unwrap();
    let h1 = AdminHttpServer::start("127.0.0.1:0", Arc::clone(b1.inner()))
        .await
        .unwrap();
    assert!(
        http_request(h1.addr(), "GET", "/readyz", None)
            .await
            .contains("200 OK")
    );
    assert!(
        http_request(h1.addr(), "GET", "/", None)
            .await
            .contains("404")
    );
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
    let mut cfg_tok = Config::ephemeral();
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
    assert!(
        !b2.inner()
            .metadata_cache
            .load()
            .topics
            .contains_key("should-not-exist")
    );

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
    let base = tempfile::tempdir().unwrap();
    let d1 = base.path().join("n1");
    let d2 = base.path().join("n2");
    std::fs::create_dir_all(&d1).unwrap();
    std::fs::create_dir_all(&d2).unwrap();

    let mut cfg1 = Config::standalone();
    cfg1.mode = RunMode::Cluster;
    cfg1.node_id = 1;
    cfg1.listen_addr = "127.0.0.1:0".into();
    cfg1.cluster_addr = "127.0.0.1:0".into();
    cfg1.http_addr = "127.0.0.1:0".into();
    cfg1.advertise_host = "127.0.0.1".into();
    cfg1.data_dirs = vec![d1];
    let b1 = Broker::start(cfg1).await.unwrap();
    let seed = b1.cluster_addr().to_string();

    let mut cfg2 = Config::standalone();
    cfg2.mode = RunMode::Cluster;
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
        tokio::time::sleep(Duration::from_millis(50)).await;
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
    let leader_log = b1
        .inner()
        .storage
        .get_partition(&tp)
        .expect("leader log must exist");
    assert_eq!(leader_log.read().log_end_offset(), 1);
    assert_eq!(leader_log.read().high_watermark(), 1);

    h2.shutdown();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test]
async fn overview_reports_resident_cache_memory_and_refreshes_local_heartbeat() {
    let broker = Broker::start(Config::ephemeral()).await.unwrap();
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

    tokio::time::sleep(Duration::from_millis(25)).await;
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
    let mut cfg = Config::ephemeral();
    cfg.security.auth = AuthMode::Scram;
    cfg.security.acl_enabled = true;
    cfg.security.super_users = vec!["User:admin".into()];
    cfg.security
        .static_users
        .insert("admin".into(), "adminpw".into());
    cfg.tiered_storage.s3_access_key = Some("AKIAEXAMPLEKEY".into());
    cfg.tiered_storage.s3_secret_key = Some("SECRETEXAMPLE".into());
    cfg.tiered_storage.s3_endpoint = Some("https://user:pass@s3.internal:9000".into());
    let broker = Broker::start(cfg).await.unwrap();

    // Provision a SCRAM user "ops" with Cluster DESCRIBE + ALTER, Topic READ denied on 127.0.0.1
    let scram_cred =
        rk_security::build_scram_credential("opspw", b"0123456789abcdef".to_vec(), 4096, false);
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
            .propose(MetadataCommand::CreateAcl(AclBinding {
                resource_type: RESOURCE_CLUSTER,
                resource_name: "kafka-cluster".into(),
                pattern_type: PATTERN_LITERAL,
                principal: "User:ops".into(),
                host: "*".into(),
                operation: op,
                permission_type: PERM_ALLOW,
            }))
            .await
            .unwrap();
    }
    // Explicitly DENY User:ops from 127.0.0.1 on Topic "secret-t" READ & WRITE
    broker
        .inner()
        .raft
        .propose(MetadataCommand::CreateAcl(AclBinding {
            resource_type: RESOURCE_TOPIC,
            resource_name: "secret-t".into(),
            pattern_type: PATTERN_LITERAL,
            principal: "User:ops".into(),
            host: "127.0.0.1".into(),
            operation: OP_ALL,
            permission_type: PERM_DENY,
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
    let ov = http_request_with_auth(
        http.addr(),
        "GET",
        "/api/v1/overview",
        Some(&ops_basic),
        None,
    )
    .await;
    assert!(ov.contains("200 OK"), "SCRAM user Basic auth failed: {ov}");

    let cfg_resp =
        http_request_with_auth(http.addr(), "GET", "/api/v1/config", Some(&ops_basic), None).await;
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
    assert!(
        preview_denied.contains("403 Forbidden"),
        "expected 403 on IP-denied preview, got: {preview_denied}"
    );

    let prod_denied = http_request_with_auth(
        http.addr(),
        "POST",
        "/api/v1/topics/secret-t/messages",
        Some(&ops_basic),
        Some(r#"{"partition":0,"value":"blocked"}"#),
    )
    .await;
    assert!(
        prod_denied.contains("403 Forbidden"),
        "expected 403 on IP-denied produce, got: {prod_denied}"
    );

    http.shutdown_async().await;
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn admin_http_groups_reports_committed_offsets_and_lag() {
    let broker = Broker::start_ephemeral().await.unwrap();
    let http = AdminHttpServer::start("127.0.0.1:0", Arc::clone(broker.inner()))
        .await
        .unwrap();

    assert!(
        http_request(
            http.addr(),
            "POST",
            "/api/v1/topics",
            Some(r#"{"name":"lag-topic","num_partitions":1}"#),
        )
        .await
        .contains("201 Created")
    );
    for i in 0..3 {
        let resp = http_request(
            http.addr(),
            "POST",
            "/api/v1/topics/lag-topic/messages",
            Some(&format!(r#"{{"partition":0,"value":"msg-{i}"}}"#)),
        )
        .await;
        assert!(resp.contains("201 Created"), "got: {resp}");
    }

    // Commit offset 1 for group "cg-lag" via Raft and sync coordinators (LEO=3 => lag=2)
    broker
        .inner()
        .raft
        .propose(MetadataCommand::CommitGroupOffsets {
            group_id: "cg-lag".into(),
            offsets: vec![(
                TopicPartition::new("lag-topic", 0),
                ReplicatedOffsetRecord {
                    offset: 1,
                    leader_epoch: 0,
                    metadata: None,
                    commit_timestamp_ms: 1000,
                },
            )],
        })
        .await
        .unwrap();
    broker.inner().sync_coordinators_if_needed();

    let raw = http_request(http.addr(), "GET", "/api/v1/groups", None).await;
    assert!(raw.contains("200 OK"), "got: {raw}");
    let body = raw.split("\r\n\r\n").nth(1).unwrap();
    let groups: serde_json::Value = serde_json::from_str(body).unwrap();
    let arr = groups.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["group_id"], "cg-lag");
    assert_eq!(arr[0]["total_lag"], 2);
    assert_eq!(arr[0]["offsets"][0]["committed_offset"], 1);
    assert_eq!(arr[0]["offsets"][0]["log_end_offset"], 3);
    assert_eq!(arr[0]["offsets"][0]["lag"], 2);

    http.shutdown_async().await;
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn admin_http_rejects_unauthenticated_non_loopback_api_with_403() {
    let mut cfg = Config::ephemeral();
    cfg.http_addr = "0.0.0.0:18080".into();
    let broker = Broker::start(cfg).await.unwrap();
    // Bind locally for test connectivity while broker.config.http_addr declares non-loopback 0.0.0.0
    let http = AdminHttpServer::start("127.0.0.1:0", Arc::clone(broker.inner()))
        .await
        .unwrap();

    // Probes stay accessible
    let health = http_request(http.addr(), "GET", "/healthz", None).await;
    assert!(health.contains("200 OK"), "got: {health}");

    // Unauthenticated /api/v1/* must be blocked with 403 Forbidden
    let api = http_request(http.addr(), "GET", "/api/v1/overview", None).await;
    assert!(
        api.contains("403 Forbidden"),
        "expected 403 for unauthenticated non-loopback /api/v1/*, got: {api}"
    );

    http.shutdown_async().await;
    broker.shutdown().await.unwrap();
}
