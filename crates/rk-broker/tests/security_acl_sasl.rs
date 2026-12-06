#![allow(unused_imports, clippy::too_many_arguments)]

mod common;

use common::{connect, rpc, rpc_generic, sasl_plain_login};
use rk_broker::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use rk_common::ErrorCode;
use rk_config::{AuthMode, Config, RunMode};
use rk_protocol::messages::add_offsets_to_txn_request::AddOffsetsToTxnRequest;
use rk_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use rk_protocol::messages::alter_client_quotas_request::{
    AlterClientQuotasRequest, EntityData, EntryData, OpData,
};
use rk_protocol::messages::api_versions_request::ApiVersionsRequest;
use rk_protocol::messages::consumer_group_describe_request::ConsumerGroupDescribeRequest;
use rk_protocol::messages::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
use rk_protocol::messages::create_acls_request::{AclCreation, CreateAclsRequest};
use rk_protocol::messages::create_delegation_token_request::CreateDelegationTokenRequest;
use rk_protocol::messages::create_partitions_request::{
    CreatePartitionsRequest, CreatePartitionsTopic,
};
use rk_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use rk_protocol::messages::delete_acls_request::{DeleteAclsFilter, DeleteAclsRequest};
use rk_protocol::messages::delete_groups_request::DeleteGroupsRequest;
use rk_protocol::messages::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic,
};
use rk_protocol::messages::delete_topics_request::{DeleteTopicState, DeleteTopicsRequest};
use rk_protocol::messages::describe_acls_request::DescribeAclsRequest;
use rk_protocol::messages::describe_client_quotas_request::DescribeClientQuotasRequest;
use rk_protocol::messages::describe_cluster_request::DescribeClusterRequest;
use rk_protocol::messages::describe_configs_request::{
    DescribeConfigsRequest, DescribeConfigsResource,
};
use rk_protocol::messages::describe_delegation_token_request::DescribeDelegationTokenRequest;
use rk_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use rk_protocol::messages::describe_log_dirs_request::DescribeLogDirsRequest;
use rk_protocol::messages::describe_producers_request::{
    DescribeProducersRequest, TopicRequest as DescProdTopic,
};
use rk_protocol::messages::describe_quorum_request::DescribeQuorumRequest;
use rk_protocol::messages::describe_topic_partitions_request::{
    DescribeTopicPartitionsRequest, TopicRequest as DtpTopic,
};
use rk_protocol::messages::describe_transactions_request::DescribeTransactionsRequest;
use rk_protocol::messages::end_txn_request::EndTxnRequest;
use rk_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use rk_protocol::messages::find_coordinator_request::FindCoordinatorRequest;
use rk_protocol::messages::heartbeat_request::HeartbeatRequest;
use rk_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource, AlterableConfig, IncrementalAlterConfigsRequest,
};
use rk_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use rk_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use rk_protocol::messages::leave_group_request::{LeaveGroupRequest, MemberIdentity};
use rk_protocol::messages::list_groups_request::ListGroupsRequest;
use rk_protocol::messages::list_offsets_request::{
    ListOffsetsPartition, ListOffsetsRequest, ListOffsetsTopic,
};
use rk_protocol::messages::list_transactions_request::ListTransactionsRequest;
use rk_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use rk_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use rk_protocol::messages::offset_fetch_request::{
    OffsetFetchRequest, OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use rk_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::messages::sync_group_request::{SyncGroupRequest, SyncGroupRequestAssignment};
use rk_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequest, TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use rk_protocol::{
    CompressionType, RecordBatchBuilder, RequestBody, ResponseBody, decode_batch_records,
    decode_response_frame, encode_request_frame,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn sasl_plain_auth_enforced_on_connection() {
    let mut cfg = Config::ephemeral();
    cfg.security.auth = AuthMode::Plain;
    cfg.security.static_users = HashMap::from([("alice".into(), "pw123".into())]);
    let broker = Broker::start(cfg).await.unwrap();
    let mut s = connect(broker.kafka_addr()).await;

    let ResponseBody::SaslHandshake(sh) = rpc(
        &mut s,
        1,
        1,
        &RequestBody::SaslHandshake(SaslHandshakeRequest {
            mechanism: "PLAIN".into(),
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(sh.error_code, 0);

    let ResponseBody::SaslAuthenticate(sa) = rpc(
        &mut s,
        2,
        2,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from_static(b"\0alice\0pw123"),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(sa.error_code, 0);

    // Authenticated request succeeds
    let ResponseBody::Metadata(m) = rpc(
        &mut s,
        12,
        3,
        &RequestBody::Metadata(MetadataRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(m.brokers.len(), 1);
    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_oidc_jwks_and_kerberos_gssapi_sasl_auth() {
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
    use axum::{Router, routing::get};
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
    use rk_security::{
        ETYPE_AES256_CTS_HMAC_SHA1_96, KeytabEntry, build_gssapi_wrap_token, build_krb5_ap_req,
        encode_keytab, verify_gssapi_wrap_token,
    };

    // 1. Start local OIDC JWKS server with ES256 key
    let rng = SystemRandom::new();
    let ec_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let ec = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, ec_pkcs8.as_ref()).unwrap();
    let pub_bytes = ec.public_key().as_ref();
    let jwks_json = serde_json::json!({
        "keys": [{
            "kty": "EC",
            "crv": "P-256",
            "kid": "broker-es256",
            "use": "sig",
            "alg": "ES256",
            "x": B64URL.encode(&pub_bytes[1..33]),
            "y": B64URL.encode(&pub_bytes[33..65]),
        }]
    })
    .to_string();
    let app = Router::new().route(
        "/jwks",
        get(move || {
            let body = jwks_json.clone();
            async move { body }
        }),
    );
    let jwks_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let jwks_addr = jwks_listener.local_addr().unwrap();
    let jwks_srv = tokio::spawn(async move {
        let _ = axum::serve(jwks_listener, app).await;
    });

    // 2. Write real MIT krb5.keytab for service principal kafka/localhost@EXAMPLE.COM
    let td = tempfile::tempdir().unwrap();
    let kt_path = td.path().join("kafka.keytab");
    let svc_key = vec![0x33u8; 32];
    let kt_entry = KeytabEntry {
        realm: "EXAMPLE.COM".into(),
        components: vec!["kafka".into(), "localhost".into()],
        name_type: 2,
        timestamp: 1_750_000_000,
        kvno: 1,
        etype: ETYPE_AES256_CTS_HMAC_SHA1_96,
        key: svc_key,
    };
    std::fs::write(&kt_path, encode_keytab(std::slice::from_ref(&kt_entry))).unwrap();

    let mut cfg = Config::ephemeral();
    cfg.security.auth = AuthMode::Oauth;
    cfg.security.oauth_jwks_endpoint_url = Some(format!("http://{jwks_addr}/jwks"));
    cfg.security.oauth_expected_issuer = Some("https://auth.local".into());
    cfg.security.oauth_expected_audience = Some("kafka-api".into());
    cfg.security.kerberos_keytab_path = Some(kt_path);
    cfg.security.kerberos_service_name = "kafka".into();

    let broker = Broker::start(cfg).await.unwrap();
    let addr = broker.kafka_addr();

    // 3. Authenticate over TCP with OAUTHBEARER RS/ES JWKS JWT
    let mut s_oauth = TcpStream::connect(addr).await.unwrap();
    let ResponseBody::SaslHandshake(sh) = rpc(
        &mut s_oauth,
        1,
        1,
        &RequestBody::SaslHandshake(SaslHandshakeRequest {
            mechanism: "OAUTHBEARER".into(),
        }),
    )
    .await
    else {
        panic!("expected sasl handshake");
    };
    assert_eq!(sh.error_code, 0);
    assert!(sh.mechanisms.contains(&"GSSAPI".to_string()));

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let hdr = B64URL.encode(br#"{"alg":"ES256","typ":"JWT","kid":"broker-es256"}"#);
    let pay = B64URL.encode(
        serde_json::json!({
            "sub": "oidc-user",
            "iss": "https://auth.local",
            "aud": "kafka-api",
            "exp": now_secs + 3600
        })
        .to_string()
        .as_bytes(),
    );
    let sign_in = format!("{hdr}.{pay}");
    let sig = ec.sign(&rng, sign_in.as_bytes()).unwrap();
    let oauth_wire = format!(
        "n,,\x01auth=Bearer {sign_in}.{}\x01\x01",
        B64URL.encode(sig.as_ref())
    );
    let ResponseBody::SaslAuthenticate(sa) = rpc(
        &mut s_oauth,
        2,
        2,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from(oauth_wire),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!("expected sasl authenticate");
    };
    assert_eq!(sa.error_code, 0, "err={:?}", sa.error_message);

    // Post-auth Metadata succeeds
    let ResponseBody::Metadata(m) = rpc(
        &mut s_oauth,
        12,
        3,
        &RequestBody::Metadata(MetadataRequest {
            topics: Some(vec![]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!("expected metadata");
    };
    assert!(!m.brokers.is_empty());

    // 4. Authenticate over TCP with pure-Rust Kerberos/GSSAPI (AES-256 + mutual auth + GSS_Wrap)
    let mut s_krb = TcpStream::connect(addr).await.unwrap();
    let ResponseBody::SaslHandshake(ksh) = rpc(
        &mut s_krb,
        1,
        10,
        &RequestBody::SaslHandshake(SaslHandshakeRequest {
            mechanism: "GSSAPI".into(),
        }),
    )
    .await
    else {
        panic!("expected krb handshake");
    };
    assert_eq!(ksh.error_code, 0);

    let session_key = vec![0x99u8; 32];
    let ap_req = build_krb5_ap_req(
        &kt_entry,
        "krb-admin",
        "EXAMPLE.COM",
        &session_key,
        now_secs,
        777,
        now_secs + 3600,
        true,
    )
    .unwrap();
    let ResponseBody::SaslAuthenticate(step1) = rpc(
        &mut s_krb,
        2,
        11,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from(ap_req),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(step1.error_code, 0, "err={:?}", step1.error_message);
    assert_eq!(step1.auth_bytes[0], 0x60);

    let ResponseBody::SaslAuthenticate(step2) = rpc(
        &mut s_krb,
        2,
        12,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::new(),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(step2.error_code, 0);
    let offered = verify_gssapi_wrap_token(
        ETYPE_AES256_CTS_HMAC_SHA1_96,
        &session_key,
        true,
        &step2.auth_bytes,
    )
    .unwrap();
    assert_eq!(offered[0] & 0x01, 0x01);

    let client_wrap = build_gssapi_wrap_token(
        ETYPE_AES256_CTS_HMAC_SHA1_96,
        &session_key,
        false,
        1,
        b"\x01\x00\xff\xffkrb-admin",
    )
    .unwrap();
    let ResponseBody::SaslAuthenticate(step3) = rpc(
        &mut s_krb,
        2,
        13,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from(client_wrap),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(step3.error_code, 0, "err={:?}", step3.error_message);

    // Post-Kerberos Metadata succeeds
    let ResponseBody::Metadata(km) = rpc(
        &mut s_krb,
        12,
        14,
        &RequestBody::Metadata(MetadataRequest {
            topics: Some(vec![]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert!(!km.brokers.is_empty());

    jwks_srv.abort();
    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_acl_full_enforcement_blocks_privilege_escalation_and_admin_mutations() {
    let mut cfg = Config::ephemeral();
    cfg.security.auth = AuthMode::Plain;
    cfg.security.acl_enabled = true;
    cfg.security.super_users = vec!["User:admin".into()];
    cfg.security.static_users = HashMap::from([
        ("admin".into(), "adminpw".into()),
        ("alice".into(), "alicepw".into()),
    ]);

    let broker = Broker::start(cfg).await.unwrap();

    // Admin creates a seed topic
    let mut admin_s = TcpStream::connect(broker.kafka_addr()).await.unwrap();
    sasl_plain_login(&mut admin_s, "admin", "adminpw").await;
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut admin_s,
        7,
        10,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "secret-topic".into(),
                num_partitions: 1,
                replication_factor: 1,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ct.topics[0].error_code, 0);

    // Low-privilege user `alice` (zero ACLs) attempts every privileged operation
    let mut alice_s = TcpStream::connect(broker.kafka_addr()).await.unwrap();
    sasl_plain_login(&mut alice_s, "alice", "alicepw").await;

    // 1. Cannot self-grant ACLs via CreateAcls
    let ResponseBody::CreateAcls(ca) = rpc(
        &mut alice_s,
        3,
        11,
        &RequestBody::CreateAcls(CreateAclsRequest {
            creations: vec![AclCreation {
                resource_type: 4,
                resource_name: "kafka-cluster".into(),
                resource_pattern_type: 3,
                principal: "User:alice".into(),
                host: "*".into(),
                operation: 2,
                permission_type: 3,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        ca.results[0].error_code,
        ErrorCode::ClusterAuthorizationFailed.code()
    );
    assert!(broker.inner().metadata_cache.load().acls.is_empty());

    // 2. Cannot CreatePartitions, IncrementalAlterConfigs, DeleteRecords, or DescribeAcls
    let ResponseBody::CreatePartitions(cp) = rpc(
        &mut alice_s,
        3,
        12,
        &RequestBody::CreatePartitions(CreatePartitionsRequest {
            topics: vec![CreatePartitionsTopic {
                name: "secret-topic".into(),
                count: 3,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        cp.results[0].error_code,
        ErrorCode::TopicAuthorizationFailed.code()
    );

    let ResponseBody::IncrementalAlterConfigs(iac) = rpc(
        &mut alice_s,
        1,
        13,
        &RequestBody::IncrementalAlterConfigs(IncrementalAlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "secret-topic".into(),
                configs: vec![AlterableConfig {
                    name: "retention.ms".into(),
                    config_operation: 0,
                    value: Some("1000".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        iac.responses[0].error_code,
        ErrorCode::TopicAuthorizationFailed.code()
    );

    let ResponseBody::DeleteRecords(dr) = rpc(
        &mut alice_s,
        2,
        14,
        &RequestBody::DeleteRecords(DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "secret-topic".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: 0,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        dr.topics[0].partitions[0].error_code,
        ErrorCode::TopicAuthorizationFailed.code()
    );

    // 3. Cannot spoof replica_id >= 0 on Fetch to bypass Topic READ ACL
    let ResponseBody::Fetch(spoof_fetch) = rpc(
        &mut alice_s,
        11,
        15,
        &RequestBody::Fetch(FetchRequest {
            replica_id: 1,
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 1024,
            topics: vec![FetchTopic {
                topic: "secret-topic".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 1024,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        spoof_fetch.responses[0].partitions[0].error_code,
        ErrorCode::ClusterAuthorizationFailed.code()
    );

    // 4. Cannot auto-create topic via Metadata
    let _ = rpc(
        &mut alice_s,
        12,
        16,
        &RequestBody::Metadata(MetadataRequest {
            topics: Some(vec![MetadataRequestTopic {
                name: Some("sneaky-auto-topic".into()),
                ..Default::default()
            }]),
            allow_auto_topic_creation: true,
            ..Default::default()
        }),
    )
    .await;
    assert!(
        !broker
            .inner()
            .metadata_cache
            .load()
            .topics
            .contains_key("sneaky-auto-topic")
    );

    // 5. Cannot commit group offsets or open transactional_id
    let ResponseBody::OffsetCommit(oc) = rpc(
        &mut alice_s,
        8,
        17,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "restricted-group".into(),
            generation_id_or_member_epoch: -1,
            topics: vec![OffsetCommitRequestTopic {
                name: "secret-topic".into(),
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 5,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        oc.topics[0].partitions[0].error_code,
        ErrorCode::GroupAuthorizationFailed.code()
    );

    let ResponseBody::InitProducerId(ip) = rpc(
        &mut alice_s,
        4,
        18,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("restricted-tx".into()),
            transaction_timeout_ms: 60_000,
            producer_id: -1,
            producer_epoch: -1,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        ip.error_code,
        ErrorCode::TransactionalIdAuthorizationFailed.code()
    );

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_secure_three_node_cluster_mtls_sasl_acl_replication_and_txn() {
    let cert_dir = tempfile::tempdir().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(vec!["rk-test-ca".into()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let mut leaf_params =
        rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    leaf_params.extended_key_usages = vec![
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();

    let ca_p = cert_dir.path().join("ca.crt");
    let cert_p = cert_dir.path().join("broker.crt");
    let key_p = cert_dir.path().join("broker.key");
    std::fs::write(&ca_p, ca_cert.pem()).unwrap();
    std::fs::write(&cert_p, leaf_cert.pem()).unwrap();
    std::fs::write(&key_p, leaf_key.serialize_pem()).unwrap();

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let mk_sec_cfg = |id: i32, dir: &std::path::Path, seeds: Vec<String>| {
        let mut c = Config::standalone();
        c.mode = RunMode::Cluster;
        c.node_id = id;
        c.listen_addr = "127.0.0.1:0".into();
        c.cluster_addr = "127.0.0.1:0".into();
        c.http_addr = "127.0.0.1:0".into();
        c.advertise_host = "127.0.0.1".into();
        c.data_dirs = vec![dir.to_path_buf()];
        c.seed_nodes = seeds;
        c.security.tls = true;
        c.security.cluster_tls = true;
        c.security.cert_path = Some(cert_p.clone());
        c.security.key_path = Some(key_p.clone());
        c.security.ca_cert_path = Some(ca_p.clone());
        c.security.require_client_cert = true;
        c.security.auth = AuthMode::Plain;
        c.security.acl_enabled = true;
        c.security.super_users = vec!["User:admin".into()];
        c.security.static_users = HashMap::from([("admin".into(), "superpass".into())]);
        c.security.inter_broker_username = Some("admin".into());
        c.security.inter_broker_password = Some("superpass".into());
        c.security.inter_broker_tls_server_name = Some("localhost".into());
        c.security.cluster_auth_token = Some("secure-cluster-token-99".into());
        c
    };

    let b1 = Broker::start(mk_sec_cfg(1, d1.path(), vec![]))
        .await
        .unwrap();
    let seed = b1.cluster_addr().to_string();
    let b2 = Broker::start(mk_sec_cfg(2, d2.path(), vec![seed.clone()]))
        .await
        .unwrap();
    let b3 = Broker::start(mk_sec_cfg(3, d3.path(), vec![seed]))
        .await
        .unwrap();

    let connector =
        rk_security::build_tls_connector(Some(&ca_p), Some(&cert_p), Some(&key_p)).unwrap();
    let sname = rk_security::resolve_tls_server_name("localhost:9092", Some("localhost")).unwrap();

    let tcp1 = TcpStream::connect(b1.kafka_addr()).await.unwrap();
    let mut tls1 = connector.connect(sname.clone(), tcp1).await.unwrap();
    sasl_plain_login(&mut tls1, "admin", "superpass").await;

    // 1. Create 3-partition RF=3 topic (one leader per broker)
    let ResponseBody::CreateTopics(ct) = rpc_generic(
        &mut tls1,
        7,
        10,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "sec-rf3".into(),
                num_partitions: 3,
                replication_factor: 3,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ct.topics[0].error_code, 0);

    // 2. Run a cross-node EOS transaction touching ALL 3 partitions across all 3 secure leaders
    let ResponseBody::InitProducerId(ip) = rpc_generic(
        &mut tls1,
        4,
        11,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("sec-eos-tx".into()),
            transaction_timeout_ms: 60_000,
            producer_id: -1,
            producer_epoch: -1,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ip.error_code, 0);
    let ResponseBody::AddPartitionsToTxn(ap) = rpc_generic(
        &mut tls1,
        3,
        12,
        &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: "sec-eos-tx".into(),
            v3_and_below_producer_id: ip.producer_id,
            v3_and_below_producer_epoch: ip.producer_epoch,
            v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                name: "sec-rf3".into(),
                partitions: vec![0, 1, 2],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert!(
        ap.results_by_topic_v3_and_below[0]
            .results_by_partition
            .iter()
            .all(|p| p.partition_error_code == 0)
    );

    let broker_addrs = HashMap::from([
        (1, b1.kafka_addr()),
        (2, b2.kafka_addr()),
        (3, b3.kafka_addr()),
    ]);
    let meta_snap = b1.inner().metadata_cache.load();
    for pid in 0..3 {
        let leader = meta_snap.topics["sec-rf3"].partitions[&pid].leader;
        let tcp = TcpStream::connect(broker_addrs[&leader]).await.unwrap();
        let mut tls = connector.connect(sname.clone(), tcp).await.unwrap();
        sasl_plain_login(&mut tls, "admin", "superpass").await;

        let mut tb = RecordBatchBuilder::new(0, 5000 + i64::from(pid));
        tb.producer_id = ip.producer_id;
        tb.producer_epoch = ip.producer_epoch;
        tb.base_sequence = 0;
        tb.is_transactional = true;
        tb.push_record(None, Some(Bytes::from(format!("sec-val-{pid}"))));
        let ResponseBody::Produce(pr) = rpc_generic(
            &mut tls,
            9,
            20 + pid,
            &RequestBody::Produce(ProduceRequest {
                transactional_id: Some("sec-eos-tx".into()),
                acks: -1, // acks=all over mTLS + SASL!
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "sec-rf3".into(),
                    partition_data: vec![PartitionProduceData {
                        index: pid,
                        records: Some(tb.build().unwrap()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await
        else {
            panic!();
        };
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);
    }

    // EndTxn(committed=true) sends WriteTxnMarkers over mTLS + SASL to remote leaders!
    let ResponseBody::EndTxn(et) = rpc_generic(
        &mut tls1,
        3,
        30,
        &RequestBody::EndTxn(EndTxnRequest {
            transactional_id: "sec-eos-tx".into(),
            producer_id: ip.producer_id,
            producer_epoch: ip.producer_epoch,
            committed: true,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(et.error_code, 0);

    // Wait briefly for Commit markers to replicate so LSO advances on all 3 leaders,
    // then verify read_committed Fetch succeeds on all 3 partitions!
    for pid in 0..3 {
        let leader = meta_snap.topics["sec-rf3"].partitions[&pid].leader;
        let tcp = TcpStream::connect(broker_addrs[&leader]).await.unwrap();
        let mut tls = connector.connect(sname.clone(), tcp).await.unwrap();
        sasl_plain_login(&mut tls, "admin", "superpass").await;

        let mut got_val = None;
        for _ in 0..40 {
            let ResponseBody::Fetch(fr) = rpc_generic(
                &mut tls,
                11,
                40 + pid,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 50,
                    min_bytes: 1,
                    max_bytes: 1024 * 1024,
                    isolation_level: 1, // read_committed
                    topics: vec![FetchTopic {
                        topic: "sec-rf3".into(),
                        partitions: vec![FetchPartition {
                            partition: pid,
                            fetch_offset: 0,
                            partition_max_bytes: 1024 * 1024,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await
            else {
                panic!();
            };
            if let Some(raw) = fr.responses[0].partitions[0].records.as_ref()
                && !raw.is_empty()
            {
                let batches = rk_protocol::split_raw_batches(raw.clone()).unwrap();
                if let Some((_, frame)) = batches.iter().find(|(h, _)| !h.is_control()) {
                    let (_, recs) = decode_batch_records(frame).unwrap();
                    got_val = recs[0].value.clone();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            got_val.as_deref(),
            Some(format!("sec-val-{pid}").as_bytes()),
            "secure RF=3 partition {pid} did not expose committed EOS record"
        );
    }

    // 3. Verify DescribeQuorum returns real Raft term & per-voter progress
    let ResponseBody::DescribeQuorum(dq) = rpc_generic(
        &mut tls1,
        2,
        50,
        &RequestBody::DescribeQuorum(DescribeQuorumRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dq.error_code, 0);
    let qp = &dq.topics[0].partitions[0];
    assert!(qp.leader_epoch >= 1);
    assert!(qp.high_watermark >= 1);
    assert_eq!(qp.current_voters.len(), 3);
    assert!(qp.current_voters.iter().all(|v| v.log_end_offset >= 1));

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_offset_commit_topic_acl_create_partitions_assignments_api74_v1_and_features() {
    use rk_protocol::messages::create_partitions_request::CreatePartitionsAssignment;
    use rk_protocol::messages::list_client_metrics_resources_request::ListClientMetricsResourcesRequest;
    use rk_protocol::messages::unregister_broker_request::UnregisterBrokerRequest;
    use rk_protocol::messages::update_features_request::{FeatureUpdateKey, UpdateFeaturesRequest};

    let mut cfg = Config::ephemeral();
    cfg.security.auth = AuthMode::Plain;
    cfg.security.acl_enabled = true;
    cfg.security.super_users = vec!["User:admin".into()];
    cfg.security
        .static_users
        .insert("admin".into(), "adminpw".into());
    cfg.security
        .static_users
        .insert("bob".into(), "bobpw".into());

    let broker = Broker::start(cfg).await.unwrap();
    let mut s_admin = TcpStream::connect(broker.kafka_addr()).await.unwrap();
    let _ = rpc(
        &mut s_admin,
        1,
        1,
        &RequestBody::SaslHandshake(SaslHandshakeRequest {
            mechanism: "PLAIN".into(),
        }),
    )
    .await;
    let _ = rpc(
        &mut s_admin,
        2,
        2,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from_static(b"\0admin\0adminpw"),
            ..Default::default()
        }),
    )
    .await;

    let _ = rpc(
        &mut s_admin,
        7,
        3,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![
                CreatableTopic {
                    name: "allowed-t".into(),
                    num_partitions: 1,
                    replication_factor: 1,
                    ..Default::default()
                },
                CreatableTopic {
                    name: "denied-t".into(),
                    num_partitions: 1,
                    replication_factor: 1,
                    ..Default::default()
                },
            ],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    // Grant bob Group READ + Topic READ on `allowed-t` ONLY (NOT `denied-t`)
    let _ = rpc(
        &mut s_admin,
        3,
        4,
        &RequestBody::CreateAcls(CreateAclsRequest {
            creations: vec![
                AclCreation {
                    resource_type: rk_security::RESOURCE_GROUP,
                    resource_name: "bob-grp".into(),
                    resource_pattern_type: 3,
                    principal: "User:bob".into(),
                    host: "*".into(),
                    operation: rk_security::OP_READ,
                    permission_type: 3,
                    ..Default::default()
                },
                AclCreation {
                    resource_type: rk_security::RESOURCE_TOPIC,
                    resource_name: "allowed-t".into(),
                    resource_pattern_type: 3,
                    principal: "User:bob".into(),
                    host: "*".into(),
                    operation: rk_security::OP_READ,
                    permission_type: 3,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
    )
    .await;

    // Authenticate bob and send mixed OffsetCommit for both `allowed-t` and `denied-t`
    let mut s_bob = TcpStream::connect(broker.kafka_addr()).await.unwrap();
    let _ = rpc(
        &mut s_bob,
        1,
        10,
        &RequestBody::SaslHandshake(SaslHandshakeRequest {
            mechanism: "PLAIN".into(),
        }),
    )
    .await;
    let _ = rpc(
        &mut s_bob,
        2,
        11,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from_static(b"\0bob\0bobpw"),
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::OffsetCommit(oc) = rpc(
        &mut s_bob,
        8,
        12,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "bob-grp".into(),
            generation_id_or_member_epoch: -1,
            topics: vec![
                OffsetCommitRequestTopic {
                    name: "allowed-t".into(),
                    partitions: vec![OffsetCommitRequestPartition {
                        partition_index: 0,
                        committed_offset: 11,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                OffsetCommitRequestTopic {
                    name: "denied-t".into(),
                    partitions: vec![OffsetCommitRequestPartition {
                        partition_index: 0,
                        committed_offset: 99,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(oc.topics[0].partitions[0].error_code, 0);
    assert_eq!(
        oc.topics[1].partitions[0].error_code,
        ErrorCode::TopicAuthorizationFailed.code()
    );
    let stored = broker
        .inner()
        .group_coordinator
        .read()
        .fetch_offsets("bob-grp", None);
    assert_eq!(
        stored
            .get(&rk_common::TopicPartition::new("allowed-t", 0))
            .map(|c| c.offset),
        Some(11)
    );
    assert!(
        !stored.contains_key(&rk_common::TopicPartition::new("denied-t", 0)),
        "denied topic offset must never be persisted"
    );

    // CreatePartitions custom assignments: invalid broker ID rejected in validate_only, valid accepted
    let ResponseBody::CreatePartitions(cp_bad) = rpc(
        &mut s_admin,
        3,
        20,
        &RequestBody::CreatePartitions(CreatePartitionsRequest {
            topics: vec![CreatePartitionsTopic {
                name: "allowed-t".into(),
                count: 2,
                assignments: Some(vec![CreatePartitionsAssignment {
                    broker_ids: vec![999],
                    ..Default::default()
                }]),
                ..Default::default()
            }],
            timeout_ms: 5000,
            validate_only: true,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        cp_bad.results[0].error_code,
        ErrorCode::InvalidReplicaAssignment.code()
    );

    let ResponseBody::CreatePartitions(cp_ok) = rpc(
        &mut s_admin,
        3,
        21,
        &RequestBody::CreatePartitions(CreatePartitionsRequest {
            topics: vec![CreatePartitionsTopic {
                name: "allowed-t".into(),
                count: 2,
                assignments: Some(vec![CreatePartitionsAssignment {
                    broker_ids: vec![1],
                    ..Default::default()
                }]),
                ..Default::default()
            }],
            timeout_ms: 5000,
            validate_only: false,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(cp_ok.results[0].error_code, 0);

    // API 74 v1 (ListConfigResources) enumerates real topics, brokers, and groups
    let ResponseBody::ListClientMetricsResources(lcr) = rpc(
        &mut s_admin,
        1,
        22,
        &RequestBody::ListClientMetricsResources(ListClientMetricsResourcesRequest {
            resource_types: vec![],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(lcr.error_code, 0);
    assert!(
        lcr.client_metrics_resources
            .iter()
            .any(|r| r.resource_type == 2 && r.name == "allowed-t"),
        "API 74 v1 must list real topic resources: {:?}",
        lcr.client_metrics_resources
    );
    assert!(
        lcr.client_metrics_resources
            .iter()
            .any(|r| r.resource_type == 4 && r.name == "1")
    );
    assert!(
        lcr.client_metrics_resources
            .iter()
            .any(|r| r.resource_type == 32 && r.name == "bob-grp")
    );

    // API 57 UpdateFeatures & API 64 UnregisterBroker & DescribeQuorum real controller port
    let ResponseBody::UpdateFeatures(uf) = rpc(
        &mut s_admin,
        1,
        23,
        &RequestBody::UpdateFeatures(UpdateFeaturesRequest {
            timeout_ms: 5000,
            feature_updates: vec![FeatureUpdateKey {
                feature: "group.version".into(),
                max_version_level: 1,
                upgrade_type: 1,
                ..Default::default()
            }],
            validate_only: false,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(uf.error_code, 0);
    assert_eq!(uf.results[0].error_code, 0);

    let ResponseBody::UnregisterBroker(ub) = rpc(
        &mut s_admin,
        0,
        24,
        &RequestBody::UnregisterBroker(UnregisterBrokerRequest {
            broker_id: 99,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ub.error_code, ErrorCode::BrokerIdNotRegistered.code());

    let ResponseBody::DescribeQuorum(dq) = rpc(
        &mut s_admin,
        2,
        25,
        &RequestBody::DescribeQuorum(DescribeQuorumRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        dq.nodes[0].listeners[0].port,
        broker.cluster_addr().port(),
        "DescribeQuorum CONTROLLER listener must report actual Raft cluster port"
    );

    broker.shutdown().await.unwrap();
}
