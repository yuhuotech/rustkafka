//! Multi-node Raft cluster, chaos network partition, WAL recovery, dynamic voter,
//! and mTLS/token authentication integration tests for `rk-raft`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rk_common::{ErrorCode, NodeId};
use rk_metadata::{
    BrokerInfo, ClusterMetadata, MetadataApplyResult, MetadataCache, MetadataCommand,
};
use rk_raft::{
    ChaosNetworkController, ClusterRpcRequest, ClusterRpcResponse, ClusterTransportSecurity,
    ControllerRaftNode, send_cluster_rpc,
};
use uuid::Uuid;

fn mk_broker(id: NodeId, cluster_addr: String) -> BrokerInfo {
    BrokerInfo {
        node_id: id,
        host: "127.0.0.1".into(),
        port: 9090 + id,
        cluster_addr,
        rack: Some(format!("az-{id}")),
        epoch: 1,
        fenced: false,
        last_heartbeat_ms: 1000,
    }
}

#[tokio::test]
async fn single_node_bootstrap_expands_seamlessly_to_three_node_raft_cluster() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let c1 = MetadataCache::new(ClusterMetadata::new("rk-cluster-1"));
    let n1 = ControllerRaftNode::start(1, "127.0.0.1:0", Some(d1.path()), Arc::clone(&c1))
        .await
        .unwrap();
    let addr1 = n1.local_rpc_addr().to_string();
    n1.bootstrap_single_node(addr1.clone()).await.unwrap();
    n1.propose(MetadataCommand::RegisterBroker(mk_broker(1, addr1.clone())))
        .await
        .unwrap();

    // Dynamically join Node 2 and Node 3 online!
    let c2 = MetadataCache::new(ClusterMetadata::new("pending"));
    let n2 = ControllerRaftNode::start(2, "127.0.0.1:0", Some(d2.path()), Arc::clone(&c2))
        .await
        .unwrap();
    let addr2 = n2.local_rpc_addr().to_string();
    let cid2 = n2
        .join_cluster(&addr1, addr2.clone(), mk_broker(2, addr2.clone()), 3)
        .await
        .unwrap();
    assert_eq!(cid2, "rk-cluster-1");

    let c3 = MetadataCache::new(ClusterMetadata::new("pending"));
    let n3 = ControllerRaftNode::start(3, "127.0.0.1:0", Some(d3.path()), Arc::clone(&c3))
        .await
        .unwrap();
    let addr3 = n3.local_rpc_addr().to_string();
    n3.join_cluster(&addr1, addr3.clone(), mk_broker(3, addr3.clone()), 3)
        .await
        .unwrap();

    // Propose topic creation on Follower (Node 3) -> transparently forwards to Leader (Node 1)
    let tid = Uuid::new_v4();
    let res = n3
        .propose(MetadataCommand::CreateTopic {
            name: "payments".into(),
            topic_id: tid,
            num_partitions: 3,
            replication_factor: 3,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        })
        .await
        .unwrap();
    assert_eq!(res, MetadataApplyResult::TopicCreated(tid));

    // Follower leader-only proposal must be rejected (prevents stale forwarding loops)
    assert!(
        n3.propose_if_leader(MetadataCommand::SetClusterId("nope".into()))
            .await
            .is_err()
    );

    // Wait briefly for replication to all 3 metadata caches
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(c1.load().topics.contains_key("payments"));
    assert!(c2.load().topics.contains_key("payments"));
    assert!(c3.load().topics.contains_key("payments"));
    assert_eq!(n1.voter_ids().len(), 3);

    // Dynamic voter error boundaries: follower rejection, duplicate voter, unknown voter, negative id
    assert_eq!(
        n3.add_raft_voter(4, "127.0.0.1:1".into())
            .await
            .unwrap_err()
            .to_error_code(),
        ErrorCode::NotController
    );
    assert_eq!(
        n1.add_raft_voter(-1, "127.0.0.1:1".into())
            .await
            .unwrap_err()
            .to_error_code(),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        n1.add_raft_voter(2, addr2.clone())
            .await
            .unwrap_err()
            .to_error_code(),
        ErrorCode::DuplicateVoter
    );
    assert_eq!(
        n1.remove_raft_voter(99).await.unwrap_err().to_error_code(),
        ErrorCode::VoterNotFound
    );

    // Remove voter 3 cleanly
    n1.remove_raft_voter(3).await.unwrap();
    assert_eq!(n1.voter_ids(), vec![1, 2]);

    // GetClusterLeader RPC and nested Authenticated rejection
    let leader_resp = send_cluster_rpc(
        &addr1,
        &ClusterRpcRequest::GetClusterLeader,
        &ClusterTransportSecurity::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        leader_resp,
        ClusterRpcResponse::ClusterLeader {
            leader_id: Some(1),
            ..
        }
    ));
    let nested_resp = send_cluster_rpc(
        &addr1,
        &ClusterRpcRequest::Authenticated {
            token: "a".into(),
            inner: Box::new(ClusterRpcRequest::Authenticated {
                token: "b".into(),
                inner: Box::new(ClusterRpcRequest::GetClusterLeader),
            }),
        },
        &ClusterTransportSecurity::default(),
    )
    .await
    .unwrap();
    assert!(matches!(nested_resp, ClusterRpcResponse::Error(_)));

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
}

#[tokio::test]
async fn chaos_network_partition_minority_isolated_no_split_brain_and_total_split_cp_safety() {
    let chaos = ChaosNetworkController::new();
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let c1 = MetadataCache::new(ClusterMetadata::new("rk-chaos-split"));
    let n1 = ControllerRaftNode::start_with_chaos(
        1,
        "127.0.0.1:0",
        Some(d1.path()),
        Arc::clone(&c1),
        Some(Arc::clone(&chaos)),
    )
    .await
    .unwrap();
    let addr1 = n1.local_rpc_addr().to_string();
    n1.bootstrap_single_node(addr1.clone()).await.unwrap();
    n1.propose(MetadataCommand::RegisterBroker(mk_broker(1, addr1.clone())))
        .await
        .unwrap();

    let c2 = MetadataCache::new(ClusterMetadata::new("pending"));
    let n2 = ControllerRaftNode::start_with_chaos(
        2,
        "127.0.0.1:0",
        Some(d2.path()),
        Arc::clone(&c2),
        Some(Arc::clone(&chaos)),
    )
    .await
    .unwrap();
    let addr2 = n2.local_rpc_addr().to_string();
    n2.join_cluster(&addr1, addr2.clone(), mk_broker(2, addr2.clone()), 3)
        .await
        .unwrap();

    let c3 = MetadataCache::new(ClusterMetadata::new("pending"));
    let n3 = ControllerRaftNode::start_with_chaos(
        3,
        "127.0.0.1:0",
        Some(d3.path()),
        Arc::clone(&c3),
        Some(Arc::clone(&chaos)),
    )
    .await
    .unwrap();
    let addr3 = n3.local_rpc_addr().to_string();
    n3.join_cluster(&addr1, addr3.clone(), mk_broker(3, addr3.clone()), 3)
        .await
        .unwrap();

    assert_eq!(n1.current_leader_id().await, Some(1));

    // Phase A: Network Partition [Node 1 (old leader)] | [Node 2, Node 3 (majority)]
    chaos.isolate_node(1, &[2, 3]);

    let mut majority_leader = None;
    for _ in 0..60 {
        if let Some(lid) = n2.current_leader_id().await
            && (lid == 2 || lid == 3)
        {
            majority_leader = Some(lid);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let ml = majority_leader.expect("majority [2, 3] must elect a new Raft leader");

    let maj_node = if ml == 2 { &n2 } else { &n3 };
    let tid_maj = Uuid::new_v4();
    maj_node
        .propose(MetadataCommand::CreateTopic {
            name: "majority-committed".into(),
            topic_id: tid_maj,
            num_partitions: 1,
            replication_factor: 2,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        })
        .await
        .expect("majority partition must commit proposals");

    let stale_res = n1
        .propose(MetadataCommand::CreateTopic {
            name: "split-brain-forbidden".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 1,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        })
        .await;
    assert!(
        stale_res.is_err(),
        "isolated minority leader MUST NOT commit proposals (split-brain guard)"
    );

    chaos.heal_all();
    for _ in 0..50 {
        if c1.load().topics.contains_key("majority-committed") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(c1.load().topics.contains_key("majority-committed"));
    assert!(!c1.load().topics.contains_key("split-brain-forbidden"));
    assert!(!c2.load().topics.contains_key("split-brain-forbidden"));
    assert!(!c3.load().topics.contains_key("split-brain-forbidden"));

    // Phase B: Total 1-1-1 network isolation -> ZERO nodes may commit (CP safety)
    chaos.partition_all(&[1, 2, 3]);
    tokio::time::sleep(Duration::from_millis(600)).await;
    let cmd_cp = || MetadataCommand::UpdateBrokerConfigs {
        node_id: 1,
        updates: BTreeMap::from([("k".into(), "forbidden".into())]),
        deletes: vec![],
    };
    let (r1, r2, r3) = tokio::join!(
        n1.propose(cmd_cp()),
        n2.propose(cmd_cp()),
        n3.propose(cmd_cp())
    );
    assert!(
        r1.is_err() && r2.is_err() && r3.is_err(),
        "1-1-1 total split must reject all writes"
    );

    chaos.heal_all();
    let mut healed = false;
    for _ in 0..60 {
        if n2
            .propose(MetadataCommand::UpdateBrokerConfigs {
                node_id: 2,
                updates: BTreeMap::from([("healed".into(), "true".into())]),
                deletes: vec![],
            })
            .await
            .is_ok()
        {
            healed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        healed,
        "cluster must recover after 1-1-1 network partition heals"
    );

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
}

#[tokio::test]
async fn wal_crash_recovery_and_authenticated_tls_cluster_rpc() {
    // 1. WAL crash recovery without calling shutdown() + last-voter removal guard
    let dir = tempfile::tempdir().unwrap();
    let c1 = MetadataCache::new(ClusterMetadata::new("wal-cluster"));
    {
        let n1 = ControllerRaftNode::start(1, "127.0.0.1:0", Some(dir.path()), c1.clone())
            .await
            .unwrap();
        n1.bootstrap_single_node(n1.local_rpc_addr().to_string())
            .await
            .unwrap();
        assert_eq!(
            n1.remove_raft_voter(1).await.unwrap_err().to_error_code(),
            ErrorCode::InvalidRequest
        );
        n1.propose(MetadataCommand::RegisterBroker(mk_broker(
            1,
            n1.local_rpc_addr().to_string(),
        )))
        .await
        .unwrap();
        n1.propose(MetadataCommand::CreateTopic {
            name: "wal-durable-topic".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 2,
            replication_factor: 1,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        })
        .await
        .unwrap();
    }
    assert!(dir.path().join("raft_log.wal").exists());
    assert!(dir.path().join("raft_meta.json").exists());

    let c_recovered = MetadataCache::new(ClusterMetadata::new("fresh-placeholder"));
    let n_rec = ControllerRaftNode::start(1, "127.0.0.1:0", Some(dir.path()), c_recovered.clone())
        .await
        .unwrap();
    assert!(c_recovered.load().topics.contains_key("wal-durable-topic"));
    let q = n_rec.quorum_status();
    assert!(q.high_watermark >= 1);
    n_rec.shutdown().await;

    // 2. TLS + cluster auth token enforcement on Control Plane Raft RPCs
    let cert_dir = tempfile::tempdir().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(vec!["rustkafka-ca".into()]).unwrap();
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
    let cert_p = cert_dir.path().join("node.crt");
    let key_p = cert_dir.path().join("node.key");
    std::fs::write(&ca_p, ca_cert.pem()).unwrap();
    std::fs::write(&cert_p, leaf_cert.pem()).unwrap();
    std::fs::write(&key_p, leaf_key.serialize_pem()).unwrap();

    let mk_sec = |token: &str| ClusterTransportSecurity {
        acceptor: Some(
            rk_security::build_tls_acceptor(&cert_p, &key_p, Some(&ca_p), true).unwrap(),
        ),
        connector: Some(
            rk_security::build_tls_connector(Some(&ca_p), Some(&cert_p), Some(&key_p)).unwrap(),
        ),
        server_name_override: Some("localhost".into()),
        auth_token: Some(token.to_string()),
    };

    // Debug output must redact auth_token
    let sec_dbg = format!("{:?}", mk_sec("super-secret-token"));
    assert!(!sec_dbg.contains("super-secret-token"));
    assert!(sec_dbg.contains("[REDACTED]"));

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let mc1 = MetadataCache::new(ClusterMetadata::new("tls-raft"));
    let mc2 = MetadataCache::new(ClusterMetadata::new("tls-raft"));
    let rn1 = ControllerRaftNode::start_with_security(
        1,
        "127.0.0.1:0",
        Some(d1.path()),
        mc1.clone(),
        None,
        mk_sec("cluster-secret-42"),
    )
    .await
    .unwrap();
    let addr1 = rn1.local_rpc_addr().to_string();
    rn1.bootstrap_single_node(addr1.clone()).await.unwrap();
    rn1.propose(MetadataCommand::RegisterBroker(mk_broker(1, addr1.clone())))
        .await
        .unwrap();

    // Wrong token & missing token must be rejected
    let bad_resp = send_cluster_rpc(
        &addr1,
        &ClusterRpcRequest::GetClusterLeader,
        &mk_sec("wrong-token"),
    )
    .await
    .unwrap();
    assert!(matches!(bad_resp, ClusterRpcResponse::Error(_)));

    let mut no_tok = mk_sec("unused");
    no_tok.auth_token = None;
    let unauth_resp = send_cluster_rpc(&addr1, &ClusterRpcRequest::GetClusterLeader, &no_tok)
        .await
        .unwrap();
    assert!(matches!(unauth_resp, ClusterRpcResponse::Error(_)));

    // Matching mTLS + token joins cleanly
    let rn2 = ControllerRaftNode::start_with_security(
        2,
        "127.0.0.1:0",
        Some(d2.path()),
        mc2.clone(),
        None,
        mk_sec("cluster-secret-42"),
    )
    .await
    .unwrap();
    let addr2 = rn2.local_rpc_addr().to_string();
    rn2.join_cluster(&addr1, addr2.clone(), mk_broker(2, addr2), 5)
        .await
        .unwrap();
    assert_eq!(rn1.voter_ids(), vec![1, 2]);

    rn2.shutdown().await;
    rn1.shutdown().await;
}
