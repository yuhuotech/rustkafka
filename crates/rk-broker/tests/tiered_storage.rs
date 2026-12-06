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
async fn e2e_kip405_tiered_storage_s3_sigv4_offload_local_eviction_and_transparent_fetch() {
    use axum::Router;
    use axum::body::Bytes as AxumBytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::put;
    use parking_lot::RwLock;
    use rk_config::TieredBackendKind;
    use rk_protocol::messages::create_topics_request::CreatableTopicConfig;
    use std::sync::Arc;

    type MockS3Store = Arc<RwLock<HashMap<String, Vec<u8>>>>;

    // 1. Start genuine S3-compatible mock server verifying AWS4-HMAC-SHA256 SigV4 headers
    let store: MockS3Store = Arc::new(RwLock::new(HashMap::new()));
    let app = Router::new()
        .route(
            "/{*key}",
            put(
                |AxumPath(key): AxumPath<String>,
                 headers: HeaderMap,
                 State(db): State<MockS3Store>,
                 body: AxumBytes| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let amz_date = headers.get("x-amz-date").is_some();
                    let sha_hdr = headers.get("x-amz-content-sha256").is_some();
                    if !auth.starts_with("AWS4-HMAC-SHA256 Credential=test-ak/")
                        || !amz_date
                        || !sha_hdr
                    {
                        return StatusCode::FORBIDDEN;
                    }
                    db.write().insert(key, body.to_vec());
                    StatusCode::OK
                },
            )
            .get(
                |AxumPath(key): AxumPath<String>,
                 headers: HeaderMap,
                 State(db): State<MockS3Store>| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if !auth.starts_with("AWS4-HMAC-SHA256 Credential=test-ak/") {
                        return (StatusCode::FORBIDDEN, Vec::new());
                    }
                    match db.read().get(&key) {
                        Some(data) => (StatusCode::OK, data.clone()),
                        None => (StatusCode::NOT_FOUND, Vec::new()),
                    }
                },
            )
            .delete(
                |AxumPath(key): AxumPath<String>, State(db): State<MockS3Store>| async move {
                    db.write().remove(&key);
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .with_state(Arc::clone(&store));

    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let s3_srv = tokio::spawn(async move {
        let _ = axum::serve(s3_listener, app).await;
    });

    // 2. Start Broker with tiny 200-byte segment roll size & S3 Tiered Storage enabled
    let mut cfg = Config::ephemeral();
    cfg.advanced.segment_size = "200B".into();
    cfg.tiered_storage.enabled = true;
    cfg.tiered_storage.backend = TieredBackendKind::S3;
    cfg.tiered_storage.s3_endpoint = Some(format!("http://{s3_addr}"));
    cfg.tiered_storage.s3_bucket = "rk-cold-bucket".into();
    cfg.tiered_storage.s3_region = "us-east-1".into();
    cfg.tiered_storage.s3_access_key = Some("test-ak".into());
    cfg.tiered_storage.s3_secret_key = Some("test-sk".into());

    let broker = Broker::start(cfg).await.unwrap();
    let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

    let _ = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "tiered-events".into(),
                num_partitions: 1,
                replication_factor: 1,
                configs: vec![
                    CreatableTopicConfig {
                        name: "remote.storage.enable".into(),
                        value: Some("true".into()),
                        ..Default::default()
                    },
                    CreatableTopicConfig {
                        name: "local.retention.bytes".into(),
                        value: Some("1".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    // 3. Produce 5 batches (each ~160B) with current timestamps to force sealed segments to roll
    let base_ts = broker.inner().clock.now_ms();
    for i in 0..5 {
        let mut b = RecordBatchBuilder::new(0, base_ts + i * 1000);
        b.push_record(
            Some(Bytes::from(format!("key-{i}"))),
            Some(Bytes::from(format!(
                "tiered-payload-{i}-{}",
                "X".repeat(90)
            ))),
        );
        let ResponseBody::Produce(pr) = rpc(
            &mut s,
            9,
            10 + i as i32,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "tiered-events".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(b.build().unwrap()),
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

    // 4. Trigger tiered storage offload & local eviction
    let uploaded = broker.inner().run_tiered_storage_cycle().await.unwrap();
    assert!(
        uploaded >= 2,
        "expected >=2 sealed segments uploaded to S3, got {uploaded}"
    );
    assert!(
        store.read().len() >= 2,
        "expected S3 mock bucket to hold offloaded segments"
    );

    // Confirm local disk truly evicted old segments (local_log_start_offset > 0, global log_start_offset == 0)
    let tp = rk_common::TopicPartition::new("tiered-events", 0);
    let log_arc = broker.inner().storage.get_partition(&tp).unwrap();
    {
        let log = log_arc.read();
        assert_eq!(log.log_start_offset(), 0);
        assert!(
            log.local_log_start_offset() > 0,
            "expected local segments to be evicted, local_start={}",
            log.local_log_start_offset()
        );
        assert_eq!(
            log.segment_count(),
            1,
            "only active segment should remain locally"
        );
    }

    // 5. Transparently Fetch all 5 records from offset 0 (spanning S3 cold segments + local hot segment!)
    let mut cursor = 0i64;
    let mut received = Vec::new();
    for seq in 0..10 {
        if cursor >= 5 {
            break;
        }
        let ResponseBody::Fetch(fr) = rpc(
            &mut s,
            12,
            100 + seq,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 300,
                min_bytes: 1,
                max_bytes: 1024 * 1024,
                topics: vec![FetchTopic {
                    topic: "tiered-events".into(),
                    partitions: vec![FetchPartition {
                        partition: 0,
                        fetch_offset: cursor,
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
        let pdata = &fr.responses[0].partitions[0];
        assert_eq!(pdata.error_code, 0, "fetch at offset {cursor} failed");
        let raw = pdata.records.as_ref().unwrap();
        for (hdr, frame) in rk_protocol::split_raw_batches(raw.clone()).unwrap() {
            let (_, recs) = decode_batch_records(&frame).unwrap();
            for r in recs {
                let val = String::from_utf8(r.value.unwrap().to_vec()).unwrap();
                received.push((hdr.base_offset + i64::from(r.offset_delta), val));
            }
            cursor = hdr.next_offset();
        }
    }

    assert_eq!(received.len(), 5);
    for (i, (off, val)) in received.iter().enumerate() {
        assert_eq!(*off, i as i64);
        assert!(val.starts_with(&format!("tiered-payload-{i}-")));
    }

    s3_srv.abort();
    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_tiered_cold_read_preserves_aborted_txns_and_read_committed() {
    let remote_dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::ephemeral();
    cfg.advanced.segment_size = "160B".into();
    cfg.advanced.hot_tail_cache = Some("0B".into());
    cfg.tiered_storage.enabled = true;
    cfg.tiered_storage.backend = rk_config::TieredBackendKind::LocalDir;
    cfg.tiered_storage.local_dir = Some(remote_dir.path().to_path_buf());

    let broker = Broker::start(cfg).await.unwrap();
    let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

    let _ = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "cold-txn".into(),
                num_partitions: 1,
                replication_factor: 1,
                configs: vec![
                    rk_protocol::messages::create_topics_request::CreatableTopicConfig {
                        name: "remote.storage.enable".into(),
                        value: Some("true".into()),
                        ..Default::default()
                    },
                    rk_protocol::messages::create_topics_request::CreatableTopicConfig {
                        name: "local.retention.ms".into(),
                        value: Some("0".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    // Produce & abort a transaction into segment 0
    let ResponseBody::InitProducerId(ip) = rpc(
        &mut s,
        4,
        2,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("cold-abort-tx".into()),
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
    let _ = rpc(
        &mut s,
        3,
        3,
        &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: "cold-abort-tx".into(),
            v3_and_below_producer_id: ip.producer_id,
            v3_and_below_producer_epoch: ip.producer_epoch,
            v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                name: "cold-txn".into(),
                partitions: vec![0],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let now_ms = broker.inner().clock.now_ms();
    let mut tb = RecordBatchBuilder::new(0, now_ms);
    tb.producer_id = ip.producer_id;
    tb.producer_epoch = ip.producer_epoch;
    tb.base_sequence = 0;
    tb.is_transactional = true;
    tb.push_record(
        None,
        Some(Bytes::from_static(
            b"aborted-cold-payload-padding-0123456789",
        )),
    );
    let _ = rpc(
        &mut s,
        9,
        4,
        &RequestBody::Produce(ProduceRequest {
            transactional_id: Some("cold-abort-tx".into()),
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "cold-txn".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(tb.build().unwrap()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::EndTxn(et) = rpc(
        &mut s,
        3,
        5,
        &RequestBody::EndTxn(EndTxnRequest {
            transactional_id: "cold-abort-tx".into(),
            producer_id: ip.producer_id,
            producer_epoch: ip.producer_epoch,
            committed: false,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(et.error_code, 0);

    // Push extra batches to roll segment 0 into a sealed segment
    for i in 0..4 {
        let mut b = RecordBatchBuilder::new(0, now_ms + 10 + i);
        b.push_record(
            None,
            Some(Bytes::from(format!(
                "roll-segment-padding-payload-{i}-0123456789abcdef"
            ))),
        );
        let _ = rpc(
            &mut s,
            9,
            10 + i as i32,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "cold-txn".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(b.build().unwrap()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;
    }

    // Run tiered storage cycle: offloads segment 0 (with aborted_txns) and evicts locally
    let uploaded = broker.inner().run_tiered_storage_cycle().await.unwrap();
    assert!(uploaded >= 1);

    // Cold read_committed fetch from offset 0 MUST include the aborted transaction metadata!
    let ResponseBody::Fetch(fr) = rpc(
        &mut s,
        11,
        20,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 1, // read_committed
            topics: vec![FetchTopic {
                topic: "cold-txn".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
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
    let p = &fr.responses[0].partitions[0];
    assert_eq!(p.error_code, 0);
    let aborted = p.aborted_transactions.as_ref().unwrap();
    assert!(
        aborted
            .iter()
            .any(|a| a.producer_id == ip.producer_id && a.first_offset == 0),
        "cold read_committed fetch lost aborted_transactions metadata: {aborted:?}"
    );

    broker.shutdown().await.unwrap();
}
