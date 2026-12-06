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
async fn live_three_node_cluster_replicates_acks_all_across_brokers() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let mut c1 = Config::standalone();
    c1.mode = RunMode::Cluster;
    c1.node_id = 1;
    c1.listen_addr = "127.0.0.1:0".into();
    c1.cluster_addr = "127.0.0.1:0".into();
    c1.http_addr = "127.0.0.1:0".into();
    c1.data_dirs = vec![d1.path().to_path_buf()];
    c1.rack = Some("az-1".into());
    let b1 = Broker::start(c1).await.unwrap();
    let seed = b1.cluster_addr().to_string();

    let mut c2 = Config::standalone();
    c2.mode = RunMode::Cluster;
    c2.node_id = 2;
    c2.listen_addr = "127.0.0.1:0".into();
    c2.cluster_addr = "127.0.0.1:0".into();
    c2.http_addr = "127.0.0.1:0".into();
    c2.data_dirs = vec![d2.path().to_path_buf()];
    c2.rack = Some("az-2".into());
    c2.seed_nodes = vec![seed.clone()];
    let b2 = Broker::start(c2).await.unwrap();

    let mut c3 = Config::standalone();
    c3.mode = RunMode::Cluster;
    c3.node_id = 3;
    c3.listen_addr = "127.0.0.1:0".into();
    c3.cluster_addr = "127.0.0.1:0".into();
    c3.http_addr = "127.0.0.1:0".into();
    c3.data_dirs = vec![d3.path().to_path_buf()];
    c3.rack = Some("az-3".into());
    c3.seed_nodes = vec![seed];
    let b3 = Broker::start(c3).await.unwrap();

    tokio::time::sleep(Duration::from_millis(200)).await;

    // Create RF=3 topic via Node 2 (Follower Controller -> forwards to Leader Node 1!)
    let mut s2 = connect(b2.kafka_addr()).await;
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s2,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "replicated-topic".into(),
                num_partitions: 1,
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
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Find leader broker for replicated-topic-0 and produce with acks=all (-1)
    let leader_id =
        b1.inner().metadata_cache.load().topics["replicated-topic"].partitions[&0].leader;
    let leader_addr = match leader_id {
        1 => b1.kafka_addr(),
        2 => b2.kafka_addr(),
        _ => b3.kafka_addr(),
    };
    let mut sl = connect(leader_addr).await;
    let mut rb = RecordBatchBuilder::new(0, 1_700_000_000_000);
    rb.push_record(
        Some(Bytes::from_static(b"rkey")),
        Some(Bytes::from_static(b"replicated-ok")),
    );

    let ResponseBody::Produce(pr) = rpc(
        &mut sl,
        9,
        2,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "replicated-topic".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(rb.build().unwrap()),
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
    assert_eq!(pr.responses[0].partition_responses[0].base_offset, 0);

    // Verify ALL 3 nodes physically replicated the record on disk!
    tokio::time::sleep(Duration::from_millis(200)).await;
    let tp = rk_common::TopicPartition::new("replicated-topic", 0);
    assert_eq!(
        b1.inner()
            .storage
            .get_partition(&tp)
            .unwrap()
            .read()
            .log_end_offset(),
        1
    );
    assert_eq!(
        b2.inner()
            .storage
            .get_partition(&tp)
            .unwrap()
            .read()
            .log_end_offset(),
        1
    );
    assert_eq!(
        b3.inner()
            .storage
            .get_partition(&tp)
            .unwrap()
            .read()
            .log_end_offset(),
        1
    );

    // Graceful controlled shutdown on leader transfers leadership cleanly!
    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_cluster_kill_active_controller_seamless_group_and_txn_failover() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();
    let make_node = |id: i32, dir: &std::path::Path, seeds: Vec<String>| {
        let mut c = Config::ephemeral();
        c.mode = RunMode::Cluster;
        c.node_id = id;
        c.data_dirs = vec![dir.to_path_buf()];
        c.seed_nodes = seeds;
        c.defaults.replication_factor = 3;
        c.defaults.min_insync_replicas = 2;
        c.advanced.replica_lag_time_max_ms = 1200;
        c
    };

    let b1 = Broker::start(make_node(1, d1.path(), vec![]))
        .await
        .unwrap();
    let seed1 = b1.cluster_addr().to_string();
    let b2 = Broker::start(make_node(2, d2.path(), vec![seed1.clone()]))
        .await
        .unwrap();
    let b3 = Broker::start(make_node(3, d3.path(), vec![seed1]))
        .await
        .unwrap();

    // Wait for all 3 brokers to join metadata & Raft quorum
    for _ in 0..60 {
        if b1.inner().metadata_cache.load().active_brokers().len() == 3
            && b2.inner().metadata_cache.load().active_brokers().len() == 3
            && b3.inner().metadata_cache.load().active_brokers().len() == 3
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(b1.inner().metadata_cache.load().active_brokers().len(), 3);

    // Identify the active Raft Controller (Node 1 initially)
    let orig_leader = b1.inner().raft.current_leader_id().await.unwrap();
    assert_eq!(orig_leader, 1);

    let mut s1 = TcpStream::connect(b1.kafka_addr()).await.unwrap();
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s1,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "ha-txn-topic".into(),
                num_partitions: 1,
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

    // Wait for topic metadata to replicate to b2 & b3
    for _ in 0..40 {
        if b2
            .inner()
            .metadata_cache
            .load()
            .topics
            .contains_key("ha-txn-topic")
            && b3
                .inner()
                .metadata_cache
                .load()
                .topics
                .contains_key("ha-txn-topic")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Commit consumer group offset=42 on active Controller Node 1
    let ResponseBody::OffsetCommit(oc) = rpc(
        &mut s1,
        8,
        2,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "ha-group".into(),
            topics: vec![OffsetCommitRequestTopic {
                name: "ha-txn-topic".into(),
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 42,
                    committed_leader_epoch: 1,
                    committed_metadata: Some("before-kill".into()),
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
    assert_eq!(oc.topics[0].partitions[0].error_code, 0);

    // 2. Start an active EOS transaction on Node 1: Init -> AddPartitions -> Produce -> AddOffsets -> TxnOffsetCommit
    let ResponseBody::InitProducerId(ip) = rpc(
        &mut s1,
        4,
        3,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("ha-eos-txn".into()),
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
    let pid = ip.producer_id;
    let pepoch = ip.producer_epoch;

    let ResponseBody::AddPartitionsToTxn(ap) = rpc(
        &mut s1,
        3,
        4,
        &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: "ha-eos-txn".into(),
            v3_and_below_producer_id: pid,
            v3_and_below_producer_epoch: pepoch,
            v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                name: "ha-txn-topic".into(),
                partitions: vec![0],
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
        ap.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    // Produce a transactional batch to the partition leader (could be any of b1/b2/b3)
    let part_leader_id =
        b1.inner().metadata_cache.load().topics["ha-txn-topic"].partitions[&0].leader;
    let leader_addr = match part_leader_id {
        1 => b1.kafka_addr(),
        2 => b2.kafka_addr(),
        _ => b3.kafka_addr(),
    };
    let mut s_leader = TcpStream::connect(leader_addr).await.unwrap();
    let mut tb = RecordBatchBuilder::new(0, b1.inner().clock.now_ms());
    tb.producer_id = pid;
    tb.producer_epoch = pepoch;
    tb.base_sequence = 0;
    tb.is_transactional = true;
    tb.push_record(
        Some(Bytes::from_static(b"txk")),
        Some(Bytes::from_static(b"tx-survives-controller-kill")),
    );
    let ResponseBody::Produce(tpr) = rpc(
        &mut s_leader,
        9,
        5,
        &RequestBody::Produce(ProduceRequest {
            transactional_id: Some("ha-eos-txn".into()),
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ha-txn-topic".into(),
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
    .await
    else {
        panic!();
    };
    assert_eq!(tpr.responses[0].partition_responses[0].error_code, 0);

    let ResponseBody::AddOffsetsToTxn(ao) = rpc(
        &mut s1,
        3,
        6,
        &RequestBody::AddOffsetsToTxn(AddOffsetsToTxnRequest {
            transactional_id: "ha-eos-txn".into(),
            producer_id: pid,
            producer_epoch: pepoch,
            group_id: "ha-group".into(),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ao.error_code, 0);

    let ResponseBody::TxnOffsetCommit(toc) = rpc(
        &mut s1,
        3,
        7,
        &RequestBody::TxnOffsetCommit(TxnOffsetCommitRequest {
            transactional_id: "ha-eos-txn".into(),
            group_id: "ha-group".into(),
            producer_id: pid,
            producer_epoch: pepoch,
            topics: vec![TxnOffsetCommitRequestTopic {
                name: "ha-txn-topic".into(),
                partitions: vec![TxnOffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 88,
                    committed_leader_epoch: 1,
                    committed_metadata: Some("after-controller-kill".into()),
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
    assert_eq!(toc.topics[0].partitions[0].error_code, 0);

    // 3. HARD CRASH active Raft Controller Node 1 mid-transaction (no graceful transfer!)
    let b1_kafka_addr = b1.kafka_addr();
    drop(s1);
    drop(s_leader);
    b1.crash_ungracefully().await;

    // 4. Wait for remaining 2 nodes (b2, b3) to elect a NEW Raft Controller and fence Node 1
    let mut new_controller_id = None;
    for _ in 0..100 {
        if let Some(lid) = b2.inner().raft.current_leader_id().await
            && (lid == 2 || lid == 3)
        {
            let m = if lid == 2 {
                b2.inner().metadata_cache.load()
            } else {
                b3.inner().metadata_cache.load()
            };
            if m.topics["ha-txn-topic"].partitions[&0].leader != 1 {
                new_controller_id = Some(lid);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let b2_lid = b2.inner().raft.current_leader_id().await;
    let b3_lid = b3.inner().raft.current_leader_id().await;
    let b1_still_listening = TcpStream::connect(b1_kafka_addr).await.is_ok();
    let new_ctrl = new_controller_id.unwrap_or_else(|| {
        panic!(
            "failover timeout: b2_lid={b2_lid:?}, b3_lid={b3_lid:?}, b1_still_listening={b1_still_listening}, b2_voters={:?}, b2_part={:?}",
            b2.inner().raft.voter_ids(),
            b2.inner().metadata_cache.load().topics.get("ha-txn-topic").map(|t| &t.partitions),
        )
    });
    let new_ctrl_addr = if new_ctrl == 2 {
        b2.kafka_addr()
    } else {
        b3.kafka_addr()
    };
    let mut s_ctrl = TcpStream::connect(new_ctrl_addr).await.unwrap();

    // 5. Verify pre-crash group offset=42 survived on the new Controller
    let ResponseBody::OffsetFetch(of_before) = rpc(
        &mut s_ctrl,
        8,
        20,
        &RequestBody::OffsetFetch(OffsetFetchRequest {
            groups: vec![OffsetFetchRequestGroup {
                group_id: "ha-group".into(),
                topics: Some(vec![OffsetFetchRequestTopics {
                    name: "ha-txn-topic".into(),
                    partition_indexes: vec![0],
                    ..Default::default()
                }]),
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
        of_before.groups[0].topics[0].partitions[0].committed_offset,
        42
    );

    // 6. Commit the IN-FLIGHT transaction directly on the NEW Controller!
    let ResponseBody::EndTxn(et) = rpc(
        &mut s_ctrl,
        3,
        21,
        &RequestBody::EndTxn(EndTxnRequest {
            transactional_id: "ha-eos-txn".into(),
            producer_id: pid,
            producer_epoch: pepoch,
            committed: true,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(
        et.error_code, 0,
        "EndTxn on new Controller after crash must succeed"
    );

    // 7. Verify atomic txn offset=88 committed & transaction state is CompleteCommit
    let ResponseBody::OffsetFetch(of_after) = rpc(
        &mut s_ctrl,
        8,
        22,
        &RequestBody::OffsetFetch(OffsetFetchRequest {
            groups: vec![OffsetFetchRequestGroup {
                group_id: "ha-group".into(),
                topics: Some(vec![OffsetFetchRequestTopics {
                    name: "ha-txn-topic".into(),
                    partition_indexes: vec![0],
                    ..Default::default()
                }]),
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
        of_after.groups[0].topics[0].partitions[0].committed_offset,
        88
    );

    let ResponseBody::DescribeTransactions(dt) = rpc(
        &mut s_ctrl,
        0,
        23,
        &RequestBody::DescribeTransactions(DescribeTransactionsRequest {
            transactional_ids: vec!["ha-eos-txn".into()],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dt.transaction_states[0].transaction_state, "CompleteCommit");

    b2.shutdown().await.unwrap();
    b3.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_disjoint_three_phase_partition_reassignment_preserves_data() {
    use rk_protocol::messages::alter_partition_reassignments_request::{
        AlterPartitionReassignmentsRequest, ReassignablePartition, ReassignableTopic,
    };

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let mk_node = |id: i32, dir: &std::path::Path, seeds: Vec<String>| {
        let mut c = Config::standalone();
        c.mode = RunMode::Cluster;
        c.node_id = id;
        c.listen_addr = "127.0.0.1:0".into();
        c.cluster_addr = "127.0.0.1:0".into();
        c.http_addr = "127.0.0.1:0".into();
        c.advertise_host = "127.0.0.1".into();
        c.data_dirs = vec![dir.to_path_buf()];
        c.seed_nodes = seeds;
        c
    };

    let b1 = Broker::start(mk_node(1, d1.path(), vec![])).await.unwrap();
    let seed = b1.cluster_addr().to_string();
    let b2 = Broker::start(mk_node(2, d2.path(), vec![seed.clone()]))
        .await
        .unwrap();
    let b3 = Broker::start(mk_node(3, d3.path(), vec![seed]))
        .await
        .unwrap();

    // Create 1-partition RF=1 topic placed explicitly on broker 1
    let mut s1 = TcpStream::connect(b1.kafka_addr()).await.unwrap();
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s1,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "migrate-me".into(),
                num_partitions: -1,
                replication_factor: -1,
                assignments: vec![
                    rk_protocol::messages::create_topics_request::CreatableReplicaAssignment {
                        partition_index: 0,
                        broker_ids: vec![1],
                        ..Default::default()
                    },
                ],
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

    // Produce 10 messages on broker 1
    for i in 0..10 {
        let mut b = RecordBatchBuilder::new(0, 1000 + i);
        b.push_record(None, Some(Bytes::from(format!("migrated-{i}"))));
        let ResponseBody::Produce(pr) = rpc(
            &mut s1,
            9,
            10 + i as i32,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "migrate-me".into(),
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

    // Disjoint reassignment: move [1] -> [2]
    let ResponseBody::AlterPartitionReassignments(apr) = rpc(
        &mut s1,
        0,
        30,
        &RequestBody::AlterPartitionReassignments(AlterPartitionReassignmentsRequest {
            timeout_ms: 5000,
            topics: vec![ReassignableTopic {
                name: "migrate-me".into(),
                partitions: vec![ReassignablePartition {
                    partition_index: 0,
                    replicas: Some(vec![2]),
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
    assert_eq!(apr.responses[0].partitions[0].error_code, 0);

    // Wait for Phase 2 replication & Phase 3 completion (replicas=[2], leader=2)
    let mut completed = false;
    for _ in 0..80 {
        let m = b2.inner().metadata_cache.load();
        if let Some(p) = m
            .topics
            .get("migrate-me")
            .and_then(|t| t.partitions.get(&0))
            && p.replicas == vec![2]
            && p.isr == vec![2]
            && p.leader == 2
            && p.adding_replicas.is_empty()
            && p.removing_replicas.is_empty()
        {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(completed, "disjoint reassignment [1]->[2] did not complete");

    // Verify ALL 10 historical messages are intact on the new leader (Broker 2)!
    let mut s2 = TcpStream::connect(b2.kafka_addr()).await.unwrap();
    let ResponseBody::Fetch(fr) = rpc(
        &mut s2,
        11,
        31,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            topics: vec![FetchTopic {
                topic: "migrate-me".into(),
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
    let raw = fr.responses[0].partitions[0].records.as_ref().unwrap();
    let batches = rk_protocol::split_raw_batches(raw.clone()).unwrap();
    assert_eq!(batches.len(), 10);
    for (idx, (_, frame)) in batches.iter().enumerate() {
        let (_, recs) = decode_batch_records(frame).unwrap();
        assert_eq!(
            recs[0].value.as_deref(),
            Some(format!("migrated-{idx}").as_bytes())
        );
    }

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_minority_offset_commit_and_acks_all_min_isr_shrink_rejected() {
    let chaos = rk_raft::ChaosNetworkController::new();
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let mk_cfg = |id: i32, dir: &std::path::Path, seeds: Vec<String>| {
        let mut c = Config::standalone();
        c.mode = RunMode::Cluster;
        c.node_id = id;
        c.listen_addr = "127.0.0.1:0".into();
        c.cluster_addr = "127.0.0.1:0".into();
        c.http_addr = "127.0.0.1:0".into();
        c.advertise_host = "127.0.0.1".into();
        c.data_dirs = vec![dir.to_path_buf()];
        c.seed_nodes = seeds;
        c.advanced.replica_lag_time_max_ms = 800;
        c
    };

    let b1 = Broker::start_with_faults(
        mk_cfg(1, d1.path(), vec![]),
        std::sync::Arc::new(rk_storage::PosixIo::new()),
        Some(chaos.clone()),
    )
    .await
    .unwrap();
    let seed = b1.cluster_addr().to_string();
    let b2 = Broker::start_with_faults(
        mk_cfg(2, d2.path(), vec![seed.clone()]),
        std::sync::Arc::new(rk_storage::PosixIo::new()),
        Some(chaos.clone()),
    )
    .await
    .unwrap();
    let b3 = Broker::start_with_faults(
        mk_cfg(3, d3.path(), vec![seed]),
        std::sync::Arc::new(rk_storage::PosixIo::new()),
        Some(chaos.clone()),
    )
    .await
    .unwrap();

    let mut s1 = TcpStream::connect(b1.kafka_addr()).await.unwrap();
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s1,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "min-isr-t".into(),
                num_partitions: -1,
                replication_factor: -1,
                assignments: vec![
                    rk_protocol::messages::create_topics_request::CreatableReplicaAssignment {
                        partition_index: 0,
                        broker_ids: vec![1, 2, 3],
                        ..Default::default()
                    },
                ],
                configs: vec![
                    rk_protocol::messages::create_topics_request::CreatableTopicConfig {
                        name: "min.insync.replicas".into(),
                        value: Some("3".into()),
                        ..Default::default()
                    },
                ],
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

    // 1. Isolate Broker 3 -> OffsetCommit to isolated minority broker MUST fail (CoordinatorNotAvailable)
    //    and MUST NOT mutate local group_coordinator memory!
    chaos.isolate_node(3, &[1, 2]);
    tokio::time::sleep(Duration::from_millis(600)).await;

    let mut s3 = TcpStream::connect(b3.kafka_addr()).await.unwrap();
    let ResponseBody::OffsetCommit(oc_fail) = rpc(
        &mut s3,
        8,
        2,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "isolated-g".into(),
            generation_id_or_member_epoch: -1,
            topics: vec![OffsetCommitRequestTopic {
                name: "min-isr-t".into(),
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 77,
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
    assert!(
        matches!(
            oc_fail.topics[0].partitions[0].error_code,
            c if c == ErrorCode::CoordinatorNotAvailable.code()
                || c == ErrorCode::NotCoordinator.code()
        ),
        "minority isolated broker must reject OffsetCommit instead of returning false success, got {}",
        oc_fail.topics[0].partitions[0].error_code
    );
    assert!(
        b3.inner()
            .group_coordinator
            .read()
            .fetch_offsets("isolated-g", None)
            .is_empty(),
        "failed OffsetCommit must not mutate local coordinator memory"
    );

    // 2. While Broker 3 is isolated, produce with acks=all to min.insync.replicas=3 on Leader 1:
    //    ISR shrinks from [1,2,3] -> [1,2] (< min_isr=3) during the in-flight wait -> MUST return
    //    NotEnoughReplicasAfterAppend (20) or NotEnoughReplicas (19), NEVER ErrorCode::None!
    let mut pb = RecordBatchBuilder::new(0, 9000);
    pb.push_record(None, Some(Bytes::from_static(b"must-not-fake-ack")));
    let ResponseBody::Produce(pr) = rpc(
        &mut s1,
        9,
        3,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 2000,
            topic_data: vec![TopicProduceData {
                name: "min-isr-t".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(pb.build().unwrap()),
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
    let ec = pr.responses[0].partition_responses[0].error_code;
    assert!(
        ec == ErrorCode::NotEnoughReplicasAfterAppend.code()
            || ec == ErrorCode::NotEnoughReplicas.code(),
        "expected NotEnoughReplicas(AfterAppend) when ISR drops below min_isr=3, got error_code={ec}"
    );

    chaos.heal_all();
    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_three_node_delete_records_failover_and_same_topic_recreate_isolated() {
    use rk_protocol::messages::create_topics_request::CreatableTopicConfig;

    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();

    let mk_cfg = |id: i32, dir: &std::path::Path, seeds: Vec<String>| {
        let mut c = Config::standalone();
        c.mode = RunMode::Cluster;
        c.node_id = id;
        c.listen_addr = "127.0.0.1:0".into();
        c.cluster_addr = "127.0.0.1:0".into();
        c.advertise_host = "127.0.0.1".into();
        c.data_dirs = vec![dir.to_path_buf()];
        c.seed_nodes = seeds;
        c.advanced.replica_lag_time_max_ms = 2_000;
        c
    };

    let b1 = Broker::start(mk_cfg(1, d1.path(), vec![])).await.unwrap();
    let seed = b1.cluster_addr().to_string();
    let b2 = Broker::start(mk_cfg(2, d2.path(), vec![seed.clone()]))
        .await
        .unwrap();
    let b3 = Broker::start(mk_cfg(3, d3.path(), vec![seed.clone()]))
        .await
        .unwrap();

    let mut s1 = TcpStream::connect(b1.kafka_addr()).await.unwrap();
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s1,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "del-failover".into(),
                num_partitions: 1,
                replication_factor: 3,
                configs: vec![CreatableTopicConfig {
                    name: "min.insync.replicas".into(),
                    value: Some("2".into()),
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
    assert_eq!(ct.topics[0].error_code, 0);

    let leader_id = b1.inner().metadata_cache.load().topics["del-failover"].partitions[&0].leader;
    let addr_of = |id: i32| match id {
        1 => b1.kafka_addr(),
        2 => b2.kafka_addr(),
        _ => b3.kafka_addr(),
    };
    let mut s_leader = TcpStream::connect(addr_of(leader_id)).await.unwrap();

    // Produce 5 messages with acks=all
    let mut pb = RecordBatchBuilder::new(0, 1000);
    for i in 0..5 {
        pb.push_record(None, Some(Bytes::from(format!("m-{i}"))));
    }
    let ResponseBody::Produce(pr) = rpc(
        &mut s_leader,
        9,
        2,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "del-failover".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(pb.build().unwrap()),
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

    // DeleteRecords(offset=3) on the leader -> waits until ISR followers persist log_start_offset=3
    let ResponseBody::DeleteRecords(dr) = rpc(
        &mut s_leader,
        2,
        3,
        &RequestBody::DeleteRecords(DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "del-failover".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: 3,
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
    assert_eq!(dr.topics[0].partitions[0].error_code, 0);
    assert_eq!(dr.topics[0].partitions[0].low_watermark, 3);

    // Gracefully shut down the original leader and wait for failover to a surviving replica
    drop(s_leader);
    drop(s1);
    let (survivors, b_opt1, b_opt2, b_opt3) = match leader_id {
        1 => {
            b1.shutdown().await.unwrap();
            (
                vec![(2, b2.kafka_addr()), (3, b3.kafka_addr())],
                None,
                Some(b2),
                Some(b3),
            )
        }
        2 => {
            b2.shutdown().await.unwrap();
            (
                vec![(1, b1.kafka_addr()), (3, b3.kafka_addr())],
                Some(b1),
                None,
                Some(b3),
            )
        }
        _ => {
            b3.shutdown().await.unwrap();
            (
                vec![(1, b1.kafka_addr()), (2, b2.kafka_addr())],
                Some(b1),
                Some(b2),
                None,
            )
        }
    };

    let mut new_leader = -1;
    for _ in 0..80 {
        let meta = b_opt1
            .as_ref()
            .or(b_opt2.as_ref())
            .unwrap()
            .inner()
            .metadata_cache
            .load();
        let cur = meta.topics["del-failover"].partitions[&0].leader;
        if cur >= 0 && cur != leader_id {
            new_leader = cur;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(new_leader > 0 && new_leader != leader_id);
    let new_leader_addr = survivors
        .iter()
        .find(|(id, _)| *id == new_leader)
        .unwrap()
        .1;
    let mut s_new = TcpStream::connect(new_leader_addr).await.unwrap();

    let ResponseBody::ListOffsets(lo_early) = rpc(
        &mut s_new,
        6,
        4,
        &RequestBody::ListOffsets(ListOffsetsRequest {
            replica_id: -1,
            isolation_level: 0,
            topics: vec![ListOffsetsTopic {
                name: "del-failover".into(),
                partitions: vec![ListOffsetsPartition {
                    partition_index: 0,
                    timestamp: -2,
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
    assert_eq!(lo_early.topics[0].partitions[0].error_code, 0);
    assert_eq!(
        lo_early.topics[0].partitions[0].offset, 3,
        "new leader after failover MUST preserve deleted low watermark = 3"
    );

    let ResponseBody::Fetch(f0) = rpc(
        &mut s_new,
        11,
        5,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 65536,
            isolation_level: 0,
            topics: vec![FetchTopic {
                topic: "del-failover".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 65536,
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
        f0.responses[0].partitions[0].error_code,
        ErrorCode::OffsetOutOfRange.code(),
        "offset 0 must remain unreadable after failover"
    );

    // Part B: Delete and recreate a same-named multi-partition topic across live brokers
    let mut ctrl_addr = None;
    for _ in 0..80 {
        for b in [b_opt1.as_ref(), b_opt2.as_ref(), b_opt3.as_ref()]
            .into_iter()
            .flatten()
        {
            if b.inner().raft.current_leader_id().await == Some(b.inner().config.node_id) {
                ctrl_addr = Some(b.kafka_addr());
                break;
            }
        }
        if ctrl_addr.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut s_ctrl = TcpStream::connect(ctrl_addr.expect("active controller must exist"))
        .await
        .unwrap();
    let ResponseBody::CreateTopics(ct2) = rpc(
        &mut s_ctrl,
        7,
        6,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "reuse-topic".into(),
                num_partitions: 2,
                replication_factor: 2,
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
    assert_eq!(ct2.topics[0].error_code, 0);
    let old_tid = ct2.topics[0].topic_id;

    // Write one message to each partition on its respective leader
    let meta_reuse = b_opt1
        .as_ref()
        .or(b_opt2.as_ref())
        .unwrap()
        .inner()
        .metadata_cache
        .load();
    for pid in 0..2 {
        let l_id = meta_reuse.topics["reuse-topic"].partitions[&pid].leader;
        let l_addr = survivors.iter().find(|(id, _)| *id == l_id).unwrap().1;
        let mut sp = TcpStream::connect(l_addr).await.unwrap();
        let mut b = RecordBatchBuilder::new(0, 2000 + pid as i64);
        b.push_record(None, Some(Bytes::from(format!("old-{pid}"))));
        let ResponseBody::Produce(pr) = rpc(
            &mut sp,
            9,
            10 + pid,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "reuse-topic".into(),
                    partition_data: vec![PartitionProduceData {
                        index: pid,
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

    // Delete on controller, then immediately recreate with same name
    let ResponseBody::DeleteTopics(dt) = rpc(
        &mut s_ctrl,
        6,
        20,
        &RequestBody::DeleteTopics(DeleteTopicsRequest {
            topics: vec![DeleteTopicState {
                name: Some("reuse-topic".into()),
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
    assert_eq!(dt.responses[0].error_code, 0);

    let ResponseBody::CreateTopics(ct3) = rpc(
        &mut s_ctrl,
        7,
        21,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "reuse-topic".into(),
                num_partitions: 2,
                replication_factor: 2,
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
    assert_eq!(ct3.topics[0].error_code, 0);
    assert_ne!(ct3.topics[0].topic_id, old_tid);

    // Every partition on every broker must be completely empty (0, 0) — ZERO stale data!
    let meta_new = b_opt1
        .as_ref()
        .or(b_opt2.as_ref())
        .unwrap()
        .inner()
        .metadata_cache
        .load();
    for pid in 0..2 {
        let l_id = meta_new.topics["reuse-topic"].partitions[&pid].leader;
        let l_addr = survivors.iter().find(|(id, _)| *id == l_id).unwrap().1;
        let mut sp = TcpStream::connect(l_addr).await.unwrap();
        let ResponseBody::ListOffsets(lo) = rpc(
            &mut sp,
            6,
            30 + pid,
            &RequestBody::ListOffsets(ListOffsetsRequest {
                replica_id: -1,
                isolation_level: 0,
                topics: vec![ListOffsetsTopic {
                    name: "reuse-topic".into(),
                    partitions: vec![ListOffsetsPartition {
                        partition_index: pid,
                        timestamp: -1,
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
            lo.topics[0].partitions[0].offset, 0,
            "recreated topic partition {pid} must start empty at offset 0"
        );
    }

    if let Some(b) = b_opt3 {
        b.shutdown().await.unwrap();
    }
    if let Some(b) = b_opt2 {
        b.shutdown().await.unwrap();
    }
    if let Some(b) = b_opt1 {
        b.shutdown().await.unwrap();
    }
}
