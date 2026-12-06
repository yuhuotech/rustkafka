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
async fn e2e_kip932_share_groups_concurrent_queue_ack_release_reject_and_leave() {
    use rk_protocol::messages::share_acknowledge_request::{
        AcknowledgePartition, AcknowledgeTopic, AcknowledgementBatch as ShareAckReqBatch,
        ShareAcknowledgeRequest,
    };
    use rk_protocol::messages::share_fetch_request::{
        FetchPartition as ShareFetchPart, FetchTopic as ShareFetchTopic, ShareFetchRequest,
    };
    use rk_protocol::messages::share_group_describe_request::ShareGroupDescribeRequest;
    use rk_protocol::messages::share_group_heartbeat_request::ShareGroupHeartbeatRequest;

    let broker = Broker::start_ephemeral().await.unwrap();
    let addr = broker.kafka_addr();
    let mut s1 = TcpStream::connect(addr).await.unwrap();
    let mut s2 = TcpStream::connect(addr).await.unwrap();

    // Create 1-partition queue topic and produce 6 records in a single batch
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s1,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "work-queue".into(),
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
    let topic_id = ct.topics[0].topic_id;
    assert!(!topic_id.is_nil());

    let mut b = RecordBatchBuilder::new(0, 1_750_000_000_000);
    for i in 0..6 {
        b.push_record(
            Some(Bytes::from(format!("job-{i}"))),
            Some(Bytes::from(format!("payload-{i}"))),
        );
    }
    let ResponseBody::Produce(pr) = rpc(
        &mut s1,
        9,
        2,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "work-queue".into(),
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

    // Both workers join the same Share Group on the 1-partition topic
    let ResponseBody::ShareGroupHeartbeat(hb1) = rpc(
        &mut s1,
        0,
        3,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "queue-workers".into(),
            member_id: String::new(),
            member_epoch: 0,
            subscribed_topic_names: Some(vec!["work-queue".into()]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(hb1.error_code, 0);
    let m1 = hb1.member_id.unwrap();
    assert_eq!(
        hb1.assignment.unwrap().topic_partitions[0].partitions,
        vec![0]
    );

    let ResponseBody::ShareGroupHeartbeat(hb2) = rpc(
        &mut s2,
        0,
        4,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "queue-workers".into(),
            member_id: String::new(),
            member_epoch: 0,
            subscribed_topic_names: Some(vec!["work-queue".into()]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(hb2.error_code, 0);
    let m2 = hb2.member_id.unwrap();

    // ShareGroupDescribe shows both members active
    let ResponseBody::ShareGroupDescribe(desc) = rpc(
        &mut s1,
        0,
        5,
        &RequestBody::ShareGroupDescribe(ShareGroupDescribeRequest {
            group_ids: vec!["queue-workers".into()],
            include_authorized_operations: false,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(desc.groups[0].error_code, 0);
    assert_eq!(desc.groups[0].members.len(), 2);

    // Worker 1 fetches up to 3 records (partition_max_bytes = 3 * 256 = 768 -> 3 records)
    let ResponseBody::ShareFetch(sf1) = rpc(
        &mut s1,
        0,
        6,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("queue-workers".into()),
            member_id: Some(m1.clone()),
            share_session_epoch: 0,
            max_wait_ms: 200,
            min_bytes: 1,
            max_bytes: 65536,
            topics: vec![ShareFetchTopic {
                topic_id,
                partitions: vec![ShareFetchPart {
                    partition_index: 0,
                    partition_max_bytes: 768,
                    acknowledgement_batches: vec![],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            forgotten_topics_data: vec![],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let p1 = &sf1.responses[0].partitions[0];
    assert_eq!(p1.error_code, 0);
    assert_eq!(p1.acquired_records.len(), 1);
    assert_eq!(p1.acquired_records[0].first_offset, 0);
    assert_eq!(p1.acquired_records[0].last_offset, 2);

    // Worker 2 concurrently fetches remaining 3 records from the SAME partition 0!
    let ResponseBody::ShareFetch(sf2) = rpc(
        &mut s2,
        0,
        7,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("queue-workers".into()),
            member_id: Some(m2.clone()),
            share_session_epoch: 0,
            max_wait_ms: 200,
            min_bytes: 1,
            max_bytes: 65536,
            topics: vec![ShareFetchTopic {
                topic_id,
                partitions: vec![ShareFetchPart {
                    partition_index: 0,
                    partition_max_bytes: 768,
                    acknowledgement_batches: vec![],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            forgotten_topics_data: vec![],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let p2 = &sf2.responses[0].partitions[0];
    assert_eq!(p2.error_code, 0);
    assert_eq!(p2.acquired_records[0].first_offset, 3);
    assert_eq!(p2.acquired_records[0].last_offset, 5);

    // Worker 1 accepts 0, releases 1, rejects 2 via ShareAcknowledge
    let ResponseBody::ShareAcknowledge(ack1) = rpc(
        &mut s1,
        0,
        8,
        &RequestBody::ShareAcknowledge(ShareAcknowledgeRequest {
            group_id: Some("queue-workers".into()),
            member_id: Some(m1.clone()),
            share_session_epoch: 1,
            topics: vec![AcknowledgeTopic {
                topic_id,
                partitions: vec![AcknowledgePartition {
                    partition_index: 0,
                    acknowledgement_batches: vec![ShareAckReqBatch {
                        first_offset: 0,
                        last_offset: 2,
                        acknowledge_types: vec![1, 2, 3], // Accept, Release, Reject
                        ..Default::default()
                    }],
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
    assert_eq!(ack1.error_code, 0);
    assert_eq!(ack1.responses[0].partitions[0].error_code, 0);

    // Worker 2 leaves without acking 3..=5 -> its locks are released immediately
    let ResponseBody::ShareGroupHeartbeat(leave2) = rpc(
        &mut s2,
        0,
        9,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "queue-workers".into(),
            member_id: m2,
            member_epoch: -1,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(leave2.error_code, 0);

    // Worker 1 fetches again -> receives released offset 1 (dc=2) + abandoned 3..=5 (dc=2), skipping rejected 2!
    let ResponseBody::ShareFetch(sf1_again) = rpc(
        &mut s1,
        0,
        10,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("queue-workers".into()),
            member_id: Some(m1),
            share_session_epoch: 2,
            max_wait_ms: 200,
            min_bytes: 1,
            max_bytes: 65536,
            topics: vec![ShareFetchTopic {
                topic_id,
                partitions: vec![ShareFetchPart {
                    partition_index: 0,
                    partition_max_bytes: 4096,
                    acknowledgement_batches: vec![],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            forgotten_topics_data: vec![],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let ar = &sf1_again.responses[0].partitions[0].acquired_records;
    assert_eq!(ar.len(), 2);
    assert_eq!(
        (ar[0].first_offset, ar[0].last_offset, ar[0].delivery_count),
        (1, 1, 2)
    );
    assert_eq!(
        (ar[1].first_offset, ar[1].last_offset, ar[1].delivery_count),
        (3, 5, 2)
    );

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_share_group_ack_state_persists_across_broker_restart() {
    use rk_protocol::messages::share_acknowledge_request::{
        AcknowledgePartition, AcknowledgeTopic, AcknowledgementBatch, ShareAcknowledgeRequest,
    };
    use rk_protocol::messages::share_fetch_request::{
        FetchPartition as ShareFetchPart, FetchTopic as ShareFetchTopic, ShareFetchRequest,
    };
    use rk_protocol::messages::share_group_heartbeat_request::ShareGroupHeartbeatRequest;

    let data_dir = tempfile::tempdir().unwrap();
    let mk_cfg = || {
        let mut c = Config::standalone();
        c.listen_addr = "127.0.0.1:0".into();
        c.cluster_addr = "127.0.0.1:0".into();
        c.data_dirs = vec![data_dir.path().to_path_buf()];
        c
    };

    let b1 = Broker::start(mk_cfg()).await.unwrap();
    let mut s = TcpStream::connect(b1.kafka_addr()).await.unwrap();
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "share-dur".into(),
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
    let topic_id = ct.topics[0].topic_id;

    // Produce 3 records (offsets 0, 1, 2)
    let mut pb = RecordBatchBuilder::new(0, 1000);
    for i in 0..3 {
        pb.push_record(None, Some(Bytes::from(format!("job-{i}"))));
    }
    let _ = rpc(
        &mut s,
        9,
        2,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "share-dur".into(),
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
    .await;

    let ResponseBody::ShareGroupHeartbeat(hb1) = rpc(
        &mut s,
        0,
        3,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "sg-persist".into(),
            member_id: String::new(),
            member_epoch: 0,
            subscribed_topic_names: Some(vec!["share-dur".into()]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let m1 = hb1.member_id.unwrap();

    let ResponseBody::ShareFetch(sf1) = rpc(
        &mut s,
        1,
        4,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("sg-persist".into()),
            member_id: Some(m1.clone()),
            share_session_epoch: 0,
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 65536,
            max_records: 10,
            batch_size: 10,
            topics: vec![ShareFetchTopic {
                topic_id,
                partitions: vec![ShareFetchPart {
                    partition_index: 0,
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
        sf1.responses[0].partitions[0].acquired_records[0].first_offset,
        0
    );
    assert_eq!(
        sf1.responses[0].partitions[0].acquired_records[0].last_offset,
        2
    );

    // Accept offset 0, Reject offset 1, leave offset 2 unacknowledged
    let ResponseBody::ShareAcknowledge(ack) = rpc(
        &mut s,
        1,
        5,
        &RequestBody::ShareAcknowledge(ShareAcknowledgeRequest {
            group_id: Some("sg-persist".into()),
            member_id: Some(m1),
            share_session_epoch: 1,
            topics: vec![AcknowledgeTopic {
                topic_id,
                partitions: vec![AcknowledgePartition {
                    partition_index: 0,
                    acknowledgement_batches: vec![AcknowledgementBatch {
                        first_offset: 0,
                        last_offset: 1,
                        acknowledge_types: vec![1, 3],
                        ..Default::default()
                    }],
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
    assert_eq!(ack.error_code, 0);
    assert_eq!(ack.responses[0].partitions[0].error_code, 0);

    // Restart broker on the exact same data directory!
    drop(s);
    b1.shutdown().await.unwrap();

    let b2 = Broker::start(mk_cfg()).await.unwrap();
    let mut s2 = TcpStream::connect(b2.kafka_addr()).await.unwrap();
    let ResponseBody::ShareGroupHeartbeat(hb2) = rpc(
        &mut s2,
        0,
        6,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "sg-persist".into(),
            member_id: String::new(),
            member_epoch: 0,
            subscribed_topic_names: Some(vec!["share-dur".into()]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let m2 = hb2.member_id.unwrap();

    let ResponseBody::ShareFetch(sf2) = rpc(
        &mut s2,
        1,
        7,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("sg-persist".into()),
            member_id: Some(m2),
            share_session_epoch: 0,
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 65536,
            max_records: 10,
            batch_size: 10,
            topics: vec![ShareFetchTopic {
                topic_id,
                partitions: vec![ShareFetchPart {
                    partition_index: 0,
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
    let acq2 = &sf2.responses[0].partitions[0].acquired_records;
    assert_eq!(acq2.len(), 1);
    assert_eq!(
        acq2[0].first_offset, 2,
        "Accepted offset 0 and Rejected offset 1 must NOT redeliver after restart"
    );
    assert_eq!(acq2[0].last_offset, 2);
    assert_eq!(
        acq2[0].delivery_count, 2,
        "Unacked offset 2 must redeliver with persisted delivery_count incremented to 2"
    );

    b2.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_kafka_4_4_full_77_apis_jbod_raft_share_streams_and_kip890() {
    use rk_protocol::messages::add_raft_voter_request::{
        AddRaftVoterRequest, Listener as VoterListener,
    };
    use rk_protocol::messages::alter_partition_reassignments_request::{
        AlterPartitionReassignmentsRequest, ReassignablePartition, ReassignableTopic,
    };
    use rk_protocol::messages::alter_replica_log_dirs_request::{
        AlterReplicaLogDir, AlterReplicaLogDirTopic, AlterReplicaLogDirsRequest,
    };
    use rk_protocol::messages::alter_share_group_offsets_request::{
        AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsRequestPartition,
        AlterShareGroupOffsetsRequestTopic,
    };
    use rk_protocol::messages::delete_share_group_offsets_request::{
        DeleteShareGroupOffsetsRequest, DeleteShareGroupOffsetsRequestTopic,
    };
    use rk_protocol::messages::delete_share_group_state_request::{
        DeleteShareGroupStateRequest, DeleteStateData, PartitionData as DelSharePart,
    };
    use rk_protocol::messages::describe_share_group_offsets_request::{
        DescribeShareGroupOffsetsRequest, DescribeShareGroupOffsetsRequestGroup,
        DescribeShareGroupOffsetsRequestTopic,
    };
    use rk_protocol::messages::initialize_share_group_state_request::{
        InitializeShareGroupStateRequest, InitializeStateData, PartitionData as InitSharePart,
    };
    use rk_protocol::messages::read_share_group_state_request::{
        PartitionData as ReadSharePart, ReadShareGroupStateRequest, ReadStateData,
    };
    use rk_protocol::messages::read_share_group_state_summary_request::{
        PartitionData as SumSharePart, ReadShareGroupStateSummaryRequest, ReadStateSummaryData,
    };
    use rk_protocol::messages::remove_raft_voter_request::RemoveRaftVoterRequest;
    use rk_protocol::messages::streams_group_describe_request::StreamsGroupDescribeRequest;
    use rk_protocol::messages::streams_group_heartbeat_request::{
        Endpoint as StreamsReqEndpoint, StreamsGroupHeartbeatRequest, Subtopology as StreamsReqSub,
        Topology as StreamsReqTopo,
    };
    use rk_protocol::messages::streams_group_topology_description_update_request::{
        StreamsGroupTopologyDescriptionUpdateRequest, TopologyDescription as UpdTopoDesc,
        TopologyDescriptionNode as UpdTopoNode, TopologyDescriptionSubtopology as UpdTopoSub,
    };
    use rk_protocol::messages::unregister_controller_request::UnregisterControllerRequest;
    use rk_protocol::messages::write_share_group_state_request::{
        PartitionData as WriteSharePart, StateBatch as WriteShareBatch,
        WriteShareGroupStateRequest, WriteStateData,
    };

    let d0 = tempfile::tempdir().unwrap();
    let d1 = tempfile::tempdir().unwrap();
    let mut cfg = Config::standalone();
    cfg.listen_addr = "127.0.0.1:0".into();
    cfg.cluster_addr = "127.0.0.1:0".into();
    cfg.http_addr = "127.0.0.1:0".into();
    cfg.data_dirs = vec![d0.path().to_path_buf(), d1.path().to_path_buf()];

    let broker = Broker::start(cfg).await.unwrap();
    let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

    // 1. ApiVersions v5: exact 77 broker-listener APIs with Kafka 4.4.0 ceilings
    let ResponseBody::ApiVersions(av) = rpc(
        &mut s,
        5,
        1,
        &RequestBody::ApiVersions(ApiVersionsRequest {
            client_software_name: "kafka-4.4-test".into(),
            client_software_version: "4.4.0".into(),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(av.error_code, 0);
    assert_eq!(
        av.api_keys.len(),
        77,
        "expected all 77 Kafka 4.4.0 broker APIs"
    );
    let max_v = |key: i16| -> i16 {
        av.api_keys
            .iter()
            .find(|a| a.api_key == key)
            .unwrap_or_else(|| panic!("missing API key {key}"))
            .max_version
    };
    assert_eq!(max_v(0), 13);
    assert_eq!(max_v(1), 18);
    assert_eq!(max_v(2), 11);
    assert_eq!(max_v(3), 13);
    assert_eq!(max_v(8), 10);
    assert_eq!(max_v(9), 10);
    assert_eq!(max_v(18), 5);
    assert_eq!(max_v(22), 6);
    assert_eq!(max_v(26), 5);
    assert_eq!(max_v(28), 6);
    assert_eq!(max_v(34), 2);
    assert_eq!(max_v(57), 2);
    assert_eq!(max_v(74), 1);
    assert_eq!(max_v(78), 2);
    assert_eq!(max_v(79), 2);
    assert_eq!(max_v(80), 1);
    assert_eq!(max_v(88), 1);
    assert_eq!(max_v(90), 1);
    assert_eq!(max_v(93), 0);
    assert_eq!(max_v(94), 0);

    // 2. Create topic and produce via Produce v13 (TopicId-only, no Name!)
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s,
        7,
        2,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "k44-topic".into(),
                num_partitions: 2,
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
    let tid = ct.topics[0].topic_id;

    let mut pb = RecordBatchBuilder::new(0, 1000);
    pb.push_record(
        Some(Bytes::from_static(b"k")),
        Some(Bytes::from_static(b"v13-by-id")),
    );
    let ResponseBody::Produce(pr13) = rpc(
        &mut s,
        13,
        3,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                topic_id: tid,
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
    assert_eq!(pr13.responses[0].topic_id, tid);
    assert_eq!(pr13.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(pr13.responses[0].partition_responses[0].base_offset, 0);

    // 3. OffsetCommit v10 & OffsetFetch v10 by TopicId
    let ResponseBody::OffsetCommit(oc10) = rpc(
        &mut s,
        10,
        4,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "g44".into(),
            generation_id_or_member_epoch: -1,
            topics: vec![OffsetCommitRequestTopic {
                topic_id: tid,
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 1,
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
    assert_eq!(oc10.topics[0].topic_id, tid);
    assert_eq!(oc10.topics[0].partitions[0].error_code, 0);

    let ResponseBody::OffsetFetch(of10) = rpc(
        &mut s,
        10,
        5,
        &RequestBody::OffsetFetch(OffsetFetchRequest {
            groups: vec![
                rk_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup {
                    group_id: "g44".into(),
                    topics: Some(vec![
                        rk_protocol::messages::offset_fetch_request::OffsetFetchRequestTopics {
                            topic_id: tid,
                            partition_indexes: vec![0],
                            ..Default::default()
                        },
                    ]),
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
    assert_eq!(of10.groups[0].topics[0].topic_id, tid);
    assert_eq!(of10.groups[0].topics[0].partitions[0].committed_offset, 1);

    // 4. AlterReplicaLogDirs (API 34): move k44-topic-0 across JBOD data_dirs & verify readable
    let target_dir_str = d1.path().to_string_lossy().to_string();
    let ResponseBody::AlterReplicaLogDirs(arld) = rpc(
        &mut s,
        2,
        6,
        &RequestBody::AlterReplicaLogDirs(AlterReplicaLogDirsRequest {
            dirs: vec![AlterReplicaLogDir {
                path: target_dir_str,
                topics: vec![AlterReplicaLogDirTopic {
                    name: "k44-topic".into(),
                    partitions: vec![0],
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
    assert_eq!(arld.results[0].partitions[0].error_code, 0);
    let ResponseBody::Fetch(fr_jbod) = rpc(
        &mut s,
        18,
        7,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 65536,
            topics: vec![FetchTopic {
                topic_id: tid,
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
    assert_eq!(fr_jbod.responses[0].partitions[0].error_code, 0);
    assert!(
        !fr_jbod.responses[0].partitions[0]
            .records
            .as_ref()
            .unwrap()
            .is_empty()
    );

    // 5. KIP-890 EndTxn v5 bumps producer_epoch & ListTransactions v2 pattern filter
    let ResponseBody::InitProducerId(ip) = rpc(
        &mut s,
        6,
        8,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("kip890-tx".into()),
            transaction_timeout_ms: 30_000,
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
        9,
        &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: "kip890-tx".into(),
            v3_and_below_producer_id: ip.producer_id,
            v3_and_below_producer_epoch: ip.producer_epoch,
            v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                name: "k44-topic".into(),
                partitions: vec![0],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::EndTxn(et5) = rpc(
        &mut s,
        5,
        10,
        &RequestBody::EndTxn(EndTxnRequest {
            transactional_id: "kip890-tx".into(),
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
    assert_eq!(et5.error_code, 0);
    assert_eq!(et5.producer_id, ip.producer_id);
    assert_eq!(et5.producer_epoch, ip.producer_epoch + 1);

    let ResponseBody::ListTransactions(lt2) = rpc(
        &mut s,
        2,
        11,
        &RequestBody::ListTransactions(ListTransactionsRequest {
            transactional_id_pattern: Some("^kip890-.*$".into()),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(lt2.error_code, 0);
    assert_eq!(lt2.transaction_states.len(), 1);

    // 6. Share Group State & Offsets APIs (83-87, 90-92)
    let ResponseBody::InitializeShareGroupState(isgs) = rpc(
        &mut s,
        0,
        12,
        &RequestBody::InitializeShareGroupState(InitializeShareGroupStateRequest {
            group_id: "sg-admin".into(),
            topics: vec![InitializeStateData {
                topic_id: tid,
                partitions: vec![InitSharePart {
                    partition: 0,
                    state_epoch: 1,
                    start_offset: 0,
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
    assert_eq!(isgs.results[0].partitions[0].error_code, 0);

    let ResponseBody::WriteShareGroupState(wsgs) = rpc(
        &mut s,
        1,
        13,
        &RequestBody::WriteShareGroupState(WriteShareGroupStateRequest {
            group_id: "sg-admin".into(),
            topics: vec![WriteStateData {
                topic_id: tid,
                partitions: vec![WriteSharePart {
                    partition: 0,
                    state_epoch: 2,
                    start_offset: 0,
                    delivery_complete_count: 1,
                    state_batches: vec![WriteShareBatch {
                        first_offset: 0,
                        last_offset: 0,
                        delivery_state: 0,
                        delivery_count: 1,
                        ..Default::default()
                    }],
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
    assert_eq!(wsgs.results[0].partitions[0].error_code, 0);

    let ResponseBody::ReadShareGroupState(rsgs) = rpc(
        &mut s,
        0,
        14,
        &RequestBody::ReadShareGroupState(ReadShareGroupStateRequest {
            group_id: "sg-admin".into(),
            topics: vec![ReadStateData {
                topic_id: tid,
                partitions: vec![ReadSharePart {
                    partition: 0,
                    leader_epoch: 0,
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
    assert_eq!(rsgs.results[0].partitions[0].state_epoch, 2);
    assert_eq!(rsgs.results[0].partitions[0].state_batches.len(), 1);

    let ResponseBody::ReadShareGroupStateSummary(rsgss) = rpc(
        &mut s,
        1,
        15,
        &RequestBody::ReadShareGroupStateSummary(ReadShareGroupStateSummaryRequest {
            group_id: "sg-admin".into(),
            topics: vec![ReadStateSummaryData {
                topic_id: tid,
                partitions: vec![SumSharePart {
                    partition: 0,
                    leader_epoch: 0,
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
    assert_eq!(rsgss.results[0].partitions[0].delivery_complete_count, 1);

    let ResponseBody::AlterShareGroupOffsets(asgo) = rpc(
        &mut s,
        0,
        16,
        &RequestBody::AlterShareGroupOffsets(AlterShareGroupOffsetsRequest {
            group_id: "sg-admin".into(),
            topics: vec![AlterShareGroupOffsetsRequestTopic {
                topic_name: "k44-topic".into(),
                partitions: vec![AlterShareGroupOffsetsRequestPartition {
                    partition_index: 0,
                    start_offset: 1,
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
    assert_eq!(asgo.error_code, 0);
    assert_eq!(asgo.responses[0].partitions[0].error_code, 0);

    let ResponseBody::DescribeShareGroupOffsets(dsgo) = rpc(
        &mut s,
        1,
        17,
        &RequestBody::DescribeShareGroupOffsets(DescribeShareGroupOffsetsRequest {
            groups: vec![DescribeShareGroupOffsetsRequestGroup {
                group_id: "sg-admin".into(),
                topics: Some(vec![DescribeShareGroupOffsetsRequestTopic {
                    topic_name: "k44-topic".into(),
                    partitions: vec![0],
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
    assert_eq!(dsgo.groups[0].topics[0].partitions[0].start_offset, 1);

    let ResponseBody::DeleteShareGroupOffsets(delsgo) = rpc(
        &mut s,
        0,
        18,
        &RequestBody::DeleteShareGroupOffsets(DeleteShareGroupOffsetsRequest {
            group_id: "sg-admin".into(),
            topics: vec![DeleteShareGroupOffsetsRequestTopic {
                topic_name: "k44-topic".into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(delsgo.responses[0].error_code, 0);

    let ResponseBody::DeleteShareGroupState(delst) = rpc(
        &mut s,
        0,
        19,
        &RequestBody::DeleteShareGroupState(DeleteShareGroupStateRequest {
            group_id: "sg-admin".into(),
            topics: vec![DeleteStateData {
                topic_id: tid,
                partitions: vec![DelSharePart {
                    partition: 0,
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
    assert_eq!(delst.results[0].partitions[0].error_code, 0);

    // 7. KIP-1071 Streams Group Protocol APIs (88, 93, 89)
    let ResponseBody::StreamsGroupHeartbeat(shb) = rpc(
        &mut s,
        1,
        20,
        &RequestBody::StreamsGroupHeartbeat(StreamsGroupHeartbeatRequest {
            group_id: "streams-app-1".into(),
            member_id: String::new(),
            member_epoch: 0,
            endpoint_information_epoch: 0,
            rebalance_timeout_ms: 30_000,
            topology: Some(StreamsReqTopo {
                epoch: 1,
                subtopologies: vec![StreamsReqSub {
                    subtopology_id: "0".into(),
                    source_topics: vec!["k44-topic".into()],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            user_endpoint: Some(StreamsReqEndpoint {
                host: "app-1.local".into(),
                port: 8080,
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(shb.error_code, 0);
    assert!(shb.topology_description_required);
    assert_eq!(shb.active_tasks.as_ref().unwrap()[0].partitions, vec![0, 1]);
    assert_eq!(shb.partitions_by_user_endpoint.as_ref().unwrap().len(), 1);

    let ResponseBody::StreamsGroupTopologyDescriptionUpdate(stdu) = rpc(
        &mut s,
        0,
        21,
        &RequestBody::StreamsGroupTopologyDescriptionUpdate(
            StreamsGroupTopologyDescriptionUpdateRequest {
                group_id: "streams-app-1".into(),
                member_id: shb.member_id.clone(),
                topology_epoch: 1,
                topology_description: UpdTopoDesc {
                    subtopologies: vec![UpdTopoSub {
                        subtopology_id: "0".into(),
                        nodes: vec![UpdTopoNode {
                            name: "KSTREAM-SOURCE-0".into(),
                            node_type: 1,
                            source_topics: vec!["k44-topic".into()],
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    global_stores: Vec::new(),
                    ..Default::default()
                },
                ..Default::default()
            },
        ),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(stdu.error_code, 0);

    let ResponseBody::StreamsGroupDescribe(sgd) = rpc(
        &mut s,
        1,
        22,
        &RequestBody::StreamsGroupDescribe(StreamsGroupDescribeRequest {
            group_ids: vec!["streams-app-1".into()],
            include_authorized_operations: false,
            include_topology_description: true,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(sgd.groups[0].error_code, 0);
    assert_eq!(sgd.groups[0].group_state, "Stable");
    assert!(sgd.groups[0].topology_description.is_some());

    // 8. AlterPartitionReassignments v1 (allow_replication_factor_change=false rejects RF change)
    let ResponseBody::AlterPartitionReassignments(apr1) = rpc(
        &mut s,
        1,
        23,
        &RequestBody::AlterPartitionReassignments(AlterPartitionReassignmentsRequest {
            timeout_ms: 5000,
            allow_replication_factor_change: false,
            topics: vec![ReassignableTopic {
                name: "k44-topic".into(),
                partitions: vec![ReassignablePartition {
                    partition_index: 0,
                    replicas: Some(vec![1, 2]),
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
        apr1.responses[0].partitions[0].error_code,
        ErrorCode::InvalidReplicaAssignment.code()
    );

    // 9. Raft Voter & Controller Unregister guards (80, 81, 94)
    let ResponseBody::AddRaftVoter(arv) = rpc(
        &mut s,
        1,
        24,
        &RequestBody::AddRaftVoter(AddRaftVoterRequest {
            voter_id: 1,
            listeners: vec![VoterListener {
                name: "CONTROLLER".into(),
                host: "127.0.0.1".into(),
                port: 9093,
                ..Default::default()
            }],
            ack_when_committed: true,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(arv.error_code, ErrorCode::DuplicateVoter.code());

    let ResponseBody::RemoveRaftVoter(rrv) = rpc(
        &mut s,
        0,
        25,
        &RequestBody::RemoveRaftVoter(RemoveRaftVoterRequest {
            voter_id: 99,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(rrv.error_code, ErrorCode::VoterNotFound.code());

    let ResponseBody::UnregisterController(uc) = rpc(
        &mut s,
        0,
        26,
        &RequestBody::UnregisterController(UnregisterControllerRequest {
            controller_id: 99,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(uc.error_code, ErrorCode::ControllerIdNotRegistered.code());

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn enterprise_batch4_and_batch5_protocol_and_security_regressions() {
    use rk_protocol::messages::alter_configs_request::{
        AlterConfigsRequest, AlterConfigsResource, AlterableConfig,
    };
    use rk_protocol::messages::create_acls_request::{AclCreation, CreateAclsRequest};
    use rk_protocol::messages::share_fetch_request::{
        AcknowledgementBatch as SfAckBatch, FetchPartition as SfPart, FetchTopic as SfTopic,
        ShareFetchRequest,
    };
    use rk_protocol::messages::share_group_heartbeat_request::ShareGroupHeartbeatRequest;

    let broker = Broker::start_ephemeral().await.unwrap();
    let mut s = connect(broker.kafka_addr()).await;

    // 1. CreateTopics rejects num_partitions=0 (only -1 uses broker default), then succeeds on -1
    let ResponseBody::CreateTopics(ct_bad) = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "ent-b5".into(),
                num_partitions: 0,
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
    assert_eq!(
        ct_bad.topics[0].error_code,
        ErrorCode::InvalidPartitions.code()
    );

    let ResponseBody::CreateTopics(ct_ok) = rpc(
        &mut s,
        7,
        2,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "ent-b5".into(),
                num_partitions: -1,
                replication_factor: -1,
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
    assert_eq!(ct_ok.topics[0].error_code, 0);
    let tid = ct_ok.topics[0].topic_id;

    // 2. Produce rejects invalid acks=2 and forged client control batch
    let mut b_ok = RecordBatchBuilder::new(0, 1_700_000_000_000);
    b_ok.push_record(
        Some(Bytes::from_static(b"k1")),
        Some(Bytes::from_static(b"v1")),
    );
    let valid_bytes = b_ok.build().unwrap();

    let ResponseBody::Produce(pr_bad_acks) = rpc(
        &mut s,
        9,
        3,
        &RequestBody::Produce(ProduceRequest {
            acks: 2,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ent-b5".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(valid_bytes.clone()),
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
        pr_bad_acks.responses[0].partition_responses[0].error_code,
        ErrorCode::InvalidRequiredAcks.code()
    );

    let forged_ctrl =
        rk_protocol::build_txn_control_batch(0, 0, 1_700_000_000_000, 1, 0, 0, true).unwrap();
    let ResponseBody::Produce(pr_ctrl) = rpc(
        &mut s,
        9,
        4,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ent-b5".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(forged_ctrl),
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
        pr_ctrl.responses[0].partition_responses[0].error_code,
        ErrorCode::InvalidRecord.code()
    );

    // Produce 1 valid record
    let ResponseBody::Produce(pr_ok) = rpc(
        &mut s,
        9,
        5,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ent-b5".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(valid_bytes),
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
    assert_eq!(pr_ok.responses[0].partition_responses[0].error_code, 0);

    // 3. KIP-227 FetchSession full -> incremental unchanged -> close (-1)
    let ResponseBody::Fetch(f_full) = rpc(
        &mut s,
        13,
        6,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 20,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            session_id: 0,
            session_epoch: 0,
            topics: vec![FetchTopic {
                topic: "ent-b5".into(),
                topic_id: tid,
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
    assert_eq!(f_full.error_code, 0);
    assert!(
        f_full.session_id > 0,
        "KIP-227 full fetch must allocate a positive session_id"
    );
    assert_eq!(f_full.responses.len(), 1);

    // Incremental fetch epoch=1 updates fetch_offset=1
    let ResponseBody::Fetch(f_inc1) = rpc(
        &mut s,
        13,
        7,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 20,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            session_id: f_full.session_id,
            session_epoch: 1,
            topics: vec![FetchTopic {
                topic: "ent-b5".into(),
                topic_id: tid,
                partitions: vec![FetchPartition {
                    partition: 0,
                    fetch_offset: 1,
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
    assert_eq!(f_inc1.error_code, 0);
    assert_eq!(f_inc1.session_id, f_full.session_id);

    // Incremental fetch epoch=2 with empty topics list omits unchanged partition per KIP-227
    let ResponseBody::Fetch(f_inc2) = rpc(
        &mut s,
        13,
        8,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 20,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            session_id: f_full.session_id,
            session_epoch: 2,
            topics: Vec::new(),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(f_inc2.error_code, 0);
    assert_eq!(f_inc2.session_id, f_full.session_id);
    assert!(
        f_inc2.responses.is_empty(),
        "unchanged partition must be omitted in incremental FetchResponse"
    );

    // Close session with epoch=-1
    let ResponseBody::Fetch(f_close) = rpc(
        &mut s,
        13,
        9,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 10,
            min_bytes: 1,
            max_bytes: 1024,
            session_id: f_full.session_id,
            session_epoch: -1,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(f_close.error_code, 0);
    assert_eq!(f_close.session_id, 0);

    // 4. ShareFetch closing session (-1) processes piggybacked ACKs and returns ack results
    let ResponseBody::ShareGroupHeartbeat(shb) = rpc(
        &mut s,
        1,
        9,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "sg-close-ack".into(),
            member_id: "m-close-1".into(),
            member_epoch: 0,
            subscribed_topic_names: Some(vec!["ent-b5".into()]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(shb.error_code, 0);

    let ResponseBody::ShareFetch(sf1) = rpc(
        &mut s,
        1,
        10,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("sg-close-ack".into()),
            member_id: Some("m-close-1".into()),
            share_session_epoch: 0,
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 65536,
            max_records: 10,
            topics: vec![SfTopic {
                topic_id: tid,
                partitions: vec![SfPart {
                    partition_index: 0,
                    acknowledgement_batches: Vec::new(),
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
    assert_eq!(sf1.error_code, 0);
    assert_eq!(sf1.responses[0].partitions[0].acquired_records.len(), 1);

    // Close ShareFetch session (-1) while piggybacking Accept ACK for offset 0
    let ResponseBody::ShareFetch(sf_close) = rpc(
        &mut s,
        1,
        11,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("sg-close-ack".into()),
            member_id: Some("m-close-1".into()),
            share_session_epoch: -1,
            max_wait_ms: 10,
            min_bytes: 1,
            max_bytes: 65536,
            max_records: 0,
            topics: vec![SfTopic {
                topic_id: tid,
                partitions: vec![SfPart {
                    partition_index: 0,
                    acknowledgement_batches: vec![SfAckBatch {
                        first_offset: 0,
                        last_offset: 0,
                        acknowledge_types: vec![1], // Accept
                        ..Default::default()
                    }],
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
    assert_eq!(sf_close.error_code, 0);
    assert_eq!(sf_close.responses.len(), 1);
    assert_eq!(
        sf_close.responses[0].partitions[0].acknowledge_error_code,
        0
    );

    // 5. AlterConfigs performs true full replacement & supports cluster-default broker configs
    let ResponseBody::AlterConfigs(ac1) = rpc(
        &mut s,
        2,
        12,
        &RequestBody::AlterConfigs(AlterConfigsRequest {
            resources: vec![
                AlterConfigsResource {
                    resource_type: 2,
                    resource_name: "ent-b5".into(),
                    configs: vec![
                        AlterableConfig {
                            name: "retention.ms".into(),
                            value: Some("120000".into()),
                            ..Default::default()
                        },
                        AlterableConfig {
                            name: "cleanup.policy".into(),
                            value: Some("compact".into()),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                AlterConfigsResource {
                    resource_type: 4,
                    resource_name: String::new(),
                    configs: vec![AlterableConfig {
                        name: "log.retention.ms".into(),
                        value: Some("3600000".into()),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ],
            validate_only: false,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ac1.responses[0].error_code, 0);
    assert_eq!(ac1.responses[1].error_code, 0);

    // Second AlterConfigs omits cleanup.policy -> MUST delete cleanup.policy
    let ResponseBody::AlterConfigs(ac2) = rpc(
        &mut s,
        2,
        13,
        &RequestBody::AlterConfigs(AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "ent-b5".into(),
                configs: vec![AlterableConfig {
                    name: "retention.ms".into(),
                    value: Some("240000".into()),
                    ..Default::default()
                }],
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
    assert_eq!(ac2.responses[0].error_code, 0);
    let meta_after = broker.inner().metadata_cache.load();
    assert_eq!(
        meta_after.topics["ent-b5"]
            .configs
            .get("retention.ms")
            .map(String::as_str),
        Some("240000")
    );
    assert!(
        !meta_after.topics["ent-b5"]
            .configs
            .contains_key("cleanup.policy"),
        "AlterConfigs must delete keys omitted from full replacement request"
    );
    assert_eq!(
        meta_after
            .cluster_broker_configs
            .get("log.retention.ms")
            .map(String::as_str),
        Some("3600000")
    );

    // 6. KIP-290 DescribeAcls MATCH (2) matches both LITERAL and PREFIXED bindings
    let ResponseBody::CreateAcls(ca) = rpc(
        &mut s,
        3,
        14,
        &RequestBody::CreateAcls(CreateAclsRequest {
            creations: vec![
                AclCreation {
                    resource_type: 2,
                    resource_name: "orders-".into(),
                    resource_pattern_type: 4, // PREFIXED
                    principal: "User:svc".into(),
                    host: "*".into(),
                    operation: 3,
                    permission_type: 3,
                    ..Default::default()
                },
                AclCreation {
                    resource_type: 2,
                    resource_name: "orders-v1".into(),
                    resource_pattern_type: 3, // LITERAL
                    principal: "User:svc".into(),
                    host: "*".into(),
                    operation: 4,
                    permission_type: 3,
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
    assert!(ca.results.iter().all(|r| r.error_code == 0));

    let ResponseBody::DescribeAcls(da) = rpc(
        &mut s,
        3,
        15,
        &RequestBody::DescribeAcls(DescribeAclsRequest {
            resource_type_filter: 2,
            resource_name_filter: Some("orders-v1".into()),
            pattern_type_filter: 2, // MATCH
            principal_filter: None,
            host_filter: None,
            operation: 1,
            permission_type: 1,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(da.error_code, 0);
    assert_eq!(
        da.resources.len(),
        2,
        "KIP-290 MATCH must match both PREFIXED 'orders-' and LITERAL 'orders-v1'"
    );

    // 7. DeleteTopics with unknown non-nil topic_id returns UnknownTopicId (100)
    let ResponseBody::DeleteTopics(dt_unk) = rpc(
        &mut s,
        6,
        16,
        &RequestBody::DeleteTopics(DeleteTopicsRequest {
            topics: vec![DeleteTopicState {
                name: None,
                topic_id: uuid::Uuid::new_v4(),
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
        dt_unk.responses[0].error_code,
        ErrorCode::UnknownTopicId.code()
    );

    broker.shutdown().await.unwrap();
}
