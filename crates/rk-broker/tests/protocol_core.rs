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
async fn full_kafka_protocol_suite_over_tcp() {
    let broker = Broker::start_ephemeral().await.unwrap();
    let mut s = connect(broker.kafka_addr()).await;

    // 1. ApiVersions v3
    let ResponseBody::ApiVersions(av) = rpc(
        &mut s,
        3,
        1,
        &RequestBody::ApiVersions(ApiVersionsRequest::default()),
    )
    .await
    else {
        panic!("expected ApiVersions");
    };
    assert_eq!(av.error_code, 0);
    assert!(av.api_keys.len() >= 50);

    // 2. CreateTopics v7 + Metadata v12 + CreatePartitions + DescribeConfigs + IncrementalAlterConfigs
    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s,
        7,
        2,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "orders".into(),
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

    let ResponseBody::Metadata(meta) = rpc(
        &mut s,
        12,
        3,
        &RequestBody::Metadata(MetadataRequest {
            topics: Some(vec![MetadataRequestTopic {
                name: Some("orders".into()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(meta.topics[0].partitions.len(), 2);

    let ResponseBody::CreatePartitions(cp) = rpc(
        &mut s,
        3,
        4,
        &RequestBody::CreatePartitions(CreatePartitionsRequest {
            topics: vec![CreatePartitionsTopic {
                name: "orders".into(),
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
    assert_eq!(cp.results[0].error_code, 0);

    let ResponseBody::IncrementalAlterConfigs(iac) = rpc(
        &mut s,
        1,
        5,
        &RequestBody::IncrementalAlterConfigs(IncrementalAlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "orders".into(),
                configs: vec![AlterableConfig {
                    name: "retention.ms".into(),
                    config_operation: 0,
                    value: Some("3600000".into()),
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
    assert_eq!(iac.responses[0].error_code, 0);

    let ResponseBody::DescribeConfigs(dc) = rpc(
        &mut s,
        4,
        6,
        &RequestBody::DescribeConfigs(DescribeConfigsRequest {
            resources: vec![DescribeConfigsResource {
                resource_type: 2,
                resource_name: "orders".into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dc.results[0].configs[0].name, "retention.ms");

    // 3. Produce v9 (Zstd compressed!) + Fetch v12 + ListOffsets v7 + DeleteRecords
    let mut builder = RecordBatchBuilder::new(0, 1_700_000_000_000);
    builder.compression = CompressionType::Zstd;
    builder.push_record(
        Some(Bytes::from_static(b"ord-1")),
        Some(Bytes::from_static(b"paid")),
    );
    builder.push_record(
        Some(Bytes::from_static(b"ord-2")),
        Some(Bytes::from_static(b"shipped")),
    );
    let batch_bytes = builder.build().unwrap();

    let ResponseBody::Produce(pr) = rpc(
        &mut s,
        9,
        7,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "orders".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(batch_bytes),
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

    let ResponseBody::Fetch(fr) = rpc(
        &mut s,
        12,
        8,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            topics: vec![FetchTopic {
                topic: "orders".into(),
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
    let fetched_raw = fr.responses[0].partitions[0].records.as_ref().unwrap();
    let (_, decoded_recs) = decode_batch_records(fetched_raw).unwrap();
    assert_eq!(decoded_recs.len(), 2);
    assert_eq!(decoded_recs[0].value.as_deref(), Some(b"paid".as_slice()));

    let ResponseBody::ListOffsets(lo) = rpc(
        &mut s,
        7,
        9,
        &RequestBody::ListOffsets(ListOffsetsRequest {
            replica_id: -1,
            topics: vec![ListOffsetsTopic {
                name: "orders".into(),
                partitions: vec![ListOffsetsPartition {
                    partition_index: 0,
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
    assert_eq!(lo.topics[0].partitions[0].offset, 2);

    // 4. Classic Consumer Group + OffsetCommit/Fetch + List/Describe/DeleteGroups
    let ResponseBody::FindCoordinator(fc) = rpc(
        &mut s,
        4,
        10,
        &RequestBody::FindCoordinator(FindCoordinatorRequest {
            key_type: 0,
            coordinator_keys: vec!["cg-1".into()],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(fc.coordinators[0].error_code, 0);

    let ResponseBody::JoinGroup(jg1) = rpc(
        &mut s,
        9,
        11,
        &RequestBody::JoinGroup(JoinGroupRequest {
            group_id: "cg-1".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol {
                name: "range".into(),
                metadata: Bytes::from_static(b"sub"),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(jg1.error_code, ErrorCode::MemberIdRequired.code());

    let ResponseBody::JoinGroup(jg2) = rpc(
        &mut s,
        9,
        12,
        &RequestBody::JoinGroup(JoinGroupRequest {
            group_id: "cg-1".into(),
            member_id: jg1.member_id.clone(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol {
                name: "range".into(),
                metadata: Bytes::from_static(b"sub"),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(jg2.error_code, 0);

    let ResponseBody::SyncGroup(sg) = rpc(
        &mut s,
        5,
        13,
        &RequestBody::SyncGroup(SyncGroupRequest {
            group_id: "cg-1".into(),
            generation_id: jg2.generation_id,
            member_id: jg2.member_id.clone(),
            assignments: vec![SyncGroupRequestAssignment {
                member_id: jg2.member_id.clone(),
                assignment: Bytes::from_static(b"p0"),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(sg.error_code, 0);
    assert_eq!(sg.assignment, Bytes::from_static(b"p0"));

    let ResponseBody::Heartbeat(hb) = rpc(
        &mut s,
        4,
        14,
        &RequestBody::Heartbeat(HeartbeatRequest {
            group_id: "cg-1".into(),
            generation_id: jg2.generation_id,
            member_id: jg2.member_id.clone(),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(hb.error_code, 0);

    let ResponseBody::OffsetCommit(oc) = rpc(
        &mut s,
        8,
        15,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "cg-1".into(),
            generation_id_or_member_epoch: jg2.generation_id,
            member_id: jg2.member_id.clone(),
            topics: vec![OffsetCommitRequestTopic {
                name: "orders".into(),
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 2,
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

    let ResponseBody::OffsetFetch(of) = rpc(
        &mut s,
        8,
        16,
        &RequestBody::OffsetFetch(OffsetFetchRequest {
            groups: vec![OffsetFetchRequestGroup {
                group_id: "cg-1".into(),
                topics: Some(vec![OffsetFetchRequestTopics {
                    name: "orders".into(),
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
    assert_eq!(of.groups[0].topics[0].partitions[0].committed_offset, 2);

    let ResponseBody::ListGroups(lg) = rpc(
        &mut s,
        5,
        17,
        &RequestBody::ListGroups(ListGroupsRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(lg.groups.len(), 1);

    let ResponseBody::DescribeGroups(dg) = rpc(
        &mut s,
        5,
        18,
        &RequestBody::DescribeGroups(DescribeGroupsRequest {
            groups: vec!["cg-1".into()],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dg.groups[0].group_state, "Stable");

    // Leave & Delete group
    let _ = rpc(
        &mut s,
        5,
        19,
        &RequestBody::LeaveGroup(LeaveGroupRequest {
            group_id: "cg-1".into(),
            members: vec![MemberIdentity {
                member_id: jg2.member_id,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::DeleteGroups(delg) = rpc(
        &mut s,
        2,
        20,
        &RequestBody::DeleteGroups(DeleteGroupsRequest {
            groups_names: vec!["cg-1".into()],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(delg.results[0].error_code, 0);

    // 5. KIP-848 ConsumerGroupHeartbeat + ConsumerGroupDescribe
    let ResponseBody::ConsumerGroupHeartbeat(k848) = rpc(
        &mut s,
        0,
        21,
        &RequestBody::ConsumerGroupHeartbeat(ConsumerGroupHeartbeatRequest {
            group_id: "cg-848".into(),
            member_epoch: 0,
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["orders".into()]),
            server_assignor: Some("uniform".into()),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(k848.error_code, 0);
    assert_eq!(
        k848.assignment.unwrap().topic_partitions[0]
            .partitions
            .len(),
        3
    );

    let ResponseBody::ConsumerGroupDescribe(k848d) = rpc(
        &mut s,
        0,
        22,
        &RequestBody::ConsumerGroupDescribe(ConsumerGroupDescribeRequest {
            group_ids: vec!["cg-848".into()],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(k848d.groups[0].group_state, "Stable");

    // 6. EOS Transaction (InitProducerId -> AddPartitions -> Produce -> AddOffsets -> TxnOffsetCommit -> EndTxn Commit)
    let ResponseBody::InitProducerId(ip) = rpc(
        &mut s,
        4,
        23,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("txn-1".into()),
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
    assert_eq!(ip.error_code, 0);

    let ResponseBody::AddPartitionsToTxn(ap) = rpc(
        &mut s,
        3,
        24,
        &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: "txn-1".into(),
            v3_and_below_producer_id: ip.producer_id,
            v3_and_below_producer_epoch: ip.producer_epoch,
            v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                name: "orders".into(),
                partitions: vec![1],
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

    let mut tb = RecordBatchBuilder::new(0, 1_700_000_001_000);
    tb.producer_id = ip.producer_id;
    tb.producer_epoch = ip.producer_epoch;
    tb.base_sequence = 0;
    tb.is_transactional = true;
    tb.push_record(
        Some(Bytes::from_static(b"txk")),
        Some(Bytes::from_static(b"txv")),
    );
    let _ = rpc(
        &mut s,
        9,
        25,
        &RequestBody::Produce(ProduceRequest {
            transactional_id: Some("txn-1".into()),
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "orders".into(),
                partition_data: vec![PartitionProduceData {
                    index: 1,
                    records: Some(tb.build().unwrap()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;

    let _ = rpc(
        &mut s,
        3,
        26,
        &RequestBody::AddOffsetsToTxn(AddOffsetsToTxnRequest {
            transactional_id: "txn-1".into(),
            producer_id: ip.producer_id,
            producer_epoch: ip.producer_epoch,
            group_id: "txn-cg".into(),
            ..Default::default()
        }),
    )
    .await;

    let _ = rpc(
        &mut s,
        3,
        27,
        &RequestBody::TxnOffsetCommit(TxnOffsetCommitRequest {
            transactional_id: "txn-1".into(),
            group_id: "txn-cg".into(),
            producer_id: ip.producer_id,
            producer_epoch: ip.producer_epoch,
            topics: vec![TxnOffsetCommitRequestTopic {
                name: "orders".into(),
                partitions: vec![TxnOffsetCommitRequestPartition {
                    partition_index: 1,
                    committed_offset: 1,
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
        28,
        &RequestBody::EndTxn(EndTxnRequest {
            transactional_id: "txn-1".into(),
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

    // DescribeTransactions / ListTransactions / DescribeProducers
    let ResponseBody::DescribeTransactions(dt) = rpc(
        &mut s,
        0,
        29,
        &RequestBody::DescribeTransactions(DescribeTransactionsRequest {
            transactional_ids: vec!["txn-1".into()],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dt.transaction_states[0].transaction_state, "CompleteCommit");

    let ResponseBody::ListTransactions(lt) = rpc(
        &mut s,
        0,
        30,
        &RequestBody::ListTransactions(ListTransactionsRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(lt.transaction_states.len(), 1);

    let ResponseBody::DescribeProducers(dp) = rpc(
        &mut s,
        0,
        31,
        &RequestBody::DescribeProducers(DescribeProducersRequest {
            topics: vec![DescProdTopic {
                name: "orders".into(),
                partition_indexes: vec![1],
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
        dp.topics[0].partitions[0].active_producers[0].producer_id,
        ip.producer_id
    );

    // 7. Cluster/Admin/ACL/Quota/DelegationToken/LogDirs/Quorum/DescribeTopicPartitions
    let ResponseBody::DescribeCluster(dcl) = rpc(
        &mut s,
        0,
        32,
        &RequestBody::DescribeCluster(DescribeClusterRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dcl.brokers.len(), 1);

    let ResponseBody::DescribeQuorum(dq) = rpc(
        &mut s,
        1,
        33,
        &RequestBody::DescribeQuorum(DescribeQuorumRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dq.topics[0].partitions[0].current_voters.len(), 1);

    let ResponseBody::DescribeLogDirs(dld) = rpc(
        &mut s,
        4,
        34,
        &RequestBody::DescribeLogDirs(DescribeLogDirsRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dld.error_code, 0);

    let ResponseBody::DescribeTopicPartitions(dtp) = rpc(
        &mut s,
        0,
        35,
        &RequestBody::DescribeTopicPartitions(DescribeTopicPartitionsRequest {
            topics: vec![DtpTopic {
                name: "orders".into(),
                ..Default::default()
            }],
            response_partition_limit: 100,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dtp.topics[0].partitions.len(), 3);

    let _ = rpc(
        &mut s,
        3,
        36,
        &RequestBody::CreateAcls(CreateAclsRequest {
            creations: vec![AclCreation {
                resource_type: 2,
                resource_name: "orders".into(),
                resource_pattern_type: 3,
                principal: "User:bob".into(),
                host: "*".into(),
                operation: 3,
                permission_type: 3,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::DescribeAcls(da) = rpc(
        &mut s,
        3,
        37,
        &RequestBody::DescribeAcls(DescribeAclsRequest {
            resource_type_filter: 1,
            pattern_type_filter: 1,
            operation: 1,
            permission_type: 1,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(da.resources.len(), 1);
    let _ = rpc(
        &mut s,
        3,
        38,
        &RequestBody::DeleteAcls(DeleteAclsRequest {
            filters: vec![DeleteAclsFilter {
                resource_type_filter: 1,
                pattern_type_filter: 1,
                operation: 1,
                permission_type: 1,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;

    let _ = rpc(
        &mut s,
        1,
        39,
        &RequestBody::AlterClientQuotas(AlterClientQuotasRequest {
            entries: vec![EntryData {
                entity: vec![EntityData {
                    entity_type: "client-id".into(),
                    entity_name: Some("c-slow".into()),
                    ..Default::default()
                }],
                ops: vec![OpData {
                    key: "producer_byte_rate".into(),
                    value: 1_000_000.0,
                    remove: false,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::DescribeClientQuotas(dcq) = rpc(
        &mut s,
        1,
        40,
        &RequestBody::DescribeClientQuotas(DescribeClientQuotasRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dcq.entries.unwrap().len(), 1);

    let ResponseBody::CreateDelegationToken(cdt) = rpc(
        &mut s,
        3,
        41,
        &RequestBody::CreateDelegationToken(CreateDelegationTokenRequest {
            max_lifetime_ms: 60_000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(cdt.error_code, 0);
    let ResponseBody::DescribeDelegationToken(ddt) = rpc(
        &mut s,
        3,
        42,
        &RequestBody::DescribeDelegationToken(DescribeDelegationTokenRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(ddt.tokens.len(), 1);

    // DeleteRecords + DeleteTopics
    let ResponseBody::DeleteRecords(dr) = rpc(
        &mut s,
        2,
        43,
        &RequestBody::DeleteRecords(DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "orders".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: 2,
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
    assert_eq!(dr.topics[0].partitions[0].low_watermark, 2);

    let ResponseBody::DeleteTopics(delt) = rpc(
        &mut s,
        6,
        44,
        &RequestBody::DeleteTopics(DeleteTopicsRequest {
            topics: vec![DeleteTopicState {
                name: Some("orders".into()),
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
    assert_eq!(delt.responses[0].error_code, 0);

    // Metrics Prometheus export works
    let prom = broker
        .inner()
        .metrics
        .render_prometheus(1024, 4096, 1, 3, 0);
    assert!(prom.contains("rustkafka_requests_total"));

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn extended_admin_scram_tokens_abort_txn_idempotent_and_long_poll_fetch() {
    use rk_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTransaction;
    use rk_protocol::messages::alter_configs_request::{
        AlterConfigsRequest, AlterConfigsResource, AlterableConfig as AltCfg,
    };
    use rk_protocol::messages::alter_partition_reassignments_request::{
        AlterPartitionReassignmentsRequest, ReassignablePartition, ReassignableTopic,
    };
    use rk_protocol::messages::alter_user_scram_credentials_request::{
        AlterUserScramCredentialsRequest, ScramCredentialDeletion, ScramCredentialUpsertion,
    };
    use rk_protocol::messages::describe_user_scram_credentials_request::DescribeUserScramCredentialsRequest;
    use rk_protocol::messages::elect_leaders_request::{
        ElectLeadersRequest, TopicPartitions as ElectTp,
    };
    use rk_protocol::messages::expire_delegation_token_request::ExpireDelegationTokenRequest;
    use rk_protocol::messages::list_partition_reassignments_request::ListPartitionReassignmentsRequest;
    use rk_protocol::messages::offset_delete_request::{
        OffsetDeleteRequest, OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
    };
    use rk_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
    use rk_protocol::messages::offset_for_leader_epoch_request::{
        OffsetForLeaderEpochRequest, OffsetForLeaderPartition, OffsetForLeaderTopic,
    };
    use rk_protocol::messages::renew_delegation_token_request::RenewDelegationTokenRequest;
    use rk_protocol::messages::write_txn_markers_request::{
        WritableTxnMarker, WritableTxnMarkerTopic, WriteTxnMarkersRequest,
    };

    let broker = Broker::start_ephemeral().await.unwrap();
    let addr = broker.kafka_addr();
    let mut s = connect(addr).await;

    // Validate-only CreateTopics + real CreateTopics
    let _ = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "ext-topic".into(),
                num_partitions: 2,
                replication_factor: 1,
                ..Default::default()
            }],
            validate_only: true,
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;
    let _ = rpc(
        &mut s,
        7,
        2,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "ext-topic".into(),
                num_partitions: 2,
                replication_factor: 1,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    // AlterConfigs + ElectLeaders + AlterPartitionReassignments + ListPartitionReassignments
    let ResponseBody::AlterConfigs(ac) = rpc(
        &mut s,
        2,
        3,
        &RequestBody::AlterConfigs(AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "ext-topic".into(),
                configs: vec![AltCfg {
                    name: "cleanup.policy".into(),
                    value: Some("compact".into()),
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
    assert_eq!(ac.responses[0].error_code, 0);

    let _ = rpc(
        &mut s,
        2,
        4,
        &RequestBody::ElectLeaders(ElectLeadersRequest {
            election_type: 0,
            topic_partitions: Some(vec![ElectTp {
                topic: "ext-topic".into(),
                partitions: vec![0],
                ..Default::default()
            }]),
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    let ResponseBody::AlterPartitionReassignments(apr) = rpc(
        &mut s,
        0,
        5,
        &RequestBody::AlterPartitionReassignments(AlterPartitionReassignmentsRequest {
            timeout_ms: 5000,
            topics: vec![ReassignableTopic {
                name: "ext-topic".into(),
                partitions: vec![ReassignablePartition {
                    partition_index: 0,
                    replicas: Some(vec![1]),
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

    let ResponseBody::ListPartitionReassignments(lpr) = rpc(
        &mut s,
        0,
        6,
        &RequestBody::ListPartitionReassignments(ListPartitionReassignmentsRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(lpr.error_code, 0);

    // AlterUserScramCredentials + DescribeUserScramCredentials
    let ResponseBody::AlterUserScramCredentials(asc) = rpc(
        &mut s,
        0,
        7,
        &RequestBody::AlterUserScramCredentials(AlterUserScramCredentialsRequest {
            upsertions: vec![ScramCredentialUpsertion {
                name: "charlie".into(),
                mechanism: 1,
                iterations: 4096,
                salt: Bytes::from_static(b"saltsaltsalt1234"),
                salted_password: Bytes::from_static(b"0123456789abcdef0123456789abcdef"),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(asc.results[0].error_code, 0);

    let ResponseBody::DescribeUserScramCredentials(dsc) = rpc(
        &mut s,
        0,
        8,
        &RequestBody::DescribeUserScramCredentials(DescribeUserScramCredentialsRequest::default()),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(dsc.results.len(), 1);

    let _ = rpc(
        &mut s,
        0,
        9,
        &RequestBody::AlterUserScramCredentials(AlterUserScramCredentialsRequest {
            deletions: vec![ScramCredentialDeletion {
                name: "charlie".into(),
                mechanism: 1,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;

    // DelegationToken create -> renew -> expire
    let ResponseBody::CreateDelegationToken(dt) = rpc(
        &mut s,
        3,
        10,
        &RequestBody::CreateDelegationToken(CreateDelegationTokenRequest {
            max_lifetime_ms: 120_000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let ResponseBody::RenewDelegationToken(rt) = rpc(
        &mut s,
        2,
        11,
        &RequestBody::RenewDelegationToken(RenewDelegationTokenRequest {
            hmac: dt.hmac.clone(),
            renew_period_ms: 60_000,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(rt.error_code, 0);
    let ResponseBody::ExpireDelegationToken(et) = rpc(
        &mut s,
        2,
        12,
        &RequestBody::ExpireDelegationToken(ExpireDelegationTokenRequest {
            hmac: dt.hmac,
            expiry_time_period_ms: 0,
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(et.error_code, 0);

    // Idempotent Produce duplicate dedup & out-of-order rejection + OffsetForLeaderEpoch
    let ResponseBody::InitProducerId(ipid) = rpc(
        &mut s,
        4,
        13,
        &RequestBody::InitProducerId(InitProducerIdRequest::default()),
    )
    .await
    else {
        panic!();
    };
    let mut ib = RecordBatchBuilder::new(0, 1_700_000_000_000);
    ib.producer_id = ipid.producer_id;
    ib.producer_epoch = ipid.producer_epoch;
    ib.base_sequence = 0;
    ib.push_record(
        Some(Bytes::from_static(b"k0")),
        Some(Bytes::from_static(b"v0")),
    );
    let raw_b0 = ib.build().unwrap();

    let ResponseBody::Produce(p1) = rpc(
        &mut s,
        9,
        14,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ext-topic".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(raw_b0.clone()),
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
    assert_eq!(p1.responses[0].partition_responses[0].base_offset, 0);

    // Duplicate batch returns same base_offset=0 idempotently!
    let ResponseBody::Produce(p_dup) = rpc(
        &mut s,
        9,
        15,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ext-topic".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(raw_b0),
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
    assert_eq!(p_dup.responses[0].partition_responses[0].base_offset, 0);

    // Out-of-order sequence rejected
    let mut ooo = RecordBatchBuilder::new(0, 1_700_000_000_001);
    ooo.producer_id = ipid.producer_id;
    ooo.producer_epoch = ipid.producer_epoch;
    ooo.base_sequence = 9;
    ooo.push_record(None, Some(Bytes::from_static(b"ooo")));
    let ResponseBody::Produce(p_ooo) = rpc(
        &mut s,
        9,
        16,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ext-topic".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(ooo.build().unwrap()),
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
        p_ooo.responses[0].partition_responses[0].error_code,
        ErrorCode::OutOfOrderSequenceNumber.code()
    );

    let ResponseBody::OffsetForLeaderEpoch(ofle) = rpc(
        &mut s,
        4,
        17,
        &RequestBody::OffsetForLeaderEpoch(OffsetForLeaderEpochRequest {
            replica_id: -1,
            topics: vec![OffsetForLeaderTopic {
                topic: "ext-topic".into(),
                partitions: vec![OffsetForLeaderPartition {
                    partition: 0,
                    current_leader_epoch: 0,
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
    assert_eq!(ofle.topics[0].partitions[0].end_offset, 1);

    // Aborted transaction (AddPartitions v4 + Produce + EndTxn Abort + read_committed Fetch + WriteTxnMarkers)
    let ResponseBody::InitProducerId(tip) = rpc(
        &mut s,
        4,
        18,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("txn-abort".into()),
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
        4,
        19,
        &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            transactions: vec![AddPartitionsToTxnTransaction {
                transactional_id: "txn-abort".into(),
                producer_id: tip.producer_id,
                producer_epoch: tip.producer_epoch,
                verify_only: false,
                topics: vec![AddPartitionsToTxnTopic {
                    name: "ext-topic".into(),
                    partitions: vec![1],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let mut ab = RecordBatchBuilder::new(0, 1_700_000_000_100);
    ab.producer_id = tip.producer_id;
    ab.producer_epoch = tip.producer_epoch;
    ab.base_sequence = 0;
    ab.is_transactional = true;
    ab.push_record(None, Some(Bytes::from_static(b"will-abort")));
    let _ = rpc(
        &mut s,
        9,
        20,
        &RequestBody::Produce(ProduceRequest {
            transactional_id: Some("txn-abort".into()),
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ext-topic".into(),
                partition_data: vec![PartitionProduceData {
                    index: 1,
                    records: Some(ab.build().unwrap()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    // Before EndTxn completes, READ_COMMITTED consumers must see LSO held at 0 and zero records
    let ResponseBody::Fetch(pre_end_fetch) = rpc(
        &mut s,
        12,
        201,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 10,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 1, // READ_COMMITTED
            topics: vec![FetchTopic {
                topic: "ext-topic".into(),
                partitions: vec![FetchPartition {
                    partition: 1,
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
    let pre_part = &pre_end_fetch.responses[0].partitions[0];
    assert_eq!(pre_part.high_watermark, 1);
    assert_eq!(pre_part.last_stable_offset, 0);
    assert!(
        pre_part.records.as_deref().unwrap_or_default().is_empty(),
        "uncommitted transactional records must not be visible to READ_COMMITTED consumers"
    );

    let _ = rpc(
        &mut s,
        3,
        21,
        &RequestBody::EndTxn(EndTxnRequest {
            transactional_id: "txn-abort".into(),
            producer_id: tip.producer_id,
            producer_epoch: tip.producer_epoch,
            committed: false,
            ..Default::default()
        }),
    )
    .await;

    let ResponseBody::Fetch(rc_fetch) = rpc(
        &mut s,
        12,
        22,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 10,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 1, // READ_COMMITTED
            topics: vec![FetchTopic {
                topic: "ext-topic".into(),
                partitions: vec![FetchPartition {
                    partition: 1,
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
    assert_eq!(
        rc_fetch.responses[0].partitions[0]
            .aborted_transactions
            .as_ref()
            .unwrap()
            .len(),
        1
    );

    let _ = rpc(
        &mut s,
        1,
        23,
        &RequestBody::WriteTxnMarkers(WriteTxnMarkersRequest {
            markers: vec![WritableTxnMarker {
                producer_id: tip.producer_id,
                producer_epoch: tip.producer_epoch,
                transaction_result: true,
                topics: vec![WritableTxnMarkerTopic {
                    name: "ext-topic".into(),
                    partition_indexes: vec![1],
                    ..Default::default()
                }],
                coordinator_epoch: 1,
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;

    // Legacy OffsetFetch v7 + OffsetDelete
    let _ = rpc(
        &mut s,
        7,
        24,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "legacy-cg".into(),
            topics: vec![OffsetCommitRequestTopic {
                name: "ext-topic".into(),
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
    .await;
    let ResponseBody::OffsetFetch(of7) = rpc(
        &mut s,
        7,
        25,
        &RequestBody::OffsetFetch(OffsetFetchRequest {
            group_id: "legacy-cg".into(),
            topics: Some(vec![OffsetFetchRequestTopic {
                name: "ext-topic".into(),
                partition_indexes: vec![0],
                ..Default::default()
            }]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(of7.topics[0].partitions[0].committed_offset, 1);

    let ResponseBody::OffsetDelete(od) = rpc(
        &mut s,
        0,
        26,
        &RequestBody::OffsetDelete(OffsetDeleteRequest {
            group_id: "legacy-cg".into(),
            topics: vec![OffsetDeleteRequestTopic {
                name: "ext-topic".into(),
                partitions: vec![OffsetDeleteRequestPartition { partition_index: 0 }],
            }],
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(od.error_code, 0);

    // Long-poll Fetch Purgatory wakeup by concurrent Produce
    let fetch_task = tokio::spawn(async move {
        let mut fs = connect(addr).await;
        rpc(
            &mut fs,
            12,
            99,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 2000,
                min_bytes: 1,
                max_bytes: 1024 * 1024,
                topics: vec![FetchTopic {
                    topic: "ext-topic".into(),
                    partitions: vec![FetchPartition {
                        partition: 0,
                        fetch_offset: 1,
                        partition_max_bytes: 1024 * 1024,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut wb = RecordBatchBuilder::new(0, 1_700_000_000_500);
    wb.push_record(None, Some(Bytes::from_static(b"wake-purgatory")));
    let _ = rpc(
        &mut s,
        9,
        27,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "ext-topic".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(wb.build().unwrap()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await;
    let ResponseBody::Fetch(woken) = fetch_task.await.unwrap() else {
        panic!();
    };
    assert!(
        !woken.responses[0].partitions[0]
            .records
            .as_ref()
            .unwrap()
            .is_empty()
    );

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_legacy_message_set_v0_v1_produce_and_fetch() {
    use rk_protocol::{
        LegacyMessage, RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1, build_legacy_message_set,
        decode_legacy_message_set,
    };

    let broker = Broker::start_ephemeral().await.unwrap();
    let addr = broker.kafka_addr();
    let mut s = TcpStream::connect(addr).await.unwrap();

    let _ = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "legacy-v01".into(),
                num_partitions: 1,
                replication_factor: 1,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    // Produce v0 uncompressed + v1 gzip compressed
    let v0_wire = build_legacy_message_set(
        RECORD_BATCH_MAGIC_V0,
        CompressionType::None,
        &[LegacyMessage {
            offset: 0,
            timestamp: -1,
            key: Some(Bytes::from_static(b"k-v0")),
            value: Some(Bytes::from_static(b"hello-v0")),
        }],
    )
    .unwrap();
    let ResponseBody::Produce(pr0) = rpc(
        &mut s,
        1,
        2,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "legacy-v01".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(v0_wire),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!("expected produce response");
    };
    assert_eq!(pr0.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(pr0.responses[0].partition_responses[0].base_offset, 0);

    let v1_wire = build_legacy_message_set(
        RECORD_BATCH_MAGIC_V1,
        CompressionType::Gzip,
        &[
            LegacyMessage {
                offset: 0,
                timestamp: 1_700_000_123_000,
                key: Some(Bytes::from_static(b"k-v1-a")),
                value: Some(Bytes::from_static(b"hello-v1-a")),
            },
            LegacyMessage {
                offset: 1,
                timestamp: 1_700_000_124_000,
                key: Some(Bytes::from_static(b"k-v1-b")),
                value: Some(Bytes::from_static(b"hello-v1-b")),
            },
        ],
    )
    .unwrap();
    let ResponseBody::Produce(pr1) = rpc(
        &mut s,
        2,
        3,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "legacy-v01".into(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(v1_wire),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!("expected produce response");
    };
    assert_eq!(pr1.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(pr1.responses[0].partition_responses[0].base_offset, 1);

    // Fetch v12 (modern RecordBatch v2) should see all 3 records
    let ResponseBody::Fetch(f12) = rpc(
        &mut s,
        12,
        4,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            topics: vec![FetchTopic {
                topic: "legacy-v01".into(),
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
        panic!("expected fetch response");
    };
    let raw_v2 = f12.responses[0].partitions[0].records.as_ref().unwrap();
    let batches = rk_protocol::split_raw_batches(raw_v2.clone()).unwrap();
    let mut all_vals = Vec::new();
    for (_, frame) in batches {
        let (_, recs) = decode_batch_records(&frame).unwrap();
        for r in recs {
            all_vals.push(r.value.unwrap());
        }
    }
    assert_eq!(
        all_vals,
        vec![
            Bytes::from_static(b"hello-v0"),
            Bytes::from_static(b"hello-v1-a"),
            Bytes::from_static(b"hello-v1-b"),
        ]
    );

    // Fetch v0 (down-converted to MessageSet v0)
    let ResponseBody::Fetch(f0) = rpc(
        &mut s,
        0,
        5,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            topics: vec![FetchTopic {
                topic: "legacy-v01".into(),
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
        panic!("expected fetch v0 response");
    };
    let raw_v0 = f0.responses[0].partitions[0].records.as_ref().unwrap();
    let (magic0, _, msgs0) = decode_legacy_message_set(raw_v0).unwrap();
    assert_eq!(magic0, RECORD_BATCH_MAGIC_V0);
    assert_eq!(msgs0.len(), 3);
    assert_eq!(msgs0[0].offset, 0);
    assert_eq!(msgs0[2].offset, 2);

    // Fetch v2 (down-converted to MessageSet v1 preserving timestamps)
    let ResponseBody::Fetch(f2) = rpc(
        &mut s,
        2,
        6,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            topics: vec![FetchTopic {
                topic: "legacy-v01".into(),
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
        panic!("expected fetch v2 response");
    };
    let raw_v1 = f2.responses[0].partitions[0].records.as_ref().unwrap();
    let (magic1, _, msgs1) = decode_legacy_message_set(raw_v1).unwrap();
    assert_eq!(magic1, RECORD_BATCH_MAGIC_V1);
    assert_eq!(msgs1.len(), 3);
    assert_eq!(msgs1[1].timestamp, 1_700_000_123_000);
    assert_eq!(msgs1[2].timestamp, 1_700_000_124_000);

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn e2e_offset_commit_generation_fencing_validate_only_and_incremental_configs() {
    let broker = Broker::start_ephemeral().await.unwrap();
    let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

    // 1. CreatePartitions validate_only=true on nonexistent topic MUST fail (not return None)
    let ResponseBody::CreatePartitions(cp_bad) = rpc(
        &mut s,
        3,
        1,
        &RequestBody::CreatePartitions(CreatePartitionsRequest {
            topics: vec![CreatePartitionsTopic {
                name: "does-not-exist".into(),
                count: 3,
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
        ErrorCode::UnknownTopicOrPartition.code()
    );

    // Create topic and test IncrementalAlterConfigs SET -> APPEND -> SUBTRACT -> unknown op
    let _ = rpc(
        &mut s,
        7,
        2,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "cfg-topic".into(),
                num_partitions: 2,
                replication_factor: 1,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    let apply_inc = |op: i8, val: &str| {
        RequestBody::IncrementalAlterConfigs(IncrementalAlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "cfg-topic".into(),
                configs: vec![AlterableConfig {
                    name: "cleanup.policy".into(),
                    config_operation: op,
                    value: Some(val.into()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        })
    };
    let ResponseBody::IncrementalAlterConfigs(r_set) =
        rpc(&mut s, 1, 3, &apply_inc(0, "compact")).await
    else {
        panic!();
    };
    assert_eq!(r_set.responses[0].error_code, 0);
    let ResponseBody::IncrementalAlterConfigs(r_app) =
        rpc(&mut s, 1, 4, &apply_inc(2, "delete")).await
    else {
        panic!();
    };
    assert_eq!(r_app.responses[0].error_code, 0);
    assert_eq!(
        broker.inner().metadata_cache.load().topics["cfg-topic"]
            .configs
            .get("cleanup.policy")
            .map(String::as_str),
        Some("compact,delete")
    );
    let ResponseBody::IncrementalAlterConfigs(r_sub) =
        rpc(&mut s, 1, 5, &apply_inc(3, "delete")).await
    else {
        panic!();
    };
    assert_eq!(r_sub.responses[0].error_code, 0);
    assert_eq!(
        broker.inner().metadata_cache.load().topics["cfg-topic"]
            .configs
            .get("cleanup.policy")
            .map(String::as_str),
        Some("compact")
    );
    let ResponseBody::IncrementalAlterConfigs(r_unk) =
        rpc(&mut s, 1, 6, &apply_inc(99, "bad")).await
    else {
        panic!();
    };
    assert_eq!(
        r_unk.responses[0].error_code,
        ErrorCode::InvalidRequest.code()
    );

    // 2. Classic group OffsetCommit MUST reject stale generation & unknown member
    let ResponseBody::JoinGroup(jg1) = rpc(
        &mut s,
        7,
        10,
        &RequestBody::JoinGroup(JoinGroupRequest {
            group_id: "fence-g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: String::new(),
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol {
                name: "range".into(),
                metadata: Bytes::from_static(b"m"),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(jg1.error_code, ErrorCode::MemberIdRequired.code());
    let mid1 = jg1.member_id;
    let ResponseBody::JoinGroup(jg2) = rpc(
        &mut s,
        7,
        11,
        &RequestBody::JoinGroup(JoinGroupRequest {
            group_id: "fence-g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: mid1.clone(),
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol {
                name: "range".into(),
                metadata: Bytes::from_static(b"m"),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    assert_eq!(jg2.error_code, 0);
    let gen1 = jg2.generation_id;

    // Valid generation commit succeeds
    let ResponseBody::OffsetCommit(oc_ok) = rpc(
        &mut s,
        8,
        12,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "fence-g".into(),
            generation_id_or_member_epoch: gen1,
            member_id: mid1.clone(),
            topics: vec![OffsetCommitRequestTopic {
                name: "cfg-topic".into(),
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 10,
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
    assert_eq!(oc_ok.topics[0].partitions[0].error_code, 0);

    // Stale generation commit MUST return IllegalGeneration and NOT overwrite offset 10
    let ResponseBody::OffsetCommit(oc_stale) = rpc(
        &mut s,
        8,
        13,
        &RequestBody::OffsetCommit(OffsetCommitRequest {
            group_id: "fence-g".into(),
            generation_id_or_member_epoch: gen1 - 1,
            member_id: mid1,
            topics: vec![OffsetCommitRequestTopic {
                name: "cfg-topic".into(),
                partitions: vec![OffsetCommitRequestPartition {
                    partition_index: 0,
                    committed_offset: 2,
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
        oc_stale.topics[0].partitions[0].error_code,
        ErrorCode::IllegalGeneration.code()
    );
    let stored = broker
        .inner()
        .group_coordinator
        .read()
        .fetch_offsets("fence-g", None);
    assert_eq!(
        stored[&rk_common::TopicPartition::new("cfg-topic", 0)].offset,
        10
    );

    // 3. ShareAcknowledge with wrong session epoch MUST fail without applying ACK
    use rk_protocol::messages::share_acknowledge_request::{
        AcknowledgePartition as ShareAcknowledgePartition,
        AcknowledgeTopic as ShareAcknowledgeTopic, AcknowledgementBatch, ShareAcknowledgeRequest,
    };
    use rk_protocol::messages::share_fetch_request::{
        FetchPartition as ShareFetchPartition, FetchTopic as ShareFetchTopic, ShareFetchRequest,
    };
    use rk_protocol::messages::share_group_heartbeat_request::ShareGroupHeartbeatRequest;

    let topic_id = broker.inner().metadata_cache.load().topics["cfg-topic"].topic_id;
    let mut pb = RecordBatchBuilder::new(0, 5000);
    pb.push_record(None, Some(Bytes::from_static(b"share-msg")));
    let _ = rpc(
        &mut s,
        9,
        20,
        &RequestBody::Produce(ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                name: "cfg-topic".into(),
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
    let ResponseBody::ShareGroupHeartbeat(shb) = rpc(
        &mut s,
        0,
        21,
        &RequestBody::ShareGroupHeartbeat(ShareGroupHeartbeatRequest {
            group_id: "sg-epoch".into(),
            member_id: String::new(),
            member_epoch: 0,
            subscribed_topic_names: Some(vec!["cfg-topic".into()]),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!();
    };
    let smid = shb.member_id.unwrap();
    let ResponseBody::ShareFetch(sf) = rpc(
        &mut s,
        0,
        22,
        &RequestBody::ShareFetch(ShareFetchRequest {
            group_id: Some("sg-epoch".into()),
            member_id: Some(smid.clone()),
            share_session_epoch: 0,
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            max_records: 10,
            topics: vec![ShareFetchTopic {
                topic_id,
                partitions: vec![ShareFetchPartition {
                    partition_index: 0,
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
    assert_eq!(sf.error_code, 0);
    // Send ShareAcknowledge with WRONG epoch (99 instead of 1)
    let ResponseBody::ShareAcknowledge(bad_ack) = rpc(
        &mut s,
        0,
        23,
        &RequestBody::ShareAcknowledge(ShareAcknowledgeRequest {
            group_id: Some("sg-epoch".into()),
            member_id: Some(smid.clone()),
            share_session_epoch: 99,
            topics: vec![ShareAcknowledgeTopic {
                topic_id,
                partitions: vec![ShareAcknowledgePartition {
                    partition_index: 0,
                    acknowledgement_batches: vec![AcknowledgementBatch {
                        first_offset: 0,
                        last_offset: 0,
                        acknowledge_types: vec![1], // ACCEPT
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
    assert_eq!(
        bad_ack.error_code,
        ErrorCode::InvalidShareSessionEpoch.code()
    );
    // Correct epoch (1) STILL accepts offset 0 because stale request had zero side effect
    let ResponseBody::ShareAcknowledge(good_ack) = rpc(
        &mut s,
        0,
        24,
        &RequestBody::ShareAcknowledge(ShareAcknowledgeRequest {
            group_id: Some("sg-epoch".into()),
            member_id: Some(smid),
            share_session_epoch: 1,
            topics: vec![ShareAcknowledgeTopic {
                topic_id,
                partitions: vec![ShareAcknowledgePartition {
                    partition_index: 0,
                    acknowledgement_batches: vec![AcknowledgementBatch {
                        first_offset: 0,
                        last_offset: 0,
                        acknowledge_types: vec![1],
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
    assert_eq!(good_ack.error_code, 0);
    assert_eq!(good_ack.responses[0].partitions[0].error_code, 0);

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn long_poll_fetch_wait_excluded_from_latency_histogram() {
    let broker = Broker::start(Config::ephemeral()).await.unwrap();
    let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

    let _ = rpc(
        &mut s,
        5,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "empty-poll-topic".into(),
                num_partitions: 1,
                replication_factor: 1,
                ..Default::default()
            }],
            timeout_ms: 5000,
            ..Default::default()
        }),
    )
    .await;

    let before_gt_100 = broker
        .inner()
        .metrics
        .latency_gt_100ms
        .load(std::sync::atomic::Ordering::Relaxed);

    let t0 = std::time::Instant::now();
    let ResponseBody::Fetch(fr) = rpc(
        &mut s,
        11,
        2,
        &RequestBody::Fetch(FetchRequest {
            replica_id: -1,
            max_wait_ms: 180,
            min_bytes: 1,
            max_bytes: 65536,
            isolation_level: 0,
            topics: vec![FetchTopic {
                topic: "empty-poll-topic".into(),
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
        panic!("expected Fetch response");
    };
    assert!(t0.elapsed() >= Duration::from_millis(150));
    assert_eq!(fr.responses[0].partitions[0].error_code, 0);

    let after_gt_100 = broker
        .inner()
        .metrics
        .latency_gt_100ms
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        after_gt_100, before_gt_100,
        "normal long-poll Fetch max_wait_ms wait must not pollute latency_gt_100ms"
    );

    broker.shutdown().await.unwrap();
}
