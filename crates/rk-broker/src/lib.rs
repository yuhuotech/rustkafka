pub mod broker;
pub mod connection;
pub mod dispatcher;
pub mod fetch_session;
pub mod metrics;
pub mod purgatory;
pub mod replication_task;

pub use broker::{Broker, BrokerInner};
pub use connection::ConnectionContext;
pub use dispatcher::{SUPPORTED_APIS, build_api_versions_response, dispatch_request};
pub use fetch_session::FetchSessionCache;
pub use metrics::{BrokerMetrics, MetricsSnapshot};
pub use purgatory::Purgatory;

#[cfg(test)]
mod tests {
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

    use super::*;

    async fn rpc(
        stream: &mut TcpStream,
        version: i16,
        corr: i32,
        body: &RequestBody,
    ) -> ResponseBody {
        let frame = encode_request_frame(version, corr, Some("rk-test-client"), body).unwrap();
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await.unwrap();
        let (rcorr, resp) = decode_response_frame(body.api_key(), version, Bytes::from(buf)).unwrap();
        assert_eq!(rcorr, corr);
        resp
    }

    async fn connect(addr: SocketAddr) -> TcpStream {
        TcpStream::connect(addr).await.unwrap()
    }

    #[tokio::test]
    async fn full_kafka_protocol_suite_over_tcp() {
        let broker = Broker::start_ephemeral().await.unwrap();
        let mut s = connect(broker.kafka_addr()).await;

        // 1. ApiVersions v3
        let ResponseBody::ApiVersions(av) =
            rpc(&mut s, 3, 1, &RequestBody::ApiVersions(ApiVersionsRequest::default())).await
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
        builder.push_record(Some(Bytes::from_static(b"ord-1")), Some(Bytes::from_static(b"paid")));
        builder.push_record(Some(Bytes::from_static(b"ord-2")), Some(Bytes::from_static(b"shipped")));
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

        let ResponseBody::ListGroups(lg) =
            rpc(&mut s, 5, 17, &RequestBody::ListGroups(ListGroupsRequest::default())).await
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
        assert_eq!(k848.assignment.unwrap().topic_partitions[0].partitions.len(), 3);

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
        assert_eq!(ap.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code, 0);

        let mut tb = RecordBatchBuilder::new(0, 1_700_000_001_000);
        tb.producer_id = ip.producer_id;
        tb.producer_epoch = ip.producer_epoch;
        tb.base_sequence = 0;
        tb.is_transactional = true;
        tb.push_record(Some(Bytes::from_static(b"txk")), Some(Bytes::from_static(b"txv")));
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
        assert_eq!(dp.topics[0].partitions[0].active_producers[0].producer_id, ip.producer_id);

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
        let prom = broker.inner().metrics.render_prometheus(1024, 4096, 1, 3, 0);
        assert!(prom.contains("rustkafka_requests_total"));

        broker.shutdown().await.unwrap();
    }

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
        let leader_id = b1.inner().metadata_cache.load().topics["replicated-topic"].partitions[&0].leader;
        let leader_addr = match leader_id {
            1 => b1.kafka_addr(),
            2 => b2.kafka_addr(),
            _ => b3.kafka_addr(),
        };
        let mut sl = connect(leader_addr).await;
        let mut rb = RecordBatchBuilder::new(0, 1_700_000_000_000);
        rb.push_record(Some(Bytes::from_static(b"rkey")), Some(Bytes::from_static(b"replicated-ok")));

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
        assert_eq!(b1.inner().storage.get_partition(&tp).unwrap().read().log_end_offset(), 1);
        assert_eq!(b2.inner().storage.get_partition(&tp).unwrap().read().log_end_offset(), 1);
        assert_eq!(b3.inner().storage.get_partition(&tp).unwrap().read().log_end_offset(), 1);

        // Graceful controlled shutdown on leader transfers leadership cleanly!
        b3.shutdown().await.unwrap();
        b2.shutdown().await.unwrap();
        b1.shutdown().await.unwrap();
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
        ib.push_record(Some(Bytes::from_static(b"k0")), Some(Bytes::from_static(b"v0")));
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
                    partitions: vec![OffsetDeleteRequestPartition {
                        partition_index: 0,
                    }],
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
        assert!(!woken.responses[0].partitions[0].records.as_ref().unwrap().is_empty());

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
    async fn e2e_oidc_jwks_and_kerberos_gssapi_sasl_auth() {
        use aws_lc_rs::rand::SystemRandom;
        use aws_lc_rs::signature::{
            ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair,
        };
        use axum::{Router, routing::get};
        use base64::Engine;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
        use rk_security::{
            ETYPE_AES256_CTS_HMAC_SHA1_96, KeytabEntry, build_gssapi_wrap_token,
            build_krb5_ap_req, encode_keytab, verify_gssapi_wrap_token,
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
        let oauth_wire = format!("n,,\x01auth=Bearer {sign_in}.{}\x01\x01", B64URL.encode(sig.as_ref()));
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
        assert_eq!(hb1.assignment.unwrap().topic_partitions[0].partitions, vec![0]);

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
        assert_eq!((ar[0].first_offset, ar[0].last_offset, ar[0].delivery_count), (1, 1, 2));
        assert_eq!((ar[1].first_offset, ar[1].last_offset, ar[1].delivery_count), (3, 5, 2));

        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn e2e_kip405_tiered_storage_s3_sigv4_offload_local_eviction_and_transparent_fetch() {
        use std::sync::Arc;
        use axum::body::Bytes as AxumBytes;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::put;
        use axum::Router;
        use parking_lot::RwLock;
        use rk_config::TieredBackendKind;
        use rk_protocol::messages::create_topics_request::CreatableTopicConfig;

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
                Some(Bytes::from(format!("tiered-payload-{i}-{}", "X".repeat(90)))),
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
        assert!(uploaded >= 2, "expected >=2 sealed segments uploaded to S3, got {uploaded}");
        assert!(store.read().len() >= 2, "expected S3 mock bucket to hold offloaded segments");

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
            assert_eq!(log.segment_count(), 1, "only active segment should remain locally");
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

        let b1 = Broker::start(make_node(1, d1.path(), vec![])).await.unwrap();
        let seed1 = b1.cluster_addr().to_string();
        let b2 = Broker::start(make_node(2, d2.path(), vec![seed1.clone()])).await.unwrap();
        let b3 = Broker::start(make_node(3, d3.path(), vec![seed1])).await.unwrap();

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
            if b2.inner().metadata_cache.load().topics.contains_key("ha-txn-topic")
                && b3.inner().metadata_cache.load().topics.contains_key("ha-txn-topic")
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
        assert_eq!(ap.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code, 0);

        // Produce a transactional batch to the partition leader (could be any of b1/b2/b3)
        let part_leader_id = b1
            .inner()
            .metadata_cache
            .load()
            .topics["ha-txn-topic"]
            .partitions[&0]
            .leader;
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
        tb.push_record(Some(Bytes::from_static(b"txk")), Some(Bytes::from_static(b"tx-survives-controller-kill")));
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
        assert_eq!(of_before.groups[0].topics[0].partitions[0].committed_offset, 42);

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
        assert_eq!(et.error_code, 0, "EndTxn on new Controller after crash must succeed");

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
        assert_eq!(of_after.groups[0].topics[0].partitions[0].committed_offset, 88);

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
    async fn e2e_disk_full_enospc_graceful_degradation_and_recovery() {
        use std::sync::Arc;
        use rk_storage::FaultInjectingIo;

        let fio = Arc::new(FaultInjectingIo::new());
        let broker = Broker::start_with_faults(Config::ephemeral(), fio.clone(), None)
            .await
            .unwrap();
        let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

        let _ = rpc(
            &mut s,
            7,
            1,
            &RequestBody::CreateTopics(CreateTopicsRequest {
                topics: vec![CreatableTopic {
                    name: "enospc-topic".into(),
                    num_partitions: 1,
                    replication_factor: 1,
                    ..Default::default()
                }],
                timeout_ms: 5000,
                ..Default::default()
            }),
        )
        .await;

        // Allow 400 bytes of writes so first 2 batches succeed and 3rd triggers ENOSPC
        fio.set_disk_quota_bytes(400);
        let mut ok_count = 0usize;
        let mut saw_storage_err = false;
        for i in 0..8 {
            let mut b = RecordBatchBuilder::new(0, broker.inner().clock.now_ms());
            b.push_record(
                Some(Bytes::from(format!("k-{i}"))),
                Some(Bytes::from(format!("payload-{i}-{}", "D".repeat(90)))),
            );
            let ResponseBody::Produce(pr) = rpc(
                &mut s,
                9,
                10 + i,
                &RequestBody::Produce(ProduceRequest {
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "enospc-topic".into(),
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
            let ec = pr.responses[0].partition_responses[0].error_code;
            if ec == 0 {
                ok_count += 1;
            } else {
                assert_eq!(
                    ec,
                    ErrorCode::KafkaStorageError.code(),
                    "disk full ENOSPC must return standard KafkaStorageError(56), got {ec}"
                );
                saw_storage_err = true;
                break;
            }
        }
        assert!(ok_count >= 1, "expected at least 1 write before ENOSPC");
        assert!(saw_storage_err, "expected ENOSPC KafkaStorageError once disk quota exceeded");

        // All committed records prior to ENOSPC remain 100% readable & uncorrupted
        let ResponseBody::Fetch(fr1) = rpc(
            &mut s,
            12,
            50,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 200,
                min_bytes: 1,
                max_bytes: 1024 * 1024,
                topics: vec![FetchTopic {
                    topic: "enospc-topic".into(),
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
        let raw1 = fr1.responses[0].partitions[0].records.as_ref().unwrap();
        let pre_batches = rk_protocol::split_raw_batches(raw1.clone()).unwrap();
        assert_eq!(pre_batches.len(), ok_count);

        // Free disk space -> Broker recovers immediately and accepts new writes seamlessly
        fio.set_disk_quota_bytes(0);
        let mut recovery_batch = RecordBatchBuilder::new(0, broker.inner().clock.now_ms());
        recovery_batch.push_record(Some(Bytes::from_static(b"after-free")), Some(Bytes::from_static(b"disk-recovered")));
        let ResponseBody::Produce(pr_ok) = rpc(
            &mut s,
            9,
            60,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "enospc-topic".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(recovery_batch.build().unwrap()),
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
        assert_eq!(pr_ok.responses[0].partition_responses[0].base_offset, ok_count as i64);

        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn chaos_multi_round_linearizability_partition_disk_full_and_controller_kill() {
        use std::sync::Arc;
        use rk_raft::ChaosNetworkController;
        use rk_storage::FaultInjectingIo;

        let chaos = ChaosNetworkController::new();
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let d3 = tempfile::tempdir().unwrap();
        let io1 = Arc::new(FaultInjectingIo::new());
        let io2 = Arc::new(FaultInjectingIo::new());
        let io3 = Arc::new(FaultInjectingIo::new());

        let make_cfg = |id: i32, dir: &std::path::Path, seeds: Vec<String>| {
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

        let b1 = Broker::start_with_faults(make_cfg(1, d1.path(), vec![]), io1.clone(), Some(chaos.clone()))
            .await
            .unwrap();
        let seed1 = b1.cluster_addr().to_string();
        let b2 = Broker::start_with_faults(make_cfg(2, d2.path(), vec![seed1.clone()]), io2.clone(), Some(chaos.clone()))
            .await
            .unwrap();
        let b3 = Broker::start_with_faults(make_cfg(3, d3.path(), vec![seed1]), io3.clone(), Some(chaos.clone()))
            .await
            .unwrap();

        for _ in 0..60 {
            if b1.inner().metadata_cache.load().active_brokers().len() == 3
                && b2.inner().metadata_cache.load().active_brokers().len() == 3
                && b3.inner().metadata_cache.load().active_brokers().len() == 3
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Create RF=3 topic with min.insync.replicas=2
        {
            let mut s = TcpStream::connect(b1.kafka_addr()).await.unwrap();
            let ResponseBody::CreateTopics(ct) = rpc(
                &mut s,
                7,
                1,
                &RequestBody::CreateTopics(CreateTopicsRequest {
                    topics: vec![CreatableTopic {
                        name: "linear-chaos".into(),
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
        }
        for _ in 0..40 {
            if b2.inner().metadata_cache.load().topics.contains_key("linear-chaos")
                && b3.inner().metadata_cache.load().topics.contains_key("linear-chaos")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let mut brokers: HashMap<i32, Broker> = HashMap::from([(1, b1), (2, b2), (3, b3)]);
        let ios: HashMap<i32, Arc<FaultInjectingIo>> = HashMap::from([(1, io1), (2, io2), (3, io3)]);
        let mut acked_history: Vec<(i64, String)> = Vec::new();
        let mut seq_counter = 0u64;

        // Helper: produce N acks=all records to the current healthy partition leader
        async fn produce_acked_batch(
            brokers: &HashMap<i32, Broker>,
            allowed_nodes: &[i32],
            count: usize,
            seq: &mut u64,
            history: &mut Vec<(i64, String)>,
        ) {
            for _ in 0..count {
                *seq += 1;
                let val = format!("linear-seq-{}", *seq);
                let mut written = false;
                for _attempt in 0..30 {
                    let leader_id = allowed_nodes
                        .iter()
                        .filter_map(|id| brokers.get(id))
                        .find_map(|b| {
                            let l = b.inner().metadata_cache.load().topics.get("linear-chaos")?
                                .partitions.get(&0)?.leader;
                            allowed_nodes.contains(&l).then_some(l)
                        });
                    if let Some(lid) = leader_id
                        && let Some(lb) = brokers.get(&lid)
                        && let Ok(mut st) = TcpStream::connect(lb.kafka_addr()).await
                    {
                        let mut rb = RecordBatchBuilder::new(0, lb.inner().clock.now_ms());
                        rb.push_record(Some(Bytes::from(format!("k-{}", *seq))), Some(Bytes::from(val.clone())));
                        let ResponseBody::Produce(pr) = rpc(
                            &mut st,
                            9,
                            *seq as i32,
                            &RequestBody::Produce(ProduceRequest {
                                acks: -1,
                                timeout_ms: 3000,
                                topic_data: vec![TopicProduceData {
                                    name: "linear-chaos".into(),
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
                        let presp = &pr.responses[0].partition_responses[0];
                        if presp.error_code == 0 {
                            history.push((presp.base_offset, val.clone()));
                            written = true;
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                assert!(written, "failed to commit acks=all record {val} within retry budget");
            }
        }

        // Round 0: Baseline 3-node acks=all writes
        produce_acked_batch(&brokers, &[1, 2, 3], 4, &mut seq_counter, &mut acked_history).await;

        // Round 1: Network Partition isolating Node 1 (old leader) from majority [2, 3]
        chaos.isolate_node(1, &[2, 3]);
        for _ in 0..100 {
            if let Some(lid) = brokers[&2].inner().raft.current_leader_id().await
                && (lid == 2 || lid == 3)
            {
                let part_l = brokers[&lid].inner().metadata_cache.load().topics["linear-chaos"]
                    .partitions[&0]
                    .leader;
                if part_l == 2 || part_l == 3 {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Majority [2, 3] keeps committing acks=all records while Node 1 is isolated!
        produce_acked_batch(&brokers, &[2, 3], 4, &mut seq_counter, &mut acked_history).await;

        // Heal network partition -> Node 1 automatically unfences and rejoins ISR=3!
        chaos.heal_all();
        for _ in 0..80 {
            let m = brokers[&2].inner().metadata_cache.load();
            if m.active_brokers().len() == 3
                && m.topics["linear-chaos"].partitions[&0].isr.len() == 3
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            brokers[&2].inner().metadata_cache.load().active_brokers().len(),
            3,
            "isolated node must automatically unfence after partition heals: leaders=({:?},{:?},{:?}), brokers={:?}",
            brokers[&1].inner().raft.current_leader_id().await,
            brokers[&2].inner().raft.current_leader_id().await,
            brokers[&3].inner().raft.current_leader_id().await,
            brokers[&2].inner().metadata_cache.load().brokers,
        );
        assert_eq!(
            brokers[&2].inner().metadata_cache.load().topics["linear-chaos"].partitions[&0].isr.len(),
            3,
            "healed node must catch up and rejoin ISR=3"
        );

        // Round 2: Inject physical ENOSPC disk full on one non-leader follower replica
        let cur_part_leader = brokers[&2].inner().metadata_cache.load().topics["linear-chaos"]
            .partitions[&0]
            .leader;
        let victim_disk_node = [1, 2, 3].into_iter().find(|&id| id != cur_part_leader).unwrap();
        let victim_io = &ios[&victim_disk_node];
        victim_io.set_disk_quota_bytes(victim_io.bytes_written().max(1));
        // Remaining 2 healthy replicas still satisfy min.insync.replicas=2 -> zero write downtime!
        produce_acked_batch(&brokers, &[1, 2, 3], 4, &mut seq_counter, &mut acked_history).await;
        // Free disk quota so victim catches up
        victim_io.set_disk_quota_bytes(0);
        tokio::time::sleep(Duration::from_millis(400)).await;

        // Round 3: Hard-crash active Raft Controller node mid-flight!
        let active_ctrl = brokers[&2]
            .inner()
            .raft
            .current_leader_id()
            .await
            .unwrap_or(2);
        let survivors: Vec<i32> = [1, 2, 3].into_iter().filter(|&id| id != active_ctrl).collect();
        let doomed = brokers.remove(&active_ctrl).unwrap();
        doomed.crash_ungracefully().await;

        // Wait for remaining 2 survivors to elect new Controller & move partition leadership off crashed node
        let mut new_part_leader = None;
        for _ in 0..100 {
            if let Some(lid) = brokers[&survivors[0]].inner().raft.current_leader_id().await
                && survivors.contains(&lid)
            {
                let pl = brokers[&lid].inner().metadata_cache.load().topics["linear-chaos"]
                    .partitions[&0]
                    .leader;
                if survivors.contains(&pl) {
                    new_part_leader = Some(pl);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let final_leader = new_part_leader.expect("survivors must elect new controller & leader after hard crash");
        produce_acked_batch(&brokers, &survivors, 4, &mut seq_counter, &mut acked_history).await;

        // LINEARIZABILITY VERIFICATION: Read entire partition log from offset 0 on surviving leader
        let mut st = TcpStream::connect(brokers[&final_leader].kafka_addr()).await.unwrap();
        let mut cursor = 0i64;
        let mut observed: HashMap<i64, String> = HashMap::new();
        for i in 0..20 {
            let ResponseBody::Fetch(fr) = rpc(
                &mut st,
                12,
                500 + i,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 200,
                    min_bytes: 1,
                    max_bytes: 1024 * 1024,
                    topics: vec![FetchTopic {
                        topic: "linear-chaos".into(),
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
            assert_eq!(pdata.error_code, 0);
            let raw = pdata.records.as_ref().unwrap();
            if raw.is_empty() {
                break;
            }
            for (hdr, frame) in rk_protocol::split_raw_batches(raw.clone()).unwrap() {
                let (_, recs) = decode_batch_records(&frame).unwrap();
                for r in recs {
                    let off = hdr.base_offset + i64::from(r.offset_delta);
                    let val = String::from_utf8(r.value.unwrap().to_vec()).unwrap();
                    observed.insert(off, val);
                }
                cursor = hdr.next_offset();
            }
            if observed.len() >= acked_history.len() {
                break;
            }
        }

        // Strict Jepsen-style Linearizability Check: ZERO lost acknowledged writes, exact offset & payload match!
        assert_eq!(acked_history.len(), 16);
        for (expected_off, expected_val) in &acked_history {
            assert_eq!(
                observed.get(expected_off),
                Some(expected_val),
                "LINEARIZABILITY VIOLATION: acked write ({expected_off}, {expected_val}) missing or diverged! observed={observed:?}"
            );
        }

        for (_, b) in brokers {
            b.shutdown().await.unwrap();
        }
    }

    async fn rpc_generic<S>(
        stream: &mut S,
        version: i16,
        corr: i32,
        body: &RequestBody,
    ) -> ResponseBody
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let frame = encode_request_frame(version, corr, Some("rk-e2e-test"), body).unwrap();
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await.unwrap();
        let (rcorr, resp) =
            decode_response_frame(body.api_key(), version, Bytes::from(buf)).unwrap();
        assert_eq!(rcorr, corr);
        resp
    }

    async fn sasl_plain_login<S>(stream: &mut S, user: &str, pass: &str)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let ResponseBody::SaslHandshake(hs) = rpc_generic(
            stream,
            1,
            1,
            &RequestBody::SaslHandshake(SaslHandshakeRequest {
                mechanism: "PLAIN".into(),
            }),
        )
        .await
        else {
            panic!("expected SaslHandshake");
        };
        assert_eq!(hs.error_code, 0);
        let ResponseBody::SaslAuthenticate(auth) = rpc_generic(
            stream,
            2,
            2,
            &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
                auth_bytes: Bytes::from(format!("\0{user}\0{pass}")),
                ..Default::default()
            }),
        )
        .await
        else {
            panic!("expected SaslAuthenticate");
        };
        assert_eq!(auth.error_code, 0, "SASL/PLAIN login failed for {user}");
    }

    /// Reproduces BOTH实测 P0 single-node restart counterexamples from the readiness audit:
    /// 1. `DeleteRecords` advancing logical start offset inside the active segment persists across restart.
    /// 2. An uncommitted transactional batch remains invisible to `read_committed` consumers across restart,
    ///    and behaves accurately once subsequently aborted or committed.
    #[tokio::test]
    async fn e2e_restart_preserves_delete_records_and_uncommitted_txn_isolation() {
        let data_dir = tempfile::tempdir().unwrap();
        let make_cfg = || {
            let mut cfg = Config::standalone();
            cfg.listen_addr = "127.0.0.1:0".into();
            cfg.cluster_addr = "127.0.0.1:0".into();
            cfg.http_addr = "127.0.0.1:0".into();
            cfg.data_dirs = vec![data_dir.path().to_path_buf()];
            cfg
        };

        let (pid_abort, epoch_abort, pid_commit, epoch_commit) = {
            let broker = Broker::start(make_cfg()).await.unwrap();
            let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

            // Create topics
            let ResponseBody::CreateTopics(ct) = rpc(
                &mut s,
                7,
                1,
                &RequestBody::CreateTopics(CreateTopicsRequest {
                    topics: vec![
                        CreatableTopic {
                            name: "del-topic".into(),
                            num_partitions: 1,
                            replication_factor: 1,
                            ..Default::default()
                        },
                        CreatableTopic {
                            name: "txn-abort-topic".into(),
                            num_partitions: 1,
                            replication_factor: 1,
                            ..Default::default()
                        },
                        CreatableTopic {
                            name: "txn-commit-topic".into(),
                            num_partitions: 1,
                            replication_factor: 1,
                            ..Default::default()
                        },
                    ],
                    timeout_ms: 5000,
                    ..Default::default()
                }),
            )
            .await
            else {
                panic!();
            };
            assert!(ct.topics.iter().all(|t| t.error_code == 0));

            // 1. Write 5 records into del-topic and delete_records(offset=3) within the active segment
            for i in 0..5 {
                let mut b = RecordBatchBuilder::new(0, 1000 + i);
                b.push_record(None, Some(Bytes::from(format!("rec-{i}"))));
                let ResponseBody::Produce(pr) = rpc(
                    &mut s,
                    9,
                    10 + i as i32,
                    &RequestBody::Produce(ProduceRequest {
                        acks: -1,
                        timeout_ms: 5000,
                        topic_data: vec![TopicProduceData {
                            name: "del-topic".into(),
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

            let ResponseBody::DeleteRecords(dr) = rpc(
                &mut s,
                2,
                20,
                &RequestBody::DeleteRecords(DeleteRecordsRequest {
                    topics: vec![DeleteRecordsTopic {
                        name: "del-topic".into(),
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

            // 2. Open two transactions (one to abort after restart, one to commit after restart)
            let ResponseBody::InitProducerId(ip1) = rpc(
                &mut s,
                4,
                21,
                &RequestBody::InitProducerId(InitProducerIdRequest {
                    transactional_id: Some("open-abort-tx".into()),
                    transaction_timeout_ms: 120_000,
                    producer_id: -1,
                    producer_epoch: -1,
                    ..Default::default()
                }),
            )
            .await
            else {
                panic!();
            };
            assert_eq!(ip1.error_code, 0);
            let _ = rpc(
                &mut s,
                3,
                22,
                &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                    v3_and_below_transactional_id: "open-abort-tx".into(),
                    v3_and_below_producer_id: ip1.producer_id,
                    v3_and_below_producer_epoch: ip1.producer_epoch,
                    v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                        name: "txn-abort-topic".into(),
                        partitions: vec![0],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await;
            let mut tb1 = RecordBatchBuilder::new(0, 2000);
            tb1.producer_id = ip1.producer_id;
            tb1.producer_epoch = ip1.producer_epoch;
            tb1.base_sequence = 0;
            tb1.is_transactional = true;
            tb1.push_record(None, Some(Bytes::from_static(b"uncommitted-abort-me")));
            let ResponseBody::Produce(p1) = rpc(
                &mut s,
                9,
                23,
                &RequestBody::Produce(ProduceRequest {
                    transactional_id: Some("open-abort-tx".into()),
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "txn-abort-topic".into(),
                        partition_data: vec![PartitionProduceData {
                            index: 0,
                            records: Some(tb1.build().unwrap()),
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
            assert_eq!(p1.responses[0].partition_responses[0].error_code, 0);

            let ResponseBody::InitProducerId(ip2) = rpc(
                &mut s,
                4,
                24,
                &RequestBody::InitProducerId(InitProducerIdRequest {
                    transactional_id: Some("open-commit-tx".into()),
                    transaction_timeout_ms: 120_000,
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
                25,
                &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                    v3_and_below_transactional_id: "open-commit-tx".into(),
                    v3_and_below_producer_id: ip2.producer_id,
                    v3_and_below_producer_epoch: ip2.producer_epoch,
                    v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                        name: "txn-commit-topic".into(),
                        partitions: vec![0],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await;
            let mut tb2 = RecordBatchBuilder::new(0, 2001);
            tb2.producer_id = ip2.producer_id;
            tb2.producer_epoch = ip2.producer_epoch;
            tb2.base_sequence = 0;
            tb2.is_transactional = true;
            tb2.push_record(None, Some(Bytes::from_static(b"uncommitted-commit-me")));
            let ResponseBody::Produce(p2) = rpc(
                &mut s,
                9,
                26,
                &RequestBody::Produce(ProduceRequest {
                    transactional_id: Some("open-commit-tx".into()),
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "txn-commit-topic".into(),
                        partition_data: vec![PartitionProduceData {
                            index: 0,
                            records: Some(tb2.build().unwrap()),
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
            assert_eq!(p2.responses[0].partition_responses[0].error_code, 0);

            // Clean shutdown with both transactions still OPEN
            broker.shutdown().await.unwrap();
            (
                ip1.producer_id,
                ip1.producer_epoch,
                ip2.producer_id,
                ip2.producer_epoch,
            )
        };

        // Restart fresh broker on the EXACT same data_dir
        let broker2 = Broker::start(make_cfg()).await.unwrap();
        let mut s2 = TcpStream::connect(broker2.kafka_addr()).await.unwrap();

        // Check 1: DeleteRecords prefix MUST stay (3, 5) after restart
        let ResponseBody::ListOffsets(lo) = rpc(
            &mut s2,
            7,
            30,
            &RequestBody::ListOffsets(ListOffsetsRequest {
                replica_id: -1,
                isolation_level: 0,
                topics: vec![ListOffsetsTopic {
                    name: "del-topic".into(),
                    partitions: vec![ListOffsetsPartition {
                        partition_index: 0,
                        timestamp: -2, // Earliest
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
        assert_eq!(lo.topics[0].partitions[0].offset, 3);

        // Fetch at deleted offset 0 must fail with OffsetOutOfRange
        let ResponseBody::Fetch(f_old) = rpc(
            &mut s2,
            11,
            31,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 50,
                min_bytes: 1,
                max_bytes: 1024 * 1024,
                isolation_level: 0,
                topics: vec![FetchTopic {
                    topic: "del-topic".into(),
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
        assert_eq!(
            f_old.responses[0].partitions[0].error_code,
            ErrorCode::OffsetOutOfRange.code()
        );

        // Check 2: read_committed fetch BEFORE EndTxn MUST return ZERO records for BOTH open txns
        for (cid, tname) in [(32, "txn-abort-topic"), (33, "txn-commit-topic")] {
            let ResponseBody::Fetch(fr) = rpc(
                &mut s2,
                11,
                cid,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 50,
                    min_bytes: 1,
                    max_bytes: 1024 * 1024,
                    isolation_level: 1, // read_committed
                    topics: vec![FetchTopic {
                        topic: tname.into(),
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
            let part = &fr.responses[0].partitions[0];
            assert_eq!(part.error_code, 0);
            assert_eq!(part.last_stable_offset, 0);
            assert!(
                part.records.as_ref().is_none_or(|b| b.is_empty()),
                "uncommitted txn in {tname} leaked after restart!"
            );
        }

        // Abort txn 1 -> read_committed consumer MUST receive aborted_transactions entry
        let ResponseBody::EndTxn(ea) = rpc(
            &mut s2,
            3,
            34,
            &RequestBody::EndTxn(EndTxnRequest {
                transactional_id: "open-abort-tx".into(),
                producer_id: pid_abort,
                producer_epoch: epoch_abort,
                committed: false,
                ..Default::default()
            }),
        )
        .await
        else {
            panic!();
        };
        assert_eq!(ea.error_code, 0);
        let ResponseBody::Fetch(fa) = rpc(
            &mut s2,
            11,
            35,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 50,
                min_bytes: 1,
                max_bytes: 1024 * 1024,
                isolation_level: 1,
                topics: vec![FetchTopic {
                    topic: "txn-abort-topic".into(),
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
        let aborted_list = fa.responses[0].partitions[0]
            .aborted_transactions
            .as_ref()
            .unwrap();
        assert_eq!(aborted_list.len(), 1);
        assert_eq!(aborted_list[0].producer_id, pid_abort);
        assert_eq!(aborted_list[0].first_offset, 0);

        // Commit txn 2 -> read_committed consumer now sees the committed record
        let ResponseBody::EndTxn(ec) = rpc(
            &mut s2,
            3,
            36,
            &RequestBody::EndTxn(EndTxnRequest {
                transactional_id: "open-commit-tx".into(),
                producer_id: pid_commit,
                producer_epoch: epoch_commit,
                committed: true,
                ..Default::default()
            }),
        )
        .await
        else {
            panic!();
        };
        assert_eq!(ec.error_code, 0);
        let ResponseBody::Fetch(fc) = rpc(
            &mut s2,
            11,
            37,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 50,
                min_bytes: 1,
                max_bytes: 1024 * 1024,
                isolation_level: 1,
                topics: vec![FetchTopic {
                    topic: "txn-commit-topic".into(),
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
        let committed_raw = fc.responses[0].partitions[0].records.as_ref().unwrap();
        let batches = rk_protocol::split_raw_batches(committed_raw.clone()).unwrap();
        let (_, recs) = decode_batch_records(&batches[0].1).unwrap();
        assert_eq!(recs[0].value.as_deref(), Some(b"uncommitted-commit-me".as_slice()));

        broker2.shutdown().await.unwrap();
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
        let ResponseBody::IncrementalAlterConfigs(r_set) = rpc(&mut s, 1, 3, &apply_inc(0, "compact")).await else { panic!(); };
        assert_eq!(r_set.responses[0].error_code, 0);
        let ResponseBody::IncrementalAlterConfigs(r_app) = rpc(&mut s, 1, 4, &apply_inc(2, "delete")).await else { panic!(); };
        assert_eq!(r_app.responses[0].error_code, 0);
        assert_eq!(
            broker.inner().metadata_cache.load().topics["cfg-topic"]
                .configs
                .get("cleanup.policy")
                .map(String::as_str),
            Some("compact,delete")
        );
        let ResponseBody::IncrementalAlterConfigs(r_sub) = rpc(&mut s, 1, 5, &apply_inc(3, "delete")).await else { panic!(); };
        assert_eq!(r_sub.responses[0].error_code, 0);
        assert_eq!(
            broker.inner().metadata_cache.load().topics["cfg-topic"]
                .configs
                .get("cleanup.policy")
                .map(String::as_str),
            Some("compact")
        );
        let ResponseBody::IncrementalAlterConfigs(r_unk) = rpc(&mut s, 1, 6, &apply_inc(99, "bad")).await else { panic!(); };
        assert_eq!(r_unk.responses[0].error_code, ErrorCode::InvalidRequest.code());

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
        let stored = broker.inner().group_coordinator.read().fetch_offsets("fence-g", None);
        assert_eq!(
            stored[&rk_common::TopicPartition::new("cfg-topic", 0)].offset,
            10
        );

        // 3. ShareAcknowledge with wrong session epoch MUST fail without applying ACK
        use rk_protocol::messages::share_acknowledge_request::{
            AcknowledgePartition as ShareAcknowledgePartition,
            AcknowledgeTopic as ShareAcknowledgeTopic, AcknowledgementBatch,
            ShareAcknowledgeRequest,
        };
        use rk_protocol::messages::share_fetch_request::{
            FetchPartition as ShareFetchPartition, FetchTopic as ShareFetchTopic,
            ShareFetchRequest,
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
        assert_eq!(bad_ack.error_code, ErrorCode::InvalidShareSessionEpoch.code());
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
        let b2 = Broker::start(mk_node(2, d2.path(), vec![seed.clone()])).await.unwrap();
        let b3 = Broker::start(mk_node(3, d3.path(), vec![seed])).await.unwrap();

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
            if let Some(p) = m.topics.get("migrate-me").and_then(|t| t.partitions.get(&0))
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
        tb.push_record(None, Some(Bytes::from_static(b"aborted-cold-payload-padding-0123456789")));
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
                Some(Bytes::from(format!("roll-segment-padding-payload-{i}-0123456789abcdef"))),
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

    /// End-to-end 3-node cluster with TLS + mTLS + SASL/PLAIN + ACL + Raft cluster_auth_token:
    /// verifies RF=3 `acks=all` replication, cross-node EOS transactions across all 3 leaders,
    /// and real `DescribeQuorum` term & voter progress.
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

        let b1 = Broker::start(mk_sec_cfg(1, d1.path(), vec![])).await.unwrap();
        let seed = b1.cluster_addr().to_string();
        let b2 = Broker::start(mk_sec_cfg(2, d2.path(), vec![seed.clone()])).await.unwrap();
        let b3 = Broker::start(mk_sec_cfg(3, d3.path(), vec![seed])).await.unwrap();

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
        let b2 = Broker::start(mk_cfg(2, d2.path(), vec![seed.clone()])).await.unwrap();
        let b3 = Broker::start(mk_cfg(3, d3.path(), vec![seed.clone()])).await.unwrap();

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
                (vec![(2, b2.kafka_addr()), (3, b3.kafka_addr())], None, Some(b2), Some(b3))
            }
            2 => {
                b2.shutdown().await.unwrap();
                (vec![(1, b1.kafka_addr()), (3, b3.kafka_addr())], Some(b1), None, Some(b3))
            }
            _ => {
                b3.shutdown().await.unwrap();
                (vec![(1, b1.kafka_addr()), (2, b2.kafka_addr())], Some(b1), Some(b2), None)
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

    #[tokio::test]
    async fn e2e_txn_takeover_fencing_sequential_txns_and_ongoing_timeout_abort() {
        let broker = Broker::start(Config::ephemeral()).await.unwrap();
        let mut s = TcpStream::connect(broker.kafka_addr()).await.unwrap();

        let ResponseBody::CreateTopics(ct) = rpc(
            &mut s,
            7,
            1,
            &RequestBody::CreateTopics(CreateTopicsRequest {
                topics: vec![
                    CreatableTopic {
                        name: "takeover-t".into(),
                        num_partitions: 1,
                        replication_factor: 1,
                        ..Default::default()
                    },
                    CreatableTopic {
                        name: "timeout-t".into(),
                        num_partitions: 1,
                        replication_factor: 1,
                        ..Default::default()
                    },
                ],
                timeout_ms: 5000,
                ..Default::default()
            }),
        )
        .await
        else {
            panic!();
        };
        assert_eq!(ct.topics[0].error_code, 0);
        assert_eq!(ct.topics[1].error_code, 0);

        // --- Part A: Producer A writes uncommitted record, Producer B takes over same tid ---
        let ResponseBody::InitProducerId(p_a) = rpc(
            &mut s,
            4,
            2,
            &RequestBody::InitProducerId(InitProducerIdRequest {
                transactional_id: Some("tid-shared".into()),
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
        assert_eq!(p_a.error_code, 0);

        let _ = rpc(
            &mut s,
            3,
            3,
            &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                v3_and_below_transactional_id: "tid-shared".into(),
                v3_and_below_producer_id: p_a.producer_id,
                v3_and_below_producer_epoch: p_a.producer_epoch,
                v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                    name: "takeover-t".into(),
                    partitions: vec![0],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;

        let mut ba = RecordBatchBuilder::new(0, 1000);
        ba.producer_id = p_a.producer_id;
        ba.producer_epoch = p_a.producer_epoch;
        ba.base_sequence = 0;
        ba.is_transactional = true;
        ba.push_record(None, Some(Bytes::from_static(b"old-uncommitted")));
        let ResponseBody::Produce(pa_res) = rpc(
            &mut s,
            9,
            4,
            &RequestBody::Produce(ProduceRequest {
                transactional_id: Some("tid-shared".into()),
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "takeover-t".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(ba.build().unwrap()),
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
        assert_eq!(pa_res.responses[0].partition_responses[0].error_code, 0);

        // Producer B takes over same transactional_id -> must abort A before issuing new epoch
        let ResponseBody::InitProducerId(p_b) = rpc(
            &mut s,
            4,
            5,
            &RequestBody::InitProducerId(InitProducerIdRequest {
                transactional_id: Some("tid-shared".into()),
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
        assert_eq!(p_b.error_code, 0);
        assert_eq!(p_b.producer_id, p_a.producer_id);
        assert!(p_b.producer_epoch > p_a.producer_epoch);

        // Zombie Producer A trying to produce with old epoch MUST be fenced
        let mut ba_late = RecordBatchBuilder::new(0, 1001);
        ba_late.producer_id = p_a.producer_id;
        ba_late.producer_epoch = p_a.producer_epoch;
        ba_late.base_sequence = 1;
        ba_late.is_transactional = true;
        ba_late.push_record(None, Some(Bytes::from_static(b"zombie-write")));
        let ResponseBody::Produce(pa_fenced) = rpc(
            &mut s,
            9,
            6,
            &RequestBody::Produce(ProduceRequest {
                transactional_id: Some("tid-shared".into()),
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "takeover-t".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(ba_late.build().unwrap()),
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
            pa_fenced.responses[0].partition_responses[0].error_code,
            ErrorCode::ProducerFenced.code()
        );

        // Producer B runs TWO sequential committed transactions on the same PID/epoch
        for (seq, payload) in [(0, b"new-committed-1".as_slice()), (1, b"new-committed-2".as_slice())]
        {
            let _ = rpc(
                &mut s,
                3,
                10 + seq,
                &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                    v3_and_below_transactional_id: "tid-shared".into(),
                    v3_and_below_producer_id: p_b.producer_id,
                    v3_and_below_producer_epoch: p_b.producer_epoch,
                    v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                        name: "takeover-t".into(),
                        partitions: vec![0],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await;

            let mut bb = RecordBatchBuilder::new(0, 1002 + seq as i64);
            bb.producer_id = p_b.producer_id;
            bb.producer_epoch = p_b.producer_epoch;
            bb.base_sequence = seq;
            bb.is_transactional = true;
            bb.push_record(None, Some(Bytes::copy_from_slice(payload)));
            let ResponseBody::Produce(pb_res) = rpc(
                &mut s,
                9,
                20 + seq,
                &RequestBody::Produce(ProduceRequest {
                    transactional_id: Some("tid-shared".into()),
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "takeover-t".into(),
                        partition_data: vec![PartitionProduceData {
                            index: 0,
                            records: Some(bb.build().unwrap()),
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
            assert_eq!(pb_res.responses[0].partition_responses[0].error_code, 0);

            let ResponseBody::EndTxn(et) = rpc(
                &mut s,
                3,
                30 + seq,
                &RequestBody::EndTxn(EndTxnRequest {
                    transactional_id: "tid-shared".into(),
                    producer_id: p_b.producer_id,
                    producer_epoch: p_b.producer_epoch,
                    committed: true,
                    ..Default::default()
                }),
            )
            .await
            else {
                panic!();
            };
            assert_eq!(et.error_code, 0);
        }

        // read_committed Fetch MUST expose aborted_transactions covering A's offset 0 and ONLY B's committed payloads
        let ResponseBody::Fetch(fr) = rpc(
            &mut s,
            11,
            40,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 100,
                min_bytes: 1,
                max_bytes: 65536,
                isolation_level: 1,
                topics: vec![FetchTopic {
                    topic: "takeover-t".into(),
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
        let pdata = &fr.responses[0].partitions[0];
        let aborted = pdata.aborted_transactions.as_ref().unwrap();
        assert!(
            aborted
                .iter()
                .any(|a| a.producer_id == p_a.producer_id && a.first_offset == 0),
            "Producer A's abandoned txn at offset 0 must appear in aborted_transactions: {aborted:?}"
        );
        let raw = pdata.records.clone().unwrap();
        let mut visible_vals = Vec::new();
        for (hdr, frame) in rk_protocol::split_raw_batches(raw).unwrap() {
            if hdr.is_control() {
                continue;
            }
            if hdr.is_transactional()
                && aborted
                    .iter()
                    .any(|a| a.producer_id == hdr.producer_id && hdr.base_offset == a.first_offset)
            {
                continue;
            }
            let (_, recs) = decode_batch_records(&frame).unwrap();
            for r in recs {
                visible_vals.push(String::from_utf8(r.value.unwrap().to_vec()).unwrap());
            }
        }
        assert_eq!(visible_vals, vec!["new-committed-1", "new-committed-2"]);

        // --- Part B: Abandoned Ongoing txn times out and unblocks subsequent ordinary message ---
        let ResponseBody::InitProducerId(p_c) = rpc(
            &mut s,
            4,
            50,
            &RequestBody::InitProducerId(InitProducerIdRequest {
                transactional_id: Some("tid-timeout".into()),
                transaction_timeout_ms: 400,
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
            51,
            &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                v3_and_below_transactional_id: "tid-timeout".into(),
                v3_and_below_producer_id: p_c.producer_id,
                v3_and_below_producer_epoch: p_c.producer_epoch,
                v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                    name: "timeout-t".into(),
                    partitions: vec![0],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;
        let mut bc = RecordBatchBuilder::new(0, 2000);
        bc.producer_id = p_c.producer_id;
        bc.producer_epoch = p_c.producer_epoch;
        bc.base_sequence = 0;
        bc.is_transactional = true;
        bc.push_record(None, Some(Bytes::from_static(b"abandoned-txn")));
        let _ = rpc(
            &mut s,
            9,
            52,
            &RequestBody::Produce(ProduceRequest {
                transactional_id: Some("tid-timeout".into()),
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "timeout-t".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(bc.build().unwrap()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;

        let mut ord = RecordBatchBuilder::new(0, 2001);
        ord.push_record(None, Some(Bytes::from_static(b"ordinary")));
        let _ = rpc(
            &mut s,
            9,
            53,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "timeout-t".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(ord.build().unwrap()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;

        // Wait for background timeout abort loop (~1s tick + 400ms timeout)
        let mut saw_ordinary = false;
        for _ in 0..35 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let ResponseBody::Fetch(ft) = rpc(
                &mut s,
                11,
                60,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 50,
                    min_bytes: 1,
                    max_bytes: 65536,
                    isolation_level: 1,
                    topics: vec![FetchTopic {
                        topic: "timeout-t".into(),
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
            let pd = &ft.responses[0].partitions[0];
            if pd.last_stable_offset >= 2 {
                let aborted = pd.aborted_transactions.as_ref().unwrap();
                assert!(aborted.iter().any(|a| a.producer_id == p_c.producer_id));
                let raw = pd.records.clone().unwrap();
                for (hdr, frame) in rk_protocol::split_raw_batches(raw).unwrap() {
                    if !hdr.is_control() && !hdr.is_transactional() {
                        let (_, recs) = decode_batch_records(&frame).unwrap();
                        if recs.iter().any(|r| r.value.as_deref() == Some(b"ordinary")) {
                            saw_ordinary = true;
                        }
                    }
                }
                break;
            }
        }
        assert!(
            saw_ordinary,
            "abandoned Ongoing transaction must auto-abort on timeout and unblock ordinary records"
        );

        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn e2e_compacted_topic_open_txn_abort_restart_preserves_committed_value() {
        use rk_protocol::messages::create_topics_request::CreatableTopicConfig;

        let data_dir = tempfile::tempdir().unwrap();
        let mk_cfg = || {
            let mut c = Config::standalone();
            c.listen_addr = "127.0.0.1:0".into();
            c.cluster_addr = "127.0.0.1:0".into();
            c.data_dirs = vec![data_dir.path().to_path_buf()];
            c.advanced.segment_size = "512B".into();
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
                    name: "compact-txn".into(),
                    num_partitions: 1,
                    replication_factor: 1,
                    configs: vec![CreatableTopicConfig {
                        name: "cleanup.policy".into(),
                        value: Some("compact".into()),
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

        // 1. Committed key "k" = "A"
        let mut b0 = RecordBatchBuilder::new(0, 1000);
        b0.push_record(Some(Bytes::from_static(b"k")), Some(Bytes::from_static(b"A")));
        let _ = rpc(
            &mut s,
            9,
            2,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "compact-txn".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(b0.build().unwrap()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;

        // 2. Open transaction writing key "k" = "B"
        let ResponseBody::InitProducerId(pid) = rpc(
            &mut s,
            4,
            3,
            &RequestBody::InitProducerId(InitProducerIdRequest {
                transactional_id: Some("tid-compact".into()),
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
            4,
            &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                v3_and_below_transactional_id: "tid-compact".into(),
                v3_and_below_producer_id: pid.producer_id,
                v3_and_below_producer_epoch: pid.producer_epoch,
                v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                    name: "compact-txn".into(),
                    partitions: vec![0],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;
        let mut bb = RecordBatchBuilder::new(0, 1001);
        bb.producer_id = pid.producer_id;
        bb.producer_epoch = pid.producer_epoch;
        bb.base_sequence = 0;
        bb.is_transactional = true;
        bb.push_record(Some(Bytes::from_static(b"k")), Some(Bytes::from_static(b"B")));
        let _ = rpc(
            &mut s,
            9,
            5,
            &RequestBody::Produce(ProduceRequest {
                transactional_id: Some("tid-compact".into()),
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "compact-txn".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(bb.build().unwrap()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }),
        )
        .await;

        // 3. Pad records to roll segment while txn is open, then run compaction cycle
        for i in 0..8 {
            let mut pad = RecordBatchBuilder::new(0, 1002 + i);
            pad.push_record(
                Some(Bytes::from(format!("pad-{i}"))),
                Some(Bytes::from(vec![b'p'; 128])),
            );
            let _ = rpc(
                &mut s,
                9,
                10 + i as i32,
                &RequestBody::Produce(ProduceRequest {
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "compact-txn".into(),
                        partition_data: vec![PartitionProduceData {
                            index: 0,
                            records: Some(pad.build().unwrap()),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await;
        }
        // Wait for background compaction tick (>1s)
        tokio::time::sleep(Duration::from_millis(1250)).await;

        // 4. Abort transaction and cleanly restart broker on same data dir
        let ResponseBody::EndTxn(et) = rpc(
            &mut s,
            3,
            30,
            &RequestBody::EndTxn(EndTxnRequest {
                transactional_id: "tid-compact".into(),
                producer_id: pid.producer_id,
                producer_epoch: pid.producer_epoch,
                committed: false,
                ..Default::default()
            }),
        )
        .await
        else {
            panic!();
        };
        assert_eq!(et.error_code, 0);
        drop(s);
        b1.shutdown().await.unwrap();

        let b2 = Broker::start(mk_cfg()).await.unwrap();
        let mut s2 = TcpStream::connect(b2.kafka_addr()).await.unwrap();
        let ResponseBody::Fetch(fr) = rpc(
            &mut s2,
            11,
            40,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 100,
                min_bytes: 1,
                max_bytes: 65536,
                isolation_level: 1,
                topics: vec![FetchTopic {
                    topic: "compact-txn".into(),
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
        let pd = &fr.responses[0].partitions[0];
        let aborted = pd.aborted_transactions.as_ref().unwrap();
        let mut k_vals = Vec::new();
        for (hdr, frame) in rk_protocol::split_raw_batches(pd.records.clone().unwrap()).unwrap() {
            if hdr.is_control() {
                continue;
            }
            if hdr.is_transactional()
                && aborted
                    .iter()
                    .any(|a| a.producer_id == hdr.producer_id && hdr.base_offset == a.first_offset)
            {
                continue;
            }
            let (_, recs) = decode_batch_records(&frame).unwrap();
            for r in recs {
                if r.key.as_deref() == Some(b"k") {
                    k_vals.push(String::from_utf8(r.value.unwrap().to_vec()).unwrap());
                }
            }
        }
        assert_eq!(
            k_vals,
            vec!["A"],
            "compaction + abort + restart MUST preserve committed value A for key 'k'"
        );

        b2.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn e2e_follower_log_truncation_rebuilds_producer_state_without_deadlock() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let mut cfg1 = Config::standalone();
        cfg1.mode = RunMode::Cluster;
        cfg1.node_id = 1;
        cfg1.listen_addr = "127.0.0.1:0".into();
        cfg1.cluster_addr = "127.0.0.1:0".into();
        cfg1.http_addr = "127.0.0.1:0".into();
        cfg1.advertise_host = "127.0.0.1".into();
        cfg1.data_dirs = vec![d1.path().to_path_buf()];
        let b1 = Broker::start(cfg1).await.unwrap();
        let seed = b1.cluster_addr().to_string();

        let mut cfg2 = Config::standalone();
        cfg2.mode = RunMode::Cluster;
        cfg2.node_id = 2;
        cfg2.listen_addr = "127.0.0.1:0".into();
        cfg2.cluster_addr = "127.0.0.1:0".into();
        cfg2.http_addr = "127.0.0.1:0".into();
        cfg2.advertise_host = "127.0.0.1".into();
        cfg2.data_dirs = vec![d2.path().to_path_buf()];
        cfg2.seed_nodes = vec![seed];
        let b2 = Broker::start(cfg2).await.unwrap();

        let tp = rk_common::TopicPartition::new("trunc-t", 0);
        let mut manual = std::collections::BTreeMap::new();
        manual.insert(0, vec![1, 2]);
        let tid = uuid::Uuid::new_v4();
        b1.inner()
            .raft
            .propose(rk_metadata::MetadataCommand::CreateTopic {
                name: "trunc-t".into(),
                topic_id: tid,
                num_partitions: 1,
                replication_factor: 2,
                manual_assignments: Some(manual),
                configs: std::collections::BTreeMap::new(),
                is_internal: false,
            })
            .await
            .unwrap();

        // Wait until follower b2 sees the topic, then inject a divergent uncommitted batch at
        // epoch 0 offset 0..2 on b2 while b1 is at offset 0 and bumps leader_epoch to 1!
        for _ in 0..40 {
            if b2.inner().metadata_cache.load().topics.contains_key("trunc-t") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        {
            let f_log = b2.inner().get_or_create_topic_partition(&tp, Some(tid)).unwrap();
            let mut div = RecordBatchBuilder::new(0, 5000);
            div.push_record(None, Some(Bytes::from_static(b"divergent-stale-0")));
            div.push_record(None, Some(Bytes::from_static(b"divergent-stale-1")));
            f_log.write().append_raw(div.build().unwrap(), 0, 5000, false).unwrap();
            assert_eq!(f_log.read().log_end_offset(), 2);
        }
        // Bump leader epoch (1->2 epoch 1, then back to preferred leader 1 at epoch 2) -> forces
        // follower b2 to call OffsetForLeaderEpoch and execute `truncate_to(0)` + `rebuild_partition_producer_state`!
        b1.inner()
            .raft
            .propose(rk_metadata::MetadataCommand::ElectLeader {
                topic: "trunc-t".into(),
                partition: 0,
                preferred_only: false,
                allow_unclean: true,
            })
            .await
            .unwrap();
        b1.inner()
            .raft
            .propose(rk_metadata::MetadataCommand::ElectLeader {
                topic: "trunc-t".into(),
                partition: 0,
                preferred_only: true,
                allow_unclean: false,
            })
            .await
            .unwrap();
        for _ in 0..40 {
            let m = b1.inner().metadata_cache.load();
            if let Some(p) = m.topics.get("trunc-t").and_then(|t| t.partitions.get(&0))
                && p.leader == 1
                && p.leader_epoch >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Produce 1 legitimate record on leader b1
        let mut s1 = TcpStream::connect(b1.kafka_addr()).await.unwrap();
        let mut legit = RecordBatchBuilder::new(0, 6000);
        legit.push_record(None, Some(Bytes::from_static(b"legit-after-trunc")));
        let ResponseBody::Produce(pr) = rpc(
            &mut s1,
            9,
            1,
            &RequestBody::Produce(ProduceRequest {
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "trunc-t".into(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(legit.build().unwrap()),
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

        // Follower b2 must NOT deadlock; it must truncate the 2 divergent records and hold exactly 1 legit record!
        let mut converged = false;
        for _ in 0..40 {
            let f_log = b2.inner().get_or_create_topic_partition(&tp, Some(tid)).unwrap();
            let done = {
                let g = f_log.read();
                if g.log_end_offset() == 1 && g.high_watermark() == 1 {
                    let fetched = g.read(0, 65536, false, true).unwrap();
                    let (_, recs) = decode_batch_records(&fetched.batches[0].1).unwrap();
                    recs[0].value.as_deref() == Some(b"legit-after-trunc")
                } else {
                    false
                }
            };
            if done {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            converged,
            "follower truncation must complete without RwLock deadlock and replicate leader's legit record"
        );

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
        cfg.security.static_users.insert("admin".into(), "adminpw".into());
        cfg.security.static_users.insert("bob".into(), "bobpw".into());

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
            stored.get(&rk_common::TopicPartition::new("allowed-t", 0)).map(|c| c.offset),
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

    #[tokio::test]
    async fn e2e_share_group_ack_state_persists_across_broker_restart() {
        use rk_protocol::messages::share_acknowledge_request::{
            AcknowledgementBatch, AcknowledgePartition, AcknowledgeTopic, ShareAcknowledgeRequest,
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
        assert_eq!(sf1.responses[0].partitions[0].acquired_records[0].first_offset, 0);
        assert_eq!(sf1.responses[0].partitions[0].acquired_records[0].last_offset, 2);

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
    async fn e2e_marker_write_requires_min_isr_replication_before_completing_txn() {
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
                    name: "marker-rf3".into(),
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

        // Start a transaction and produce with acks=all while all 3 replicas are in ISR
        let ResponseBody::InitProducerId(ip) = rpc(
            &mut s1,
            4,
            2,
            &RequestBody::InitProducerId(InitProducerIdRequest {
                transactional_id: Some("marker-isr-tx".into()),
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

        let ResponseBody::AddPartitionsToTxn(ap) = rpc(
            &mut s1,
            3,
            3,
            &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                v3_and_below_transactional_id: "marker-isr-tx".into(),
                v3_and_below_producer_id: ip.producer_id,
                v3_and_below_producer_epoch: ip.producer_epoch,
                v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                    name: "marker-rf3".into(),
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

        let mut tb = RecordBatchBuilder::new(0, 10_000);
        tb.producer_id = ip.producer_id;
        tb.producer_epoch = ip.producer_epoch;
        tb.base_sequence = 0;
        tb.is_transactional = true;
        tb.push_record(None, Some(Bytes::from_static(b"durable-marker-payload")));
        let ResponseBody::Produce(pr) = rpc(
            &mut s1,
            9,
            4,
            &RequestBody::Produce(ProduceRequest {
                transactional_id: Some("marker-isr-tx".into()),
                acks: -1,
                timeout_ms: 5000,
                topic_data: vec![TopicProduceData {
                    name: "marker-rf3".into(),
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
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);

        // Isolate Broker 3; once EndTxn appends the commit marker and waits for replication,
        // ISR shrinks from [1,2,3] -> [1,2] (< min.insync.replicas=3) so EndTxn MUST fail instead of
        // falsely completing the transaction before the marker is durably replicated!
        chaos.isolate_node(3, &[1, 2]);
        tokio::time::sleep(Duration::from_millis(1000)).await;

        // EndTxn(commit) MUST fail when ISR < min.insync.replicas instead of falsely completing
        let ResponseBody::EndTxn(et_fail) = rpc(
            &mut s1,
            3,
            5,
            &RequestBody::EndTxn(EndTxnRequest {
                transactional_id: "marker-isr-tx".into(),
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
        assert_ne!(
            et_fail.error_code, 0,
            "EndTxn must not falsely report success when marker cannot meet min.insync.replicas"
        );

        // read_committed MUST NOT expose the uncommitted record while marker is not durably replicated
        let ResponseBody::Fetch(f_blocked) = rpc(
            &mut s1,
            11,
            6,
            &RequestBody::Fetch(FetchRequest {
                replica_id: -1,
                max_wait_ms: 50,
                min_bytes: 1,
                max_bytes: 65536,
                isolation_level: 1,
                topics: vec![FetchTopic {
                    topic: "marker-rf3".into(),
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
        let blocked_bytes = f_blocked.responses[0].partitions[0]
            .records
            .as_ref()
            .map(|b| b.len())
            .unwrap_or(0);
        assert_eq!(
            blocked_bytes, 0,
            "read_committed must stay blocked until commit marker meets min.insync.replicas"
        );

        // Heal Broker 3 -> ISR recovers to 3 -> Controller pending-txn recovery finishes marker write
        chaos.heal_all();
        let mut got_val = None;
        for _ in 0..100 {
            let ResponseBody::Fetch(fr) = rpc(
                &mut s1,
                11,
                7,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 50,
                    min_bytes: 1,
                    max_bytes: 65536,
                    isolation_level: 1,
                    topics: vec![FetchTopic {
                        topic: "marker-rf3".into(),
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
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            got_val.as_deref(),
            Some(b"durable-marker-payload".as_slice()),
            "after node 3 heals, pending txn recovery must commit marker across ISR=3"
        );

        b3.shutdown().await.unwrap();
        b2.shutdown().await.unwrap();
        b1.shutdown().await.unwrap();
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
            Endpoint as StreamsReqEndpoint, StreamsGroupHeartbeatRequest,
            Subtopology as StreamsReqSub, Topology as StreamsReqTopo,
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
        assert_eq!(av.api_keys.len(), 77, "expected all 77 Kafka 4.4.0 broker APIs");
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
        pb.push_record(Some(Bytes::from_static(b"k")), Some(Bytes::from_static(b"v13-by-id")));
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
        assert!(!fr_jbod.responses[0].partitions[0].records.as_ref().unwrap().is_empty());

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
    async fn concurrent_persist_offsets_is_serialized_and_preserves_valid_json() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::standalone();
        cfg.listen_addr = "127.0.0.1:0".into();
        cfg.cluster_addr = "127.0.0.1:0".into();
        cfg.http_addr = "127.0.0.1:0".into();
        cfg.data_dirs = vec![dir.path().to_path_buf()];

        let broker = Broker::start(cfg).await.unwrap();
        let inner = std::sync::Arc::clone(broker.inner());
        let offsets_path = inner.offsets_path.clone().expect("standalone has offsets_path");

        let mut handles = Vec::new();
        for g in 0..8i64 {
            let inner = std::sync::Arc::clone(&inner);
            handles.push(tokio::task::spawn_blocking(move || {
                let gid = format!("cg-race-{g}");
                for step in 1..=20i64 {
                    inner.group_coordinator.write().commit_offsets(
                        &gid,
                        vec![(
                            rk_common::TopicPartition::new("t-offsets", g as i32),
                            rk_coordinator::CommittedOffset {
                                offset: step * 10,
                                leader_epoch: 0,
                                metadata: None,
                                commit_timestamp_ms: 1000 + step,
                            },
                        )],
                    );
                    inner.persist_offsets();
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        let raw = std::fs::read(&offsets_path).expect("consumer_offsets.json must exist");
        let parsed: std::collections::BTreeMap<
            String,
            Vec<(String, i32, rk_coordinator::CommittedOffset)>,
        > = serde_json::from_slice(&raw).expect("consumer_offsets.json must be valid JSON");
        assert_eq!(parsed.len(), 8);
        for g in 0..8i64 {
            let gid = format!("cg-race-{g}");
            let entries = parsed.get(&gid).expect("group offsets persisted");
            assert_eq!(entries[0].2.offset, 200, "latest offset for {gid} must not be overwritten by stale snapshot");
        }
        assert!(
            !offsets_path.with_extension("json.tmp").exists(),
            "temporary offsets file must not remain after persist"
        );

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
        assert_eq!(ct_bad.topics[0].error_code, ErrorCode::InvalidPartitions.code());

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
        b_ok.push_record(Some(Bytes::from_static(b"k1")), Some(Bytes::from_static(b"v1")));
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
        assert!(f_full.session_id > 0, "KIP-227 full fetch must allocate a positive session_id");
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
        assert_eq!(sf_close.responses[0].partitions[0].acknowledge_error_code, 0);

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
            meta_after.topics["ent-b5"].configs.get("retention.ms").map(String::as_str),
            Some("240000")
        );
        assert!(
            !meta_after.topics["ent-b5"].configs.contains_key("cleanup.policy"),
            "AlterConfigs must delete keys omitted from full replacement request"
        );
        assert_eq!(
            meta_after.cluster_broker_configs.get("log.retention.ms").map(String::as_str),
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
        assert_eq!(da.resources.len(), 2, "KIP-290 MATCH must match both PREFIXED 'orders-' and LITERAL 'orders-v1'");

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
        assert_eq!(dt_unk.responses[0].error_code, ErrorCode::UnknownTopicId.code());

        broker.shutdown().await.unwrap();
    }
}
