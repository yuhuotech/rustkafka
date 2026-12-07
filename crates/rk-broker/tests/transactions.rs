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
    assert_eq!(
        recs[0].value.as_deref(),
        Some(b"uncommitted-commit-me".as_slice())
    );

    broker2.shutdown().await.unwrap();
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
    for (seq, payload) in [
        (0, b"new-committed-1".as_slice()),
        (1, b"new-committed-2".as_slice()),
    ] {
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
    b0.push_record(
        Some(Bytes::from_static(b"k")),
        Some(Bytes::from_static(b"A")),
    );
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
    bb.push_record(
        Some(Bytes::from_static(b"k")),
        Some(Bytes::from_static(b"B")),
    );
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

/// Regression test for the two EOS transaction isolation races:
/// 1. Concurrent Raft metadata churn (`OffsetCommit` -> `sync_coordinators_if_needed`) must never
///    clobber newly added partitions in `TransactionCoordinator` before `EndTxn(ABORT)` writes
///    control markers to every partition.
/// 2. Concurrent `Produce` + `Fetch(isolation_level=1)` during `EndTxn(ABORT)` must never observe
///    an advanced LSO before the corresponding `.txnindex` entry is durably recorded.
#[tokio::test]
async fn e2e_eos_concurrent_abort_commit_and_metadata_sync_never_leaks_aborted_records() {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let data_dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::standalone();
    cfg.listen_addr = "127.0.0.1:0".into();
    cfg.cluster_addr = "127.0.0.1:0".into();
    cfg.http_addr = "127.0.0.1:0".into();
    cfg.data_dirs = vec![data_dir.path().to_path_buf()];

    let broker = Broker::start(cfg).await.unwrap();
    let addr = broker.kafka_addr();
    let mut s = TcpStream::connect(addr).await.unwrap();

    let ResponseBody::CreateTopics(ct) = rpc(
        &mut s,
        7,
        1,
        &RequestBody::CreateTopics(CreateTopicsRequest {
            topics: vec![
                CreatableTopic {
                    name: "eos-race".into(),
                    num_partitions: 4,
                    replication_factor: 1,
                    ..Default::default()
                },
                CreatableTopic {
                    name: "meta-churn".into(),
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
    for t in &ct.topics {
        assert_eq!(t.error_code, 0, "CreateTopics failed for {}", t.name);
    }

    let ResponseBody::InitProducerId(ip) = rpc(
        &mut s,
        4,
        2,
        &RequestBody::InitProducerId(InitProducerIdRequest {
            transactional_id: Some("soak-eos-tx".into()),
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

    let stop = Arc::new(AtomicBool::new(false));

    // Background task 1: rapid OffsetCommit metadata churn triggering sync_coordinators_if_needed()
    let stop_churn = Arc::clone(&stop);
    let churn_task = tokio::spawn(async move {
        let mut sc = TcpStream::connect(addr).await.unwrap();
        let mut offset = 0_i64;
        let mut corr = 1_i32;
        while !stop_churn.load(Ordering::Relaxed) {
            let _ = rpc(
                &mut sc,
                8,
                corr,
                &RequestBody::OffsetCommit(OffsetCommitRequest {
                    group_id: "churn-grp".into(),
                    generation_id_or_member_epoch: -1,
                    topics: vec![OffsetCommitRequestTopic {
                        name: "meta-churn".into(),
                        partitions: vec![OffsetCommitRequestPartition {
                            partition_index: 0,
                            committed_offset: offset,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await;
            offset += 1;
            corr = corr.wrapping_add(1);
        }
    });

    // Background task 2: concurrent ordinary Produce across all 4 partitions (forces LSO recompute)
    let stop_bg_prod = Arc::clone(&stop);
    let bg_prod_task = tokio::spawn(async move {
        let mut sp = TcpStream::connect(addr).await.unwrap();
        let mut corr = 1_i32;
        while !stop_bg_prod.load(Ordering::Relaxed) {
            let mut pdata = Vec::with_capacity(4);
            for p in 0..4 {
                let mut bb = RecordBatchBuilder::new(0, 20_000 + i64::from(corr));
                bb.push_record(None, Some(Bytes::from_static(b"ORDINARY")));
                pdata.push(PartitionProduceData {
                    index: p,
                    records: Some(bb.build().unwrap()),
                    ..Default::default()
                });
            }
            let _ = rpc(
                &mut sp,
                9,
                corr,
                &RequestBody::Produce(ProduceRequest {
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "eos-race".into(),
                        partition_data: pdata,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await;
            corr = corr.wrapping_add(1);
        }
    });

    // Background task 3: live read_committed consumer verifying no ABORT record leaks mid-flight
    let stop_reader = Arc::clone(&stop);
    let reader_task = tokio::spawn(async move {
        let mut sr = TcpStream::connect(addr).await.unwrap();
        let mut next_offsets = [0_i64; 4];
        let mut active_aborted: [HashSet<i64>; 4] = Default::default();
        let mut leaked: Vec<String> = Vec::new();
        let mut corr = 1_i32;

        while !stop_reader.load(Ordering::Relaxed) {
            let ResponseBody::Fetch(fr) = rpc(
                &mut sr,
                11,
                corr,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 10,
                    min_bytes: 1,
                    max_bytes: 262_144,
                    isolation_level: 1,
                    topics: vec![FetchTopic {
                        topic: "eos-race".into(),
                        partitions: (0..4)
                            .map(|p| FetchPartition {
                                partition: p,
                                fetch_offset: next_offsets[p as usize],
                                partition_max_bytes: 65_536,
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await
            else {
                panic!();
            };
            corr = corr.wrapping_add(1);
            for pd in &fr.responses[0].partitions {
                let pi = pd.partition_index as usize;
                let mut pending_aborted: Vec<(i64, i64)> = pd
                    .aborted_transactions
                    .as_ref()
                    .map(|list| {
                        list.iter()
                            .map(|a| (a.first_offset, a.producer_id))
                            .collect()
                    })
                    .unwrap_or_default();
                pending_aborted.sort_unstable();
                let mut ab_idx = 0;

                if let Some(raw) = pd.records.as_ref()
                    && !raw.is_empty()
                {
                    for (hdr, frame) in rk_protocol::split_raw_batches(raw.clone()).unwrap() {
                        let batch_next = hdr.base_offset + i64::from(hdr.last_offset_delta) + 1;
                        if batch_next > next_offsets[pi] {
                            next_offsets[pi] = batch_next;
                        }
                        while ab_idx < pending_aborted.len()
                            && pending_aborted[ab_idx].0 <= hdr.base_offset
                        {
                            active_aborted[pi].insert(pending_aborted[ab_idx].1);
                            ab_idx += 1;
                        }
                        if hdr.is_control() {
                            if rk_protocol::parse_control_batch_is_commit(&frame).unwrap()
                                == Some(false)
                            {
                                active_aborted[pi].remove(&hdr.producer_id);
                            }
                            continue;
                        }
                        if hdr.is_transactional() && active_aborted[pi].contains(&hdr.producer_id) {
                            continue;
                        }
                        let (_, recs) = decode_batch_records(&frame).unwrap();
                        for r in recs {
                            if let Some(v) = r.value
                                && v.starts_with(b"ABORT-")
                            {
                                leaked.push(format!(
                                    "p={pi} off={} val={}",
                                    hdr.base_offset,
                                    String::from_utf8_lossy(&v)
                                ));
                            }
                        }
                    }
                }
            }
        }
        leaked
    });

    // Main EOS workload: 40 rapid multi-partition transactions (20 ABORT + 20 COMMIT),
    // adding partitions one-by-one to maximize the window between AddPartitionsToTxn and EndTxn.
    let mut seqs = [0_i32; 4];
    let mut expected_commits: BTreeMap<i32, HashSet<String>> = BTreeMap::new();
    let mut corr = 100_i32;

    for round in 0..40_i32 {
        let is_commit = round % 2 == 1;
        let tag = if is_commit { "COMMIT" } else { "ABORT" };

        for p in 0..4_i32 {
            let ResponseBody::AddPartitionsToTxn(ap) = rpc(
                &mut s,
                3,
                corr,
                &RequestBody::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                    v3_and_below_transactional_id: "soak-eos-tx".into(),
                    v3_and_below_producer_id: ip.producer_id,
                    v3_and_below_producer_epoch: ip.producer_epoch,
                    v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                        name: "eos-race".into(),
                        partitions: vec![p],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await
            else {
                panic!();
            };
            corr += 1;
            assert_eq!(
                ap.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
                0
            );

            let val = format!("{tag}-{round}-p{p}");
            let mut bb = RecordBatchBuilder::new(0, 30_000 + i64::from(round));
            bb.producer_id = ip.producer_id;
            bb.producer_epoch = ip.producer_epoch;
            bb.base_sequence = seqs[p as usize];
            bb.is_transactional = true;
            bb.push_record(None, Some(Bytes::from(val.clone())));
            seqs[p as usize] += 1;

            let ResponseBody::Produce(pr) = rpc(
                &mut s,
                9,
                corr,
                &RequestBody::Produce(ProduceRequest {
                    transactional_id: Some("soak-eos-tx".into()),
                    acks: -1,
                    timeout_ms: 5000,
                    topic_data: vec![TopicProduceData {
                        name: "eos-race".into(),
                        partition_data: vec![PartitionProduceData {
                            index: p,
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
            corr += 1;
            assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);

            if is_commit {
                expected_commits.entry(p).or_default().insert(val);
            }
        }

        let ResponseBody::EndTxn(et) = rpc(
            &mut s,
            3,
            corr,
            &RequestBody::EndTxn(EndTxnRequest {
                transactional_id: "soak-eos-tx".into(),
                producer_id: ip.producer_id,
                producer_epoch: ip.producer_epoch,
                committed: is_commit,
                ..Default::default()
            }),
        )
        .await
        else {
            panic!();
        };
        corr += 1;
        assert_eq!(et.error_code, 0);
    }

    stop.store(true, Ordering::Relaxed);
    churn_task.await.unwrap();
    bg_prod_task.await.unwrap();
    let live_leaked = reader_task.await.unwrap();
    assert!(
        live_leaked.is_empty(),
        "live read_committed consumer observed leaked ABORT records: {live_leaked:?}"
    );

    // Final full read_committed scan from offset 0 across all 4 partitions
    for p in 0..4_i32 {
        let mut fetch_off = 0_i64;
        let mut active_aborted: HashSet<i64> = HashSet::new();
        let mut seen_commits: HashSet<String> = HashSet::new();
        let mut leaked: Vec<String> = Vec::new();

        loop {
            let ResponseBody::Fetch(fr) = rpc(
                &mut s,
                11,
                corr,
                &RequestBody::Fetch(FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 20,
                    min_bytes: 1,
                    max_bytes: 262_144,
                    isolation_level: 1,
                    topics: vec![FetchTopic {
                        topic: "eos-race".into(),
                        partitions: vec![FetchPartition {
                            partition: p,
                            fetch_offset: fetch_off,
                            partition_max_bytes: 262_144,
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
            corr += 1;
            let pd = &fr.responses[0].partitions[0];
            assert_eq!(pd.error_code, 0);
            let mut pending_aborted: Vec<(i64, i64)> = pd
                .aborted_transactions
                .as_ref()
                .map(|list| {
                    list.iter()
                        .map(|a| (a.first_offset, a.producer_id))
                        .collect()
                })
                .unwrap_or_default();
            pending_aborted.sort_unstable();
            let mut ab_idx = 0;

            let Some(raw) = pd.records.as_ref().filter(|b| !b.is_empty()) else {
                assert!(
                    fetch_off >= pd.last_stable_offset,
                    "p={p}: empty fetch before LSO (fetch_off={fetch_off}, lso={})",
                    pd.last_stable_offset
                );
                break;
            };
            let prev_off = fetch_off;
            for (hdr, frame) in rk_protocol::split_raw_batches(raw.clone()).unwrap() {
                let batch_next = hdr.base_offset + i64::from(hdr.last_offset_delta) + 1;
                if batch_next > fetch_off {
                    fetch_off = batch_next;
                }
                while ab_idx < pending_aborted.len() && pending_aborted[ab_idx].0 <= hdr.base_offset
                {
                    active_aborted.insert(pending_aborted[ab_idx].1);
                    ab_idx += 1;
                }
                if hdr.is_control() {
                    if rk_protocol::parse_control_batch_is_commit(&frame).unwrap() == Some(false) {
                        active_aborted.remove(&hdr.producer_id);
                    }
                    continue;
                }
                if hdr.is_transactional() && active_aborted.contains(&hdr.producer_id) {
                    continue;
                }
                let (_, recs) = decode_batch_records(&frame).unwrap();
                for r in recs {
                    if let Some(v) = r.value {
                        let s_val = String::from_utf8_lossy(&v).into_owned();
                        if s_val.starts_with("ABORT-") {
                            leaked.push(s_val);
                        } else if s_val.starts_with("COMMIT-") {
                            seen_commits.insert(s_val);
                        }
                    }
                }
            }
            if fetch_off == prev_off || fetch_off >= pd.last_stable_offset {
                break;
            }
        }
        assert!(
            leaked.is_empty(),
            "partition {p} leaked ABORT records on full read_committed scan: {leaked:?}"
        );
        assert_eq!(
            seen_commits, expected_commits[&p],
            "partition {p} missing COMMIT records"
        );
    }

    broker.shutdown().await.unwrap();
}
