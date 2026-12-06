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
async fn e2e_disk_full_enospc_graceful_degradation_and_recovery() {
    use rk_storage::FaultInjectingIo;
    use std::sync::Arc;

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
    assert!(
        saw_storage_err,
        "expected ENOSPC KafkaStorageError once disk quota exceeded"
    );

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
    recovery_batch.push_record(
        Some(Bytes::from_static(b"after-free")),
        Some(Bytes::from_static(b"disk-recovered")),
    );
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
    assert_eq!(
        pr_ok.responses[0].partition_responses[0].base_offset,
        ok_count as i64
    );

    broker.shutdown().await.unwrap();
}
#[tokio::test]
async fn chaos_multi_round_linearizability_partition_disk_full_and_controller_kill() {
    use rk_raft::ChaosNetworkController;
    use rk_storage::FaultInjectingIo;
    use std::sync::Arc;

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

    let b1 = Broker::start_with_faults(
        make_cfg(1, d1.path(), vec![]),
        io1.clone(),
        Some(chaos.clone()),
    )
    .await
    .unwrap();
    let seed1 = b1.cluster_addr().to_string();
    let b2 = Broker::start_with_faults(
        make_cfg(2, d2.path(), vec![seed1.clone()]),
        io2.clone(),
        Some(chaos.clone()),
    )
    .await
    .unwrap();
    let b3 = Broker::start_with_faults(
        make_cfg(3, d3.path(), vec![seed1]),
        io3.clone(),
        Some(chaos.clone()),
    )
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
        if b2
            .inner()
            .metadata_cache
            .load()
            .topics
            .contains_key("linear-chaos")
            && b3
                .inner()
                .metadata_cache
                .load()
                .topics
                .contains_key("linear-chaos")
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
                        let l = b
                            .inner()
                            .metadata_cache
                            .load()
                            .topics
                            .get("linear-chaos")?
                            .partitions
                            .get(&0)?
                            .leader;
                        allowed_nodes.contains(&l).then_some(l)
                    });
                if let Some(lid) = leader_id
                    && let Some(lb) = brokers.get(&lid)
                    && let Ok(mut st) = TcpStream::connect(lb.kafka_addr()).await
                {
                    let mut rb = RecordBatchBuilder::new(0, lb.inner().clock.now_ms());
                    rb.push_record(
                        Some(Bytes::from(format!("k-{}", *seq))),
                        Some(Bytes::from(val.clone())),
                    );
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
            assert!(
                written,
                "failed to commit acks=all record {val} within retry budget"
            );
        }
    }

    // Round 0: Baseline 3-node acks=all writes
    produce_acked_batch(
        &brokers,
        &[1, 2, 3],
        4,
        &mut seq_counter,
        &mut acked_history,
    )
    .await;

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
        if m.active_brokers().len() == 3 && m.topics["linear-chaos"].partitions[&0].isr.len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        brokers[&2]
            .inner()
            .metadata_cache
            .load()
            .active_brokers()
            .len(),
        3,
        "isolated node must automatically unfence after partition heals: leaders=({:?},{:?},{:?}), brokers={:?}",
        brokers[&1].inner().raft.current_leader_id().await,
        brokers[&2].inner().raft.current_leader_id().await,
        brokers[&3].inner().raft.current_leader_id().await,
        brokers[&2].inner().metadata_cache.load().brokers,
    );
    assert_eq!(
        brokers[&2].inner().metadata_cache.load().topics["linear-chaos"].partitions[&0]
            .isr
            .len(),
        3,
        "healed node must catch up and rejoin ISR=3"
    );

    // Round 2: Inject physical ENOSPC disk full on one non-leader follower replica
    let cur_part_leader =
        brokers[&2].inner().metadata_cache.load().topics["linear-chaos"].partitions[&0].leader;
    let victim_disk_node = [1, 2, 3]
        .into_iter()
        .find(|&id| id != cur_part_leader)
        .unwrap();
    let victim_io = &ios[&victim_disk_node];
    victim_io.set_disk_quota_bytes(victim_io.bytes_written().max(1));
    // Remaining 2 healthy replicas still satisfy min.insync.replicas=2 -> zero write downtime!
    produce_acked_batch(
        &brokers,
        &[1, 2, 3],
        4,
        &mut seq_counter,
        &mut acked_history,
    )
    .await;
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
    let survivors: Vec<i32> = [1, 2, 3]
        .into_iter()
        .filter(|&id| id != active_ctrl)
        .collect();
    let doomed = brokers.remove(&active_ctrl).unwrap();
    doomed.crash_ungracefully().await;

    // Wait for remaining 2 survivors to elect new Controller & move partition leadership off crashed node
    let mut new_part_leader = None;
    for _ in 0..100 {
        if let Some(lid) = brokers[&survivors[0]]
            .inner()
            .raft
            .current_leader_id()
            .await
            && survivors.contains(&lid)
        {
            let pl = brokers[&lid].inner().metadata_cache.load().topics["linear-chaos"].partitions
                [&0]
                .leader;
            if survivors.contains(&pl) {
                new_part_leader = Some(pl);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let final_leader =
        new_part_leader.expect("survivors must elect new controller & leader after hard crash");
    produce_acked_batch(
        &brokers,
        &survivors,
        4,
        &mut seq_counter,
        &mut acked_history,
    )
    .await;

    // LINEARIZABILITY VERIFICATION: Read entire partition log from offset 0 on surviving leader
    let mut st = TcpStream::connect(brokers[&final_leader].kafka_addr())
        .await
        .unwrap();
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

    // Seed a divergent uncommitted batch at epoch 0 offset 0..2 on follower b2 BEFORE creating
    // the topic with leader b1 at epoch 0 offset 0. That guarantees b2 is never briefly elected
    // leader while holding divergent data, and forces b2's initial OffsetForLeaderEpoch sync to
    // execute `truncate_to(0)` + `rebuild_partition_producer_state` without deadlocking!
    {
        let f_log = b2
            .inner()
            .get_or_create_topic_partition(&tp, Some(tid))
            .unwrap();
        let mut div = RecordBatchBuilder::new(0, 5000);
        div.push_record(None, Some(Bytes::from_static(b"divergent-stale-0")));
        div.push_record(None, Some(Bytes::from_static(b"divergent-stale-1")));
        f_log
            .write()
            .append_raw(div.build().unwrap(), 0, 5000, false)
            .unwrap();
        assert_eq!(f_log.read().log_end_offset(), 2);
    }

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

    // Wait for follower b2 to observe the topic and truncate its 2 divergent records to offset 0.
    let mut truncated = false;
    for _ in 0..80 {
        let f_log = b2
            .inner()
            .get_or_create_topic_partition(&tp, Some(tid))
            .unwrap();
        if f_log.read().log_end_offset() == 0 {
            truncated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        truncated,
        "follower must truncate its divergent uncommitted records to 0 via OffsetForLeaderEpoch"
    );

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
        let f_log = b2
            .inner()
            .get_or_create_topic_partition(&tp, Some(tid))
            .unwrap();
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
