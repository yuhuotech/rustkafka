use std::collections::BTreeMap;

use bytes::Bytes;
use rk_common::{ErrorCode, TopicPartition};
use rk_coordinator::*;
use rk_metadata::{BrokerInfo, ClusterMetadata, MetadataCommand};
use uuid::Uuid;

fn test_metadata(cluster_id: &str, topic: &str, partitions: i32) -> (ClusterMetadata, Uuid) {
    let mut meta = ClusterMetadata::new(cluster_id);
    meta.apply(MetadataCommand::RegisterBroker(BrokerInfo {
        node_id: 1,
        host: "127.0.0.1".into(),
        port: 9092,
        cluster_addr: "127.0.0.1:9093".into(),
        rack: None,
        epoch: 1,
        fenced: false,
        last_heartbeat_ms: 1000,
    }));
    let tid = Uuid::new_v4();
    meta.apply(MetadataCommand::CreateTopic {
        name: topic.into(),
        topic_id: tid,
        num_partitions: partitions,
        replication_factor: 1,
        manual_assignments: None,
        configs: BTreeMap::new(),
        is_internal: false,
    });
    (meta, tid)
}

#[test]
fn classic_consumer_group_lifecycle_static_membership_and_offsets() {
    let mut coord = GroupCoordinator::new(1000, 60_000);

    // First JoinGroup with empty member_id under KIP-394 returns MemberIdRequired
    let first = coord.join_group(JoinGroupInput {
        group_id: "g1".into(),
        member_id: String::new(),
        group_instance_id: None,
        client_id: "c1".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"meta"))],
        require_known_member_id: true,
        now_ms: 1000,
    });
    assert_eq!(first.error_code, ErrorCode::MemberIdRequired);
    assert!(!first.member_id.is_empty());

    // Re-join with assigned member_id -> becomes leader
    let joined = coord.join_group(JoinGroupInput {
        group_id: "g1".into(),
        member_id: first.member_id.clone(),
        group_instance_id: Some("inst-1".into()),
        client_id: "c1".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"meta"))],
        require_known_member_id: true,
        now_ms: 1100,
    });
    assert_eq!(joined.error_code, ErrorCode::None);
    assert_eq!(joined.leader_id, joined.member_id);
    assert_eq!(joined.members.len(), 1);

    // SyncGroup uploads assignment -> Stable
    let (_, proto, assigned) = coord
        .sync_group(
            "g1",
            joined.generation_id,
            &joined.member_id,
            vec![(joined.member_id.clone(), Bytes::from_static(b"assign-p0"))],
        )
        .unwrap();
    assert_eq!(proto, "range");
    assert_eq!(assigned, Bytes::from_static(b"assign-p0"));
    assert_eq!(
        coord.describe_classic_group("g1").unwrap().state,
        GroupState::Stable
    );

    // Heartbeat works, wrong generation rejected, wrong static instance fenced
    assert_eq!(
        coord.heartbeat(
            "g1",
            joined.generation_id,
            &joined.member_id,
            Some("inst-1"),
            2000
        ),
        ErrorCode::None
    );
    assert_eq!(
        coord.heartbeat("g1", 999, &joined.member_id, Some("inst-1"), 2100),
        ErrorCode::IllegalGeneration
    );
    assert_eq!(
        coord.heartbeat("g1", joined.generation_id, "other", Some("inst-1"), 2100),
        ErrorCode::FencedInstanceId
    );

    // Commit & fetch offsets
    let tp = TopicPartition::new("orders", 0);
    coord.commit_offsets(
        "g1",
        vec![(
            tp.clone(),
            CommittedOffset {
                offset: 42,
                leader_epoch: 1,
                metadata: Some("ok".into()),
                commit_timestamp_ms: 2200,
            },
        )],
    );
    let fetched = coord.fetch_offsets("g1", Some(std::slice::from_ref(&tp)));
    assert_eq!(fetched[&tp].offset, 42);

    // Cannot delete non-empty group; leave -> empty -> delete succeeds
    assert_eq!(coord.delete_group("g1"), ErrorCode::NonEmptyGroup);
    let leave = coord.leave_group("g1", &[joined.member_id]);
    assert_eq!(leave[0].1, ErrorCode::None);
    assert_eq!(coord.delete_offsets("g1", &[tp]), ErrorCode::None);
    assert_eq!(coord.delete_group("g1"), ErrorCode::None);
}

#[test]
fn kip848_server_side_uniform_and_range_rebalance() {
    let (meta, tid) = test_metadata("c1", "events", 4);

    let mut coord = GroupCoordinator::new(1000, 60_000);
    let r1 = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "g848".into(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["events".into()]),
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("uniform".into()),
            now_ms: 1000,
        },
        &meta,
    );
    assert_eq!(r1.error_code, ErrorCode::None);
    assert_eq!(r1.assignment.as_ref().unwrap()[&tid].len(), 4);

    // Second member joins -> partitions balanced 2 & 2 automatically
    let r2 = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "g848".into(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["events".into()]),
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("uniform".into()),
            now_ms: 1100,
        },
        &meta,
    );
    assert_eq!(r2.error_code, ErrorCode::None);
    assert_eq!(r2.assignment.as_ref().unwrap()[&tid].len(), 2);
    assert_eq!(coord.list_groups().len(), 1);

    // Member 2 leaves cleanly
    let leave = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "g848".into(),
            member_id: r2.member_id,
            member_epoch: -1,
            instance_id: None,
            rack_id: None,
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: None,
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: None,
            now_ms: 1200,
        },
        &meta,
    );
    assert_eq!(leave.error_code, ErrorCode::None);
    assert_eq!(
        coord.describe_kip848_group("g848").unwrap().members.len(),
        1
    );
}

#[test]
fn idempotent_sliding_window_and_eos_transaction_lifecycle() {
    let mut psm = ProducerStateManager::new();
    assert_eq!(
        psm.validate_batch(100, 0, 0, 2).unwrap(),
        SequenceCheckResult::Accept
    );
    psm.record_batch(100, 0, 0, 10, 12, 1000, true);
    // LSO held back at open txn's first_offset=10 even if HW is 50
    assert_eq!(psm.compute_lso(50), 10);

    // Duplicate batch returns original base offset 10
    assert_eq!(
        psm.validate_batch(100, 0, 0, 2).unwrap(),
        SequenceCheckResult::Duplicate {
            existing_base_offset: 10
        }
    );
    // Out-of-order rejected
    assert!(psm.validate_batch(100, 0, 5, 0).is_err());
    // Stale epoch rejected
    assert!(psm.validate_batch(100, -1, 3, 0).is_err());
    // Complete txn advances LSO to HW=50
    assert_eq!(psm.complete_txn(100), Some(10));
    assert_eq!(psm.compute_lso(50), 50);

    // Transaction coordinator two-phase commit & zombie fencing
    let mut tc = TransactionCoordinator::new(500);
    let (pid, ep0) = tc
        .init_producer_id(Some("txn-orders"), 30_000, -1, -1, 1000)
        .unwrap();
    assert_eq!(ep0, 0);

    let tp = TopicPartition::new("orders", 0);
    tc.add_partitions_to_txn("txn-orders", pid, ep0, std::slice::from_ref(&tp), 1100)
        .unwrap();
    tc.add_offsets_to_txn("txn-orders", pid, ep0, "g1", 1150)
        .unwrap();
    tc.stage_txn_offsets(
        "txn-orders",
        pid,
        ep0,
        "g1",
        vec![(
            tp.clone(),
            CommittedOffset {
                offset: 99,
                leader_epoch: 1,
                metadata: None,
                commit_timestamp_ms: 1200,
            },
        )],
        1200,
    )
    .unwrap();

    let plan = tc
        .prepare_end_txn("txn-orders", pid, ep0, true, 1300)
        .unwrap();
    assert!(plan.is_commit);
    assert_eq!(plan.partitions, vec![tp]);
    assert_eq!(plan.group_offsets_to_commit["g1"][0].1.offset, 99);
    tc.complete_end_txn("txn-orders", true, 1400);
    assert_eq!(
        tc.describe("txn-orders").unwrap().state,
        TxnState::CompleteCommit
    );

    // New producer with same transactional_id bumps epoch and fences zombie ep0
    let (pid2, ep1) = tc
        .init_producer_id(Some("txn-orders"), 30_000, -1, -1, 1500)
        .unwrap();
    assert_eq!(pid2, pid);
    assert_eq!(ep1, 1);
    assert!(
        tc.add_partitions_to_txn("txn-orders", pid, ep0, &[], 1600)
            .is_err()
    );

    // Abort transaction path + idempotent re-abort + ephemeral InitProducerId
    let tp2 = TopicPartition::new("orders", 1);
    tc.add_partitions_to_txn("txn-orders", pid2, ep1, std::slice::from_ref(&tp2), 1700)
        .unwrap();
    let abort_plan = tc
        .prepare_end_txn("txn-orders", pid2, ep1, false, 1800)
        .unwrap();
    assert!(!abort_plan.is_commit);
    tc.complete_end_txn("txn-orders", false, 1900);
    let idemp_abort = tc
        .prepare_end_txn("txn-orders", pid2, ep1, false, 2000)
        .unwrap();
    assert!(idemp_abort.partitions.is_empty());
    assert_eq!(tc.list().len(), 1);
    let (epid, eep) = tc.init_producer_id(None, 0, -1, -1, 2100).unwrap();
    assert!(epid > 0 && eep == 0);
    assert!(tc.init_producer_id(Some("t"), -1, -1, -1, 2100).is_err());
}

#[test]
fn kip848_range_assignor_fencing_and_session_expiry() {
    let (meta, _) = test_metadata("c2", "logs", 3);

    let mut coord = GroupCoordinator::new(1000, 60_000);
    // Classic member session timeout expiry
    let j = coord.join_group(JoinGroupInput {
        group_id: "exp-grp".into(),
        member_id: "m1".into(),
        group_instance_id: None,
        client_id: "c1".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 2000,
        rebalance_timeout_ms: 2000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::new())],
        require_known_member_id: false,
        now_ms: 1000,
    });
    assert_eq!(j.error_code, ErrorCode::None);
    assert_eq!(coord.expire_timed_out_members(5000), 1);
    let grp = coord.describe_classic_group("exp-grp").unwrap();
    assert_eq!(grp.state, GroupState::Empty);
    assert_eq!(grp.leader_id, None);

    // KIP-848 range assignor & fenced epoch error
    let r1 = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "range-g".into(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["logs".into()]),
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("range".into()),
            now_ms: 1000,
        },
        &meta,
    );
    assert_eq!(r1.error_code, ErrorCode::None);
    let fenced = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "range-g".into(),
            member_id: r1.member_id.clone(),
            member_epoch: 99,
            instance_id: None,
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: None,
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("range".into()),
            now_ms: 1100,
        },
        &meta,
    );
    assert_eq!(fenced.error_code, ErrorCode::FencedMemberEpoch);

    // Unsupported assignor rejected
    let bad = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "range-g".into(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["logs".into()]),
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("custom-bad".into()),
            now_ms: 1200,
        },
        &meta,
    );
    assert_eq!(bad.error_code, ErrorCode::UnsupportedAssignor);
}

#[test]
fn kip932_share_group_concurrent_acquire_ack_release_reject_and_lock_expiry() {
    let (meta, tid) = test_metadata("c-share", "jobs", 1);

    let mut sc = ShareGroupCoordinator::new(1_000, 3);
    let h1 = sc.heartbeat(
        ShareHeartbeatInput {
            group_id: "workers".into(),
            member_id: String::new(),
            member_epoch: 0,
            rack_id: None,
            subscribed_topic_names: Some(vec!["jobs".into()]),
            client_id: "w1".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1000,
        },
        &meta,
    );
    let m1 = h1.member_id.unwrap();
    let h2 = sc.heartbeat(
        ShareHeartbeatInput {
            group_id: "workers".into(),
            member_id: String::new(),
            member_epoch: 0,
            rack_id: None,
            subscribed_topic_names: Some(vec!["jobs".into()]),
            client_id: "w2".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1010,
        },
        &meta,
    );
    let m2 = h2.member_id.unwrap();
    assert_eq!(h1.assignment.unwrap()[&tid], vec![0]);
    assert_eq!(h2.assignment.unwrap()[&tid], vec![0]);

    let tp = TopicPartition::new("jobs", 0);
    // Concurrent acquisition on same single partition: m1 gets 0..=2, m2 gets 3..=5
    let a1 = sc.acquire_records("workers", &m1, &tp, 0, 6, 3, 1020);
    let a2 = sc.acquire_records("workers", &m2, &tp, 0, 6, 3, 1025);
    assert_eq!(
        a1,
        vec![AcquiredRange {
            first_offset: 0,
            last_offset: 2,
            delivery_count: 1
        }]
    );
    assert_eq!(
        a2,
        vec![AcquiredRange {
            first_offset: 3,
            last_offset: 5,
            delivery_count: 1
        }]
    );

    // Cross-member ACK rejected with InvalidRecordState
    assert_eq!(
        sc.acknowledge(
            "workers",
            &m2,
            &tp,
            &[ShareAckBatch {
                first_offset: 0,
                last_offset: 0,
                ack_types: vec![1]
            }],
            1030
        ),
        ErrorCode::InvalidRecordState
    );

    // m1 accepts 0, releases 1, rejects 2
    assert_eq!(
        sc.acknowledge(
            "workers",
            &m1,
            &tp,
            &[ShareAckBatch {
                first_offset: 0,
                last_offset: 2,
                ack_types: vec![1, 2, 3]
            }],
            1030
        ),
        ErrorCode::None
    );

    // m2 immediately re-acquires released offset 1 with delivery_count = 2; rejected 2 is skipped
    let redelivered = sc.acquire_records("workers", &m2, &tp, 0, 6, 5, 1040);
    assert_eq!(
        redelivered,
        vec![AcquiredRange {
            first_offset: 1,
            last_offset: 1,
            delivery_count: 2
        }]
    );

    // Advance time past lock_duration (1000ms) -> m2's unacked 1,3,4,5 expire and become available to m1!
    let recovered = sc.acquire_records("workers", &m1, &tp, 0, 6, 10, 2500);
    assert_eq!(
        recovered,
        vec![
            AcquiredRange {
                first_offset: 1,
                last_offset: 1,
                delivery_count: 3
            },
            AcquiredRange {
                first_offset: 3,
                last_offset: 5,
                delivery_count: 2
            },
        ]
    );

    // Offset 1 reached max_delivery_count=3; releasing it archives it permanently
    assert_eq!(
        sc.acknowledge(
            "workers",
            &m1,
            &tp,
            &[
                ShareAckBatch {
                    first_offset: 1,
                    last_offset: 1,
                    ack_types: vec![2]
                },
                ShareAckBatch {
                    first_offset: 3,
                    last_offset: 5,
                    ack_types: vec![1]
                },
            ],
            2600
        ),
        ErrorCode::None
    );
    assert!(
        sc.acquire_records("workers", &m2, &tp, 0, 6, 10, 2700)
            .is_empty()
    );
    assert_eq!(
        sc.describe_group("workers").unwrap().partitions[&tp].start_offset,
        6
    );
}

#[test]
fn classic_group_expiry_isolated_and_kip848_hard_exit_rebalances() {
    let (meta, _) = test_metadata("exp-test", "events", 4);

    let mut coord = GroupCoordinator::new(1000, 60_000);
    // Classic group A (stale member) + Classic group B (healthy member with fresh heartbeat)
    let a_join = coord.join_group(JoinGroupInput {
        group_id: "classic-a".into(),
        member_id: "m-a1".into(),
        group_instance_id: None,
        client_id: "c".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 2000,
        rebalance_timeout_ms: 2000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"a"))],
        require_known_member_id: false,
        now_ms: 1000,
    });
    assert_eq!(a_join.error_code, ErrorCode::None);
    coord
        .sync_group(
            "classic-a",
            a_join.generation_id,
            &a_join.member_id,
            vec![(a_join.member_id.clone(), Bytes::from_static(b"assign"))],
        )
        .unwrap();

    let b_join = coord.join_group(JoinGroupInput {
        group_id: "classic-b".into(),
        member_id: "m-b1".into(),
        group_instance_id: None,
        client_id: "c".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 5000,
        rebalance_timeout_ms: 5000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"b"))],
        require_known_member_id: false,
        now_ms: 1000,
    });
    assert_eq!(b_join.error_code, ErrorCode::None);
    coord
        .sync_group(
            "classic-b",
            b_join.generation_id,
            &b_join.member_id,
            vec![(b_join.member_id.clone(), Bytes::from_static(b"assign"))],
        )
        .unwrap();
    // Refresh healthy classic-b heartbeat at t=4000
    assert_eq!(
        coord.heartbeat(
            "classic-b",
            b_join.generation_id,
            &b_join.member_id,
            None,
            4000
        ),
        ErrorCode::None
    );

    // KIP-848 group with two members: m1 stops heartbeating, m2 stays alive
    let k1 = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "kip848-g".into(),
            member_id: "k1".into(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 2000,
            subscribed_topic_names: Some(vec!["events".into()]),
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("uniform".into()),
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1000,
        },
        &meta,
    );
    assert_eq!(k1.error_code, ErrorCode::None);
    let k2 = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "kip848-g".into(),
            member_id: "k2".into(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 2000,
            subscribed_topic_names: Some(vec!["events".into()]),
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("uniform".into()),
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1000,
        },
        &meta,
    );
    assert_eq!(k2.error_code, ErrorCode::None);
    let k2_hb = coord.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "kip848-g".into(),
            member_id: "k2".into(),
            member_epoch: k2.member_epoch,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 2000,
            subscribed_topic_names: None,
            subscribed_topic_regex: None,
            owned_partitions: None,
            server_assignor: Some("uniform".into()),
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 4000,
        },
        &meta,
    );
    assert_eq!(k2_hb.error_code, ErrorCode::None);

    let expired = coord.expire_timed_out_members_with_metadata(4500, &meta, 5000);
    assert_eq!(expired, 2); // classic-a m-a1 + kip848-g k1
    assert_eq!(
        coord.describe_classic_group("classic-a").unwrap().state,
        GroupState::Empty
    );
    // Healthy classic-b MUST remain Stable (not contaminated by classic-a expiry)
    assert_eq!(
        coord.describe_classic_group("classic-b").unwrap().state,
        GroupState::Stable
    );
    // KIP-848 group evicted k1 and reassigned all 4 partitions to surviving k2
    let g848 = coord.describe_kip848_group("kip848-g").unwrap();
    assert_eq!(g848.members.len(), 1);
    let k2_parts: usize = g848.members["k2"]
        .assigned_partitions
        .values()
        .map(Vec::len)
        .sum();
    assert_eq!(k2_parts, 4);
}

#[test]
fn enterprise_coordinator_regressions_p0_20_21_22_23() {
    let (meta, tid) = test_metadata("ent-coord", "orders-01", 2);

    // P0-21: KIP-848 group retains committed offsets across restart / sync_replicated_offsets
    let mut gc = GroupCoordinator::new(1000, 60_000);
    let tp = TopicPartition::new("orders-01", 0);
    let mut rep_offsets = BTreeMap::new();
    rep_offsets.insert(
        "g-kip848".to_string(),
        BTreeMap::from([(
            "orders-01".to_string(),
            BTreeMap::from([(
                0,
                rk_metadata::ReplicatedOffsetRecord {
                    offset: 77,
                    leader_epoch: 0,
                    metadata: None,
                    commit_timestamp_ms: 1000,
                },
            )]),
        )]),
    );
    gc.sync_replicated_offsets(&rep_offsets);
    let hb = gc.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "g-kip848".into(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: Some("static-1".into()),
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: None,
            subscribed_topic_regex: Some("^orders-[0-9]{2}$".into()),
            owned_partitions: None,
            server_assignor: Some("uniform".into()),
            now_ms: 2000,
        },
        &meta,
    );
    assert_eq!(hb.error_code, ErrorCode::None);
    assert_eq!(hb.assignment.as_ref().unwrap()[&tid], vec![0, 1]);
    assert_eq!(
        gc.fetch_offsets("g-kip848", Some(std::slice::from_ref(&tp)))[&tp].offset,
        77
    );
    assert_eq!(
        gc.list_groups().len(),
        1,
        "must not duplicate KIP-848 group in list_groups"
    );

    // Invalid regex returns InvalidRegularExpression
    let bad_re = gc.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "g-bad-re".into(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: None,
            subscribed_topic_regex: Some("[unclosed".into()),
            owned_partitions: None,
            server_assignor: None,
            now_ms: 2000,
        },
        &meta,
    );
    assert_eq!(bad_re.error_code, ErrorCode::InvalidRegularExpression);

    // P0-22: ShareGroup member join does NOT fence existing member, and huge ACK span is rejected
    let mut sc = ShareGroupCoordinator::new(1000, 3);
    let s1 = sc.heartbeat(
        ShareHeartbeatInput {
            group_id: "sg1".into(),
            member_id: "sm1".into(),
            member_epoch: 0,
            rack_id: None,
            subscribed_topic_names: Some(vec!["orders-01".into()]),
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1000,
        },
        &meta,
    );
    let s2 = sc.heartbeat(
        ShareHeartbeatInput {
            group_id: "sg1".into(),
            member_id: "sm2".into(),
            member_epoch: 0,
            rack_id: None,
            subscribed_topic_names: Some(vec!["orders-01".into()]),
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1010,
        },
        &meta,
    );
    assert_eq!(s1.member_epoch, 1);
    assert_eq!(s2.member_epoch, 2);
    let s1_next = sc.heartbeat(
        ShareHeartbeatInput {
            group_id: "sg1".into(),
            member_id: "sm1".into(),
            member_epoch: 1,
            rack_id: None,
            subscribed_topic_names: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1050,
        },
        &meta,
    );
    assert_eq!(s1_next.error_code, ErrorCode::None);
    assert_eq!(s1_next.member_epoch, 2);
    sc.acquire_records("sg1", "sm1", &tp, 0, 5, 2, 1100);
    assert_eq!(
        sc.acknowledge(
            "sg1",
            "sm1",
            &tp,
            &[ShareAckBatch {
                first_offset: 0,
                last_offset: 10_000_000_000,
                ack_types: vec![0],
            }],
            1110,
        ),
        ErrorCode::InvalidRequest
    );

    // P0-23: StreamsGroup rejects stale member_epoch and expires dead members
    let mut stc = StreamsGroupCoordinator::default();
    let topo = StreamsTopology {
        epoch: 1,
        subtopologies: vec![StreamsSubtopology {
            subtopology_id: "sub-0".into(),
            source_topics: vec!["orders-01".into()],
            source_topic_regex: vec![],
            state_changelog_topics: vec![],
            repartition_sink_topics: vec![],
            repartition_source_topics: vec![],
        }],
    };
    let st1 = stc.heartbeat(
        StreamsHeartbeatInput {
            group_id: "stg1".into(),
            member_id: "stm1".into(),
            member_epoch: 0,
            endpoint_information_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 2000,
            topology: Some(topo.clone()),
            process_id: None,
            user_endpoint: None,
            client_tags: None,
            task_offsets: None,
            task_end_offsets: None,
            owned_active_tasks: None,
            shutdown_application: false,
            client_id: "st-c1".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1000,
        },
        &meta,
    );
    assert_eq!(st1.error_code, ErrorCode::None);
    assert_eq!(st1.member_epoch, 1);
    let _st2 = stc.heartbeat(
        StreamsHeartbeatInput {
            group_id: "stg1".into(),
            member_id: "stm2".into(),
            member_epoch: 0,
            endpoint_information_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 2000,
            topology: Some(topo),
            process_id: None,
            user_endpoint: None,
            client_tags: None,
            task_offsets: None,
            task_end_offsets: None,
            owned_active_tasks: None,
            shutdown_application: false,
            client_id: "st-c2".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1100,
        },
        &meta,
    );
    let stale_st = stc.heartbeat(
        StreamsHeartbeatInput {
            group_id: "stg1".into(),
            member_id: "stm2".into(),
            member_epoch: 1, // behind stm2's current epoch 2
            endpoint_information_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 2000,
            topology: None,
            process_id: None,
            user_endpoint: None,
            client_tags: None,
            task_offsets: None,
            task_end_offsets: None,
            owned_active_tasks: None,
            shutdown_application: false,
            client_id: "st-c2".into(),
            client_host: "127.0.0.1".into(),
            now_ms: 1200,
        },
        &meta,
    );
    assert_eq!(stale_st.error_code, ErrorCode::FencedMemberEpoch);
    assert_eq!(stc.expire_timed_out_members(10_000, &meta, 5000), 2);
    assert!(stc.describe_group("stg1").unwrap().members.is_empty());

    // P0-20: KIP-890 EndTxn v5 retry with prior epoch succeeds idempotently & stale marker doesn't close newer epoch
    let mut psm = ProducerStateManager::new();
    psm.record_batch(55, 2, 0, 10, 10, 1000, true);
    assert!(psm.validate_batch_with_mode(55, 2, 1, 0, false).is_err());
    assert_eq!(
        psm.complete_txn_with_epoch(55, 1),
        None,
        "stale marker epoch=1 must not close epoch=2 txn"
    );
    assert_eq!(psm.compute_lso(100), 10);

    let mut tc = TransactionCoordinator::new(100);
    let (pid, ep) = tc
        .init_producer_id(Some("tx-v5"), 10_000, -1, -1, 1000)
        .unwrap();
    tc.verify_or_implicitly_add_partition(Some("tx-v5"), pid, ep, &tp, 1010)
        .unwrap();
    let plan = tc.prepare_end_txn("tx-v5", pid, ep, true, 1020).unwrap();
    assert!(plan.newly_prepared && !plan.already_completed);
    assert!(tc.complete_end_txn_checked("tx-v5", pid, ep, true, 1030));
    let (new_pid, new_ep) = tc
        .bump_epoch_for_end_txn_v5_with_pid("tx-v5", None, true, 1030)
        .unwrap();
    assert_eq!((new_pid, new_ep), (pid, ep + 1));
    let retry = tc.prepare_end_txn("tx-v5", pid, ep, true, 1040).unwrap();
    assert!(retry.already_completed);
    assert_eq!(retry.producer_epoch, new_ep);
}

#[test]
fn classic_rebalance_barrier_and_leader_expiry_rotation() {
    let mut coord = GroupCoordinator::new(1000, 60_000);
    // First member enters barrier -> Wait (new group)
    let act1 = coord.begin_rebalance_join(JoinGroupInput {
        group_id: "bar-g".into(),
        member_id: "m1".into(),
        group_instance_id: None,
        client_id: "c1".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 2000,
        rebalance_timeout_ms: 4000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"1"))],
        require_known_member_id: false,
        now_ms: 1000,
    });
    let JoinBarrierAction::Wait {
        rebalance_epoch: ep1,
        ..
    } = act1
    else {
        panic!("expected Wait for first member");
    };
    assert!(!coord.is_rebalance_round_ready("bar-g", ep1));
    let (out1, finalized) = coord.finish_rebalance_join("bar-g", ep1, "m1", true);
    assert!(finalized);
    assert_eq!(out1.error_code, ErrorCode::None);
    assert_eq!(out1.leader_id, "m1");
    assert!(coord.is_rebalance_round_ready("bar-g", ep1));

    // Sync m1 -> Stable, then m2 joins -> m1 + m2 complete barrier immediately when m1 rejoins
    coord
        .sync_group(
            "bar-g",
            out1.generation_id,
            "m1",
            vec![("m1".into(), Bytes::from_static(b"a"))],
        )
        .unwrap();
    let act2 = coord.begin_rebalance_join(JoinGroupInput {
        group_id: "bar-g".into(),
        member_id: "m2".into(),
        group_instance_id: None,
        client_id: "c2".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 5000,
        rebalance_timeout_ms: 5000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"2"))],
        require_known_member_id: false,
        now_ms: 2000,
    });
    assert!(matches!(act2, JoinBarrierAction::Wait { .. }));
    let act1_rejoin = coord.begin_rebalance_join(JoinGroupInput {
        group_id: "bar-g".into(),
        member_id: "m1".into(),
        group_instance_id: None,
        client_id: "c1".into(),
        client_host: "127.0.0.1".into(),
        session_timeout_ms: 2000,
        rebalance_timeout_ms: 4000,
        protocol_type: "consumer".into(),
        protocols: vec![("range".into(), Bytes::from_static(b"1"))],
        require_known_member_id: false,
        now_ms: 2100,
    });
    let JoinBarrierAction::Immediate {
        output,
        notify_peers,
    } = act1_rejoin
    else {
        panic!("expected Immediate completion once all expected members rejoined");
    };
    assert!(notify_peers);
    assert_eq!(output.leader_id, "m1");
    assert_eq!(output.members.len(), 2);

    // Sync to Stable, keep m2 alive while letting leader m1 expire -> leader_id rotates to m2!
    coord
        .sync_group(
            "bar-g",
            output.generation_id,
            "m1",
            vec![
                ("m1".into(), Bytes::from_static(b"a")),
                ("m2".into(), Bytes::from_static(b"b")),
            ],
        )
        .unwrap();
    assert_eq!(
        coord.heartbeat("bar-g", output.generation_id, "m2", None, 4000),
        ErrorCode::None
    );
    assert_eq!(coord.expire_timed_out_members(4500), 1);
    let grp = coord.describe_classic_group("bar-g").unwrap();
    assert_eq!(grp.leader_id.as_deref(), Some("m2"));
    assert_eq!(grp.state, GroupState::PreparingRebalance);
}

#[test]
fn kip848_cooperative_handoff_prevents_dual_ownership_and_idempotent_window_wraps() {
    let (meta, tid) = test_metadata("handoff", "t1", 2);
    let mut gc = GroupCoordinator::new(1000, 60_000);

    // m1 owns both partitions [0, 1]
    let r1 = gc.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "coop".into(),
            member_id: "m1".into(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["t1".into()]),
            subscribed_topic_regex: None,
            owned_partitions: Some(BTreeMap::from([(tid, vec![0, 1])])),
            server_assignor: Some("uniform".into()),
            now_ms: 1000,
        },
        &meta,
    );
    assert_eq!(r1.assignment.as_ref().unwrap()[&tid], vec![0, 1]);

    // m2 joins while m1 still reports owning [0, 1] -> m2 gets empty assignment until m1 revokes!
    let r2 = gc.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "coop".into(),
            member_id: "m2".into(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["t1".into()]),
            subscribed_topic_regex: None,
            owned_partitions: Some(BTreeMap::new()),
            server_assignor: Some("uniform".into()),
            now_ms: 1100,
        },
        &meta,
    );
    assert!(r2.assignment.as_ref().unwrap().is_empty());

    // m1 revokes partition 1 and reports owning only [0]
    let _ = gc.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "coop".into(),
            member_id: "m1".into(),
            member_epoch: r1.member_epoch,
            instance_id: None,
            rack_id: None,
            client_id: "c1".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: None,
            subscribed_topic_regex: None,
            owned_partitions: Some(BTreeMap::from([(tid, vec![0])])),
            server_assignor: None,
            now_ms: 1200,
        },
        &meta,
    );
    // Now m2 receives partition 1 cleanly
    let r2_next = gc.kip848_heartbeat(
        Kip848HeartbeatInput {
            group_id: "coop".into(),
            member_id: "m2".into(),
            member_epoch: r2.member_epoch,
            instance_id: None,
            rack_id: None,
            client_id: "c2".into(),
            client_host: "127.0.0.1".into(),
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: None,
            subscribed_topic_regex: None,
            owned_partitions: Some(BTreeMap::new()),
            server_assignor: None,
            now_ms: 1300,
        },
        &meta,
    );
    assert_eq!(r2_next.assignment.as_ref().unwrap()[&tid], vec![1]);

    // Idempotent 5-batch sliding window + i32::MAX -> 0 sequence wrap
    let mut psm = ProducerStateManager::new();
    let start_seq = i32::MAX - 2;
    for i in 0..6_i64 {
        let seq = wrap_add_seq(start_seq, i as i32);
        assert_eq!(
            psm.validate_batch(7, 0, seq, 0).unwrap(),
            SequenceCheckResult::Accept
        );
        psm.record_batch(7, 0, seq, i, i, 1000 + i, false);
    }
    // Batch 0 evicted from 5-batch window -> DuplicateSequenceNumber
    let err = psm.validate_batch(7, 0, start_seq, 0).unwrap_err();
    assert_eq!(err.to_error_code(), ErrorCode::DuplicateSequenceNumber);
    // Batch 5 (seq == 2 after wrapping i32::MAX -> 0 -> 1 -> 2) is still in window -> Duplicate
    assert_eq!(
        psm.validate_batch(7, 0, wrap_add_seq(start_seq, 5), 0)
            .unwrap(),
        SequenceCheckResult::Duplicate {
            existing_base_offset: 5
        }
    );
}

#[test]
fn txn_timeout_abort_rollback_and_share_session_persistence() {
    let mut tc = TransactionCoordinator::new(1000);
    let (pid, ep) = tc
        .init_producer_id(Some("t-exp"), 5_000, -1, -1, 1000)
        .unwrap();
    let tp = TopicPartition::new("t", 0);
    tc.add_partitions_to_txn("t-exp", pid, ep, std::slice::from_ref(&tp), 1000)
        .unwrap();

    // Expire ongoing transaction past txn_timeout_ms, then test rollback_fenced_abort
    let expired = tc.prepare_expired_ongoing_aborts(7_000);
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].0, "t-exp");
    assert_eq!(expired[0].1, ep);
    assert_eq!(expired[0].2.producer_epoch, ep + 1);
    tc.rollback_fenced_abort("t-exp", ep);
    assert_eq!(tc.describe("t-exp").unwrap().state, TxnState::Ongoing);
    assert_eq!(tc.describe("t-exp").unwrap().producer_epoch, ep);

    // Share session lifecycle + Raft export/import roundtrip
    let mut sc = ShareGroupCoordinator::new(5000, 3);
    let tid = Uuid::new_v4();
    let parts = sc
        .validate_session_at("sg", "m1", 0, &[(tid, 0), (tid, 1)], &[], 1000)
        .unwrap();
    assert_eq!(parts, vec![(tid, 0), (tid, 1)]);
    let parts2 = sc
        .validate_session_at("sg", "m1", 1, &[], &[(tid, 1)], 1100)
        .unwrap();
    assert_eq!(parts2, vec![(tid, 0)]);
    assert_eq!(
        sc.validate_session_at("sg", "m1", 1, &[], &[], 1200)
            .unwrap_err(),
        ErrorCode::InvalidShareSessionEpoch
    );
    assert!(
        sc.validate_session_at("sg", "m1", -1, &[], &[], 1300)
            .is_ok()
    );

    sc.acquire_records("sg", "m1", &tp, 0, 3, 2, 2000);
    assert_eq!(
        sc.acknowledge(
            "sg",
            "m1",
            &tp,
            &[ShareAckBatch {
                first_offset: 0,
                last_offset: 0,
                ack_types: vec![1],
            }],
            2100,
        ),
        ErrorCode::None
    );
    let rep = sc.export_partition_state("sg", &tp).unwrap();
    let mut sc2 = ShareGroupCoordinator::new(5000, 3);
    sc2.import_replicated_states(&BTreeMap::from([(
        "sg".to_string(),
        BTreeMap::from([("t".to_string(), BTreeMap::from([(0, rep)]))]),
    )]));
    let (_, start_off, _, batches) = sc2.export_state_batches("sg", &tp).unwrap();
    assert_eq!(start_off, 1);
    // Offset 1 was Acquired -> exported as Available (wire code 0) upon failover!
    assert_eq!(batches, vec![(1, 1, 0, 1)]);
}

#[test]
fn txn_import_replicated_monotonic_state_version_and_prune_safety() {
    let mut tc = TransactionCoordinator::new(1000);
    let (pid, ep) = tc
        .init_producer_id(Some("eos-race"), 30_000, -1, -1, 1000)
        .unwrap();

    // 1. Newly created Empty txn not yet committed to Raft must NOT be pruned by concurrent sync
    tc.import_replicated(&BTreeMap::new());
    assert!(
        tc.describe("eos-race").is_some(),
        "unreplicated Empty txn must not be pruned by import_replicated"
    );

    // 2. Same-millisecond stale Raft snapshot {P0,P1,P2} must NOT clobber newer local {P0,P1,P2,P3}
    let p0 = TopicPartition::new("soak-eos", 0);
    let p1 = TopicPartition::new("soak-eos", 1);
    let p2 = TopicPartition::new("soak-eos", 2);
    let p3 = TopicPartition::new("soak-eos", 3);
    tc.add_partitions_to_txn(
        "eos-race",
        pid,
        ep,
        &[p0.clone(), p1.clone(), p2.clone()],
        2000,
    )
    .unwrap();
    let stale_p012 = tc.export_replicated("eos-race").unwrap();

    // Add P3 in the exact same millisecond before Raft commits the previous snapshot
    tc.add_partitions_to_txn("eos-race", pid, ep, std::slice::from_ref(&p3), 2000)
        .unwrap();
    tc.import_replicated(&BTreeMap::from([("eos-race".to_string(), stale_p012)]));
    let after_stale = tc.describe("eos-race").unwrap();
    assert_eq!(after_stale.state, TxnState::Ongoing);
    assert_eq!(after_stale.partitions.len(), 4);
    assert!(
        after_stale.partitions.contains(&p3),
        "stale same-ms Raft snapshot wiped newly added P3!"
    );

    // 3. Same-ms stale CompleteAbort must NOT clobber a brand-new Ongoing txn started at same ms
    let _ = tc
        .prepare_end_txn("eos-race", pid, ep, false, 3000)
        .unwrap();
    assert!(tc.complete_end_txn_checked("eos-race", pid, ep, false, 3000));
    let complete_abort_snap = tc.export_replicated("eos-race").unwrap();

    tc.add_partitions_to_txn("eos-race", pid, ep, std::slice::from_ref(&p0), 3000)
        .unwrap();
    tc.import_replicated(&BTreeMap::from([(
        "eos-race".to_string(),
        complete_abort_snap.clone(),
    )]));
    let after_same_ms = tc.describe("eos-race").unwrap();
    assert_eq!(after_same_ms.state, TxnState::Ongoing);
    assert!(after_same_ms.partitions.contains(&p0));

    // 4. Standby coordinator adopts higher state_version and prunes only after Raft GC removes synced terminal txn
    let mut standby = TransactionCoordinator::new(1000);
    standby.import_replicated(&BTreeMap::from([(
        "eos-race".to_string(),
        complete_abort_snap,
    )]));
    assert_eq!(
        standby.describe("eos-race").unwrap().state,
        TxnState::CompleteAbort
    );
    let latest_ongoing = tc.export_replicated("eos-race").unwrap();
    standby.import_replicated(&BTreeMap::from([("eos-race".to_string(), latest_ongoing)]));
    assert_eq!(
        standby.describe("eos-race").unwrap().state,
        TxnState::Ongoing
    );

    // Complete on leader, replicate to standby, then simulate Raft GC removing it
    let _ = tc.prepare_end_txn("eos-race", pid, ep, true, 4000).unwrap();
    assert!(tc.complete_end_txn_checked("eos-race", pid, ep, true, 4000));
    let latest_done = tc.export_replicated("eos-race").unwrap();
    standby.import_replicated(&BTreeMap::from([("eos-race".to_string(), latest_done)]));
    assert_eq!(
        standby.describe("eos-race").unwrap().state,
        TxnState::CompleteCommit
    );
    standby.import_replicated(&BTreeMap::new());
    assert!(
        standby.describe("eos-race").is_none(),
        "synced terminal txn removed by Raft GC should be pruned on standby"
    );

    // 5. ProducerStateManager::open_txn_first_offset_for_epoch peeks without mutating & rejects stale epoch
    let mut psm = ProducerStateManager::new();
    psm.record_batch(77, 2, 0, 42, 45, 5000, true);
    assert_eq!(psm.open_txn_first_offset_for_epoch(77, 1), None);
    assert_eq!(psm.open_txn_first_offset_for_epoch(77, 2), Some(42));
    assert_eq!(psm.open_txn_first_offset_for_epoch(77, 3), Some(42));
    // Peeking must keep LSO pinned until complete_txn_with_epoch is called after .txnindex persists
    assert_eq!(psm.compute_lso(100), 42);
    assert_eq!(psm.complete_txn_with_epoch(77, 2), Some(42));
    assert_eq!(psm.compute_lso(100), 100);
}
