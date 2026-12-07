//! Integration and state-machine regression suite for `rk-metadata`.

use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, NodeId, TopicPartition};
use rk_metadata::{
    ACL_OPERATION_ANY, ACL_PATTERN_ANY, ACL_PATTERN_LITERAL, ACL_PATTERN_MATCH,
    ACL_PATTERN_PREFIXED, ACL_PERMISSION_ANY, ACL_RESOURCE_ANY, AclBinding, AclFilter, BrokerInfo,
    ClientQuotaEntry, ClusterMetadata, DelegationTokenRecord, MetadataApplyResult, MetadataCache,
    MetadataCommand, RemoteSegmentMetadata, ReplicatedOffsetRecord, ReplicatedSharePartitionState,
    ReplicatedTxnRecord, ScramCredentialRecord,
};
use uuid::Uuid;

fn broker(id: NodeId, rack: Option<&str>) -> BrokerInfo {
    BrokerInfo {
        node_id: id,
        host: format!("10.0.0.{id}"),
        port: 9092,
        cluster_addr: format!("10.0.0.{id}:9093"),
        rack: rack.map(ToString::to_string),
        epoch: 1,
        fenced: false,
        last_heartbeat_ms: 1000,
    }
}

#[test]
fn rack_aware_topic_creation_failover_and_elr() {
    let mut meta = ClusterMetadata::new("cluster-test");
    meta.apply(MetadataCommand::RegisterBroker(broker(1, Some("az-a"))));
    meta.apply(MetadataCommand::RegisterBroker(broker(2, Some("az-b"))));
    meta.apply(MetadataCommand::RegisterBroker(broker(3, Some("az-c"))));

    // Negative replication factor must fail cleanly without wrapping
    assert!(meta.assign_replicas_rack_aware(1, -1).is_err());

    let tid = Uuid::new_v4();
    let res = meta.apply(MetadataCommand::CreateTopic {
        name: "orders".into(),
        topic_id: tid,
        num_partitions: 3,
        replication_factor: 3,
        manual_assignments: None,
        configs: BTreeMap::new(),
        is_internal: false,
    });
    assert_eq!(res, MetadataApplyResult::TopicCreated(tid));
    assert_eq!(meta.topic_by_id(&tid).unwrap().name, "orders");
    assert_eq!(
        meta.resolve_topic_ref("", tid, true).unwrap().name,
        "orders"
    );

    // All 3 replicas of partition 0 span distinct racks
    let p0 = &meta.topics["orders"].partitions[&0];
    let racks: BTreeSet<_> = p0
        .replicas
        .iter()
        .map(|id| meta.brokers[id].rack.clone())
        .collect();
    assert_eq!(racks.len(), 3);

    // Shrink ISR to leader only -> removed followers enter ELR (KIP-966)
    let leader = p0.leader;
    assert_eq!(
        meta.apply(MetadataCommand::AlterPartition {
            topic: "orders".into(),
            partition: 0,
            leader_epoch: 0,
            new_isr: vec![leader],
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(meta.topics["orders"].partitions[&0].elr.len(), 2);

    // Fence leader -> automatic ELR failover elects a clean leader with epoch+1!
    meta.apply(MetadataCommand::FenceBroker { node_id: leader });
    let after = &meta.topics["orders"].partitions[&0];
    assert_ne!(after.leader, leader);
    assert_ne!(after.leader, rk_common::NO_LEADER);
    assert_eq!(after.leader_epoch, 1);

    // Recover fenced broker via heartbeat, then expand partitions
    assert_eq!(
        meta.apply(MetadataCommand::BrokerHeartbeat {
            node_id: leader,
            now_ms: 2000,
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(
        meta.apply(MetadataCommand::CreatePartitions {
            topic: "orders".into(),
            new_total_count: 5,
            assignments: None,
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(meta.topics["orders"].partitions.len(), 5);

    // Preferred leader election, reassignment, broker config update, and error branches
    assert_eq!(
        meta.apply(MetadataCommand::ReassignPartition {
            topic: "orders".into(),
            partition: 0,
            new_replicas: vec![2, 3, 1],
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(meta.topics["orders"].partitions[&0].replicas, vec![2, 3, 1]);

    let elect_res = meta.apply(MetadataCommand::ElectLeader {
        topic: "orders".into(),
        partition: 0,
        preferred_only: true,
        allow_unclean: false,
    });
    assert!(matches!(
        elect_res,
        MetadataApplyResult::Ok | MetadataApplyResult::Error(ErrorCode::ElectionNotNeeded, _)
    ));
    assert_eq!(
        meta.apply(MetadataCommand::ElectLeader {
            topic: "orders".into(),
            partition: 0,
            preferred_only: false,
            allow_unclean: true,
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(
        meta.apply(MetadataCommand::UpdateBrokerConfigs {
            node_id: 1,
            updates: BTreeMap::from([("max.connections".into(), "8192".into())]),
            deletes: vec![],
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(meta.broker_configs[&1]["max.connections"], "8192");

    // Error validation branches
    assert!(matches!(
        meta.apply(MetadataCommand::CreateTopic {
            name: "..".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 1,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        }),
        MetadataApplyResult::Error(ErrorCode::InvalidTopicException, _)
    ));
    assert!(matches!(
        meta.apply(MetadataCommand::CreateTopic {
            name: "orders".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 1,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        }),
        MetadataApplyResult::Error(ErrorCode::TopicAlreadyExists, _)
    ));
    assert!(matches!(
        meta.apply(MetadataCommand::DeleteTopic {
            name: "nonexistent".into(),
        }),
        MetadataApplyResult::Error(ErrorCode::UnknownTopicOrPartition, _)
    ));
}

#[test]
fn configs_acls_scram_quotas_tokens_and_pid_blocks() {
    let mut meta = ClusterMetadata::new("c1");
    meta.apply(MetadataCommand::RegisterBroker(broker(1, None)));
    meta.apply(MetadataCommand::CreateTopic {
        name: "t1".into(),
        topic_id: Uuid::new_v4(),
        num_partitions: 1,
        replication_factor: 1,
        manual_assignments: None,
        configs: BTreeMap::new(),
        is_internal: false,
    });

    meta.apply(MetadataCommand::UpdateTopicConfigs {
        topic: "t1".into(),
        updates: BTreeMap::from([("retention.ms".into(), "60000".into())]),
        deletes: vec![],
    });
    assert_eq!(meta.topics["t1"].configs["retention.ms"], "60000");

    // Group, client-metrics, cluster-broker configs & features
    meta.apply(MetadataCommand::UpdateGroupConfigs {
        group_id: "g1".into(),
        updates: BTreeMap::from([("consumer.session.timeout.ms".into(), "30000".into())]),
        deletes: vec![],
    });
    assert_eq!(
        meta.group_configs["g1"]["consumer.session.timeout.ms"],
        "30000"
    );
    meta.apply(MetadataCommand::UpdateClientMetricsConfigs {
        resource_name: "m1".into(),
        updates: BTreeMap::from([("interval.ms".into(), "5000".into())]),
        deletes: vec![],
    });
    assert_eq!(meta.client_metrics_configs["m1"]["interval.ms"], "5000");
    meta.apply(MetadataCommand::UpdateClusterBrokerConfigs {
        updates: BTreeMap::from([("log.retention.hours".into(), "24".into())]),
        deletes: vec![],
    });
    assert_eq!(meta.cluster_broker_configs["log.retention.hours"], "24");
    assert_eq!(
        meta.apply(MetadataCommand::UpdateFeature {
            name: "group.version".into(),
            max_version: 1,
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(meta.feature_versions["group.version"], 1);
    assert_eq!(
        meta.apply(MetadataCommand::UpdateFeature {
            name: "group.version".into(),
            max_version: 0,
        }),
        MetadataApplyResult::Ok
    );
    assert!(!meta.feature_versions.contains_key("group.version"));

    let acl = AclBinding {
        resource_type: 2,
        resource_name: "t1".into(),
        pattern_type: ACL_PATTERN_LITERAL,
        principal: "User:alice".into(),
        host: "*".into(),
        operation: 3,
        permission_type: 3,
    };
    meta.apply(MetadataCommand::CreateAcl(acl.clone()));
    assert_eq!(meta.acls.len(), 1);
    let del = meta.apply(MetadataCommand::DeleteAcls {
        filter: AclFilter {
            resource_type: ACL_RESOURCE_ANY,
            resource_name: None,
            pattern_type: ACL_PATTERN_ANY,
            principal: Some("User:alice".into()),
            host: None,
            operation: ACL_OPERATION_ANY,
            permission_type: ACL_PERMISSION_ANY,
        },
    });
    assert_eq!(del, MetadataApplyResult::AclsDeleted(vec![acl]));
    assert!(meta.acls.is_empty());

    meta.apply(MetadataCommand::UpsertScram {
        user: "alice".into(),
        record: ScramCredentialRecord {
            mechanism: "SCRAM-SHA-256".into(),
            iterations: 4096,
            salt: vec![1, 2, 3],
            stored_key: vec![4, 5],
            server_key: vec![6, 7],
        },
    });
    assert!(meta.scram_credentials["alice"].contains_key("SCRAM-SHA-256"));
    meta.apply(MetadataCommand::DeleteScram {
        user: "alice".into(),
        mechanism: "SCRAM-SHA-256".into(),
    });
    assert!(!meta.scram_credentials.contains_key("alice"));

    let q = ClientQuotaEntry {
        entity_type: "client-id".into(),
        entity_name: Some("c1".into()),
        key: "producer_byte_rate".into(),
        value_bits: 1024.0_f64.to_bits(),
    };
    meta.apply(MetadataCommand::AlterClientQuota {
        entry: q.clone(),
        remove: false,
    });
    assert_eq!(meta.client_quotas[0].value(), 1024.0);
    meta.apply(MetadataCommand::AlterClientQuota {
        entry: q,
        remove: true,
    });
    assert!(meta.client_quotas.is_empty());

    meta.apply(MetadataCommand::CreateDelegationToken(
        DelegationTokenRecord {
            token_id: "tok-1".into(),
            owner_principal_type: "User".into(),
            owner_principal_name: "alice".into(),
            requester_principal_type: Some("User".into()),
            requester_principal_name: Some("alice".into()),
            renewers: vec![],
            issue_timestamp_ms: 100,
            expiry_timestamp_ms: 200,
            max_timestamp_ms: 500,
            hmac: vec![9, 9],
        },
    ));
    meta.apply(MetadataCommand::RenewDelegationToken {
        token_id: "tok-1".into(),
        new_expiry_ms: 400,
    });
    assert_eq!(meta.delegation_tokens["tok-1"].expiry_timestamp_ms, 400);
    meta.apply(MetadataCommand::ExpireDelegationToken {
        token_id: "tok-1".into(),
    });
    assert!(meta.delegation_tokens.is_empty());

    let blk = meta.apply(MetadataCommand::AllocateProducerIdBlock { block_size: 1000 });
    assert_eq!(
        blk,
        MetadataApplyResult::ProducerIdBlock {
            first_producer_id: 1000,
            block_size: 1000
        }
    );

    let cache = MetadataCache::new(meta.clone());
    let rx = cache.subscribe();
    meta.apply(MetadataCommand::DeleteTopic { name: "t1".into() });
    cache.publish(meta.clone());
    assert!(rx.has_changed().unwrap());
    assert!(!cache.load().topics.contains_key("t1"));

    // Verify deterministic JSON persistence roundtrip
    meta.apply(MetadataCommand::AddRemoteSegment(RemoteSegmentMetadata {
        segment_id: "seg-1".into(),
        topic: "orders".into(),
        partition: 0,
        base_offset: 0,
        end_offset: 10,
        max_timestamp: 5000,
        size_bytes: 1024,
        object_key: "segments/orders-0/00000000000000000000-seg-1.log".into(),
        aborted_txns: Vec::new(),
    }));
    assert_eq!(
        meta.remote_segments_for(&TopicPartition::new("orders", 0))
            .unwrap()
            .len(),
        1
    );
    meta.apply(MetadataCommand::CommitGroupOffsets {
        group_id: "g-json".into(),
        offsets: vec![(
            TopicPartition::new("orders", 0),
            ReplicatedOffsetRecord {
                offset: 42,
                leader_epoch: 1,
                metadata: Some("m".into()),
                commit_timestamp_ms: 6000,
            },
        )],
    });
    meta.apply(MetadataCommand::UpsertTransaction(ReplicatedTxnRecord {
        transactional_id: "tx-json".into(),
        producer_id: 2001,
        producer_epoch: 0,
        txn_timeout_ms: 60_000,
        state_code: 1,
        partitions: vec![TopicPartition::new("orders", 0)],
        pending_group_offsets: BTreeMap::new(),
        txn_start_ms: 6000,
        last_update_ms: 6000,
        state_version: 2,
    }));
    // Out-of-order stale state_version must never clobber newer Raft transaction metadata
    meta.apply(MetadataCommand::UpsertTransaction(ReplicatedTxnRecord {
        transactional_id: "tx-json".into(),
        producer_id: 2001,
        producer_epoch: 0,
        txn_timeout_ms: 60_000,
        state_code: 1,
        partitions: vec![],
        pending_group_offsets: BTreeMap::new(),
        txn_start_ms: 6000,
        last_update_ms: 6000,
        state_version: 1,
    }));
    assert_eq!(
        meta.transactions["tx-json"].partitions,
        vec![TopicPartition::new("orders", 0)]
    );
    let json = serde_json::to_vec(&meta).expect("ClusterMetadata must serialize cleanly to JSON");
    let restored: ClusterMetadata = serde_json::from_slice(&json).unwrap();
    assert_eq!(restored, meta);
    meta.apply(MetadataCommand::DeleteGroupOffsets {
        group_id: "g-json".into(),
        partitions: vec![TopicPartition::new("orders", 0)],
    });
    meta.apply(MetadataCommand::DeleteReplicatedGroup {
        group_id: "g-json".into(),
    });
    meta.apply(MetadataCommand::DeleteRemoteSegment {
        topic: "orders".into(),
        partition: 0,
        segment_id: "seg-1".into(),
    });
    assert!(meta.remote_segments.is_empty());
}

#[test]
fn acl_filter_kip290_truth_table() {
    let literal_exact = AclBinding {
        resource_type: 2,
        resource_name: "orders-v1".into(),
        pattern_type: ACL_PATTERN_LITERAL,
        principal: "User:alice".into(),
        host: "*".into(),
        operation: 3,
        permission_type: 3,
    };
    let literal_wild = AclBinding {
        resource_name: "*".into(),
        ..literal_exact.clone()
    };
    let prefixed = AclBinding {
        resource_name: "orders-".into(),
        pattern_type: ACL_PATTERN_PREFIXED,
        ..literal_exact.clone()
    };

    let match_orders = AclFilter {
        resource_type: 2,
        resource_name: Some("orders-v1".into()),
        pattern_type: ACL_PATTERN_MATCH,
        principal: None,
        host: None,
        operation: ACL_OPERATION_ANY,
        permission_type: ACL_PERMISSION_ANY,
    };
    assert!(match_orders.matches(&literal_exact));
    assert!(match_orders.matches(&literal_wild));
    assert!(match_orders.matches(&prefixed));

    let literal_only = AclFilter {
        pattern_type: ACL_PATTERN_LITERAL,
        ..match_orders.clone()
    };
    assert!(literal_only.matches(&literal_exact));
    assert!(!literal_only.matches(&literal_wild));
    assert!(!literal_only.matches(&prefixed));

    let prefixed_only = AclFilter {
        resource_name: Some("orders-".into()),
        pattern_type: ACL_PATTERN_PREFIXED,
        ..match_orders
    };
    assert!(!prefixed_only.matches(&literal_exact));
    assert!(prefixed_only.matches(&prefixed));
}

#[test]
fn three_phase_reassignment_delete_cascades_and_unregister_controller_guards() {
    let mut meta = ClusterMetadata::new("c-re");
    for id in 1..=4 {
        meta.apply(MetadataCommand::RegisterBroker(broker(id, None)));
    }
    meta.apply(MetadataCommand::CreateTopic {
        name: "re-t".into(),
        topic_id: Uuid::new_v4(),
        num_partitions: 1,
        replication_factor: 2,
        manual_assignments: Some(BTreeMap::from([(0, vec![1, 2])])),
        configs: BTreeMap::new(),
        is_internal: false,
    });

    // Phase 1: Reassign [1, 2] -> [3, 4] expands to union [3, 4, 1, 2]
    assert_eq!(
        meta.apply(MetadataCommand::ReassignPartition {
            topic: "re-t".into(),
            partition: 0,
            new_replicas: vec![3, 4],
        }),
        MetadataApplyResult::Ok
    );
    let p = &meta.topics["re-t"].partitions[&0];
    assert_eq!(p.adding_replicas, vec![3, 4]);
    assert_eq!(p.removing_replicas, vec![1, 2]);
    assert_eq!(p.leader, 1);

    // Phase 3: AlterPartition brings [1, 2, 3, 4] into ISR -> auto-transfers leader to 3 & drops [1, 2]
    assert_eq!(
        meta.apply(MetadataCommand::AlterPartition {
            topic: "re-t".into(),
            partition: 0,
            leader_epoch: 0,
            new_isr: vec![1, 2, 3, 4],
        }),
        MetadataApplyResult::Ok
    );
    let p = &meta.topics["re-t"].partitions[&0];
    assert_eq!(p.replicas, vec![3, 4]);
    assert_eq!(p.isr, vec![3, 4]);
    assert_eq!(p.leader, 3);
    assert_eq!(p.leader_epoch, 1);
    assert!(p.adding_replicas.is_empty());
    assert!(p.removing_replicas.is_empty());

    // DeleteTopic cascades across remote_segments, group_offsets, share_states, and txns
    meta.apply(MetadataCommand::UpsertSharePartitionState {
        group_id: "sg".into(),
        topic: "re-t".into(),
        partition: 0,
        state: ReplicatedSharePartitionState {
            state_epoch: 1,
            start_offset: 0,
            next_acquire_offset: 0,
            delivery_complete_count: 0,
            record_states: BTreeMap::new(),
            delivery_counts: BTreeMap::new(),
            max_delivery_count: 5,
            lock_duration_ms: 30_000,
        },
    });
    assert_eq!(
        meta.apply(MetadataCommand::DeleteTopic {
            name: "re-t".into()
        }),
        MetadataApplyResult::Ok
    );
    assert!(meta.share_states.is_empty());

    // Fence and unregister current controller -> controller_id must rotate to an active broker
    meta.controller_id = 1;
    meta.apply(MetadataCommand::FenceBroker { node_id: 1 });
    assert_eq!(
        meta.apply(MetadataCommand::UnregisterController { controller_id: 1 }),
        MetadataApplyResult::Ok
    );
    assert_ne!(meta.controller_id, 1);
    assert!(meta.brokers.contains_key(&meta.controller_id));

    // Stale broker epoch rejected
    let mut stale = broker(2, None);
    stale.epoch = 0;
    assert!(matches!(
        meta.apply(MetadataCommand::RegisterBroker(stale)),
        MetadataApplyResult::Error(ErrorCode::StaleBrokerEpoch, _)
    ));
}

#[test]
fn metadata_enterprise_guards_elr_unfence_cancel_and_gc() {
    let mut meta = ClusterMetadata::new("c-ent");
    meta.apply(MetadataCommand::RegisterBroker(broker(1, None)));
    meta.apply(MetadataCommand::RegisterBroker(broker(2, None)));
    meta.apply(MetadataCommand::RegisterBroker(broker(3, None)));

    // Path traversal / invalid topic name rejected
    for bad in ["", ".", "..", "../etc", "a/b", "a b"] {
        assert!(matches!(
            meta.apply(MetadataCommand::CreateTopic {
                name: bad.into(),
                topic_id: Uuid::new_v4(),
                num_partitions: 1,
                replication_factor: 1,
                manual_assignments: None,
                configs: BTreeMap::new(),
                is_internal: false,
            }),
            MetadataApplyResult::Error(ErrorCode::InvalidTopicException, _)
        ));
    }

    // Invalid manual assignment (unknown broker / duplicate replica) rejected
    assert!(matches!(
        meta.apply(MetadataCommand::CreateTopic {
            name: "bad-assign".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 1,
            replication_factor: 2,
            manual_assignments: Some(BTreeMap::from([(0, vec![1, 1])])),
            configs: BTreeMap::new(),
            is_internal: false,
        }),
        MetadataApplyResult::Error(ErrorCode::InvalidReplicaAssignment, _)
    ));

    // Create RF=3 topic, shrink ISR to [leader], then expand back to >= 2 -> ELR must be cleared
    meta.apply(MetadataCommand::CreateTopic {
        name: "elr-t".into(),
        topic_id: Uuid::new_v4(),
        num_partitions: 1,
        replication_factor: 3,
        manual_assignments: Some(BTreeMap::from([(0, vec![1, 2, 3])])),
        configs: BTreeMap::new(),
        is_internal: false,
    });
    assert_eq!(
        meta.apply(MetadataCommand::AlterPartition {
            topic: "elr-t".into(),
            partition: 0,
            leader_epoch: 0,
            new_isr: vec![1],
        }),
        MetadataApplyResult::Ok
    );
    assert_eq!(meta.topics["elr-t"].partitions[&0].elr, vec![2, 3]);
    assert_eq!(
        meta.apply(MetadataCommand::AlterPartition {
            topic: "elr-t".into(),
            partition: 0,
            leader_epoch: 0,
            new_isr: vec![1, 2],
        }),
        MetadataApplyResult::Ok
    );
    assert!(
        meta.topics["elr-t"].partitions[&0].elr.is_empty(),
        "KIP-966: ELR must clear once ISR recovers to >= 2"
    );

    // Single-replica topic: fencing leaves NO_LEADER, unfencing auto-recovers leader
    meta.apply(MetadataCommand::CreateTopic {
        name: "rf1-t".into(),
        topic_id: Uuid::new_v4(),
        num_partitions: 1,
        replication_factor: 1,
        manual_assignments: Some(BTreeMap::from([(0, vec![3])])),
        configs: BTreeMap::new(),
        is_internal: false,
    });
    meta.apply(MetadataCommand::FenceBroker { node_id: 3 });
    assert_eq!(
        meta.topics["rf1-t"].partitions[&0].leader,
        rk_common::NO_LEADER
    );
    meta.apply(MetadataCommand::BrokerHeartbeat {
        node_id: 3,
        now_ms: 9000,
    });
    assert_eq!(meta.topics["rf1-t"].partitions[&0].leader, 3);

    // KIP-455 CancelPartitionReassignment re-elects leader if leader was in adding_replicas
    let p = meta
        .topics
        .get_mut("elr-t")
        .unwrap()
        .partitions
        .get_mut(&0)
        .unwrap();
    p.replicas = vec![1, 2, 3];
    p.isr = vec![3, 1];
    p.leader = 3;
    p.adding_replicas = vec![3];
    p.removing_replicas = vec![2];
    assert_eq!(
        meta.apply(MetadataCommand::CancelPartitionReassignment {
            topic: "elr-t".into(),
            partition: 0,
        }),
        MetadataApplyResult::Ok
    );
    let p = &meta.topics["elr-t"].partitions[&0];
    assert_eq!(p.replicas, vec![1, 2]);
    assert_ne!(
        p.leader, 3,
        "cancelled adding replica must not remain leader"
    );
    assert!(p.replicas.contains(&p.leader));

    // UnregisterBroker rejected while hosting replicas
    assert!(matches!(
        meta.apply(MetadataCommand::UnregisterBroker { node_id: 3 }),
        MetadataApplyResult::Error(ErrorCode::InvalidRequest, _)
    ));

    // GC commands clean up expired offsets, completed txns, and delegation tokens
    meta.apply(MetadataCommand::CommitGroupOffsets {
        group_id: "old-grp".into(),
        offsets: vec![(
            TopicPartition::new("elr-t", 0),
            ReplicatedOffsetRecord {
                offset: 10,
                leader_epoch: 0,
                metadata: None,
                commit_timestamp_ms: 100,
            },
        )],
    });
    meta.apply(MetadataCommand::ExpireGroupOffsets { cutoff_ms: 500 });
    assert!(meta.group_offsets.is_empty());

    meta.apply(MetadataCommand::UpsertTransaction(ReplicatedTxnRecord {
        transactional_id: "done-tx".into(),
        producer_id: 1001,
        producer_epoch: 0,
        txn_timeout_ms: 1000,
        state_code: 4, // CompleteCommit
        partitions: vec![],
        pending_group_offsets: BTreeMap::new(),
        txn_start_ms: 100,
        last_update_ms: 100,
        state_version: 1,
    }));
    meta.apply(MetadataCommand::ExpireTransactions { cutoff_ms: 500 });
    assert!(meta.transactions.is_empty());

    meta.apply(MetadataCommand::CreateDelegationToken(
        DelegationTokenRecord {
            token_id: "exp-tok".into(),
            owner_principal_type: "User".into(),
            owner_principal_name: "u".into(),
            requester_principal_type: None,
            requester_principal_name: None,
            renewers: vec![],
            issue_timestamp_ms: 100,
            expiry_timestamp_ms: 200,
            max_timestamp_ms: 500,
            hmac: vec![1],
        },
    ));
    meta.apply(MetadataCommand::ExpireDelegationTokens { now_ms: 300 });
    assert!(meta.delegation_tokens.is_empty());
}
