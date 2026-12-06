use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rk_common::{ErrorCode, NodeId, TopicPartition};
use rk_metadata::{ClusterMetadata, MetadataApplyResult, MetadataCommand};
use rk_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use rk_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderEpochRequest, OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use rk_protocol::{RequestBody, ResponseBody};
use rk_replication::{LeaderReplicaState, compute_follower_truncation_with_local_epoch_end};
use tokio::sync::watch;
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::inter_broker_client::{InterBrokerStream, probe_peer_liveness, send_on_peer_pool};

struct FollowerPartitionTarget {
    topic: String,
    topic_id: Uuid,
    partition_id: i32,
    leader_epoch: i32,
}

fn record_leader_backoff(backoff: &mut HashMap<NodeId, (u32, Instant)>, leader_id: NodeId) {
    let entry = backoff.entry(leader_id).or_insert((0, Instant::now()));
    entry.0 = (entry.0 + 1).min(5);
    entry.1 = Instant::now() + Duration::from_millis(100u64 << entry.0);
}

/// Background multi-node data-plane replication loop:
/// 1. Pulls committed batches from Partition Leaders over persistent per-leader connections
///    (with Fetch v13 `topic_id` protection and full KIP-101 epoch divergence truncation).
/// 2. Checks lagging/silent followers on Leader partitions and shrinks ISR via Raft BEFORE HW advance.
pub(crate) async fn run_replication_loop(
    inner: Arc<BrokerInner>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    // Run Controller peer liveness probes in an isolated task so a probe timeout against a
    // dead broker NEVER stalls the millisecond-granularity data-plane replication & ISR loop.
    {
        let liveness_inner = Arc::clone(&inner);
        let liveness_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            run_peer_liveness_loop(liveness_inner, liveness_shutdown).await;
        });
    }

    let mut synced_epochs: HashMap<TopicPartition, i32> = HashMap::new();
    let mut peer_conns: HashMap<NodeId, (String, InterBrokerStream)> = HashMap::new();
    let mut leader_backoff: HashMap<NodeId, (u32, Instant)> = HashMap::new();
    let mut corr_id = 1i32;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let meta = inner.metadata_cache.load();
        let my_id: NodeId = inner.config.node_id;

        sync_leader_states(&inner, &meta, my_id);

        // Build per-leader follower fetch targets and prune stale connection/epoch tracking.
        let mut by_leader: HashMap<NodeId, Vec<FollowerPartitionTarget>> = HashMap::new();
        let mut active_follower_tps: HashSet<TopicPartition> = HashSet::new();
        for topic in meta.topics.values() {
            for part in topic.partitions.values() {
                if part.leader != my_id && part.leader >= 0 && part.replicas.contains(&my_id) {
                    active_follower_tps.insert(TopicPartition::new(&topic.name, part.partition_id));
                    by_leader
                        .entry(part.leader)
                        .or_default()
                        .push(FollowerPartitionTarget {
                            topic: topic.name.clone(),
                            topic_id: topic.topic_id,
                            partition_id: part.partition_id,
                            leader_epoch: part.leader_epoch,
                        });
                }
            }
        }
        synced_epochs.retain(|tp, _| active_follower_tps.contains(tp));
        peer_conns.retain(|lid, _| by_leader.contains_key(lid));
        leader_backoff.retain(|lid, _| by_leader.contains_key(lid));

        let now_inst = Instant::now();
        for (leader_id, parts) in by_leader {
            if let Some(c) = &inner.chaos
                && c.is_blocked(my_id, leader_id)
            {
                peer_conns.remove(&leader_id);
                continue;
            }
            if let Some((_, next_retry)) = leader_backoff.get(&leader_id)
                && now_inst < *next_retry
            {
                continue;
            }
            let Some(leader_broker) = meta.brokers.get(&leader_id) else {
                continue;
            };
            let leader_addr = format!("{}:{}", leader_broker.host, leader_broker.port);

            let (unsynced_tps, leader_rpc_failed) = sync_follower_epochs(
                &inner,
                my_id,
                leader_id,
                &leader_addr,
                &parts,
                &mut synced_epochs,
                &mut peer_conns,
                &mut corr_id,
            )
            .await;
            if leader_rpc_failed {
                record_leader_backoff(&mut leader_backoff, leader_id);
                continue;
            }

            fetch_and_apply_from_leader(
                &inner,
                &meta,
                my_id,
                leader_id,
                &leader_addr,
                &parts,
                &unsynced_tps,
                &mut synced_epochs,
                &mut peer_conns,
                &mut leader_backoff,
                &mut corr_id,
            )
            .await;
        }

        check_and_apply_isr_shrinks(&inner).await;

        let tick_ms = (inner.config.advanced.replica_lag_time_max_ms / 10).clamp(10, 40) as u64;
        tokio::select! {
            _ = shutdown_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(tick_ms)) => {}
        }
    }
}

/// Keeps `LeaderReplicaState` initialized for all currently led partitions and prunes demoted/deleted ones.
fn sync_leader_states(inner: &BrokerInner, meta: &ClusterMetadata, my_id: NodeId) {
    let now_init = inner.clock.now_ms();
    let mut active_leader_tps: HashSet<TopicPartition> = HashSet::new();
    for topic in meta.topics.values() {
        for part in topic.partitions.values() {
            if part.leader == my_id {
                let tp = TopicPartition::new(&topic.name, part.partition_id);
                active_leader_tps.insert(tp.clone());
                let needs_init = inner
                    .leader_states
                    .get(&tp)
                    .is_none_or(|st| st.leader_epoch != part.leader_epoch);
                if needs_init {
                    let (leo, hw) = inner
                        .storage
                        .get_partition(&tp)
                        .map(|l| {
                            let g = l.read();
                            (g.log_end_offset(), g.high_watermark())
                        })
                        .unwrap_or((0, 0));
                    inner.leader_states.insert(
                        tp,
                        LeaderReplicaState::from_metadata_with_hw(part, leo, hw, now_init),
                    );
                } else if let Some(mut st) = inner.leader_states.get_mut(&tp) {
                    st.sync_metadata(part, now_init);
                }
            }
        }
    }
    inner
        .leader_states
        .retain(|tp, _| active_leader_tps.contains(tp));
}

/// Step A: On a new leader epoch, runs full KIP-101 `OffsetForLeaderEpoch` divergence truncation.
#[allow(clippy::too_many_arguments)]
async fn sync_follower_epochs(
    inner: &BrokerInner,
    my_id: NodeId,
    leader_id: NodeId,
    leader_addr: &str,
    parts: &[FollowerPartitionTarget],
    synced_epochs: &mut HashMap<TopicPartition, i32>,
    peer_conns: &mut HashMap<NodeId, (String, InterBrokerStream)>,
    corr_id: &mut i32,
) -> (HashSet<TopicPartition>, bool) {
    let mut unsynced_tps: HashSet<TopicPartition> = HashSet::new();
    let mut leader_rpc_failed = false;

    for target in parts {
        let tp = TopicPartition::new(&target.topic, target.partition_id);
        if synced_epochs.get(&tp) == Some(&target.leader_epoch) {
            continue;
        }
        let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(target.topic_id)) else {
            unsynced_tps.insert(tp);
            continue;
        };
        let (local_leo, local_hw, local_epoch) = {
            let guard = log_arc.read();
            (
                guard.log_end_offset(),
                guard.high_watermark(),
                guard.end_offset_for_epoch(target.leader_epoch).0,
            )
        };
        if local_epoch < 0 {
            // Missing epoch metadata: truncate any uncommitted local tail above HW
            // before declaring the epoch synced.
            if local_leo > local_hw {
                let trunc_res = log_arc.write().truncate_to(local_hw);
                if trunc_res.is_err() {
                    unsynced_tps.insert(tp);
                    continue;
                }
                inner.rebuild_partition_producer_state(&tp, &log_arc);
            }
            synced_epochs.insert(tp, target.leader_epoch);
            continue;
        }

        let req = RequestBody::OffsetForLeaderEpoch(OffsetForLeaderEpochRequest {
            replica_id: my_id,
            topics: vec![OffsetForLeaderTopic {
                topic: target.topic.clone(),
                partitions: vec![OffsetForLeaderPartition {
                    partition: target.partition_id,
                    current_leader_epoch: target.leader_epoch,
                    leader_epoch: local_epoch,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        });
        *corr_id = corr_id.wrapping_add(1);
        let ok = match send_on_peer_pool(
            peer_conns,
            inner,
            leader_id,
            leader_addr,
            4,
            *corr_id,
            &req,
        )
        .await
        {
            Ok(ResponseBody::OffsetForLeaderEpoch(resp)) => {
                if let Some(pr) = resp.topics.first().and_then(|tr| tr.partitions.first())
                    && pr.error_code == ErrorCode::None.code()
                {
                    let local_end_for_resp =
                        if pr.leader_epoch >= 0 && pr.leader_epoch < local_epoch {
                            let (_, end_off) = log_arc.read().end_offset_for_epoch(pr.leader_epoch);
                            (end_off >= 0).then_some(end_off)
                        } else {
                            None
                        };
                    let trunc_target = compute_follower_truncation_with_local_epoch_end(
                        local_leo,
                        local_epoch,
                        pr.leader_epoch,
                        pr.end_offset,
                        local_end_for_resp,
                    )
                    .or(
                        if pr.leader_epoch < 0 && pr.end_offset < 0 && local_leo > local_hw {
                            Some(local_hw)
                        } else {
                            None
                        },
                    );
                    if let Some(trunc_to) = trunc_target {
                        // Drop the write lock before rebuilding producer state (which acquires read/write locks).
                        let trunc_res = log_arc.write().truncate_to(trunc_to);
                        match trunc_res {
                            Ok(()) => {
                                inner.rebuild_partition_producer_state(&tp, &log_arc);
                                true
                            }
                            Err(err) => {
                                tracing::warn!(
                                    partition = %tp,
                                    trunc_to,
                                    %err,
                                    "follower truncation failed; retrying epoch sync on next tick"
                                );
                                false
                            }
                        }
                    } else {
                        true
                    }
                } else {
                    false
                }
            }
            Err(_) => {
                leader_rpc_failed = true;
                false
            }
            _ => false,
        };
        if ok {
            synced_epochs.insert(tp, target.leader_epoch);
        } else {
            unsynced_tps.insert(tp);
            if leader_rpc_failed {
                break;
            }
        }
    }

    (unsynced_tps, leader_rpc_failed)
}

/// Step B: Sends a batched `Fetch v13` (carrying `topic_id`) to `leader_id` and applies
/// replicated batches, log-start advances, HW/LSO updates, or out-of-range recovery.
#[allow(clippy::too_many_arguments)]
async fn fetch_and_apply_from_leader(
    inner: &BrokerInner,
    meta: &ClusterMetadata,
    my_id: NodeId,
    leader_id: NodeId,
    leader_addr: &str,
    parts: &[FollowerPartitionTarget],
    unsynced_tps: &HashSet<TopicPartition>,
    synced_epochs: &mut HashMap<TopicPartition, i32>,
    peer_conns: &mut HashMap<NodeId, (String, InterBrokerStream)>,
    leader_backoff: &mut HashMap<NodeId, (u32, Instant)>,
    corr_id: &mut i32,
) {
    let mut fetch_topics: HashMap<Uuid, (String, Vec<FetchPartition>)> = HashMap::new();
    let mut tid_to_name: HashMap<Uuid, String> = HashMap::new();
    for target in parts {
        let tp = TopicPartition::new(&target.topic, target.partition_id);
        if unsynced_tps.contains(&tp) {
            continue;
        }
        if let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(target.topic_id)) {
            let (leo, local_lso) = {
                let g = log_arc.read();
                (g.log_end_offset(), g.log_start_offset())
            };
            tid_to_name.insert(target.topic_id, target.topic.clone());
            fetch_topics
                .entry(target.topic_id)
                .or_insert_with(|| (target.topic.clone(), Vec::new()))
                .1
                .push(FetchPartition {
                    partition: target.partition_id,
                    current_leader_epoch: target.leader_epoch,
                    fetch_offset: leo,
                    log_start_offset: local_lso,
                    partition_max_bytes: 4 * 1024 * 1024,
                    ..Default::default()
                });
        }
    }
    if fetch_topics.is_empty() {
        return;
    }

    let adaptive_wait_ms =
        (inner.config.advanced.replica_lag_time_max_ms / 5).clamp(15, 200) as i32;
    let req = RequestBody::Fetch(FetchRequest {
        replica_id: my_id,
        max_wait_ms: adaptive_wait_ms,
        min_bytes: 1,
        max_bytes: 8 * 1024 * 1024,
        isolation_level: 0,
        session_id: 0,
        session_epoch: -1,
        topics: fetch_topics
            .into_iter()
            .map(|(topic_id, (topic, partitions))| FetchTopic {
                topic,
                topic_id,
                partitions,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    *corr_id = corr_id.wrapping_add(1);
    match send_on_peer_pool(
        peer_conns,
        inner,
        leader_id,
        leader_addr,
        13,
        *corr_id,
        &req,
    )
    .await
    {
        Ok(ResponseBody::Fetch(resp)) => {
            leader_backoff.remove(&leader_id);
            for topic_resp in resp.responses {
                let Some(resolved_name) = tid_to_name
                    .get(&topic_resp.topic_id)
                    .cloned()
                    .or_else(|| (!topic_resp.topic.is_empty()).then_some(topic_resp.topic.clone()))
                else {
                    continue;
                };
                let active_tid = meta.topics.get(&resolved_name).map(|t| t.topic_id);
                if !topic_resp.topic_id.is_nil() && active_tid != Some(topic_resp.topic_id) {
                    // Topic generation changed mid-fetch; skip stale cross-generation data.
                    continue;
                }
                for part_resp in topic_resp.partitions {
                    let tp = TopicPartition::new(&resolved_name, part_resp.partition_index);
                    if part_resp.error_code == ErrorCode::OffsetOutOfRange.code() {
                        if let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, active_tid) {
                            let local_leo = log_arc.read().log_end_offset();
                            if part_resp.log_start_offset > local_leo {
                                // Leader log_start_offset moved ahead of lagging/empty follower LEO:
                                // reset follower log cleanly to leader_log_start instead of deadlocking.
                                let reset_res =
                                    log_arc.write().reset_to_offset(part_resp.log_start_offset);
                                if reset_res.is_ok() {
                                    inner.rebuild_partition_producer_state(&tp, &log_arc);
                                    synced_epochs.remove(&tp);
                                }
                            } else if part_resp.high_watermark >= 0
                                && local_leo > part_resp.high_watermark
                            {
                                let trunc_to = part_resp
                                    .high_watermark
                                    .max(part_resp.log_start_offset.max(0));
                                let trunc_res = log_arc.write().truncate_to(trunc_to);
                                if trunc_res.is_ok() {
                                    inner.rebuild_partition_producer_state(&tp, &log_arc);
                                    synced_epochs.remove(&tp);
                                }
                            } else if part_resp.log_start_offset >= 0 {
                                let _ = log_arc
                                    .write()
                                    .advance_log_start_offset(part_resp.log_start_offset);
                            }
                        }
                        continue;
                    }
                    if part_resp.error_code != ErrorCode::None.code() {
                        if part_resp.error_code == ErrorCode::FencedLeaderEpoch.code()
                            || part_resp.error_code == ErrorCode::UnknownLeaderEpoch.code()
                        {
                            synced_epochs.remove(&tp);
                        }
                        continue;
                    }
                    if let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, active_tid) {
                        let mut log = log_arc.write();
                        if let Some(records) = part_resp.records
                            && !records.is_empty()
                        {
                            match log.append_follower_batches(records.clone()) {
                                Ok(_) => {
                                    inner.apply_follower_batches_to_producer_state(
                                        &tp, &records, &mut log,
                                    );
                                }
                                Err(err) => {
                                    tracing::error!(
                                        partition = %tp,
                                        %err,
                                        "follower append_follower_batches failed; skipping HW/LSO advance"
                                    );
                                    if err.to_error_code() == ErrorCode::OffsetOutOfRange {
                                        synced_epochs.remove(&tp);
                                    }
                                    continue;
                                }
                            }
                        }
                        if part_resp.log_start_offset > log.log_start_offset()
                            && let Err(err) =
                                log.advance_log_start_offset(part_resp.log_start_offset)
                        {
                            tracing::warn!(
                                partition = %tp,
                                leader_lso = part_resp.log_start_offset,
                                %err,
                                "follower failed to advance log_start_offset"
                            );
                        }
                        inner.advance_hw_and_lso(&tp, &mut log, part_resp.high_watermark);
                        inner.purgatory.notify_hw_advanced(&tp);
                    }
                }
            }
        }
        Err(_) => {
            record_leader_backoff(leader_backoff, leader_id);
        }
        _ => {}
    }
}

/// Leader ISR shrink check pass (KIP-497): computes candidate shrinks purely without
/// mutating local ISR/HW until Raft commits `AlterPartition`.
async fn check_and_apply_isr_shrinks(inner: &BrokerInner) {
    let now_ms = inner.clock.now_ms();
    let max_lag = inner.config.advanced.replica_lag_time_max_ms;
    let mut shrink_plans = Vec::new();
    for entry in inner.leader_states.iter() {
        let tp = entry.key().clone();
        let epoch = entry.value().leader_epoch;
        if let Some(decision) = entry.value().plan_isr_shrink(now_ms, max_lag) {
            shrink_plans.push((
                tp.clone(),
                decision.new_isr.clone(),
                MetadataCommand::AlterPartition {
                    topic: tp.topic,
                    partition: tp.partition,
                    leader_epoch: epoch,
                    new_isr: decision.new_isr,
                },
            ));
        }
    }
    for (tp, committed_isr, cmd) in shrink_plans {
        if let Ok(MetadataApplyResult::Ok) = inner.raft.propose(cmd).await {
            let new_hw = inner
                .leader_states
                .get_mut(&tp)
                .map(|mut st| st.apply_committed_isr(&committed_isr));
            if let (Some(hw), Some(log_arc)) = (new_hw, inner.storage.get_partition(&tp)) {
                let mut log = log_arc.write();
                inner.advance_hw_and_lso(&tp, &mut log, hw);
            }
        }
        inner.purgatory.notify_hw_advanced(&tp);
    }
}

/// Independent Controller peer liveness monitor (~800ms interval):
/// - Self-unfences this live broker if still marked fenced in metadata.
/// - Probes peers via real `ApiVersions` RPC (userspace liveness, not raw TCP SYN accept).
async fn run_peer_liveness_loop(inner: Arc<BrokerInner>, mut shutdown_rx: watch::Receiver<bool>) {
    let my_id: NodeId = inner.config.node_id;
    let mut peer_failures: HashMap<NodeId, u32> = HashMap::new();
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(800)) => {}
        }
        if *shutdown_rx.borrow() {
            break;
        }
        let meta = inner.metadata_cache.load();
        if meta.brokers.get(&my_id).is_some_and(|b| b.fenced) {
            let _ = inner
                .raft
                .propose(MetadataCommand::BrokerHeartbeat {
                    node_id: my_id,
                    now_ms: inner.clock.now_ms(),
                })
                .await;
        }
        if inner.raft.current_leader_id().await == Some(my_id) {
            let all_peers: Vec<(NodeId, String, bool)> = meta
                .brokers
                .values()
                .filter(|b| b.node_id != my_id)
                .map(|b| (b.node_id, format!("{}:{}", b.host, b.port), b.fenced))
                .collect();
            for (peer_id, addr, is_fenced) in all_peers {
                if *shutdown_rx.borrow() {
                    break;
                }
                let blocked_by_chaos = inner
                    .chaos
                    .as_ref()
                    .is_some_and(|c| c.is_blocked(my_id, peer_id));
                let alive = !blocked_by_chaos && probe_peer_liveness(inner.as_ref(), &addr).await;
                if alive {
                    peer_failures.remove(&peer_id);
                    if is_fenced {
                        tracing::info!(
                            peer_id,
                            %addr,
                            "previously fenced peer responded to ApiVersions; unfencing via BrokerHeartbeat"
                        );
                        let _ = inner
                            .raft
                            .propose_if_leader(MetadataCommand::BrokerHeartbeat {
                                node_id: peer_id,
                                now_ms: inner.clock.now_ms(),
                            })
                            .await;
                    }
                } else if !is_fenced {
                    let fails = peer_failures.entry(peer_id).or_insert(0);
                    *fails += 1;
                    if *fails >= 3 {
                        tracing::warn!(
                            peer_id,
                            %addr,
                            "peer unreachable for 3 probes; fencing broker for automatic failover"
                        );
                        let _ = inner
                            .raft
                            .propose_if_leader(MetadataCommand::FenceBroker { node_id: peer_id })
                            .await;
                        peer_failures.remove(&peer_id);
                    }
                }
            }
        }
    }
}
