use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rk_common::{ErrorCode, NodeId, RkResult, TopicPartition};
use rk_metadata::MetadataCommand;
use rk_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use rk_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderEpochRequest, OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use rk_protocol::{
    ApiKey, RequestBody, ResponseBody, decode_response_frame, encode_request_frame,
};
use rk_replication::{LeaderReplicaState, compute_follower_truncation};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::broker::BrokerInner;

pub(crate) async fn send_kafka_rpc(
    addr: &str,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody> {
    let mut stream = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(addr))
        .await
        .map_err(|_| rk_common::RkError::Timeout(format!("connect timeout to {addr}")))??;
    let frame = encode_request_frame(api_version, correlation_id, Some("rk-replica-fetcher"), body)?;
    tokio::time::timeout(Duration::from_secs(3), async {
        stream.write_all(&frame).await?;
        stream.flush().await?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        let mut payload = vec![0u8; resp_len];
        stream.read_exact(&mut payload).await?;
        Ok::<Vec<u8>, rk_common::RkError>(payload)
    })
    .await
    .map_err(|_| rk_common::RkError::Timeout(format!("rpc timeout to {addr}")))?
    .and_then(|payload| {
        let (_, resp) = decode_response_frame(body.api_key(), api_version, Bytes::from(payload))?;
        Ok(resp)
    })
}

/// Background multi-node data-plane replication loop:
/// 1. Pulls committed batches from Partition Leaders for every local Follower replica
///    (with KIP-101 `OffsetForLeaderEpoch` divergence truncation).
/// 2. Checks lagging followers on Leader partitions to shrink ISR safely via Controller Raft.
pub async fn run_replication_loop(inner: Arc<BrokerInner>, mut shutdown_rx: watch::Receiver<bool>) {
    let mut synced_epochs: HashMap<TopicPartition, i32> = HashMap::new();
    let mut peer_failures: HashMap<NodeId, u32> = HashMap::new();
    let mut loop_ticks = 0u64;
    let mut corr_id = 1i32;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        loop_ticks += 1;

        let meta = inner.metadata_cache.load();
        let my_id: NodeId = inner.config.node_id;

        // 0. Keep LeaderReplicaState synchronized when a partition fails over to this broker
        let now_init = inner.clock.now_ms();
        for topic in meta.topics.values() {
            for part in topic.partitions.values() {
                if part.leader == my_id {
                    let tp = TopicPartition::new(&topic.name, part.partition_id);
                    let epoch_changed = inner
                        .leader_states
                        .get(&tp)
                        .is_some_and(|st| st.leader_epoch != part.leader_epoch);
                    if epoch_changed {
                        let leo = inner
                            .storage
                            .get_partition(&tp)
                            .map(|l| l.read().log_end_offset())
                            .unwrap_or(0);
                        inner.leader_states.insert(
                            tp,
                            LeaderReplicaState::from_metadata(part, leo, now_init),
                        );
                    } else if let Some(mut st) = inner.leader_states.get_mut(&tp) {
                        st.isr = part.isr.iter().copied().collect();
                    }
                }
            }
        }

        // 1. Follower fetch pass
        let mut by_leader: HashMap<NodeId, Vec<(String, i32, i32)>> = HashMap::new();
        for topic in meta.topics.values() {
            for part in topic.partitions.values() {
                if part.leader != my_id && part.leader >= 0 && part.replicas.contains(&my_id) {
                    by_leader.entry(part.leader).or_default().push((
                        topic.name.clone(),
                        part.partition_id,
                        part.leader_epoch,
                    ));
                }
            }
        }

        for (leader_id, parts) in by_leader {
            if let Some(c) = &inner.chaos
                && c.is_blocked(my_id, leader_id)
            {
                continue;
            }
            let Some(leader_broker) = meta.brokers.get(&leader_id) else {
                continue;
            };
            let leader_addr = format!("{}:{}", leader_broker.host, leader_broker.port);

            // Step A: On new leader_epoch, perform KIP-101 OffsetForLeaderEpoch truncation check
            for (tname, pid, epoch) in &parts {
                let tp = TopicPartition::new(tname, *pid);
                if synced_epochs.get(&tp) != Some(epoch) {
                    if let Ok(log_arc) = inner.storage.get_or_create_partition(&tp) {
                        let (local_leo, local_epoch) = {
                            let guard = log_arc.read();
                            (guard.log_end_offset(), guard.end_offset_for_epoch(*epoch).0)
                        };
                        if local_epoch >= 0 {
                            let req = RequestBody::OffsetForLeaderEpoch(OffsetForLeaderEpochRequest {
                                replica_id: my_id,
                                topics: vec![OffsetForLeaderTopic {
                                    topic: tname.clone(),
                                    partitions: vec![OffsetForLeaderPartition {
                                        partition: *pid,
                                        current_leader_epoch: *epoch,
                                        leader_epoch: local_epoch,
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }],
                                ..Default::default()
                            });
                            corr_id = corr_id.wrapping_add(1);
                            if let Ok(ResponseBody::OffsetForLeaderEpoch(resp)) =
                                send_kafka_rpc(&leader_addr, 4, corr_id, &req).await
                                && let Some(tr) = resp.topics.first()
                                && let Some(pr) = tr.partitions.first()
                                && pr.error_code == ErrorCode::None.code()
                                && let Some(trunc_to) = compute_follower_truncation(
                                    local_leo,
                                    local_epoch,
                                    pr.leader_epoch,
                                    pr.end_offset,
                                )
                            {
                                let _ = log_arc.write().truncate_to(trunc_to);
                            }
                        }
                    }
                    synced_epochs.insert(tp, *epoch);
                }
            }

            // Step B: Batch FetchRequest for all follower partitions hosted on this leader
            let mut fetch_topics: HashMap<String, Vec<FetchPartition>> = HashMap::new();
            for (tname, pid, epoch) in &parts {
                let tp = TopicPartition::new(tname, *pid);
                if let Ok(log_arc) = inner.storage.get_or_create_partition(&tp) {
                    let leo = log_arc.read().log_end_offset();
                    fetch_topics
                        .entry(tname.clone())
                        .or_default()
                        .push(FetchPartition {
                            partition: *pid,
                            current_leader_epoch: *epoch,
                            fetch_offset: leo,
                            partition_max_bytes: 4 * 1024 * 1024,
                            ..Default::default()
                        });
                }
            }

            let req = RequestBody::Fetch(FetchRequest {
                replica_id: my_id,
                max_wait_ms: 50,
                min_bytes: 1,
                max_bytes: 8 * 1024 * 1024,
                isolation_level: 0,
                topics: fetch_topics
                    .into_iter()
                    .map(|(topic, partitions)| FetchTopic {
                        topic,
                        partitions,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            });
            corr_id = corr_id.wrapping_add(1);
            if let Ok(ResponseBody::Fetch(resp)) =
                send_kafka_rpc(&leader_addr, 11, corr_id, &req).await
            {
                for topic_resp in resp.responses {
                    for part_resp in topic_resp.partitions {
                        if part_resp.error_code != ErrorCode::None.code() {
                            continue;
                        }
                        let tp = TopicPartition::new(&topic_resp.topic, part_resp.partition_index);
                        if let Ok(log_arc) = inner.storage.get_or_create_partition(&tp) {
                            let mut log = log_arc.write();
                            if let Some(records) = part_resp.records
                                && !records.is_empty()
                            {
                                let _ = log.append_follower_batches(records);
                            }
                            log.set_high_watermark(part_resp.high_watermark);
                            inner.purgatory.notify_hw_advanced(&tp);
                        }
                    }
                }
            }
        }

        // 2. Leader ISR shrink check pass
        let now_ms = inner.clock.now_ms();
        let max_lag = inner.config.advanced.replica_lag_time_max_ms;
        let mut shrink_cmds = Vec::new();
        for mut entry in inner.leader_states.iter_mut() {
            let tp = entry.key().clone();
            let epoch = entry.value().leader_epoch;
            if let Some(decision) = entry.value_mut().check_isr_shrink(now_ms, max_lag) {
                if let Some(log_arc) = inner.storage.get_partition(&tp) {
                    log_arc.write().set_high_watermark(decision.new_high_watermark);
                    inner.purgatory.notify_hw_advanced(&tp);
                }
                shrink_cmds.push(MetadataCommand::AlterPartition {
                    topic: tp.topic,
                    partition: tp.partition,
                    leader_epoch: epoch,
                    new_isr: decision.new_isr,
                });
            }
        }
        for cmd in shrink_cmds {
            let _ = inner.raft.propose(cmd).await;
        }

        // 3. Controller peer liveness monitor (~1s interval):
        //    - Self-unfence if this live broker is still marked fenced in metadata.
        //    - Fence unreachable active peers ONLY via local-leader write (never forward stale suspicion).
        //    - Unfence recovered peers via BrokerHeartbeat after transient network partitions heal.
        if loop_ticks.is_multiple_of(20)
            && meta.brokers.get(&my_id).is_some_and(|b| b.fenced)
        {
            let _ = inner
                .raft
                .propose(MetadataCommand::BrokerHeartbeat {
                    node_id: my_id,
                    now_ms: inner.clock.now_ms(),
                })
                .await;
        }
        if loop_ticks.is_multiple_of(20)
            && inner.raft.current_leader_id().await == Some(my_id)
        {
            let all_peers: Vec<(NodeId, String, bool)> = meta
                .brokers
                .values()
                .filter(|b| b.node_id != my_id)
                .map(|b| (b.node_id, format!("{}:{}", b.host, b.port), b.fenced))
                .collect();
            for (peer_id, addr, is_fenced) in all_peers {
                let blocked_by_chaos = inner
                    .chaos
                    .as_ref()
                    .is_some_and(|c| c.is_blocked(my_id, peer_id));
                let alive = !blocked_by_chaos
                    && tokio::time::timeout(
                        Duration::from_millis(400),
                        TcpStream::connect(&addr),
                    )
                    .await
                    .is_ok_and(|r| r.is_ok());
                if alive {
                    peer_failures.remove(&peer_id);
                    if is_fenced {
                        tracing::info!(peer_id, %addr, "previously fenced peer reachable again; unfencing via BrokerHeartbeat");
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
                        tracing::warn!(peer_id, %addr, "peer unreachable for 3 probes; fencing broker for automatic failover");
                        let _ = inner
                            .raft
                            .propose_if_leader(MetadataCommand::FenceBroker { node_id: peer_id })
                            .await;
                        peer_failures.remove(&peer_id);
                    }
                }
            }
        }

        tokio::select! {
            _ = shutdown_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(40)) => {}
        }
    }

    let _ = ApiKey::Fetch;
}
