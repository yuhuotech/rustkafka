use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rk_common::{ErrorCode, NodeId, RkError, RkResult, TopicPartition};
use rk_config::AuthMode;
use rk_metadata::{MetadataApplyResult, MetadataCommand};
use rk_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use rk_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderEpochRequest, OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::{
    ApiKey, RequestBody, ResponseBody, decode_response_frame, encode_request_frame,
};
use rk_replication::{LeaderReplicaState, compute_follower_truncation};
use rk_security::{ScramClientSession, resolve_tls_server_name};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::broker::BrokerInner;

async fn exchange_kafka_frame<S>(
    stream: &mut S,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame = encode_request_frame(api_version, correlation_id, Some("rk-replica-fetcher"), body)?;
    stream.write_all(&frame).await?;
    stream.flush().await?;

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let mut payload = vec![0u8; resp_len];
    stream.read_exact(&mut payload).await?;
    let (_, resp) = decode_response_frame(body.api_key(), api_version, Bytes::from(payload))?;
    Ok(resp)
}

fn resolve_inter_broker_credentials(inner: &BrokerInner) -> Option<(String, String)> {
    let sec = &inner.config.security;
    if let (Some(u), Some(p)) = (&sec.inter_broker_username, &sec.inter_broker_password) {
        return Some((u.clone(), p.clone()));
    }
    // Auto-select a configured super-user present in static_users when explicit inter-broker
    // credentials are not set.
    for su in &sec.super_users {
        let user = su.strip_prefix("User:").unwrap_or(su.as_str());
        if let Some(pass) = sec.static_users.get(user) {
            return Some((user.to_string(), pass.clone()));
        }
    }
    None
}

async fn authenticate_inter_broker_stream<S>(inner: &BrokerInner, stream: &mut S) -> RkResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match inner.config.security.auth {
        AuthMode::None => Ok(()),
        AuthMode::Plain => {
            let (user, pass) = resolve_inter_broker_credentials(inner).ok_or_else(|| {
                RkError::Security(
                    "inter-broker SASL/PLAIN requires inter_broker_username/password or super_user in static_users"
                        .into(),
                )
            })?;
            let hs = RequestBody::SaslHandshake(SaslHandshakeRequest {
                mechanism: "PLAIN".into(),
            });
            match exchange_kafka_frame(stream, 1, -100, &hs).await? {
                ResponseBody::SaslHandshake(r) if r.error_code == ErrorCode::None.code() => {}
                ResponseBody::SaslHandshake(r) => {
                    return Err(RkError::Security(format!(
                        "inter-broker SaslHandshake PLAIN failed: {}",
                        r.error_code
                    )));
                }
                _ => {
                    return Err(RkError::Security(
                        "unexpected response to inter-broker SaslHandshake".into(),
                    ));
                }
            }
            let auth_payload = format!("\0{user}\0{pass}");
            let auth = RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
                auth_bytes: Bytes::from(auth_payload),
                ..Default::default()
            });
            match exchange_kafka_frame(stream, 2, -101, &auth).await? {
                ResponseBody::SaslAuthenticate(r) if r.error_code == ErrorCode::None.code() => {
                    Ok(())
                }
                ResponseBody::SaslAuthenticate(r) => Err(RkError::Security(format!(
                    "inter-broker SaslAuthenticate PLAIN failed: {}",
                    r.error_code
                ))),
                _ => Err(RkError::Security(
                    "unexpected response to inter-broker SaslAuthenticate".into(),
                )),
            }
        }
        AuthMode::Scram => {
            let (user, pass) = resolve_inter_broker_credentials(inner).ok_or_else(|| {
                RkError::Security(
                    "inter-broker SASL/SCRAM requires inter_broker_username/password or super_user in static_users"
                        .into(),
                )
            })?;
            let hs = RequestBody::SaslHandshake(SaslHandshakeRequest {
                mechanism: "SCRAM-SHA-256".into(),
            });
            match exchange_kafka_frame(stream, 1, -100, &hs).await? {
                ResponseBody::SaslHandshake(r) if r.error_code == ErrorCode::None.code() => {}
                ResponseBody::SaslHandshake(r) => {
                    return Err(RkError::Security(format!(
                        "inter-broker SaslHandshake SCRAM failed: {}",
                        r.error_code
                    )));
                }
                _ => {
                    return Err(RkError::Security(
                        "unexpected response to inter-broker SaslHandshake".into(),
                    ));
                }
            }
            let (client_sess, first_msg) = ScramClientSession::start(&user, &pass);
            let step1 = RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
                auth_bytes: Bytes::from(first_msg),
                ..Default::default()
            });
            let server_first = match exchange_kafka_frame(stream, 2, -101, &step1).await? {
                ResponseBody::SaslAuthenticate(r) if r.error_code == ErrorCode::None.code() => {
                    r.auth_bytes
                }
                ResponseBody::SaslAuthenticate(r) => {
                    return Err(RkError::Security(format!(
                        "inter-broker SCRAM step1 failed: {}",
                        r.error_code
                    )));
                }
                _ => {
                    return Err(RkError::Security(
                        "unexpected response to inter-broker SCRAM step1".into(),
                    ));
                }
            };
            let final_msg = client_sess.respond_to_server_first(&server_first)?;
            let step2 = RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
                auth_bytes: Bytes::from(final_msg),
                ..Default::default()
            });
            match exchange_kafka_frame(stream, 2, -102, &step2).await? {
                ResponseBody::SaslAuthenticate(r) if r.error_code == ErrorCode::None.code() => {
                    Ok(())
                }
                ResponseBody::SaslAuthenticate(r) => Err(RkError::Security(format!(
                    "inter-broker SCRAM step2 failed: {}",
                    r.error_code
                ))),
                _ => Err(RkError::Security(
                    "unexpected response to inter-broker SCRAM step2".into(),
                )),
            }
        }
        other => Err(RkError::Security(format!(
            "inter-broker authentication mode {other:?} requires inter-broker listener or Plain/Scram credentials"
        ))),
    }
}

pub(crate) async fn send_kafka_rpc(
    inner: &BrokerInner,
    addr: &str,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody> {
    let tcp = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(addr))
        .await
        .map_err(|_| RkError::Timeout(format!("connect timeout to {addr}")))??;
    tokio::time::timeout(Duration::from_secs(3), async {
        if let Some(connector) = &inner.tls_connector {
            let server_name = resolve_tls_server_name(
                addr,
                inner.config.security.inter_broker_tls_server_name.as_deref(),
            )?;
            let mut tls = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| RkError::Security(format!("inter-broker TLS handshake to {addr}: {e}")))?;
            authenticate_inter_broker_stream(inner, &mut tls).await?;
            exchange_kafka_frame(&mut tls, api_version, correlation_id, body).await
        } else {
            let mut tcp = tcp;
            authenticate_inter_broker_stream(inner, &mut tcp).await?;
            exchange_kafka_frame(&mut tcp, api_version, correlation_id, body).await
        }
    })
    .await
    .map_err(|_| RkError::Timeout(format!("rpc timeout to {addr}")))?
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
                        st.sync_metadata(part, now_init);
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

            // Step A: On new leader_epoch, perform KIP-101 OffsetForLeaderEpoch truncation check.
            // Only mark the epoch synced after both the RPC and any required truncation succeed.
            let mut unsynced_tps: HashSet<TopicPartition> = HashSet::new();
            for (tname, pid, epoch) in &parts {
                let tp = TopicPartition::new(tname, *pid);
                if synced_epochs.get(&tp) != Some(epoch) {
                    let topic_id = meta.topics.get(tname).map(|t| t.topic_id);
                    let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, topic_id) else {
                        unsynced_tps.insert(tp);
                        continue;
                    };
                    let (local_leo, local_hw, local_epoch) = {
                        let guard = log_arc.read();
                        (
                            guard.log_end_offset(),
                            guard.high_watermark(),
                            guard.end_offset_for_epoch(*epoch).0,
                        )
                    };
                    if local_epoch < 0 {
                        synced_epochs.insert(tp, *epoch);
                        continue;
                    }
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
                    let ok = match send_kafka_rpc(inner.as_ref(), &leader_addr, 4, corr_id, &req).await {
                        Ok(ResponseBody::OffsetForLeaderEpoch(resp)) => {
                            if let Some(pr) = resp.topics.first().and_then(|tr| tr.partitions.first())
                                && pr.error_code == ErrorCode::None.code()
                            {
                                let trunc_target = compute_follower_truncation(
                                    local_leo,
                                    local_epoch,
                                    pr.leader_epoch,
                                    pr.end_offset,
                                )
                                .or(
                                    // Per KIP-101: if leader has no record for follower's epoch
                                    // (e.g. empty log or only higher epochs), truncate uncommitted tail to local HW.
                                    if pr.leader_epoch < 0 && pr.end_offset < 0 && local_leo > local_hw {
                                        Some(local_hw)
                                    } else {
                                        None
                                    },
                                );
                                if let Some(trunc_to) = trunc_target {
                                    // Drop the partition write lock BEFORE calling
                                    // `rebuild_partition_producer_state` (which acquires read/write locks).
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
                        _ => false,
                    };
                    if ok {
                        synced_epochs.insert(tp, *epoch);
                    } else {
                        unsynced_tps.insert(tp);
                    }
                }
            }

            // Step B: Batch FetchRequest for all epoch-synced follower partitions on this leader
            let mut fetch_topics: HashMap<String, Vec<FetchPartition>> = HashMap::new();
            for (tname, pid, epoch) in &parts {
                let tp = TopicPartition::new(tname, *pid);
                if unsynced_tps.contains(&tp) {
                    continue;
                }
                let topic_id = meta.topics.get(tname).map(|t| t.topic_id);
                if let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, topic_id) {
                    let (leo, local_lso) = {
                        let g = log_arc.read();
                        (g.log_end_offset(), g.log_start_offset())
                    };
                    fetch_topics
                        .entry(tname.clone())
                        .or_default()
                        .push(FetchPartition {
                            partition: *pid,
                            current_leader_epoch: *epoch,
                            fetch_offset: leo,
                            log_start_offset: local_lso,
                            partition_max_bytes: 4 * 1024 * 1024,
                            ..Default::default()
                        });
                }
            }
            if fetch_topics.is_empty() {
                continue;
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
                send_kafka_rpc(inner.as_ref(), &leader_addr, 11, corr_id, &req).await
            {
                for topic_resp in resp.responses {
                    for part_resp in topic_resp.partitions {
                        let tp = TopicPartition::new(&topic_resp.topic, part_resp.partition_index);
                        let topic_id = meta.topics.get(&topic_resp.topic).map(|t| t.topic_id);
                        if part_resp.error_code == ErrorCode::OffsetOutOfRange.code() {
                            if let Ok(log_arc) =
                                inner.get_or_create_topic_partition(&tp, topic_id)
                            {
                                let local_leo = log_arc.read().log_end_offset();
                                if part_resp.high_watermark >= 0
                                    && local_leo > part_resp.high_watermark
                                {
                                    let trunc_to =
                                        part_resp.high_watermark.max(part_resp.log_start_offset.max(0));
                                    let trunc_res = log_arc.write().truncate_to(trunc_to);
                                    if trunc_res.is_ok() {
                                        inner.rebuild_partition_producer_state(&tp, &log_arc);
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
                            continue;
                        }
                        if let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, topic_id) {
                            let mut log = log_arc.write();
                            if let Some(records) = part_resp.records
                                && !records.is_empty()
                                && log.append_follower_batches(records.clone()).is_ok()
                            {
                                inner.apply_follower_batches_to_producer_state(
                                    &tp, &records, &mut log,
                                );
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
                            log.set_high_watermark(part_resp.high_watermark);
                            let lso = inner
                                .producer_states
                                .get(&tp)
                                .map(|psm| psm.compute_lso(log.high_watermark()))
                                .unwrap_or_else(|| log.high_watermark());
                            log.set_last_stable_offset(lso);
                            inner.purgatory.notify_hw_advanced(&tp);
                        }
                    }
                }
            }
        }

        // 2. Leader ISR shrink check pass: commit AlterPartition via Raft BEFORE advancing HW
        let now_ms = inner.clock.now_ms();
        let max_lag = inner.config.advanced.replica_lag_time_max_ms;
        let mut shrink_plans = Vec::new();
        for mut entry in inner.leader_states.iter_mut() {
            let tp = entry.key().clone();
            let epoch = entry.value().leader_epoch;
            if let Some(decision) = entry.value_mut().check_isr_shrink(now_ms, max_lag) {
                shrink_plans.push((
                    tp.clone(),
                    decision.new_high_watermark,
                    MetadataCommand::AlterPartition {
                        topic: tp.topic,
                        partition: tp.partition,
                        leader_epoch: epoch,
                        new_isr: decision.new_isr,
                    },
                ));
            }
        }
        for (tp, new_hw, cmd) in shrink_plans {
            match inner.raft.propose(cmd).await {
                Ok(MetadataApplyResult::Ok) => {
                    if let Some(log_arc) = inner.storage.get_partition(&tp) {
                        let mut log = log_arc.write();
                        log.set_high_watermark(new_hw);
                        let lso = inner
                            .producer_states
                            .get(&tp)
                            .map(|psm| psm.compute_lso(log.high_watermark()))
                            .unwrap_or_else(|| log.high_watermark());
                        log.set_last_stable_offset(lso);
                    }
                    inner.purgatory.notify_hw_advanced(&tp);
                }
                _ => {
                    // Revert local leader_states ISR to committed metadata so unconfirmed shrink
                    // never advances HW prematurely.
                    let latest = inner.metadata_cache.load();
                    if let Some(part) = latest
                        .topics
                        .get(&tp.topic)
                        .and_then(|t| t.partitions.get(&tp.partition))
                        && let Some(mut st) = inner.leader_states.get_mut(&tp)
                    {
                        st.sync_metadata(part, now_ms);
                    }
                    inner.purgatory.notify_hw_advanced(&tp);
                }
            }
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
