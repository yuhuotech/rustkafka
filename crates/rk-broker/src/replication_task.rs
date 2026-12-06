use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rk_common::{ErrorCode, NodeId, RkError, RkResult, TopicPartition};
use rk_config::AuthMode;
use rk_metadata::{MetadataApplyResult, MetadataCommand};
use rk_protocol::messages::api_versions_request::ApiVersionsRequest;
use rk_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use rk_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderEpochRequest, OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::{
    ApiKey, RequestBody, ResponseBody, decode_response_frame, encode_request_frame,
};
use rk_replication::{LeaderReplicaState, compute_follower_truncation_with_local_epoch_end};
use rk_security::{ScramClientSession, resolve_tls_server_name};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use uuid::Uuid;

use crate::broker::BrokerInner;

const MAX_INTER_BROKER_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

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
    if resp_len == 0 || resp_len > MAX_INTER_BROKER_RESPONSE_BYTES {
        return Err(RkError::Protocol(format!(
            "inter-broker response frame size out of bounds: {resp_len}"
        )));
    }
    let mut payload = Vec::with_capacity(resp_len.min(64 * 1024));
    let mut remaining = resp_len;
    let mut chunk = [0u8; 16 * 1024];
    while remaining > 0 {
        let to_read = remaining.min(chunk.len());
        let n = stream.read(&mut chunk[..to_read]).await?;
        if n == 0 {
            return Err(RkError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated inter-broker response frame",
            )));
        }
        payload.extend_from_slice(&chunk[..n]);
        remaining -= n;
    }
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
            let (mut client_sess, first_msg) = ScramClientSession::start(&user, &pass);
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
                    client_sess.verify_server_final(&r.auth_bytes)?;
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

enum InterBrokerStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl InterBrokerStream {
    async fn connect(inner: &BrokerInner, addr: &str, authenticate: bool) -> RkResult<Self> {
        let tcp = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(addr))
            .await
            .map_err(|_| RkError::Timeout(format!("connect timeout to {addr}")))??;
        let _ = tcp.set_nodelay(true);
        tokio::time::timeout(Duration::from_secs(3), async {
            if let Some(connector) = &inner.tls_connector {
                let server_name = resolve_tls_server_name(
                    addr,
                    inner.config.security.inter_broker_tls_server_name.as_deref(),
                )?;
                let mut tls = connector
                    .connect(server_name, tcp)
                    .await
                    .map_err(|e| {
                        RkError::Security(format!("inter-broker TLS handshake to {addr}: {e}"))
                    })?;
                if authenticate {
                    authenticate_inter_broker_stream(inner, &mut tls).await?;
                }
                Ok(Self::Tls(Box::new(tls)))
            } else {
                let mut tcp = tcp;
                if authenticate {
                    authenticate_inter_broker_stream(inner, &mut tcp).await?;
                }
                Ok(Self::Plain(tcp))
            }
        })
        .await
        .map_err(|_| RkError::Timeout(format!("handshake/auth timeout to {addr}")))?
    }

    async fn exchange(
        &mut self,
        api_version: i16,
        correlation_id: i32,
        body: &RequestBody,
    ) -> RkResult<ResponseBody> {
        tokio::time::timeout(Duration::from_secs(3), async {
            match self {
                Self::Plain(s) => exchange_kafka_frame(s, api_version, correlation_id, body).await,
                Self::Tls(s) => {
                    exchange_kafka_frame(s.as_mut(), api_version, correlation_id, body).await
                }
            }
        })
        .await
        .map_err(|_| RkError::Timeout("inter-broker rpc timed out".into()))?
    }
}

pub(crate) async fn send_kafka_rpc(
    inner: &BrokerInner,
    addr: &str,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody> {
    let mut conn = InterBrokerStream::connect(inner, addr, true).await?;
    conn.exchange(api_version, correlation_id, body).await
}

/// Probes peer Kafka broker userspace liveness via `ApiVersions v0` (allowed pre-SASL over
/// both plain TCP and TLS), avoiding false unfencing of deadlocked brokers whose kernel socket
/// backlog still accepts SYN.
async fn probe_peer_liveness(inner: &BrokerInner, addr: &str) -> bool {
    let probe_fut = async {
        let mut conn = InterBrokerStream::connect(inner, addr, false).await?;
        let req = RequestBody::ApiVersions(ApiVersionsRequest::default());
        matches!(
            conn.exchange(0, -999, &req).await,
            Ok(ResponseBody::ApiVersions(_))
        )
        .then_some(())
        .ok_or_else(|| RkError::Protocol("unexpected liveness probe response".into()))
    };
    tokio::time::timeout(Duration::from_millis(1000), probe_fut)
        .await
        .is_ok_and(|r| r.is_ok())
}

/// Persistent per-leader connection pool helper for `run_replication_loop`.
async fn send_on_peer_pool(
    pool: &mut HashMap<NodeId, (String, InterBrokerStream)>,
    inner: &BrokerInner,
    leader_id: NodeId,
    addr: &str,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody> {
    if let Some((cached_addr, conn)) = pool.get_mut(&leader_id) {
        if cached_addr == addr
            && let Ok(resp) = conn.exchange(api_version, correlation_id, body).await
        {
            return Ok(resp);
        }
        pool.remove(&leader_id);
    }
    let mut fresh = InterBrokerStream::connect(inner, addr, true).await?;
    let resp = fresh.exchange(api_version, correlation_id, body).await?;
    pool.insert(leader_id, (addr.to_string(), fresh));
    Ok(resp)
}

/// Background multi-node data-plane replication loop:
/// 1. Pulls committed batches from Partition Leaders over persistent per-leader connections
///    (with Fetch v13 `topic_id` protection and full KIP-101 epoch divergence truncation).
/// 2. Checks lagging/silent followers on Leader partitions and shrinks ISR via Raft BEFORE HW advance.
pub async fn run_replication_loop(inner: Arc<BrokerInner>, mut shutdown_rx: watch::Receiver<bool>) {
    // Run Controller peer liveness probes in an isolated task so a 2s probe timeout against a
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

        // 0. Keep LeaderReplicaState initialized for ALL currently led partitions and prune demoted/deleted ones.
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

        // 1. Follower fetch pass
        let mut by_leader: HashMap<NodeId, Vec<(String, Uuid, i32, i32)>> = HashMap::new();
        let mut active_follower_tps: HashSet<TopicPartition> = HashSet::new();
        for topic in meta.topics.values() {
            for part in topic.partitions.values() {
                if part.leader != my_id && part.leader >= 0 && part.replicas.contains(&my_id) {
                    active_follower_tps.insert(TopicPartition::new(&topic.name, part.partition_id));
                    by_leader.entry(part.leader).or_default().push((
                        topic.name.clone(),
                        topic.topic_id,
                        part.partition_id,
                        part.leader_epoch,
                    ));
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

            // Step A: On new leader_epoch, perform full KIP-101 OffsetForLeaderEpoch truncation check.
            let mut unsynced_tps: HashSet<TopicPartition> = HashSet::new();
            let mut leader_rpc_failed = false;
            for (tname, tid, pid, epoch) in &parts {
                let tp = TopicPartition::new(tname, *pid);
                if synced_epochs.get(&tp) != Some(epoch) {
                    let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(*tid)) else {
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
                    let ok = match send_on_peer_pool(
                        &mut peer_conns,
                        inner.as_ref(),
                        leader_id,
                        &leader_addr,
                        4,
                        corr_id,
                        &req,
                    )
                    .await
                    {
                        Ok(ResponseBody::OffsetForLeaderEpoch(resp)) => {
                            if let Some(pr) = resp.topics.first().and_then(|tr| tr.partitions.first())
                                && pr.error_code == ErrorCode::None.code()
                            {
                                let local_end_for_resp = if pr.leader_epoch >= 0
                                    && pr.leader_epoch < local_epoch
                                {
                                    let (_, end_off) =
                                        log_arc.read().end_offset_for_epoch(pr.leader_epoch);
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
                        synced_epochs.insert(tp, *epoch);
                    } else {
                        unsynced_tps.insert(tp);
                        if leader_rpc_failed {
                            break;
                        }
                    }
                }
            }
            if leader_rpc_failed {
                let entry = leader_backoff.entry(leader_id).or_insert((0, Instant::now()));
                entry.0 = (entry.0 + 1).min(5);
                entry.1 = Instant::now() + Duration::from_millis(100u64 << entry.0);
                continue;
            }

            // Step B: Batch FetchRequest v13 (carrying `topic_id` to prevent cross-generation mixing)
            let mut fetch_topics: HashMap<Uuid, (String, Vec<FetchPartition>)> = HashMap::new();
            let mut tid_to_name: HashMap<Uuid, String> = HashMap::new();
            for (tname, tid, pid, epoch) in &parts {
                let tp = TopicPartition::new(tname, *pid);
                if unsynced_tps.contains(&tp) {
                    continue;
                }
                if let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(*tid)) {
                    let (leo, local_lso) = {
                        let g = log_arc.read();
                        (g.log_end_offset(), g.log_start_offset())
                    };
                    tid_to_name.insert(*tid, tname.clone());
                    fetch_topics
                        .entry(*tid)
                        .or_insert_with(|| (tname.clone(), Vec::new()))
                        .1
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
            corr_id = corr_id.wrapping_add(1);
            match send_on_peer_pool(
                &mut peer_conns,
                inner.as_ref(),
                leader_id,
                &leader_addr,
                13,
                corr_id,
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
                            .or_else(|| {
                                (!topic_resp.topic.is_empty()).then_some(topic_resp.topic.clone())
                            })
                        else {
                            continue;
                        };
                        let active_tid = meta.topics.get(&resolved_name).map(|t| t.topic_id);
                        if !topic_resp.topic_id.is_nil() && active_tid != Some(topic_resp.topic_id)
                        {
                            // Topic generation changed mid-fetch; skip stale cross-generation data.
                            continue;
                        }
                        for part_resp in topic_resp.partitions {
                            let tp = TopicPartition::new(&resolved_name, part_resp.partition_index);
                            if part_resp.error_code == ErrorCode::OffsetOutOfRange.code() {
                                if let Ok(log_arc) =
                                    inner.get_or_create_topic_partition(&tp, active_tid)
                                {
                                    let local_leo = log_arc.read().log_end_offset();
                                    if part_resp.log_start_offset > local_leo {
                                        // Leader log_start_offset moved ahead of lagging/empty follower LEO:
                                        // reset follower log cleanly to leader_log_start instead of deadlocking.
                                        let reset_res = log_arc
                                            .write()
                                            .reset_to_offset(part_resp.log_start_offset);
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
                            if let Ok(log_arc) =
                                inner.get_or_create_topic_partition(&tp, active_tid)
                            {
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
                Err(_) => {
                    let entry = leader_backoff.entry(leader_id).or_insert((0, Instant::now()));
                    entry.0 = (entry.0 + 1).min(5);
                    entry.1 = Instant::now() + Duration::from_millis(100u64 << entry.0);
                }
                _ => {}
            }
        }

        // 2. Leader ISR shrink check pass (KIP-497): compute candidate shrink PURELY without
        //    mutating local ISR/HW until Raft commits AlterPartition!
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
                    log.set_high_watermark(hw);
                    let lso = inner
                        .producer_states
                        .get(&tp)
                        .map(|psm| psm.compute_lso(log.high_watermark()))
                        .unwrap_or_else(|| log.high_watermark());
                    log.set_last_stable_offset(lso);
                }
                inner.purgatory.notify_hw_advanced(&tp);
            } else {
                inner.purgatory.notify_hw_advanced(&tp);
            }
        }

        let tick_ms = (inner.config.advanced.replica_lag_time_max_ms / 10).clamp(10, 40) as u64;
        tokio::select! {
            _ = shutdown_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(tick_ms)) => {}
        }
    }

    let _ = ApiKey::Fetch;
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
                        tracing::info!(peer_id, %addr, "previously fenced peer responded to ApiVersions; unfencing via BrokerHeartbeat");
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
    }
}
