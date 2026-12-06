use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use parking_lot::RwLock;
use rk_common::{ErrorCode, IsolationLevel, Offset, RkError, RkResult, TopicPartition};
use rk_metadata::{ClusterMetadata, MetadataApplyResult, MetadataCommand};
use rk_protocol::messages::fetch_request::{FetchRequest, FetchTopic};
use rk_protocol::messages::fetch_response::{
    AbortedTransaction, EpochEndOffset as FetchEpochEndOffset, FetchResponse,
    FetchableTopicResponse, LeaderIdAndEpoch as FetchLeaderIdAndEpoch,
    NodeEndpoint as FetchNodeEndpoint, PartitionData,
};
use rk_protocol::{
    RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1, downconvert_v2_to_legacy, split_raw_batches,
};
use rk_replication::LeaderReplicaState;
use rk_security::{OP_CLUSTER_ACTION, OP_READ};
use rk_storage::PartitionLog;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_cluster, authorize_topic};
use crate::fetch_session::FetchSessionPlan;
use crate::purgatory::Purgatory;

struct FetchPassParams<'a> {
    req_topics: &'a [FetchTopic],
    api_version: i16,
    replica_id: i32,
    is_follower: bool,
    read_committed: bool,
    max_bytes: usize,
}

struct FetchPassOutput {
    responses: Vec<FetchableTopicResponse>,
    total_bytes: usize,
    has_waitable_tp: bool,
    isr_expand_cmds: Vec<(TopicPartition, Vec<i32>, MetadataCommand)>,
    referenced_leaders: BTreeSet<i32>,
}

struct RemoteFetchParams<'a> {
    meta: &'a ClusterMetadata,
    tp: &'a TopicPartition,
    fetch_offset: Offset,
    budget_bytes: usize,
    api_version: i16,
    read_committed: bool,
    is_follower: bool,
    log_arc: &'a Arc<RwLock<PartitionLog>>,
}

struct RemoteFetchOutput {
    bytes: Bytes,
    high_watermark: Offset,
    last_stable_offset: Offset,
    log_start_offset: Offset,
    aborted: Vec<AbortedTransaction>,
}

fn legacy_target_magic(is_follower: bool, api_version: i16) -> Option<i8> {
    if !is_follower && api_version <= 1 {
        Some(RECORD_BATCH_MAGIC_V0)
    } else if !is_follower && api_version <= 3 {
        Some(RECORD_BATCH_MAGIC_V1)
    } else {
        None
    }
}

fn finalize_fetch_response(
    inner: &BrokerInner,
    conn: &mut ConnectionContext,
    client_id: Option<&str>,
    is_follower: bool,
    session_plan: &FetchSessionPlan,
    pass: FetchPassOutput,
) -> FetchResponse {
    let final_responses = if session_plan.session_id > 0 {
        inner.fetch_sessions.write().record_and_filter_responses(
            session_plan.session_id,
            session_plan.is_incremental,
            pass.responses,
        )
    } else {
        pass.responses
    };
    inner
        .metrics
        .bytes_out_total
        .fetch_add(pass.total_bytes as u64, Ordering::Relaxed);
    let meta = inner.metadata_cache.load();
    let throttle_time_ms = if is_follower {
        0
    } else {
        let t = inner.quotas.record_and_throttle(
            Some(&conn.principal),
            client_id,
            "consumer_byte_rate",
            pass.total_bytes,
            inner.clock.now_ms(),
            &meta.client_quotas,
        );
        if t > 0 {
            inner
                .metrics
                .throttled_requests_total
                .fetch_add(1, Ordering::Relaxed);
            conn.pending_throttle_ms = conn.pending_throttle_ms.max(t);
        }
        t
    };
    let node_endpoints: Vec<FetchNodeEndpoint> = pass
        .referenced_leaders
        .into_iter()
        .filter_map(|nid| meta.brokers.get(&nid))
        .map(|b| FetchNodeEndpoint {
            node_id: b.node_id,
            host: b.host.clone(),
            port: b.port,
            rack: b.rack.clone(),
            ..Default::default()
        })
        .collect();
    FetchResponse {
        throttle_time_ms,
        error_code: ErrorCode::None.code(),
        session_id: session_plan.session_id,
        responses: final_responses,
        node_endpoints,
        ..Default::default()
    }
}

pub async fn handle_fetch(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    client_id: Option<&str>,
    api_version: i16,
    req: FetchRequest,
) -> (FetchResponse, Duration) {
    inner
        .metrics
        .fetch_requests_total
        .fetch_add(1, Ordering::Relaxed);
    let replica_id = if req.replica_state.replica_id >= 0 {
        req.replica_state.replica_id
    } else {
        req.replica_id
    };
    let is_follower = replica_id >= 0;
    let Some(iso) = IsolationLevel::try_from_i8(req.isolation_level) else {
        return (
            FetchResponse {
                error_code: ErrorCode::InvalidRequest.code(),
                ..Default::default()
            },
            Duration::ZERO,
        );
    };
    let read_committed = iso == IsolationLevel::ReadCommitted;

    // KIP-227 Incremental Fetch Session management (v7+)
    let now_ms = inner.clock.now_ms();
    let session_plan = if api_version >= 7 {
        match inner.fetch_sessions.write().prepare_fetch(
            req.session_id,
            req.session_epoch,
            req.topics,
            &req.forgotten_topics_data,
            now_ms,
        ) {
            Ok(plan) => plan,
            Err(ec) => {
                return (
                    FetchResponse {
                        error_code: ec.code(),
                        session_id: 0,
                        ..Default::default()
                    },
                    Duration::ZERO,
                );
            }
        }
    } else {
        FetchSessionPlan {
            session_id: 0,
            is_incremental: false,
            topics: req.topics,
        }
    };

    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        1024 * 1024
    };
    // Respect min_bytes == 0 (immediate non-blocking return per Kafka protocol)
    let min_bytes = req.min_bytes.max(0) as usize;
    let max_wait = Duration::from_millis(req.max_wait_ms.clamp(0, 10_000) as u64);
    let deadline = tokio::time::Instant::now() + max_wait;
    let mut purgatory_wait = Duration::ZERO;

    loop {
        // Subscribe to Purgatory BEFORE reading logs so concurrent produces can NEVER lose a wakeup!
        let mut wait_rxs = {
            let meta = inner.metadata_cache.load();
            let mut rxs = Vec::new();
            for t in &session_plan.topics {
                let resolved_name = if !t.topic.is_empty() {
                    Some(t.topic.as_str())
                } else if !t.topic_id.is_nil() {
                    meta.topic_by_id(&t.topic_id).map(|tm| tm.name.as_str())
                } else {
                    None
                };
                if let Some(tname) = resolved_name {
                    for p in &t.partitions {
                        rxs.push(
                            inner
                                .purgatory
                                .subscribe_fetch(&TopicPartition::new(tname, p.partition)),
                        );
                    }
                }
            }
            rxs
        };

        let mut pass = execute_fetch_pass(
            inner,
            conn,
            FetchPassParams {
                req_topics: &session_plan.topics,
                api_version,
                replica_id,
                is_follower,
                read_committed,
                max_bytes,
            },
        )
        .await;

        // KIP-497: Commit ISR expansion through Raft FIRST, then apply committed ISR & HW!
        for (tp, new_isr, cmd) in std::mem::take(&mut pass.isr_expand_cmds) {
            if let Ok(MetadataApplyResult::Ok) = inner.raft.propose(cmd).await {
                let committed_hw = inner
                    .leader_states
                    .get_mut(&tp)
                    .map(|mut lst| lst.apply_committed_isr(&new_isr));
                if let Some(new_hw) = committed_hw
                    && let Some(log_arc) = inner.storage.get_partition(&tp)
                {
                    let mut log = log_arc.write();
                    if new_hw > log.high_watermark() {
                        inner.advance_hw_and_lso(&tp, &mut log, new_hw);
                        inner.purgatory.notify_hw_advanced(&tp);
                    }
                }
            }
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if pass.total_bytes >= min_bytes
            || is_follower
            || !pass.has_waitable_tp
            || remaining.is_zero()
            || wait_rxs.is_empty()
        {
            let resp =
                finalize_fetch_response(inner, conn, client_id, is_follower, &session_plan, pass);
            return (resp, purgatory_wait);
        }

        let wait_start = std::time::Instant::now();
        let _ = Purgatory::wait_any_changed_with_timeout(&mut wait_rxs, remaining).await;
        purgatory_wait = purgatory_wait.saturating_add(wait_start.elapsed());
    }
}

async fn execute_fetch_pass(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    params: FetchPassParams<'_>,
) -> FetchPassOutput {
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();
    let mut total_bytes = 0usize;
    let mut has_waitable_tp = false;
    let mut isr_expand_cmds = Vec::new();
    let mut referenced_leaders = BTreeSet::new();
    let mut topic_responses = Vec::with_capacity(params.req_topics.len());
    let legacy_magic = legacy_target_magic(params.is_follower, params.api_version);

    for topic_req in params.req_topics {
        let lookup_by_id = params.api_version >= 13
            || (topic_req.topic.is_empty() && !topic_req.topic_id.is_nil());
        let resolved = if !topic_req.topic.is_empty() {
            meta.topics.get(&topic_req.topic)
        } else if !topic_req.topic_id.is_nil() {
            meta.topic_by_id(&topic_req.topic_id)
        } else {
            None
        };

        let missing_by_id = lookup_by_id && resolved.is_none() && !topic_req.topic_id.is_nil();
        let topic_name = resolved
            .map(|t| t.name.clone())
            .unwrap_or_else(|| topic_req.topic.clone());
        let topic_id = resolved.map(|t| t.topic_id).unwrap_or(topic_req.topic_id);
        let authorized = if params.is_follower {
            authorize_cluster(inner, conn, &meta, OP_CLUSTER_ACTION)
        } else if missing_by_id {
            true // Check UnknownTopicId BEFORE topic ACL when topic_id is unknown
        } else {
            authorize_topic(inner, conn, &meta, &topic_name, OP_READ)
        };

        let mut part_resps = Vec::with_capacity(topic_req.partitions.len());
        for part_req in &topic_req.partitions {
            let pid = part_req.partition;
            if !authorized {
                let code = if params.is_follower {
                    ErrorCode::ClusterAuthorizationFailed.code()
                } else {
                    ErrorCode::TopicAuthorizationFailed.code()
                };
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: code,
                    ..Default::default()
                });
                continue;
            }
            if missing_by_id {
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    ..Default::default()
                });
                continue;
            }
            let Some(pmeta) = resolved.and_then(|t| t.partitions.get(&pid)) else {
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                if pmeta.leader >= 0 {
                    referenced_leaders.insert(pmeta.leader);
                }
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    current_leader: FetchLeaderIdAndEpoch {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    ..Default::default()
                });
                continue;
            }
            if part_req.partition_max_bytes < 0 {
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::InvalidFetchSize.code(),
                    ..Default::default()
                });
                continue;
            }
            if part_req.current_leader_epoch >= 0 {
                if part_req.current_leader_epoch < pmeta.leader_epoch {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::FencedLeaderEpoch.code(),
                        current_leader: FetchLeaderIdAndEpoch {
                            leader_id: pmeta.leader,
                            leader_epoch: pmeta.leader_epoch,
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                    continue;
                } else if part_req.current_leader_epoch > pmeta.leader_epoch {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::UnknownLeaderEpoch.code(),
                        ..Default::default()
                    });
                    continue;
                }
            }

            let tp = TopicPartition::new(&topic_name, pid);
            has_waitable_tp = true;

            let log_arc =
                match inner.get_or_create_topic_partition(&tp, resolved.map(|t| t.topic_id)) {
                    Ok(l) => l,
                    Err(_) => {
                        part_resps.push(PartitionData {
                            partition_index: pid,
                            error_code: ErrorCode::KafkaStorageError.code(),
                            ..Default::default()
                        });
                        continue;
                    }
                };

            // KIP-320 truncation detection via `last_fetched_epoch`
            if part_req.last_fetched_epoch >= 0 {
                let (end_epoch, end_offset, hw, lso, eff_start) = {
                    let g = log_arc.read();
                    let (ep, eo) = g.end_offset_for_epoch(part_req.last_fetched_epoch);
                    (
                        ep,
                        eo,
                        g.high_watermark(),
                        g.last_stable_offset(),
                        effective_log_start_offset(&meta, &tp, g.log_start_offset()),
                    )
                };
                if end_epoch >= 0
                    && (end_epoch < part_req.last_fetched_epoch
                        || end_offset < part_req.fetch_offset)
                {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::None.code(),
                        high_watermark: hw,
                        last_stable_offset: lso,
                        log_start_offset: eff_start,
                        diverging_epoch: FetchEpochEndOffset {
                            epoch: end_epoch,
                            end_offset,
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                    continue;
                }
            }

            // If this is a genuine assigned Follower replica fetching, advance LeaderReplicaState,
            // HW & log_start_offset — strictly dropping `lst` BEFORE acquiring `log_arc.write()`
            // to eliminate the P0-01 ABBA deadlock with `handle_produce`!
            if params.is_follower
                && pmeta.replicas.contains(&params.replica_id)
                && params.replica_id != inner.config.node_id
            {
                let (leader_leo, leader_hw, leader_lso) = {
                    let g = log_arc.read();
                    (g.log_end_offset(), g.high_watermark(), g.log_start_offset())
                };
                let (new_hw, isr_decision) = {
                    let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                        LeaderReplicaState::from_metadata_with_hw(
                            pmeta, leader_leo, leader_hw, now_ms,
                        )
                    });
                    lst.update_leader_log_start_offset(leader_lso);
                    lst.on_follower_fetch_with_start(
                        params.replica_id,
                        part_req.fetch_offset,
                        part_req.log_start_offset,
                        now_ms,
                    )
                }; // <-- `lst` guard explicitly dropped BEFORE acquiring `log_arc.write()`!
                {
                    let mut log = log_arc.write();
                    if new_hw > log.high_watermark() {
                        inner.advance_hw_and_lso(&tp, &mut log, new_hw);
                        inner.purgatory.notify_hw_advanced(&tp);
                    } else if part_req.log_start_offset > 0 {
                        // Wake any pending `DeleteRecords` waiting for follower log_start_offset ACK.
                        inner.purgatory.notify_hw_advanced(&tp);
                    }
                }
                if let Some(dec) = isr_decision {
                    isr_expand_cmds.push((
                        tp.clone(),
                        dec.new_isr.clone(),
                        MetadataCommand::AlterPartition {
                            topic: tp.topic.clone(),
                            partition: tp.partition,
                            leader_epoch: pmeta.leader_epoch,
                            new_isr: dec.new_isr,
                        },
                    ));
                }
            }

            // Respect remaining `max_bytes` strictly (while allowing at least 1 batch if total_bytes == 0 per KIP-74)
            let remaining_budget = params.max_bytes.saturating_sub(total_bytes);
            if remaining_budget == 0 && total_bytes > 0 {
                let (hw, lso, eff_start) = {
                    let g = log_arc.read();
                    (
                        g.high_watermark(),
                        g.last_stable_offset(),
                        effective_log_start_offset(&meta, &tp, g.log_start_offset()),
                    )
                };
                part_resps.push(PartitionData {
                    partition_index: pid,
                    error_code: ErrorCode::None.code(),
                    high_watermark: hw,
                    last_stable_offset: lso,
                    log_start_offset: eff_start,
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
                continue;
            }
            let part_budget = (part_req.partition_max_bytes as usize).min(remaining_budget);
            let (read_res, lso_snapshot) = {
                let log = log_arc.read();
                let res = if legacy_magic.is_none() {
                    log.read_raw_fast(
                        part_req.fetch_offset,
                        part_budget,
                        params.read_committed,
                        params.is_follower,
                    )
                } else {
                    log.read(
                        part_req.fetch_offset,
                        part_budget,
                        params.read_committed,
                        params.is_follower,
                    )
                };
                (res, log.last_stable_offset())
            };
            match read_res {
                Ok(fr) => {
                    if fr.served_from_hot_tail {
                        inner
                            .metrics
                            .hot_tail_hits_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        inner
                            .metrics
                            .cold_disk_reads_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    let records_bytes = if let Some(target_magic) = legacy_magic {
                        let mut buf = BytesMut::new();
                        let mut downconvert_err = None;
                        for (_, frame) in &fr.batches {
                            match downconvert_v2_to_legacy(frame, target_magic) {
                                Ok(converted) => buf.extend_from_slice(&converted),
                                Err(err) => {
                                    downconvert_err = Some(err);
                                    break;
                                }
                            }
                        }
                        if let Some(err) = downconvert_err {
                            part_resps.push(PartitionData {
                                partition_index: pid,
                                error_code: err.to_error_code().code(),
                                ..Default::default()
                            });
                            continue;
                        }
                        buf.freeze()
                    } else if let Some(raw) = fr.contiguous_raw {
                        raw
                    } else if fr.batches.len() == 1 {
                        fr.batches[0].1.clone()
                    } else if fr.batches.is_empty() {
                        Bytes::new()
                    } else {
                        let exact_len: usize = fr.batches.iter().map(|(_, f)| f.len()).sum();
                        let mut buf = BytesMut::with_capacity(exact_len);
                        for (_, frame) in &fr.batches {
                            buf.extend_from_slice(frame);
                        }
                        buf.freeze()
                    };
                    total_bytes += records_bytes.len();
                    let aborted = fr
                        .aborted_txns
                        .into_iter()
                        .map(|a| AbortedTransaction {
                            producer_id: a.producer_id,
                            first_offset: a.first_offset,
                            ..Default::default()
                        })
                        .collect();
                    let eff_log_start = effective_log_start_offset(&meta, &tp, fr.log_start_offset);
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: ErrorCode::None.code(),
                        high_watermark: fr.high_watermark,
                        last_stable_offset: lso_snapshot,
                        log_start_offset: eff_log_start,
                        aborted_transactions: Some(aborted),
                        records: Some(records_bytes),
                        ..Default::default()
                    });
                }
                Err(e)
                    if e.to_error_code() == ErrorCode::OffsetMovedToTieredStorage
                        || (e.to_error_code() == ErrorCode::OffsetOutOfRange
                            && has_remote_offset(&meta, &tp, part_req.fetch_offset)) =>
                {
                    // KIP-405 transparent cold read from remote object storage with full
                    // `read_committed` LSO cutoff and aborted transaction filtering.
                    let remote_res = fetch_from_remote_storage(
                        inner,
                        RemoteFetchParams {
                            meta: &meta,
                            tp: &tp,
                            fetch_offset: part_req.fetch_offset,
                            budget_bytes: part_budget,
                            api_version: params.api_version,
                            read_committed: params.read_committed,
                            is_follower: params.is_follower,
                            log_arc: &log_arc,
                        },
                    )
                    .await;
                    match remote_res {
                        Ok(out) => {
                            total_bytes += out.bytes.len();
                            part_resps.push(PartitionData {
                                partition_index: pid,
                                error_code: ErrorCode::None.code(),
                                high_watermark: out.high_watermark,
                                last_stable_offset: out.last_stable_offset,
                                log_start_offset: out.log_start_offset,
                                aborted_transactions: Some(out.aborted),
                                records: Some(out.bytes),
                                ..Default::default()
                            });
                        }
                        Err(err) => {
                            part_resps.push(PartitionData {
                                partition_index: pid,
                                error_code: err.to_error_code().code(),
                                ..Default::default()
                            });
                        }
                    }
                }
                Err(e) => {
                    part_resps.push(PartitionData {
                        partition_index: pid,
                        error_code: e.to_error_code().code(),
                        ..Default::default()
                    });
                }
            }
        }

        topic_responses.push(FetchableTopicResponse {
            topic: topic_name,
            topic_id,
            partitions: part_resps,
            ..Default::default()
        });
    }

    FetchPassOutput {
        responses: topic_responses,
        total_bytes,
        has_waitable_tp,
        isr_expand_cmds,
        referenced_leaders,
    }
}

pub(super) fn effective_log_start_offset(
    meta: &ClusterMetadata,
    tp: &TopicPartition,
    local_start: Offset,
) -> Offset {
    meta.remote_segments_for(tp)
        .and_then(|segs| segs.first().map(|s| s.base_offset))
        .map(|remote_start| remote_start.min(local_start))
        .unwrap_or(local_start)
}

fn has_remote_offset(meta: &ClusterMetadata, tp: &TopicPartition, fetch_offset: Offset) -> bool {
    meta.remote_segments_for(tp).is_some_and(|segs| {
        segs.iter()
            .any(|s| fetch_offset >= s.base_offset && fetch_offset < s.end_offset)
    })
}

async fn fetch_from_remote_storage(
    inner: &Arc<BrokerInner>,
    params: RemoteFetchParams<'_>,
) -> RkResult<RemoteFetchOutput> {
    let remote = inner.remote_storage.as_ref().ok_or_else(|| {
        RkError::kafka(
            ErrorCode::OffsetMovedToTieredStorage,
            "tiered storage backend not configured",
        )
    })?;
    let rsegs = params
        .meta
        .remote_segments_for(params.tp)
        .ok_or_else(|| RkError::kafka(ErrorCode::OffsetOutOfRange, "no remote segment metadata"))?;
    let target = rsegs
        .iter()
        .find(|s| params.fetch_offset >= s.base_offset && params.fetch_offset < s.end_offset)
        .ok_or_else(|| {
            RkError::kafka(
                ErrorCode::OffsetOutOfRange,
                format!(
                    "offset {} not found in remote segments",
                    params.fetch_offset
                ),
            )
        })?;

    let raw_seg = remote.fetch_segment(&target.object_key).await?;
    let batches = split_raw_batches(raw_seg)?;
    let (hw, lso, log_start) = {
        let log = params.log_arc.read();
        (
            log.high_watermark(),
            log.last_stable_offset(),
            effective_log_start_offset(params.meta, params.tp, log.log_start_offset()),
        )
    };
    let upper_offset = if params.is_follower {
        target.end_offset.max(hw)
    } else if params.read_committed {
        lso
    } else {
        hw
    };
    if params.fetch_offset >= upper_offset {
        return Ok(RemoteFetchOutput {
            bytes: Bytes::new(),
            high_watermark: hw,
            last_stable_offset: lso,
            log_start_offset: log_start,
            aborted: Vec::new(),
        });
    }
    let aborted: Vec<AbortedTransaction> = if params.read_committed {
        let mut seen = BTreeSet::new();
        let mut list = Vec::new();
        // Collect aborted transactions across ALL remote segments AND local segments because
        // a transaction may start in an older segment and have its Abort marker in a later segment.
        for rs in rsegs {
            for a in &rs.aborted_txns {
                if a.last_offset >= params.fetch_offset
                    && a.first_offset < upper_offset
                    && seen.insert((a.producer_id, a.first_offset))
                {
                    list.push(AbortedTransaction {
                        producer_id: a.producer_id,
                        first_offset: a.first_offset,
                        ..Default::default()
                    });
                }
            }
        }
        let local_aborted = params
            .log_arc
            .read()
            .collect_aborted_txns(params.fetch_offset, upper_offset);
        for a in local_aborted {
            if seen.insert((a.producer_id, a.first_offset)) {
                list.push(AbortedTransaction {
                    producer_id: a.producer_id,
                    first_offset: a.first_offset,
                    ..Default::default()
                });
            }
        }
        list
    } else {
        Vec::new()
    };
    let legacy_magic = legacy_target_magic(params.is_follower, params.api_version);

    let mut out = BytesMut::new();
    for (hdr, frame) in batches {
        if hdr.last_offset() < params.fetch_offset {
            continue;
        }
        if hdr.base_offset >= upper_offset {
            break;
        }
        let chunk = if let Some(magic) = legacy_magic {
            downconvert_v2_to_legacy(&frame, magic)?
        } else {
            frame
        };
        if !out.is_empty() && out.len() + chunk.len() > params.budget_bytes {
            break;
        }
        out.extend_from_slice(&chunk);
    }
    Ok(RemoteFetchOutput {
        bytes: out.freeze(),
        high_watermark: hw,
        last_stable_offset: lso,
        log_start_offset: log_start,
        aborted,
    })
}
