use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rk_common::{ErrorCode, Offset, TopicPartition};
use rk_coordinator::{AcquiredRange, ShareAckBatch};
use rk_metadata::ClusterMetadata;
use rk_protocol::messages::share_acknowledge_request::ShareAcknowledgeRequest;
use rk_protocol::messages::share_acknowledge_response::{
    LeaderIdAndEpoch as AckLeader, NodeEndpoint as AckNodeEndpoint, PartitionData as AckPartData,
    ShareAcknowledgeResponse, ShareAcknowledgeTopicResponse,
};
use rk_protocol::messages::share_fetch_request::ShareFetchRequest;
use rk_protocol::messages::share_fetch_response::{
    AcquiredRecords, LeaderIdAndEpoch as FetchLeader, NodeEndpoint as FetchNodeEndpoint,
    PartitionData as ShareFetchPartData, ShareFetchResponse, ShareFetchableTopicResponse,
};
use rk_protocol::{Record, RecordBatchBuilder, decode_batch_records};
use rk_security::OP_READ;
use rk_storage::PartitionLog;
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_group, authorize_topic};
use crate::purgatory::Purgatory;

use super::persist_share_partition_state;

struct ShareFetchPassParams<'a> {
    group_id: &'a str,
    member_id: &'a str,
    max_bytes_by_tp: &'a BTreeMap<(Uuid, i32), i32>,
    max_records_cap: Option<usize>,
    ack_results: &'a BTreeMap<(Uuid, i32), ErrorCode>,
}

struct ShareFetchPassOutput {
    responses: Vec<ShareFetchableTopicResponse>,
    total_acquired: usize,
    has_waitable: bool,
    referenced_leaders: BTreeSet<i32>,
}

fn share_fetch_part_err(
    partition_index: i32,
    error_code: ErrorCode,
    ack_ec: ErrorCode,
) -> ShareFetchPartData {
    ShareFetchPartData {
        partition_index,
        error_code: error_code.code(),
        acknowledge_error_code: ack_ec.code(),
        records: Some(Bytes::new()),
        ..Default::default()
    }
}

fn build_share_fetch_node_endpoints(
    meta: &ClusterMetadata,
    leaders: &BTreeSet<i32>,
) -> Vec<FetchNodeEndpoint> {
    leaders
        .iter()
        .filter_map(|nid| meta.brokers.get(nid))
        .map(|b| FetchNodeEndpoint {
            node_id: b.node_id,
            host: b.host.clone(),
            port: b.port,
            rack: b.rack.clone(),
            ..Default::default()
        })
        .collect()
}

fn build_share_ack_node_endpoints(
    meta: &ClusterMetadata,
    leaders: &BTreeSet<i32>,
) -> Vec<AckNodeEndpoint> {
    leaders
        .iter()
        .filter_map(|nid| meta.brokers.get(nid))
        .map(|b| AckNodeEndpoint {
            node_id: b.node_id,
            host: b.host.clone(),
            port: b.port,
            rack: b.rack.clone(),
            ..Default::default()
        })
        .collect()
}

pub async fn handle_share_fetch(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: ShareFetchRequest,
) -> ShareFetchResponse {
    inner.sync_coordinators_if_needed();
    let group_id = req.group_id.clone().unwrap_or_default();
    let member_id = req.member_id.clone().unwrap_or_default();
    if group_id.is_empty() || member_id.is_empty() {
        return ShareFetchResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some("ShareFetch requires group_id and member_id".into()),
            ..Default::default()
        };
    }
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &group_id, OP_READ) {
        return ShareFetchResponse {
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to read from share group".into()),
            ..Default::default()
        };
    }

    let mut add_parts = Vec::new();
    for t in &req.topics {
        for p in &t.partitions {
            add_parts.push((t.topic_id, p.partition_index));
        }
    }
    let mut forget_parts = Vec::new();
    for ft in &req.forgotten_topics_data {
        for &pid in &ft.partitions {
            forget_parts.push((ft.topic_id, pid));
        }
    }

    let lock_timeout_ms = inner.share_coordinator.read().record_lock_duration_ms() as i32;
    let closing_session = req.share_session_epoch == -1;
    let now_ms = inner.clock.now_ms();

    // For non-closing sessions, validate & advance session epoch BEFORE applying piggybacked ACKs.
    // For closing sessions (epoch == -1), process piggybacked ACKs FIRST while locks are still held,
    // THEN release remaining locks and close the session so closing ACKs are never lost!
    let session_parts = if !closing_session {
        match inner.share_coordinator.write().validate_session_at(
            &group_id,
            &member_id,
            req.share_session_epoch,
            &add_parts,
            &forget_parts,
            now_ms,
        ) {
            Ok(p) => p,
            Err(ec) => {
                return ShareFetchResponse {
                    error_code: ec.code(),
                    error_message: Some(ec.to_string()),
                    ..Default::default()
                };
            }
        }
    } else {
        Vec::new()
    };

    let meta = inner.metadata_cache.load();
    let mut ack_results: BTreeMap<(Uuid, i32), ErrorCode> = BTreeMap::new();
    let mut acked_tps: Vec<TopicPartition> = Vec::new();
    let mut referenced_leaders: BTreeSet<i32> = BTreeSet::new();

    for t in &req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let topic_read_ok =
            tmeta.is_some_and(|tm| authorize_topic(inner, conn, &meta, &tm.name, OP_READ));
        for p in &t.partitions {
            if !p.acknowledgement_batches.is_empty() {
                let ec = match tmeta {
                    None => ErrorCode::UnknownTopicId,
                    Some(_) if !topic_read_ok => ErrorCode::TopicAuthorizationFailed,
                    Some(tm) => match tm.partitions.get(&p.partition_index) {
                        None => ErrorCode::UnknownTopicOrPartition,
                        Some(pmeta) if pmeta.leader != inner.config.node_id => {
                            if pmeta.leader >= 0 {
                                referenced_leaders.insert(pmeta.leader);
                            }
                            ErrorCode::NotLeaderOrFollower
                        }
                        Some(_) => {
                            // KIP-1222 v2: Renew (4) acks require is_renew_ack = true
                            let bad_renew = api_version >= 2
                                && !req.is_renew_ack
                                && p.acknowledgement_batches
                                    .iter()
                                    .any(|b| b.acknowledge_types.contains(&4));
                            if bad_renew {
                                ErrorCode::InvalidRequest
                            } else {
                                let tp = TopicPartition::new(&tm.name, p.partition_index);
                                let batches: Vec<ShareAckBatch> = p
                                    .acknowledgement_batches
                                    .iter()
                                    .map(|b| ShareAckBatch {
                                        first_offset: b.first_offset,
                                        last_offset: b.last_offset,
                                        ack_types: b.acknowledge_types.clone(),
                                    })
                                    .collect();
                                let code = inner
                                    .share_coordinator
                                    .write()
                                    .acknowledge(&group_id, &member_id, &tp, &batches, now_ms);
                                if code == ErrorCode::None {
                                    acked_tps.push(tp);
                                }
                                code
                            }
                        }
                    },
                };
                ack_results.insert((t.topic_id, p.partition_index), ec);
            }
        }
    }
    for tp in acked_tps {
        let persist_ec = persist_share_partition_state(inner, &group_id, &tp).await;
        if persist_ec != ErrorCode::None
            && let Some(tm) = meta.topics.get(&tp.topic)
        {
            ack_results.insert((tm.topic_id, tp.partition), persist_ec);
        }
    }

    if closing_session {
        let _ = inner.share_coordinator.write().validate_session_at(
            &group_id,
            &member_id,
            -1,
            &[],
            &[],
            now_ms,
        );
        // Return per-partition acknowledgement results in the closing ShareFetch response
        let mut by_topic: BTreeMap<Uuid, Vec<ShareFetchPartData>> = BTreeMap::new();
        for ((tid, pid), ec) in ack_results {
            by_topic.entry(tid).or_default().push(ShareFetchPartData {
                partition_index: pid,
                error_code: ErrorCode::None.code(),
                acknowledge_error_code: ec.code(),
                acknowledge_error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                records: Some(Bytes::new()),
                ..Default::default()
            });
        }
        let responses = by_topic
            .into_iter()
            .map(|(topic_id, partitions)| ShareFetchableTopicResponse {
                topic_id,
                partitions,
                ..Default::default()
            })
            .collect();
        let node_endpoints = build_share_fetch_node_endpoints(&meta, &referenced_leaders);
        return ShareFetchResponse {
            error_code: ErrorCode::None.code(),
            acquisition_lock_timeout_ms: lock_timeout_ms,
            responses,
            node_endpoints,
            ..Default::default()
        };
    }

    // Build per-partition byte budget: v0 uses FetchPartition.partition_max_bytes;
    // v1+ (Kafka 4.1 GA) uses request-level max_bytes + max_records (0 = ack-only).
    let req_max_bytes = req.max_bytes.clamp(1024, 16 * 1024 * 1024);
    let max_records_cap = if api_version >= 1 {
        if req.max_records <= 0 {
            Some(0usize)
        } else {
            Some((req.max_records as usize).min(500))
        }
    } else {
        None
    };

    let mut max_bytes_by_tp: BTreeMap<(Uuid, i32), i32> = BTreeMap::new();
    for &key in &session_parts {
        max_bytes_by_tp.insert(key, req_max_bytes);
    }
    for t in &req.topics {
        for p in &t.partitions {
            let budget = if api_version >= 1 {
                if max_records_cap == Some(0) {
                    0
                } else {
                    req_max_bytes
                }
            } else {
                p.partition_max_bytes
            };
            max_bytes_by_tp.insert((t.topic_id, p.partition_index), budget);
        }
    }

    let max_wait = Duration::from_millis(req.max_wait_ms.clamp(0, 5_000) as u64);
    let deadline = tokio::time::Instant::now() + max_wait;

    loop {
        // Subscribe to ALL requested partitions BEFORE attempting acquisition (zero lost wakeups!)
        let mut wait_rxs = {
            let cur_meta = inner.metadata_cache.load();
            let mut rxs = Vec::new();
            for &(tid, pid) in max_bytes_by_tp.keys() {
                if let Some(tm) = cur_meta.topic_by_id(&tid) {
                    rxs.push(
                        inner
                            .purgatory
                            .subscribe_fetch(&TopicPartition::new(&tm.name, pid)),
                    );
                }
            }
            rxs
        };

        let pass = execute_share_fetch_pass(
            inner,
            conn,
            ShareFetchPassParams {
                group_id: &group_id,
                member_id: &member_id,
                max_bytes_by_tp: &max_bytes_by_tp,
                max_records_cap,
                ack_results: &ack_results,
            },
        )
        .await;
        referenced_leaders.extend(pass.referenced_leaders);

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if pass.total_acquired > 0
            || !ack_results.is_empty()
            || !pass.has_waitable
            || remaining.is_zero()
            || wait_rxs.is_empty()
        {
            let cur_meta = inner.metadata_cache.load();
            let node_endpoints = build_share_fetch_node_endpoints(&cur_meta, &referenced_leaders);
            return ShareFetchResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::None.code(),
                acquisition_lock_timeout_ms: lock_timeout_ms,
                responses: pass.responses,
                node_endpoints,
                ..Default::default()
            };
        }

        let _ = Purgatory::wait_any_changed_with_timeout(&mut wait_rxs, remaining).await;
    }
}

async fn execute_share_fetch_pass(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    params: ShareFetchPassParams<'_>,
) -> ShareFetchPassOutput {
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();
    let mut by_topic: BTreeMap<Uuid, Vec<ShareFetchPartData>> = BTreeMap::new();
    let mut total_acquired = 0usize;
    let mut has_waitable = false;
    let mut referenced_leaders = BTreeSet::new();

    for (&(topic_id, pid), &part_max_bytes) in params.max_bytes_by_tp {
        let ack_ec = params
            .ack_results
            .get(&(topic_id, pid))
            .copied()
            .unwrap_or(ErrorCode::None);
        let Some(tmeta) = meta.topic_by_id(&topic_id) else {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(share_fetch_part_err(pid, ErrorCode::UnknownTopicId, ack_ec));
            continue;
        };
        if !authorize_topic(inner, conn, &meta, &tmeta.name, OP_READ) {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(share_fetch_part_err(
                    pid,
                    ErrorCode::TopicAuthorizationFailed,
                    ack_ec,
                ));
            continue;
        }
        let Some(pmeta) = tmeta.partitions.get(&pid) else {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(share_fetch_part_err(
                    pid,
                    ErrorCode::UnknownTopicOrPartition,
                    ack_ec,
                ));
            continue;
        };
        if pmeta.leader != inner.config.node_id {
            if pmeta.leader >= 0 {
                referenced_leaders.insert(pmeta.leader);
            }
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    current_leader: FetchLeader {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    ..share_fetch_part_err(pid, ErrorCode::NotLeaderOrFollower, ack_ec)
                });
            continue;
        }

        let tp = TopicPartition::new(&tmeta.name, pid);
        has_waitable = true;

        if part_max_bytes <= 0 {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(share_fetch_part_err(pid, ErrorCode::None, ack_ec));
            continue;
        }

        let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(tmeta.topic_id)) else {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(share_fetch_part_err(
                    pid,
                    ErrorCode::KafkaStorageError,
                    ack_ec,
                ));
            continue;
        };

        let (log_start, hw) = {
            let log = log_arc.read();
            (log.log_start_offset(), log.high_watermark())
        };
        // Honor client max_records (v1) or heuristic byte cap (v0) so concurrent consumers share fairly
        let max_records = params
            .max_records_cap
            .unwrap_or_else(|| ((part_max_bytes as usize) / 256).clamp(1, 32));
        let mut ranges = inner.share_coordinator.write().acquire_records(
            params.group_id,
            params.member_id,
            &tp,
            log_start,
            hw,
            max_records,
            now_ms,
        );

        let records_bytes = if ranges.is_empty() {
            Some(Bytes::new())
        } else {
            let read_res = {
                let log = log_arc.read();
                read_acquired_records(&log, &ranges, part_max_bytes as usize)
            };
            match read_res {
                Some(bytes) => {
                    total_acquired += ranges.len();
                    let persist_ec =
                        persist_share_partition_state(inner, params.group_id, &tp).await;
                    if persist_ec != ErrorCode::None {
                        tracing::warn!(
                            group_id = %params.group_id,
                            partition = %tp,
                            error = %persist_ec,
                            "failed to persist acquired share partition state to Raft"
                        );
                    }
                    Some(bytes)
                }
                None => {
                    // Release acquired locks immediately if storage read yielded no records
                    inner
                        .share_coordinator
                        .write()
                        .release_partition_member_locks(params.group_id, params.member_id, &tp);
                    ranges.clear();
                    Some(Bytes::new())
                }
            }
        };

        let acquired_records = ranges
            .into_iter()
            .map(|r| AcquiredRecords {
                first_offset: r.first_offset,
                last_offset: r.last_offset,
                delivery_count: r.delivery_count,
                ..Default::default()
            })
            .collect();

        by_topic
            .entry(topic_id)
            .or_default()
            .push(ShareFetchPartData {
                partition_index: pid,
                error_code: ErrorCode::None.code(),
                acknowledge_error_code: ack_ec.code(),
                records: records_bytes,
                acquired_records,
                ..Default::default()
            });
    }

    let responses = by_topic
        .into_iter()
        .map(|(topic_id, partitions)| ShareFetchableTopicResponse {
            topic_id,
            partitions,
            ..Default::default()
        })
        .collect();
    ShareFetchPassOutput {
        responses,
        total_acquired,
        has_waitable,
        referenced_leaders,
    }
}

/// Reads and packs only the exact acquired offsets into clean RecordBatch v2 frames.
fn read_acquired_records(
    log: &PartitionLog,
    ranges: &[AcquiredRange],
    budget_bytes: usize,
) -> Option<Bytes> {
    let min_off = ranges.iter().map(|r| r.first_offset).min()?;
    let max_off = ranges.iter().map(|r| r.last_offset).max()?;
    let mut wanted: BTreeSet<Offset> = BTreeSet::new();
    for r in ranges {
        for off in r.first_offset..=r.last_offset {
            wanted.insert(off);
        }
    }

    let fr = log
        .read(min_off, budget_bytes.max(1024 * 1024), true, false)
        .ok()?;
    let mut out = BytesMut::new();
    for (hdr, frame) in &fr.batches {
        if hdr.base_offset > max_off {
            break;
        }
        if hdr.last_offset() < min_off || hdr.is_control() {
            continue;
        }
        // Fast path: every offset in this batch is owned by this consumer
        let all_in_range = (hdr.base_offset..=hdr.last_offset()).all(|o| wanted.contains(&o));
        if all_in_range {
            out.extend_from_slice(frame);
            continue;
        }
        // Selective re-pack for sub-batch concurrent queue delivery
        if let Ok((bhdr, recs)) = decode_batch_records(frame) {
            let is_append_time = bhdr.is_log_append_time();
            for rec in recs {
                let abs_off = bhdr.base_offset.saturating_add(i64::from(rec.offset_delta));
                if wanted.contains(&abs_off) {
                    let abs_ts = if is_append_time {
                        bhdr.max_timestamp
                    } else {
                        bhdr.base_timestamp.saturating_add(rec.timestamp_delta)
                    };
                    let mut b = RecordBatchBuilder::new(abs_off, abs_ts);
                    b.partition_leader_epoch = bhdr.partition_leader_epoch;
                    b.is_log_append_time = is_append_time;
                    b.push_full_record(Record {
                        offset_delta: 0,
                        timestamp_delta: 0,
                        key: rec.key,
                        value: rec.value,
                        headers: rec.headers,
                    });
                    if let Ok(packed) = b.build() {
                        out.extend_from_slice(&packed);
                    }
                }
            }
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(out.freeze())
    }
}

pub async fn handle_share_acknowledge(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: ShareAcknowledgeRequest,
) -> ShareAcknowledgeResponse {
    inner.sync_coordinators_if_needed();
    let group_id = req.group_id.unwrap_or_default();
    let member_id = req.member_id.unwrap_or_default();
    if group_id.is_empty() || member_id.is_empty() {
        return ShareAcknowledgeResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some("ShareAcknowledge requires group_id and member_id".into()),
            ..Default::default()
        };
    }

    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &group_id, OP_READ) {
        return ShareAcknowledgeResponse {
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to acknowledge share group records".into()),
            ..Default::default()
        };
    }

    let lock_timeout_ms = inner.share_coordinator.read().record_lock_duration_ms() as i32;
    let now_ms = inner.clock.now_ms();

    // Validate session epoch BEFORE applying any ACK mutations so stale/fenced epochs
    // can never mutate acquired record state.
    let closing_session = req.share_session_epoch == -1;
    if !closing_session
        && let Err(ec) = inner.share_coordinator.write().validate_session_at(
            &group_id,
            &member_id,
            req.share_session_epoch,
            &[],
            &[],
            now_ms,
        )
    {
        return ShareAcknowledgeResponse {
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            ..Default::default()
        };
    }

    let mut topic_resps = Vec::with_capacity(req.topics.len());
    let mut referenced_leaders: BTreeSet<i32> = BTreeSet::new();

    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let topic_read_ok =
            tmeta.is_some_and(|tm| authorize_topic(inner, conn, &meta, &tm.name, OP_READ));
        let mut part_resps = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let Some(tm) = tmeta else {
                part_resps.push(AckPartData {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    ..Default::default()
                });
                continue;
            };
            if !topic_read_ok {
                part_resps.push(AckPartData {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
                    error_message: Some("not authorized to read/acknowledge topic".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(pmeta) = tm.partitions.get(&p.partition_index) else {
                part_resps.push(AckPartData {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
                if pmeta.leader >= 0 {
                    referenced_leaders.insert(pmeta.leader);
                }
                part_resps.push(AckPartData {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    current_leader: AckLeader {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    ..Default::default()
                });
                continue;
            }
            let bad_renew = api_version >= 2
                && !req.is_renew_ack
                && p.acknowledgement_batches
                    .iter()
                    .any(|b| b.acknowledge_types.contains(&4));
            if bad_renew {
                part_resps.push(AckPartData {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::InvalidRequest.code(),
                    error_message: Some("Renew ack requires is_renew_ack=true on v2+".into()),
                    ..Default::default()
                });
                continue;
            }
            let tp = TopicPartition::new(&tm.name, p.partition_index);
            let batches: Vec<ShareAckBatch> = p
                .acknowledgement_batches
                .into_iter()
                .map(|b| ShareAckBatch {
                    first_offset: b.first_offset,
                    last_offset: b.last_offset,
                    ack_types: b.acknowledge_types,
                })
                .collect();
            let mut ec = inner
                .share_coordinator
                .write()
                .acknowledge(&group_id, &member_id, &tp, &batches, now_ms);
            if ec == ErrorCode::None {
                let persist_ec = persist_share_partition_state(inner, &group_id, &tp).await;
                if persist_ec != ErrorCode::None {
                    ec = persist_ec;
                }
            }
            part_resps.push(AckPartData {
                partition_index: p.partition_index,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        topic_resps.push(ShareAcknowledgeTopicResponse {
            topic_id: t.topic_id,
            partitions: part_resps,
            ..Default::default()
        });
    }

    if closing_session
        && let Err(ec) = inner.share_coordinator.write().validate_session_at(
            &group_id,
            &member_id,
            req.share_session_epoch,
            &[],
            &[],
            now_ms,
        )
    {
        return ShareAcknowledgeResponse {
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            responses: topic_resps,
            ..Default::default()
        };
    }

    let node_endpoints = build_share_ack_node_endpoints(&meta, &referenced_leaders);
    ShareAcknowledgeResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        acquisition_lock_timeout_ms: lock_timeout_ms,
        responses: topic_resps,
        node_endpoints,
        ..Default::default()
    }
}
