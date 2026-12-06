use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rk_common::{ErrorCode, Offset, TopicPartition};
use rk_coordinator::{AcquiredRange, ShareAckBatch, ShareHeartbeatInput};
use rk_metadata::MetadataCommand;
use rk_protocol::messages::alter_share_group_offsets_request::AlterShareGroupOffsetsRequest;
use rk_protocol::messages::alter_share_group_offsets_response::{
    AlterShareGroupOffsetsResponse, AlterShareGroupOffsetsResponsePartition,
    AlterShareGroupOffsetsResponseTopic,
};
use rk_protocol::messages::delete_share_group_offsets_request::DeleteShareGroupOffsetsRequest;
use rk_protocol::messages::delete_share_group_offsets_response::{
    DeleteShareGroupOffsetsResponse, DeleteShareGroupOffsetsResponseTopic,
};
use rk_protocol::messages::delete_share_group_state_request::DeleteShareGroupStateRequest;
use rk_protocol::messages::delete_share_group_state_response::{
    DeleteShareGroupStateResponse, DeleteStateResult, PartitionResult as DeleteSharePartResult,
};
use rk_protocol::messages::describe_share_group_offsets_request::DescribeShareGroupOffsetsRequest;
use rk_protocol::messages::describe_share_group_offsets_response::{
    DescribeShareGroupOffsetsResponse, DescribeShareGroupOffsetsResponseGroup,
    DescribeShareGroupOffsetsResponsePartition, DescribeShareGroupOffsetsResponseTopic,
};
use rk_protocol::messages::initialize_share_group_state_request::InitializeShareGroupStateRequest;
use rk_protocol::messages::initialize_share_group_state_response::{
    InitializeShareGroupStateResponse, InitializeStateResult,
    PartitionResult as InitSharePartResult,
};
use rk_protocol::messages::read_share_group_state_request::ReadShareGroupStateRequest;
use rk_protocol::messages::read_share_group_state_response::{
    PartitionResult as ReadSharePartResult, ReadShareGroupStateResponse, ReadStateResult,
    StateBatch as ReadStateBatch,
};
use rk_protocol::messages::read_share_group_state_summary_request::ReadShareGroupStateSummaryRequest;
use rk_protocol::messages::read_share_group_state_summary_response::{
    PartitionResult as SummarySharePartResult, ReadShareGroupStateSummaryResponse,
    ReadStateSummaryResult,
};
use rk_protocol::messages::share_acknowledge_request::ShareAcknowledgeRequest;
use rk_protocol::messages::share_acknowledge_response::{
    LeaderIdAndEpoch as AckLeader, PartitionData as AckPartData, ShareAcknowledgeResponse,
    ShareAcknowledgeTopicResponse,
};
use rk_protocol::messages::share_fetch_request::ShareFetchRequest;
use rk_protocol::messages::share_fetch_response::{
    AcquiredRecords, LeaderIdAndEpoch as FetchLeader, PartitionData as ShareFetchPartData,
    ShareFetchResponse, ShareFetchableTopicResponse,
};
use rk_protocol::messages::share_group_describe_request::ShareGroupDescribeRequest;
use rk_protocol::messages::share_group_describe_response::{
    Assignment as DescAssignment, DescribedGroup, Member as DescMember, ShareGroupDescribeResponse,
    TopicPartitions as DescTopicPartitions,
};
use rk_protocol::messages::share_group_heartbeat_request::ShareGroupHeartbeatRequest;
use rk_protocol::messages::share_group_heartbeat_response::{
    Assignment as HbAssignment, ShareGroupHeartbeatResponse, TopicPartitions as HbTopicPartitions,
};
use rk_protocol::messages::write_share_group_state_request::WriteShareGroupStateRequest;
use rk_protocol::messages::write_share_group_state_response::{
    PartitionResult as WriteSharePartResult, WriteShareGroupStateResponse, WriteStateResult,
};
use rk_protocol::{Record, RecordBatchBuilder, decode_batch_records};
use rk_security::{
    OP_ALTER, OP_CLUSTER_ACTION, OP_DELETE, OP_DESCRIBE, OP_READ, RESOURCE_CLUSTER, RESOURCE_GROUP,
    RESOURCE_TOPIC,
};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::purgatory::Purgatory;

async fn persist_share_partition_state(
    inner: &Arc<BrokerInner>,
    group_id: &str,
    tp: &TopicPartition,
) -> ErrorCode {
    let Some(state) = inner
        .share_coordinator
        .read()
        .export_partition_state(group_id, tp)
    else {
        return ErrorCode::None;
    };
    match inner
        .raft
        .propose(MetadataCommand::UpsertSharePartitionState {
            group_id: group_id.to_string(),
            topic: tp.topic.clone(),
            partition: tp.partition,
            state,
        })
        .await
    {
        Ok(_) => ErrorCode::None,
        Err(_) => ErrorCode::CoordinatorNotAvailable,
    }
}

pub fn handle_share_group_heartbeat(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    client_id: Option<&str>,
    req: ShareGroupHeartbeatRequest,
) -> ShareGroupHeartbeatResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_READ,
        &meta.acls,
    ) {
        return ShareGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to access share group".into()),
            ..Default::default()
        };
    }
    let now_ms = inner.clock.now_ms();
    let out = inner.share_coordinator.write().heartbeat(
        ShareHeartbeatInput {
            group_id: req.group_id,
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            rack_id: req.rack_id,
            subscribed_topic_names: req.subscribed_topic_names,
            client_id: client_id.unwrap_or("").to_string(),
            client_host: conn.peer_host.clone(),
            now_ms,
        },
        &meta,
    );
    let assignment = out.assignment.map(|map| HbAssignment {
        topic_partitions: map
            .into_iter()
            .map(|(topic_id, partitions)| HbTopicPartitions {
                topic_id,
                partitions,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: out.error_code.code(),
        error_message: if out.error_code == ErrorCode::None {
            None
        } else {
            Some(out.error_code.to_string())
        },
        member_id: out.member_id,
        member_epoch: out.member_epoch,
        heartbeat_interval_ms: out.heartbeat_interval_ms,
        assignment,
        ..Default::default()
    }
}

pub fn handle_share_group_describe(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ShareGroupDescribeRequest,
) -> ShareGroupDescribeResponse {
    let meta = inner.metadata_cache.load();
    let sc = inner.share_coordinator.read();
    let mut groups = Vec::with_capacity(req.group_ids.len());
    for gid in req.group_ids {
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_GROUP,
            &gid,
            OP_DESCRIBE,
            &meta.acls,
        ) {
            groups.push(DescribedGroup {
                error_code: ErrorCode::GroupAuthorizationFailed.code(),
                error_message: Some("not authorized to describe share group".into()),
                group_id: gid,
                authorized_operations: i32::MIN,
                ..Default::default()
            });
            continue;
        }
        if let Some(g) = sc.describe_group(&gid) {
            let members = g
                .members
                .values()
                .map(|m| DescMember {
                    member_id: m.member_id.clone(),
                    rack_id: m.rack_id.clone(),
                    member_epoch: m.member_epoch,
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    subscribed_topic_names: m.subscribed_topics.iter().cloned().collect(),
                    assignment: DescAssignment {
                        topic_partitions: m
                            .assigned
                            .iter()
                            .map(|(tid, parts)| DescTopicPartitions {
                                topic_id: *tid,
                                topic_name: meta
                                    .topic_by_id(tid)
                                    .map(|t| t.name.clone())
                                    .unwrap_or_default(),
                                partitions: parts.clone(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .collect();
            groups.push(DescribedGroup {
                error_code: ErrorCode::None.code(),
                error_message: None,
                group_id: g.group_id.clone(),
                group_state: g.state_str().to_string(),
                group_epoch: g.group_epoch,
                assignment_epoch: g.assignment_epoch,
                assignor_name: "simple".to_string(),
                members,
                authorized_operations: i32::MIN,
                ..Default::default()
            });
        } else {
            groups.push(DescribedGroup {
                error_code: ErrorCode::GroupIdNotFound.code(),
                error_message: Some(format!("share group '{gid}' not found")),
                group_id: gid,
                group_state: "Dead".into(),
                authorized_operations: i32::MIN,
                ..Default::default()
            });
        }
    }
    ShareGroupDescribeResponse {
        throttle_time_ms: 0,
        groups,
        ..Default::default()
    }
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &group_id,
        OP_READ,
        &meta.acls,
    ) {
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

    let session_parts = match inner.share_coordinator.write().validate_session(
        &group_id,
        &member_id,
        req.share_session_epoch,
        &add_parts,
        &forget_parts,
    ) {
        Ok(p) => p,
        Err(ec) => {
            return ShareFetchResponse {
                error_code: ec.code(),
                error_message: Some(ec.to_string()),
                ..Default::default()
            };
        }
    };

    // Closing session (-1) returns immediately after releasing locks & processing piggyback ACKs
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();
    let mut ack_results: BTreeMap<(uuid::Uuid, i32), ErrorCode> = BTreeMap::new();
    let mut acked_tps: Vec<TopicPartition> = Vec::new();
    for t in &req.topics {
        let topic_name = meta.topic_by_id(&t.topic_id).map(|tm| tm.name.clone());
        for p in &t.partitions {
            if !p.acknowledgement_batches.is_empty() {
                let ec = if let Some(ref tname) = topic_name {
                    let tp = TopicPartition::new(tname, p.partition_index);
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
                } else {
                    ErrorCode::UnknownTopicId
                };
                ack_results.insert((t.topic_id, p.partition_index), ec);
            }
        }
    }
    for tp in acked_tps {
        let _ = persist_share_partition_state(inner, &group_id, &tp).await;
    }

    if req.share_session_epoch == -1 {
        return ShareFetchResponse {
            error_code: ErrorCode::None.code(),
            acquisition_lock_timeout_ms: 30_000,
            ..Default::default()
        };
    }

    // Build per-partition byte budget: v0 uses FetchPartition.partition_max_bytes;
    // v1 (Kafka 4.1 GA) uses request-level max_bytes + max_records (0 = ack-only).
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

    let mut max_bytes_by_tp: BTreeMap<(uuid::Uuid, i32), i32> = BTreeMap::new();
    for &key in &session_parts {
        max_bytes_by_tp.insert(key, req_max_bytes);
    }
    for t in &req.topics {
        for p in &t.partitions {
            let budget = if api_version >= 1 {
                if max_records_cap == Some(0) { 0 } else { req_max_bytes }
            } else {
                p.partition_max_bytes
            };
            max_bytes_by_tp.insert((t.topic_id, p.partition_index), budget);
        }
    }

    let max_wait = Duration::from_millis(req.max_wait_ms.clamp(0, 5_000) as u64);
    let deadline = tokio::time::Instant::now() + max_wait;

    loop {
        let (responses, total_acquired, first_wait_tp) = execute_share_fetch_pass(
            inner,
            conn,
            &group_id,
            &member_id,
            &max_bytes_by_tp,
            max_records_cap,
            &ack_results,
        )
        .await;

        if total_acquired > 0 || !ack_results.is_empty() || tokio::time::Instant::now() >= deadline {
            return ShareFetchResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::None.code(),
                acquisition_lock_timeout_ms: 30_000,
                responses,
                ..Default::default()
            };
        }

        let Some(wait_tp) = first_wait_tp else {
            return ShareFetchResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::None.code(),
                acquisition_lock_timeout_ms: 30_000,
                responses,
                ..Default::default()
            };
        };
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return ShareFetchResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::None.code(),
                acquisition_lock_timeout_ms: 30_000,
                responses,
                ..Default::default()
            };
        }
        let notifier = inner.purgatory.fetch_notifier(&wait_tp);
        let _ = Purgatory::wait_with_timeout(notifier, remaining).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_share_fetch_pass(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    group_id: &str,
    member_id: &str,
    max_bytes_by_tp: &BTreeMap<(uuid::Uuid, i32), i32>,
    max_records_cap: Option<usize>,
    ack_results: &BTreeMap<(uuid::Uuid, i32), ErrorCode>,
) -> (Vec<ShareFetchableTopicResponse>, usize, Option<TopicPartition>) {
    let meta = inner.metadata_cache.load();
    let now_ms = inner.clock.now_ms();
    let mut by_topic: BTreeMap<uuid::Uuid, Vec<ShareFetchPartData>> = BTreeMap::new();
    let mut total_acquired = 0usize;
    let mut first_wait_tp = None;

    for (&(topic_id, pid), &part_max_bytes) in max_bytes_by_tp {
        let ack_ec = ack_results
            .get(&(topic_id, pid))
            .copied()
            .unwrap_or(ErrorCode::None);
        let Some(tmeta) = meta.topic_by_id(&topic_id) else {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    partition_index: pid,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    acknowledge_error_code: ack_ec.code(),
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
            continue;
        };
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &tmeta.name,
            OP_READ,
            &meta.acls,
        ) {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    partition_index: pid,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
                    acknowledge_error_code: ack_ec.code(),
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
            continue;
        }
        let Some(pmeta) = tmeta.partitions.get(&pid) else {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    partition_index: pid,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    acknowledge_error_code: ack_ec.code(),
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
            continue;
        };
        if pmeta.leader != inner.config.node_id {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    partition_index: pid,
                    error_code: ErrorCode::NotLeaderOrFollower.code(),
                    acknowledge_error_code: ack_ec.code(),
                    current_leader: FetchLeader {
                        leader_id: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        ..Default::default()
                    },
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
            continue;
        }

        let tp = TopicPartition::new(&tmeta.name, pid);
        if first_wait_tp.is_none() {
            first_wait_tp = Some(tp.clone());
        }

        if part_max_bytes <= 0 {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    partition_index: pid,
                    error_code: ErrorCode::None.code(),
                    acknowledge_error_code: ack_ec.code(),
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
            continue;
        }

        let Ok(log_arc) = inner.get_or_create_topic_partition(&tp, Some(tmeta.topic_id)) else {
            by_topic
                .entry(topic_id)
                .or_default()
                .push(ShareFetchPartData {
                    partition_index: pid,
                    error_code: ErrorCode::KafkaStorageError.code(),
                    acknowledge_error_code: ack_ec.code(),
                    records: Some(Bytes::new()),
                    ..Default::default()
                });
            continue;
        };

        let (log_start, hw) = {
            let log = log_arc.read();
            (log.log_start_offset(), log.high_watermark())
        };
        // Honor client max_records (v1) or heuristic byte cap (v0) so concurrent consumers share fairly
        let max_records = max_records_cap.unwrap_or_else(|| ((part_max_bytes as usize) / 256).clamp(1, 32));
        let ranges = inner.share_coordinator.write().acquire_records(
            group_id,
            member_id,
            &tp,
            log_start,
            hw,
            max_records,
            now_ms,
        );

        let records_bytes = if ranges.is_empty() {
            Some(Bytes::new())
        } else {
            total_acquired += ranges.len();
            let _ = persist_share_partition_state(inner, group_id, &tp).await;
            Some(
                read_acquired_records(&log_arc.read(), &ranges, part_max_bytes as usize)
                    .unwrap_or_default(),
            )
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
    (responses, total_acquired, first_wait_tp)
}

/// Reads and packs only the exact acquired offsets into clean RecordBatch v2 frames.
fn read_acquired_records(
    log: &rk_storage::PartitionLog,
    ranges: &[AcquiredRange],
    budget_bytes: usize,
) -> Option<bytes::Bytes> {
    let min_off = ranges.iter().map(|r| r.first_offset).min()?;
    let max_off = ranges.iter().map(|r| r.last_offset).max()?;
    let mut wanted: BTreeSet<Offset> = BTreeSet::new();
    for r in ranges {
        for off in r.first_offset..=r.last_offset {
            wanted.insert(off);
        }
    }

    let fr = log.read(min_off, budget_bytes.max(1024 * 1024), true, false).ok()?;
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
            for rec in recs {
                let abs_off = bhdr.base_offset + i64::from(rec.offset_delta);
                if wanted.contains(&abs_off) {
                    let abs_ts = bhdr.base_timestamp + rec.timestamp_delta;
                    let mut b = RecordBatchBuilder::new(abs_off, abs_ts);
                    b.partition_leader_epoch = bhdr.partition_leader_epoch;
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
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &group_id,
        OP_READ,
        &meta.acls,
    ) {
        return ShareAcknowledgeResponse {
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to acknowledge share group records".into()),
            ..Default::default()
        };
    }

    // Validate session epoch BEFORE applying any ACK mutations so stale/fenced epochs
    // can never mutate acquired record state.
    let closing_session = req.share_session_epoch == -1;
    if !closing_session
        && let Err(ec) = inner.share_coordinator.write().validate_session(
            &group_id,
            &member_id,
            req.share_session_epoch,
            &[],
            &[],
        )
    {
        return ShareAcknowledgeResponse {
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            ..Default::default()
        };
    }

    let now_ms = inner.clock.now_ms();
    let mut topic_resps = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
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
            let Some(pmeta) = tm.partitions.get(&p.partition_index) else {
                part_resps.push(AckPartData {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    ..Default::default()
                });
                continue;
            };
            if pmeta.leader != inner.config.node_id {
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
                error_message: if ec == ErrorCode::None {
                    None
                } else {
                    Some(ec.to_string())
                },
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
        && let Err(ec) = inner.share_coordinator.write().validate_session(
            &group_id,
            &member_id,
            req.share_session_epoch,
            &[],
            &[],
        )
    {
        return ShareAcknowledgeResponse {
            error_code: ec.code(),
            error_message: Some(ec.to_string()),
            responses: topic_resps,
            ..Default::default()
        };
    }

    ShareAcknowledgeResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        acquisition_lock_timeout_ms: 30_000,
        responses: topic_resps,
        ..Default::default()
    }
}

pub async fn handle_initialize_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: InitializeShareGroupStateRequest,
) -> InitializeShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CLUSTER_ACTION,
        &meta.acls,
    );
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !allowed {
                partitions.push(InitSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                    error_message: Some("not authorized for InitializeShareGroupState".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(tm) = tmeta else {
                partitions.push(InitSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    error_message: Some("unknown topic_id".into()),
                    ..Default::default()
                });
                continue;
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let mut ec = inner.share_coordinator.write().initialize_partition_state(
                &req.group_id,
                &tp,
                p.state_epoch,
                p.start_offset,
            );
            if ec == ErrorCode::None {
                ec = persist_share_partition_state(inner, &req.group_id, &tp).await;
            }
            partitions.push(InitSharePartResult {
                partition: p.partition,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        results.push(InitializeStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    InitializeShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub fn handle_read_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ReadShareGroupStateRequest,
) -> ReadShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CLUSTER_ACTION,
        &meta.acls,
    );
    let sc = inner.share_coordinator.read();
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !allowed {
                partitions.push(ReadSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                    error_message: Some("not authorized for ReadShareGroupState".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(tm) = tmeta else {
                partitions.push(ReadSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    error_message: Some("unknown topic_id".into()),
                    ..Default::default()
                });
                continue;
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let leader_epoch = tm
                .partitions
                .get(&p.partition)
                .map_or(p.leader_epoch, |pm| pm.leader_epoch);
            let (state_epoch, start_offset, batches) = match sc.export_state_batches(&req.group_id, &tp) {
                Some((se, so, _, b)) => (se, so, b),
                None => (0, -1, Vec::new()),
            };
            partitions.push(ReadSharePartResult {
                partition: p.partition,
                error_code: ErrorCode::None.code(),
                error_message: None,
                state_epoch,
                start_offset,
                state_batches: batches
                    .into_iter()
                    .map(|(first_offset, last_offset, delivery_state, delivery_count)| {
                        ReadStateBatch {
                            first_offset,
                            last_offset,
                            delivery_state,
                            delivery_count,
                            ..Default::default()
                        }
                    })
                    .collect(),
                ..Default::default()
            });
            let _ = leader_epoch;
        }
        results.push(ReadStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    ReadShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub async fn handle_write_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: WriteShareGroupStateRequest,
) -> WriteShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CLUSTER_ACTION,
        &meta.acls,
    );
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !allowed {
                partitions.push(WriteSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                    error_message: Some("not authorized for WriteShareGroupState".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(tm) = tmeta else {
                partitions.push(WriteSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    error_message: Some("unknown topic_id".into()),
                    ..Default::default()
                });
                continue;
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let batches: Vec<(Offset, Offset, i8, i16)> = p
                .state_batches
                .into_iter()
                .map(|b| (b.first_offset, b.last_offset, b.delivery_state, b.delivery_count))
                .collect();
            let mut ec = inner.share_coordinator.write().write_partition_state(
                &req.group_id,
                &tp,
                p.state_epoch,
                p.start_offset,
                p.delivery_complete_count,
                &batches,
            );
            if ec == ErrorCode::None {
                ec = persist_share_partition_state(inner, &req.group_id, &tp).await;
            }
            partitions.push(WriteSharePartResult {
                partition: p.partition,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        results.push(WriteStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    WriteShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub async fn handle_delete_share_group_state(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteShareGroupStateRequest,
) -> DeleteShareGroupStateResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CLUSTER_ACTION,
        &meta.acls,
    );
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !allowed {
                partitions.push(DeleteSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                    error_message: Some("not authorized for DeleteShareGroupState".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(tm) = tmeta else {
                partitions.push(DeleteSharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    error_message: Some("unknown topic_id".into()),
                    ..Default::default()
                });
                continue;
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            inner
                .share_coordinator
                .write()
                .delete_partition_state(&req.group_id, &tp);
            let ec = match inner
                .raft
                .propose(MetadataCommand::DeleteSharePartitionState {
                    group_id: req.group_id.clone(),
                    topic: tm.name.clone(),
                    partition: p.partition,
                })
                .await
            {
                Ok(_) => ErrorCode::None,
                Err(_) => ErrorCode::CoordinatorNotAvailable,
            };
            partitions.push(DeleteSharePartResult {
                partition: p.partition,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        results.push(DeleteStateResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    DeleteShareGroupStateResponse {
        results,
        ..Default::default()
    }
}

pub fn handle_read_share_group_state_summary(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ReadShareGroupStateSummaryRequest,
) -> ReadShareGroupStateSummaryResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let allowed = inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        "kafka-cluster",
        OP_CLUSTER_ACTION,
        &meta.acls,
    );
    let sc = inner.share_coordinator.read();
    let mut results = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tmeta = meta.topic_by_id(&t.topic_id);
        let mut partitions = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !allowed {
                partitions.push(SummarySharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                    error_message: Some("not authorized for ReadShareGroupStateSummary".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(tm) = tmeta else {
                partitions.push(SummarySharePartResult {
                    partition: p.partition,
                    error_code: ErrorCode::UnknownTopicId.code(),
                    error_message: Some("unknown topic_id".into()),
                    ..Default::default()
                });
                continue;
            };
            let tp = TopicPartition::new(&tm.name, p.partition);
            let leader_epoch = tm
                .partitions
                .get(&p.partition)
                .map_or(p.leader_epoch, |pm| pm.leader_epoch);
            let (state_epoch, start_offset, delivery_complete_count) =
                match sc.read_partition_state(&req.group_id, &tp) {
                    Some(st) => (st.state_epoch, st.start_offset, st.delivery_complete_count),
                    None => (0, -1, -1),
                };
            partitions.push(SummarySharePartResult {
                partition: p.partition,
                error_code: ErrorCode::None.code(),
                error_message: None,
                state_epoch,
                leader_epoch,
                start_offset,
                delivery_complete_count,
                ..Default::default()
            });
        }
        results.push(ReadStateSummaryResult {
            topic_id: t.topic_id,
            partitions,
            ..Default::default()
        });
    }
    ReadShareGroupStateSummaryResponse {
        results,
        ..Default::default()
    }
}

pub fn handle_describe_share_group_offsets(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeShareGroupOffsetsRequest,
) -> DescribeShareGroupOffsetsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let sc = inner.share_coordinator.read();
    let mut groups = Vec::with_capacity(req.groups.len());

    for g in req.groups {
        if !inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_GROUP,
            &g.group_id,
            OP_DESCRIBE,
            &meta.acls,
        ) {
            groups.push(DescribeShareGroupOffsetsResponseGroup {
                group_id: g.group_id,
                error_code: ErrorCode::GroupAuthorizationFailed.code(),
                error_message: Some("not authorized to describe share group offsets".into()),
                ..Default::default()
            });
            continue;
        }

        // If `topics` is None, enumerate all topics currently tracked by this share group.
        let requested_topics: Vec<(String, Vec<i32>)> = match g.topics {
            Some(ts) => ts
                .into_iter()
                .map(|t| (t.topic_name, t.partitions))
                .collect(),
            None => {
                let mut grouped: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                for (tp, _) in sc.list_group_partitions(&g.group_id) {
                    grouped.entry(tp.topic).or_default().push(tp.partition);
                }
                grouped.into_iter().collect()
            }
        };

        let mut resp_topics = Vec::with_capacity(requested_topics.len());
        for (tname, pids) in requested_topics {
            let topic_ok = inner.authorizer.is_allowed(
                &conn.principal,
                &conn.peer_host,
                RESOURCE_TOPIC,
                &tname,
                OP_DESCRIBE,
                &meta.acls,
            );
            let tmeta = meta.topics.get(&tname);
            let topic_id = tmeta.map_or(uuid::Uuid::nil(), |tm| tm.topic_id);
            let mut resp_parts = Vec::with_capacity(pids.len());
            for pid in pids {
                if !topic_ok {
                    resp_parts.push(DescribeShareGroupOffsetsResponsePartition {
                        partition_index: pid,
                        start_offset: -1,
                        leader_epoch: -1,
                        lag: -1,
                        error_code: ErrorCode::TopicAuthorizationFailed.code(),
                        error_message: Some("not authorized to describe topic".into()),
                        ..Default::default()
                    });
                    continue;
                }
                let Some(tm) = tmeta else {
                    resp_parts.push(DescribeShareGroupOffsetsResponsePartition {
                        partition_index: pid,
                        start_offset: -1,
                        leader_epoch: -1,
                        lag: -1,
                        error_code: ErrorCode::UnknownTopicOrPartition.code(),
                        error_message: Some(format!("unknown topic '{tname}'")),
                        ..Default::default()
                    });
                    continue;
                };
                let Some(pm) = tm.partitions.get(&pid) else {
                    resp_parts.push(DescribeShareGroupOffsetsResponsePartition {
                        partition_index: pid,
                        start_offset: -1,
                        leader_epoch: -1,
                        lag: -1,
                        error_code: ErrorCode::UnknownTopicOrPartition.code(),
                        error_message: Some(format!("unknown partition {tname}-{pid}")),
                        ..Default::default()
                    });
                    continue;
                };
                let tp = TopicPartition::new(&tname, pid);
                let (start_offset, lag) = match sc.read_partition_state(&g.group_id, &tp) {
                    Some(st) => {
                        let hw = inner
                            .storage
                            .get_partition(&tp)
                            .map_or(st.start_offset, |l| l.read().high_watermark());
                        let completed_above = st
                            .records
                            .values()
                            .filter(|r| {
                                matches!(
                                    r,
                                    rk_coordinator::ShareRecordState::Acknowledged
                                        | rk_coordinator::ShareRecordState::Archived
                                )
                            })
                            .count() as i64;
                        let lag = (hw - st.start_offset - completed_above).max(0);
                        (st.start_offset, lag)
                    }
                    None => (-1, -1),
                };
                resp_parts.push(DescribeShareGroupOffsetsResponsePartition {
                    partition_index: pid,
                    start_offset,
                    leader_epoch: pm.leader_epoch,
                    lag,
                    error_code: ErrorCode::None.code(),
                    error_message: None,
                    ..Default::default()
                });
            }
            resp_topics.push(DescribeShareGroupOffsetsResponseTopic {
                topic_name: tname,
                topic_id,
                partitions: resp_parts,
                ..Default::default()
            });
        }

        groups.push(DescribeShareGroupOffsetsResponseGroup {
            group_id: g.group_id,
            topics: resp_topics,
            error_code: ErrorCode::None.code(),
            error_message: None,
            ..Default::default()
        });
    }

    DescribeShareGroupOffsetsResponse {
        throttle_time_ms: 0,
        groups,
        ..Default::default()
    }
}

pub async fn handle_alter_share_group_offsets(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterShareGroupOffsetsRequest,
) -> AlterShareGroupOffsetsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_ALTER,
        &meta.acls,
    ) {
        return AlterShareGroupOffsetsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to alter share group offsets".into()),
            ..Default::default()
        };
    }
    if !inner.share_coordinator.read().is_group_empty(&req.group_id) {
        return AlterShareGroupOffsetsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::NonEmptyGroup.code(),
            error_message: Some(format!("share group '{}' is not empty", req.group_id)),
            ..Default::default()
        };
    }

    let mut responses = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let topic_ok = inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &t.topic_name,
            OP_READ,
            &meta.acls,
        );
        let tmeta = meta.topics.get(&t.topic_name);
        let topic_id = tmeta.map_or(uuid::Uuid::nil(), |tm| tm.topic_id);
        let mut resp_parts = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !topic_ok {
                resp_parts.push(AlterShareGroupOffsetsResponsePartition {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::TopicAuthorizationFailed.code(),
                    error_message: Some("not authorized on topic".into()),
                    ..Default::default()
                });
                continue;
            }
            let Some(tm) = tmeta else {
                resp_parts.push(AlterShareGroupOffsetsResponsePartition {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    error_message: Some(format!("unknown topic '{}'", t.topic_name)),
                    ..Default::default()
                });
                continue;
            };
            if !tm.partitions.contains_key(&p.partition_index) {
                resp_parts.push(AlterShareGroupOffsetsResponsePartition {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::UnknownTopicOrPartition.code(),
                    error_message: Some(format!("unknown partition {}", p.partition_index)),
                    ..Default::default()
                });
                continue;
            }
            if p.start_offset < 0 {
                resp_parts.push(AlterShareGroupOffsetsResponsePartition {
                    partition_index: p.partition_index,
                    error_code: ErrorCode::InvalidRequest.code(),
                    error_message: Some("start_offset must be non-negative".into()),
                    ..Default::default()
                });
                continue;
            }
            let tp = TopicPartition::new(&t.topic_name, p.partition_index);
            let next_epoch = inner
                .share_coordinator
                .read()
                .read_partition_state(&req.group_id, &tp)
                .map_or(1, |s| s.state_epoch + 1);
            let mut ec = inner.share_coordinator.write().initialize_partition_state(
                &req.group_id,
                &tp,
                next_epoch,
                p.start_offset,
            );
            if ec == ErrorCode::None {
                ec = persist_share_partition_state(inner, &req.group_id, &tp).await;
            }
            resp_parts.push(AlterShareGroupOffsetsResponsePartition {
                partition_index: p.partition_index,
                error_code: ec.code(),
                error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
                ..Default::default()
            });
        }
        responses.push(AlterShareGroupOffsetsResponseTopic {
            topic_name: t.topic_name,
            topic_id,
            partitions: resp_parts,
            ..Default::default()
        });
    }

    AlterShareGroupOffsetsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        error_message: None,
        responses,
        ..Default::default()
    }
}

pub async fn handle_delete_share_group_offsets(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteShareGroupOffsetsRequest,
) -> DeleteShareGroupOffsetsResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        &req.group_id,
        OP_DELETE,
        &meta.acls,
    ) {
        return DeleteShareGroupOffsetsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            error_message: Some("not authorized to delete share group offsets".into()),
            ..Default::default()
        };
    }
    if !inner.share_coordinator.read().is_group_empty(&req.group_id) {
        return DeleteShareGroupOffsetsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::NonEmptyGroup.code(),
            error_message: Some(format!("share group '{}' is not empty", req.group_id)),
            ..Default::default()
        };
    }

    let mut responses = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let topic_ok = inner.authorizer.is_allowed(
            &conn.principal,
            &conn.peer_host,
            RESOURCE_TOPIC,
            &t.topic_name,
            OP_READ,
            &meta.acls,
        );
        let tmeta = meta.topics.get(&t.topic_name);
        let topic_id = tmeta.map_or(uuid::Uuid::nil(), |tm| tm.topic_id);
        if !topic_ok {
            responses.push(DeleteShareGroupOffsetsResponseTopic {
                topic_name: t.topic_name,
                topic_id,
                error_code: ErrorCode::TopicAuthorizationFailed.code(),
                error_message: Some("not authorized on topic".into()),
                ..Default::default()
            });
            continue;
        }
        if tmeta.is_none() {
            responses.push(DeleteShareGroupOffsetsResponseTopic {
                topic_name: t.topic_name,
                topic_id,
                error_code: ErrorCode::UnknownTopicOrPartition.code(),
                error_message: Some("unknown topic".into()),
                ..Default::default()
            });
            continue;
        }
        let deleted_pids = inner
            .share_coordinator
            .write()
            .delete_topic_states(&req.group_id, &t.topic_name);
        let mut ec = ErrorCode::None;
        for pid in deleted_pids {
            if inner
                .raft
                .propose(MetadataCommand::DeleteSharePartitionState {
                    group_id: req.group_id.clone(),
                    topic: t.topic_name.clone(),
                    partition: pid,
                })
                .await
                .is_err()
            {
                ec = ErrorCode::CoordinatorNotAvailable;
            }
        }
        responses.push(DeleteShareGroupOffsetsResponseTopic {
            topic_name: t.topic_name,
            topic_id,
            error_code: ec.code(),
            error_message: (ec != ErrorCode::None).then(|| ec.to_string()),
            ..Default::default()
        });
    }

    DeleteShareGroupOffsetsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        error_message: None,
        responses,
        ..Default::default()
    }
}
