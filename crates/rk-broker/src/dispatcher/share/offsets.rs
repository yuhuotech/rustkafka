use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::{ErrorCode, Offset, TopicPartition};
use rk_coordinator::ShareRecordState;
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
use rk_protocol::messages::describe_share_group_offsets_request::DescribeShareGroupOffsetsRequest;
use rk_protocol::messages::describe_share_group_offsets_response::{
    DescribeShareGroupOffsetsResponse, DescribeShareGroupOffsetsResponseGroup,
    DescribeShareGroupOffsetsResponsePartition, DescribeShareGroupOffsetsResponseTopic,
};
use rk_security::{OP_ALTER, OP_DELETE, OP_DESCRIBE, OP_READ};
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_group, authorize_topic};

use super::persist_share_partition_state;

fn describe_share_offset_err(
    partition_index: i32,
    code: ErrorCode,
    msg: String,
) -> DescribeShareGroupOffsetsResponsePartition {
    DescribeShareGroupOffsetsResponsePartition {
        partition_index,
        start_offset: -1,
        leader_epoch: -1,
        lag: -1,
        error_code: code.code(),
        error_message: Some(msg),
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
    // Snapshot needed share partition states upfront so we NEVER hold `share_coordinator.read()`
    // while acquiring storage `PartitionLog` locks.
    let mut snapshots: BTreeMap<String, BTreeMap<TopicPartition, (Offset, Vec<Offset>)>> =
        BTreeMap::new();
    {
        let sc = inner.share_coordinator.read();
        for g in &req.groups {
            let entry = snapshots.entry(g.group_id.clone()).or_default();
            for (tp, st) in sc.list_group_partitions(&g.group_id) {
                let completed_offs: Vec<Offset> = st
                    .records
                    .iter()
                    .filter_map(|(&off, r)| {
                        matches!(
                            r,
                            ShareRecordState::Acknowledged | ShareRecordState::Archived
                        )
                        .then_some(off)
                    })
                    .collect();
                entry.insert(tp, (st.start_offset, completed_offs));
            }
        }
    }
    let mut groups = Vec::with_capacity(req.groups.len());

    for g in req.groups {
        if !authorize_group(inner, conn, &meta, &g.group_id, OP_DESCRIBE) {
            groups.push(DescribeShareGroupOffsetsResponseGroup {
                group_id: g.group_id,
                error_code: ErrorCode::GroupAuthorizationFailed.code(),
                error_message: Some("not authorized to describe share group offsets".into()),
                ..Default::default()
            });
            continue;
        }

        let group_snap = snapshots.get(&g.group_id);
        let requested_topics: Vec<(String, Vec<i32>)> = match g.topics {
            Some(ts) => ts
                .into_iter()
                .map(|t| (t.topic_name, t.partitions))
                .collect(),
            None => {
                let mut grouped: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                if let Some(map) = group_snap {
                    for tp in map.keys() {
                        grouped
                            .entry(tp.topic.clone())
                            .or_default()
                            .push(tp.partition);
                    }
                }
                grouped.into_iter().collect()
            }
        };

        let mut resp_topics = Vec::with_capacity(requested_topics.len());
        for (tname, pids) in requested_topics {
            let topic_ok = authorize_topic(inner, conn, &meta, &tname, OP_DESCRIBE);
            let tmeta = meta.topics.get(&tname);
            let topic_id = tmeta.map_or(Uuid::nil(), |tm| tm.topic_id);
            let mut resp_parts = Vec::with_capacity(pids.len());
            for pid in pids {
                if !topic_ok {
                    resp_parts.push(describe_share_offset_err(
                        pid,
                        ErrorCode::TopicAuthorizationFailed,
                        "not authorized to describe topic".into(),
                    ));
                    continue;
                }
                let Some(tm) = tmeta else {
                    resp_parts.push(describe_share_offset_err(
                        pid,
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown topic '{tname}'"),
                    ));
                    continue;
                };
                let Some(pm) = tm.partitions.get(&pid) else {
                    resp_parts.push(describe_share_offset_err(
                        pid,
                        ErrorCode::UnknownTopicOrPartition,
                        format!("unknown partition {tname}-{pid}"),
                    ));
                    continue;
                };
                let tp = TopicPartition::new(&tname, pid);
                let (start_offset, lag) = match group_snap.and_then(|m| m.get(&tp)) {
                    Some((start_off, completed_offs)) => {
                        let hw = inner
                            .storage
                            .get_partition(&tp)
                            .map_or(*start_off, |l| l.read().high_watermark());
                        let completed_in_window = completed_offs
                            .iter()
                            .filter(|&&off| off >= *start_off && off < hw)
                            .count() as i64;
                        let lag = (hw - *start_off - completed_in_window).max(0);
                        (*start_off, lag)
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
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_ALTER) {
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
        let topic_ok = authorize_topic(inner, conn, &meta, &t.topic_name, OP_READ);
        let tmeta = meta.topics.get(&t.topic_name);
        let topic_id = tmeta.map_or(Uuid::nil(), |tm| tm.topic_id);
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
            // Atomic empty-group check + epoch increment + state reset under a single write lock
            let mut ec = inner.share_coordinator.write().alter_partition_offset(
                &req.group_id,
                &tp,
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
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_DELETE) {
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
        let topic_ok = authorize_topic(inner, conn, &meta, &t.topic_name, OP_READ);
        let tmeta = meta.topics.get(&t.topic_name);
        let topic_id = tmeta.map_or(Uuid::nil(), |tm| tm.topic_id);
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
        let pids_to_delete: Vec<i32> = inner
            .share_coordinator
            .read()
            .list_group_partitions(&req.group_id)
            .into_iter()
            .filter(|(tp, _)| tp.topic == t.topic_name)
            .map(|(tp, _)| tp.partition)
            .collect();
        let mut ec = ErrorCode::None;
        for pid in &pids_to_delete {
            if inner
                .raft
                .propose(MetadataCommand::DeleteSharePartitionState {
                    group_id: req.group_id.clone(),
                    topic: t.topic_name.clone(),
                    partition: *pid,
                })
                .await
                .is_err()
            {
                ec = ErrorCode::CoordinatorNotAvailable;
                break;
            }
        }
        if ec == ErrorCode::None {
            inner
                .share_coordinator
                .write()
                .delete_topic_states(&req.group_id, &t.topic_name);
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
