use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::{ErrorCode, TopicPartition};
use rk_coordinator::{CommittedOffset, TransactionCoordinator};
use rk_metadata::{ClusterMetadata, MetadataApplyResult, MetadataCommand, ReplicatedOffsetRecord};
use rk_protocol::messages::offset_commit_request::{OffsetCommitRequest, OffsetCommitRequestTopic};
use rk_protocol::messages::offset_commit_response::{
    OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use rk_protocol::messages::offset_delete_request::OffsetDeleteRequest;
use rk_protocol::messages::offset_delete_response::{
    OffsetDeleteResponse, OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use rk_protocol::messages::offset_fetch_request::OffsetFetchRequest;
use rk_protocol::messages::offset_fetch_response::{
    OffsetFetchResponse, OffsetFetchResponseGroup, OffsetFetchResponsePartition,
    OffsetFetchResponsePartitions, OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use rk_security::{OP_DELETE, OP_DESCRIBE, OP_READ};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_group, authorize_topic, ensure_is_coordinator};

const MAX_OFFSET_METADATA_BYTES: usize = 4096;

fn offset_commit_error_response(
    meta: &ClusterMetadata,
    topics: Vec<OffsetCommitRequestTopic>,
    ec: ErrorCode,
) -> OffsetCommitResponse {
    let topic_resps = topics
        .into_iter()
        .map(|t| {
            let tid = if !t.topic_id.is_nil() {
                t.topic_id
            } else {
                meta.topics
                    .get(&t.name)
                    .map_or(uuid::Uuid::nil(), |tm| tm.topic_id)
            };
            OffsetCommitResponseTopic {
                name: t.name,
                topic_id: tid,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| OffsetCommitResponsePartition {
                        partition_index: p.partition_index,
                        error_code: ec.code(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }
        })
        .collect();
    OffsetCommitResponse {
        throttle_time_ms: 0,
        topics: topic_resps,
        ..Default::default()
    }
}

pub async fn handle_offset_commit(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: OffsetCommitRequest,
) -> OffsetCommitResponse {
    let meta = inner.metadata_cache.load();
    let pre_err = if let Err(ec) = ensure_is_coordinator(inner).await {
        Some(ec)
    } else if !authorize_group(inner, conn, &meta, &req.group_id, OP_READ) {
        Some(ErrorCode::GroupAuthorizationFailed)
    } else {
        None
    };
    if let Some(ec) = pre_err {
        return offset_commit_error_response(&meta, req.topics, ec);
    }
    inner.sync_coordinators_if_needed();
    let validation_code = inner.group_coordinator.read().validate_offset_commit(
        &req.group_id,
        req.generation_id_or_member_epoch,
        &req.member_id,
        req.group_instance_id.as_deref(),
    );
    if validation_code != ErrorCode::None {
        return offset_commit_error_response(&meta, req.topics, validation_code);
    }

    let now_ms = inner.clock.now_ms();
    let mut commits = Vec::new();
    let mut repl_commits = Vec::new();
    type OffsetCommitTopicShape = (String, uuid::Uuid, Vec<(i32, ErrorCode)>);
    let mut topic_shapes: Vec<OffsetCommitTopicShape> = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let (tname, tid, pre_err) =
            if api_version >= 10 || (t.name.is_empty() && !t.topic_id.is_nil()) {
                match meta.topic_by_id(&t.topic_id) {
                    Some(tm) => (tm.name.clone(), tm.topic_id, ErrorCode::None),
                    None => (String::new(), t.topic_id, ErrorCode::UnknownTopicId),
                }
            } else {
                let id = meta
                    .topics
                    .get(&t.name)
                    .map_or(t.topic_id, |tm| tm.topic_id);
                (t.name, id, ErrorCode::None)
            };
        let topic_err = if pre_err != ErrorCode::None {
            pre_err
        } else if !authorize_topic(inner, conn, &meta, &tname, OP_READ) {
            ErrorCode::TopicAuthorizationFailed
        } else {
            ErrorCode::None
        };
        let mut part_entries = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if topic_err != ErrorCode::None {
                part_entries.push((p.partition_index, topic_err));
                continue;
            }
            if p.committed_offset < 0 {
                part_entries.push((p.partition_index, ErrorCode::InvalidRequest));
                continue;
            }
            if p.committed_metadata
                .as_ref()
                .is_some_and(|m| m.len() > MAX_OFFSET_METADATA_BYTES)
            {
                part_entries.push((p.partition_index, ErrorCode::OffsetMetadataTooLarge));
                continue;
            }
            part_entries.push((p.partition_index, ErrorCode::None));
            let ts = if p.commit_timestamp > 0 {
                p.commit_timestamp
            } else {
                now_ms
            };
            let tp = TopicPartition::new(&tname, p.partition_index);
            repl_commits.push((
                tp.clone(),
                ReplicatedOffsetRecord {
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.committed_metadata.clone(),
                    commit_timestamp_ms: ts,
                },
            ));
            commits.push((
                tp,
                CommittedOffset {
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.committed_metadata,
                    commit_timestamp_ms: ts,
                },
            ));
        }
        topic_shapes.push((tname, tid, part_entries));
    }

    // Commit durably through Control Plane Raft BEFORE updating local memory or acknowledging.
    // Local JSON backup is written asynchronously on the maintenance loop & clean shutdown (no blocking fsync here).
    let result_code = if repl_commits.is_empty() {
        ErrorCode::None.code()
    } else {
        match inner
            .raft
            .propose(MetadataCommand::CommitGroupOffsets {
                group_id: req.group_id.clone(),
                offsets: repl_commits,
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) => {
                inner
                    .group_coordinator
                    .write()
                    .commit_offsets(&req.group_id, commits);
                ErrorCode::None.code()
            }
            Ok(MetadataApplyResult::Error(ec, _)) => ec.code(),
            Ok(_) => {
                inner
                    .group_coordinator
                    .write()
                    .commit_offsets(&req.group_id, commits);
                ErrorCode::None.code()
            }
            Err(_) => ErrorCode::CoordinatorNotAvailable.code(),
        }
    };

    let topic_resps = topic_shapes
        .into_iter()
        .map(|(name, topic_id, part_entries)| OffsetCommitResponseTopic {
            name,
            topic_id,
            partitions: part_entries
                .into_iter()
                .map(|(partition_index, perr)| OffsetCommitResponsePartition {
                    partition_index,
                    error_code: if perr == ErrorCode::None {
                        result_code
                    } else {
                        perr.code()
                    },
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect();

    OffsetCommitResponse {
        throttle_time_ms: 0,
        topics: topic_resps,
        ..Default::default()
    }
}

struct ResolvedFetchedOffset {
    partition_index: i32,
    committed_offset: i64,
    committed_leader_epoch: i32,
    metadata: Option<String>,
    error_code: i16,
}

impl ResolvedFetchedOffset {
    fn err(partition_index: i32, code: ErrorCode) -> Self {
        Self {
            partition_index,
            committed_offset: -1,
            committed_leader_epoch: -1,
            metadata: None,
            error_code: code.code(),
        }
    }

    fn from_lookup(
        group_id: &str,
        tp: &TopicPartition,
        stored: Option<&CommittedOffset>,
        require_stable: bool,
        tc: &TransactionCoordinator,
    ) -> Self {
        if require_stable && tc.has_pending_offsets(group_id, tp) {
            return Self::err(tp.partition, ErrorCode::UnstableOffsetCommit);
        }
        match stored {
            Some(co) => Self {
                partition_index: tp.partition,
                committed_offset: co.offset,
                committed_leader_epoch: co.leader_epoch,
                metadata: co.metadata.clone(),
                error_code: ErrorCode::None.code(),
            },
            None => Self::err(tp.partition, ErrorCode::None),
        }
    }

    fn into_batched(self) -> OffsetFetchResponsePartitions {
        OffsetFetchResponsePartitions {
            partition_index: self.partition_index,
            committed_offset: self.committed_offset,
            committed_leader_epoch: self.committed_leader_epoch,
            metadata: self.metadata,
            error_code: self.error_code,
            ..Default::default()
        }
    }

    fn into_legacy(self) -> OffsetFetchResponsePartition {
        OffsetFetchResponsePartition {
            partition_index: self.partition_index,
            committed_offset: self.committed_offset,
            committed_leader_epoch: self.committed_leader_epoch,
            metadata: self.metadata,
            error_code: self.error_code,
            ..Default::default()
        }
    }
}

pub fn handle_offset_fetch(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    api_version: i16,
    req: OffsetFetchRequest,
) -> OffsetFetchResponse {
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    let coord = inner.group_coordinator.read();
    let tc = inner.txn_coordinator.read();
    let require_stable = req.require_stable;
    let group_can_fetch = |gid: &str| {
        authorize_group(inner, conn, &meta, gid, OP_DESCRIBE)
            || authorize_group(inner, conn, &meta, gid, OP_READ)
    };
    let topic_describe_ok = |tname: &str| authorize_topic(inner, conn, &meta, tname, OP_DESCRIBE);

    if api_version >= 8 {
        let mut groups = Vec::with_capacity(req.groups.len());
        for g in req.groups {
            if !group_can_fetch(&g.group_id) {
                groups.push(OffsetFetchResponseGroup {
                    group_id: g.group_id,
                    topics: Vec::new(),
                    error_code: ErrorCode::GroupAuthorizationFailed.code(),
                    ..Default::default()
                });
                continue;
            }
            if api_version >= 9 {
                let member_err = coord.validate_offset_fetch_member(
                    &g.group_id,
                    g.member_id.as_deref(),
                    g.member_epoch,
                );
                if member_err != ErrorCode::None {
                    groups.push(OffsetFetchResponseGroup {
                        group_id: g.group_id,
                        topics: Vec::new(),
                        error_code: member_err.code(),
                        ..Default::default()
                    });
                    continue;
                }
            }
            let stored = coord.fetch_offsets(&g.group_id, None);
            let topics = match g.topics {
                None => group_offsets_to_batched_topics(
                    &g.group_id,
                    &stored,
                    &meta,
                    api_version,
                    require_stable,
                    &tc,
                    &topic_describe_ok,
                ),
                Some(wanted) => wanted
                    .into_iter()
                    .map(|t| {
                        let (tname, tid, unknown_id) =
                            if api_version >= 10 || (t.name.is_empty() && !t.topic_id.is_nil()) {
                                match meta.topic_by_id(&t.topic_id) {
                                    Some(tm) => (tm.name.clone(), tm.topic_id, false),
                                    None => (String::new(), t.topic_id, true),
                                }
                            } else {
                                let id = meta
                                    .topics
                                    .get(&t.name)
                                    .map_or(t.topic_id, |tm| tm.topic_id);
                                (t.name, id, false)
                            };
                        let t_auth = unknown_id || topic_describe_ok(&tname);
                        let partitions = t
                            .partition_indexes
                            .into_iter()
                            .map(|pid| {
                                let resolved = if unknown_id {
                                    ResolvedFetchedOffset::err(pid, ErrorCode::UnknownTopicId)
                                } else if !t_auth {
                                    ResolvedFetchedOffset::err(
                                        pid,
                                        ErrorCode::TopicAuthorizationFailed,
                                    )
                                } else {
                                    let tp = TopicPartition::new(&tname, pid);
                                    ResolvedFetchedOffset::from_lookup(
                                        &g.group_id,
                                        &tp,
                                        stored.get(&tp),
                                        require_stable,
                                        &tc,
                                    )
                                };
                                resolved.into_batched()
                            })
                            .collect();
                        OffsetFetchResponseTopics {
                            name: tname,
                            topic_id: tid,
                            partitions,
                            ..Default::default()
                        }
                    })
                    .collect(),
            };
            groups.push(OffsetFetchResponseGroup {
                group_id: g.group_id,
                topics,
                error_code: ErrorCode::None.code(),
                ..Default::default()
            });
        }
        return OffsetFetchResponse {
            throttle_time_ms: 0,
            groups,
            ..Default::default()
        };
    }

    if !group_can_fetch(&req.group_id) {
        return OffsetFetchResponse {
            throttle_time_ms: 0,
            topics: Vec::new(),
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            ..Default::default()
        };
    }

    let stored = coord.fetch_offsets(&req.group_id, None);
    let topics = match req.topics {
        None => {
            let mut by_topic: BTreeMap<String, Vec<OffsetFetchResponsePartition>> = BTreeMap::new();
            for (tp, co) in &stored {
                if !topic_describe_ok(&tp.topic) {
                    continue;
                }
                let resolved = ResolvedFetchedOffset::from_lookup(
                    &req.group_id,
                    tp,
                    Some(co),
                    require_stable,
                    &tc,
                );
                by_topic
                    .entry(tp.topic.clone())
                    .or_default()
                    .push(resolved.into_legacy());
            }
            by_topic
                .into_iter()
                .map(|(name, partitions)| OffsetFetchResponseTopic {
                    name,
                    partitions,
                    ..Default::default()
                })
                .collect()
        }
        Some(wanted) => wanted
            .into_iter()
            .map(|t| {
                let t_auth = topic_describe_ok(&t.name);
                let partitions = t
                    .partition_indexes
                    .into_iter()
                    .map(|pid| {
                        let resolved = if !t_auth {
                            ResolvedFetchedOffset::err(pid, ErrorCode::TopicAuthorizationFailed)
                        } else {
                            let tp = TopicPartition::new(&t.name, pid);
                            ResolvedFetchedOffset::from_lookup(
                                &req.group_id,
                                &tp,
                                stored.get(&tp),
                                require_stable,
                                &tc,
                            )
                        };
                        resolved.into_legacy()
                    })
                    .collect();
                OffsetFetchResponseTopic {
                    name: t.name,
                    partitions,
                    ..Default::default()
                }
            })
            .collect(),
    };

    OffsetFetchResponse {
        throttle_time_ms: 0,
        topics,
        error_code: ErrorCode::None.code(),
        ..Default::default()
    }
}

fn group_offsets_to_batched_topics<F>(
    group_id: &str,
    stored: &BTreeMap<TopicPartition, CommittedOffset>,
    meta: &ClusterMetadata,
    api_version: i16,
    require_stable: bool,
    tc: &TransactionCoordinator,
    topic_describe_ok: &F,
) -> Vec<OffsetFetchResponseTopics>
where
    F: Fn(&str) -> bool,
{
    let mut by_topic: BTreeMap<String, Vec<OffsetFetchResponsePartitions>> = BTreeMap::new();
    for (tp, co) in stored {
        if !topic_describe_ok(&tp.topic) {
            continue;
        }
        // OffsetFetch v10+ identifies topics by TopicId; skip deleted topics with nil UUID
        if api_version >= 10 && !meta.topics.contains_key(&tp.topic) {
            continue;
        }
        let resolved =
            ResolvedFetchedOffset::from_lookup(group_id, tp, Some(co), require_stable, tc);
        by_topic
            .entry(tp.topic.clone())
            .or_default()
            .push(resolved.into_batched());
    }
    by_topic
        .into_iter()
        .map(|(name, partitions)| {
            let topic_id = meta
                .topics
                .get(&name)
                .map_or(uuid::Uuid::nil(), |t| t.topic_id);
            OffsetFetchResponseTopics {
                name,
                topic_id,
                partitions,
                ..Default::default()
            }
        })
        .collect()
}

pub async fn handle_offset_delete(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: OffsetDeleteRequest,
) -> OffsetDeleteResponse {
    if let Err(ec) = ensure_is_coordinator(inner).await {
        return OffsetDeleteResponse {
            error_code: ec.code(),
            throttle_time_ms: 0,
            topics: Vec::new(),
        };
    }
    inner.sync_coordinators_if_needed();
    let meta = inner.metadata_cache.load();
    if !authorize_group(inner, conn, &meta, &req.group_id, OP_DELETE) {
        return OffsetDeleteResponse {
            error_code: ErrorCode::GroupAuthorizationFailed.code(),
            throttle_time_ms: 0,
            topics: Vec::new(),
        };
    }

    // Pre-check group state before committing Raft command
    {
        let coord = inner.group_coordinator.read();
        if let Some(g) = coord.describe_classic_group(&req.group_id)
            && !g.members.is_empty()
        {
            return OffsetDeleteResponse {
                error_code: ErrorCode::NonEmptyGroup.code(),
                throttle_time_ms: 0,
                topics: Vec::new(),
            };
        }
        if let Some(g) = coord.describe_kip848_group(&req.group_id)
            && !g.members.is_empty()
        {
            return OffsetDeleteResponse {
                error_code: ErrorCode::NonEmptyGroup.code(),
                throttle_time_ms: 0,
                topics: Vec::new(),
            };
        }
    }

    let mut allowed_tps = Vec::new();
    let mut topic_auths = Vec::with_capacity(req.topics.len());
    for t in &req.topics {
        let ok = authorize_topic(inner, conn, &meta, &t.name, OP_DESCRIBE);
        topic_auths.push(ok);
        if ok {
            for p in &t.partitions {
                allowed_tps.push(TopicPartition::new(&t.name, p.partition_index));
            }
        }
    }

    // Commit Raft BEFORE mutating in-memory coordinator state
    let del_code = if allowed_tps.is_empty() {
        ErrorCode::None
    } else {
        match inner
            .raft
            .propose(MetadataCommand::DeleteGroupOffsets {
                group_id: req.group_id.clone(),
                partitions: allowed_tps.clone(),
            })
            .await
        {
            Ok(MetadataApplyResult::Ok) | Ok(_) => inner
                .group_coordinator
                .write()
                .delete_offsets(&req.group_id, &allowed_tps),
            Err(_) => ErrorCode::CoordinatorNotAvailable,
        }
    };

    let topics = req
        .topics
        .into_iter()
        .zip(topic_auths)
        .map(|(t, ok)| OffsetDeleteResponseTopic {
            name: t.name,
            partitions: t
                .partitions
                .into_iter()
                .map(|p| OffsetDeleteResponsePartition {
                    partition_index: p.partition_index,
                    error_code: if ok {
                        del_code.code()
                    } else {
                        ErrorCode::TopicAuthorizationFailed.code()
                    },
                })
                .collect(),
        })
        .collect();
    OffsetDeleteResponse {
        error_code: ErrorCode::None.code(),
        throttle_time_ms: 0,
        topics,
    }
}
