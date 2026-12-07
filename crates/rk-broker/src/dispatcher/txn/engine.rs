use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use rk_common::{ErrorCode, RkError, RkResult, TopicId, TopicPartition};
use rk_coordinator::EndTxnPlan;
use rk_metadata::{
    MetadataApplyResult, MetadataCommand, PartitionMetadata, ReplicatedOffsetRecord,
};
use rk_protocol::messages::write_txn_markers_request::{
    WritableTxnMarker, WritableTxnMarkerTopic, WriteTxnMarkersRequest,
};
use rk_protocol::{RequestBody, ResponseBody, build_txn_control_batch};
use rk_replication::LeaderReplicaState;
use rk_storage::AbortedTxn;

use crate::broker::BrokerInner;
use crate::inter_broker_client::send_kafka_rpc;
use crate::purgatory::Purgatory;

pub(super) struct MarkerWriteParams<'a> {
    pub(super) tp: &'a TopicPartition,
    pub(super) topic_id: Option<TopicId>,
    pub(super) pmeta: &'a PartitionMetadata,
    pub(super) min_isr: i16,
    pub(super) leader_epoch: i32,
    pub(super) producer_id: i64,
    pub(super) producer_epoch: i16,
    pub(super) coordinator_epoch: i32,
    pub(super) is_commit: bool,
    pub(super) now_ms: i64,
}

pub(crate) async fn replicate_txn_state(
    inner: &Arc<BrokerInner>,
    transactional_id: &str,
) -> RkResult<()> {
    let Some(rec) = inner
        .txn_coordinator
        .read()
        .export_replicated(transactional_id)
    else {
        return Ok(());
    };
    match inner
        .raft
        .propose(MetadataCommand::UpsertTransaction(rec))
        .await
    {
        Ok(MetadataApplyResult::Ok) => Ok(()),
        Ok(MetadataApplyResult::Error(code, msg)) => Err(RkError::kafka(code, msg)),
        Ok(_) => Ok(()),
        Err(e) => Err(RkError::kafka(
            ErrorCode::CoordinatorNotAvailable,
            format!("raft transaction replication failed: {e}"),
        )),
    }
}

pub(super) async fn allocate_raft_pid(inner: &BrokerInner) -> Result<i64, ErrorCode> {
    match inner
        .raft
        .propose(MetadataCommand::AllocateProducerIdBlock { block_size: 1 })
        .await
    {
        Ok(MetadataApplyResult::ProducerIdBlock {
            first_producer_id, ..
        }) => Ok(first_producer_id),
        Ok(MetadataApplyResult::Error(ec, _)) => Err(ec),
        _ => Err(ErrorCode::CoordinatorNotAvailable),
    }
}

/// Propagates Commit/Abort markers to local & remote partition leaders, commits staged
/// consumer offsets via Raft, and transitions the transaction to CompleteCommit/CompleteAbort
/// ONLY after every partition marker and staged offset batch has been durably confirmed.
pub(crate) async fn execute_end_txn_plan(
    inner: &Arc<BrokerInner>,
    transactional_id: &str,
    plan: EndTxnPlan,
    coord_epoch: i32,
    now_ms: i64,
) -> RkResult<()> {
    let meta = inner.metadata_cache.load();
    let mut remote_by_leader: BTreeMap<i32, BTreeMap<String, Vec<i32>>> = BTreeMap::new();
    let mut all_ok = true;
    let mut last_err: Option<RkError> = None;

    for tp in &plan.partitions {
        let Some((tmeta, pmeta)) = meta
            .topics
            .get(&tp.topic)
            .and_then(|t| t.partitions.get(&tp.partition).map(|p| (t, p)))
        else {
            // Topic/partition was deleted; no marker needed.
            inner
                .txn_coordinator
                .write()
                .mark_partition_marker_written(transactional_id, tp);
            continue;
        };
        let leader_id = pmeta.leader;
        let leader_epoch = pmeta.leader_epoch;
        if leader_id < 0 {
            all_ok = false;
            last_err = Some(RkError::kafka(
                ErrorCode::CoordinatorNotAvailable,
                format!("partition {tp} currently has no active leader for txn marker"),
            ));
            continue;
        }
        if leader_id == inner.config.node_id {
            let min_isr = tmeta
                .configs
                .get("min.insync.replicas")
                .and_then(|v| v.parse::<i16>().ok())
                .unwrap_or(inner.config.defaults.min_insync_replicas);
            match write_marker_to_partition(
                inner,
                MarkerWriteParams {
                    tp,
                    topic_id: Some(tmeta.topic_id),
                    pmeta,
                    min_isr,
                    leader_epoch,
                    producer_id: plan.producer_id,
                    producer_epoch: plan.producer_epoch,
                    coordinator_epoch: coord_epoch,
                    is_commit: plan.is_commit,
                    now_ms,
                },
            )
            .await
            {
                Ok(()) => {
                    inner
                        .txn_coordinator
                        .write()
                        .mark_partition_marker_written(transactional_id, tp);
                }
                Err(err) => {
                    all_ok = false;
                    last_err = Some(err);
                }
            }
        } else {
            remote_by_leader
                .entry(leader_id)
                .or_default()
                .entry(tp.topic.clone())
                .or_default()
                .push(tp.partition);
        }
    }

    for (leader_id, by_topic) in remote_by_leader {
        let Some(broker) = meta.brokers.get(&leader_id) else {
            all_ok = false;
            last_err = Some(RkError::kafka(
                ErrorCode::CoordinatorNotAvailable,
                format!("missing broker metadata for leader {leader_id}"),
            ));
            continue;
        };
        let addr = format!("{}:{}", broker.host, broker.port);
        let expected_tps: Vec<TopicPartition> = by_topic
            .iter()
            .flat_map(|(t, parts)| parts.iter().map(move |&p| TopicPartition::new(t, p)))
            .collect();
        let topics: Vec<WritableTxnMarkerTopic> = by_topic
            .into_iter()
            .map(|(name, partition_indexes)| WritableTxnMarkerTopic {
                name,
                partition_indexes,
                ..Default::default()
            })
            .collect();
        let marker_req = RequestBody::WriteTxnMarkers(WriteTxnMarkersRequest {
            markers: vec![WritableTxnMarker {
                producer_id: plan.producer_id,
                producer_epoch: plan.producer_epoch,
                transaction_result: plan.is_commit,
                topics,
                coordinator_epoch: coord_epoch,
                ..Default::default()
            }],
            ..Default::default()
        });
        match send_kafka_rpc(inner.as_ref(), &addr, 1, 1, &marker_req).await {
            Ok(ResponseBody::WriteTxnMarkers(resp)) => {
                let mut succeeded = BTreeSet::new();
                for mr in resp.markers {
                    for tr in mr.topics {
                        for pr in tr.partitions {
                            let tp = TopicPartition::new(&tr.name, pr.partition_index);
                            if pr.error_code == ErrorCode::None.code() {
                                succeeded.insert(tp);
                            } else {
                                all_ok = false;
                                last_err = Some(RkError::kafka(
                                    ErrorCode::CoordinatorNotAvailable,
                                    format!(
                                        "remote WriteTxnMarkers failed for {tp} with code {}",
                                        pr.error_code
                                    ),
                                ));
                            }
                        }
                    }
                }
                let mut tc = inner.txn_coordinator.write();
                for tp in &expected_tps {
                    if succeeded.contains(tp) {
                        tc.mark_partition_marker_written(transactional_id, tp);
                    } else {
                        all_ok = false;
                        last_err.get_or_insert_with(|| {
                            RkError::kafka(
                                ErrorCode::CoordinatorNotAvailable,
                                format!("remote WriteTxnMarkers omitted partition {tp}"),
                            )
                        });
                    }
                }
            }
            Ok(_) => {
                all_ok = false;
                last_err = Some(RkError::kafka(
                    ErrorCode::CoordinatorNotAvailable,
                    format!("unexpected response to WriteTxnMarkers from {addr}"),
                ));
            }
            Err(err) => {
                all_ok = false;
                last_err = Some(RkError::kafka(
                    ErrorCode::CoordinatorNotAvailable,
                    format!("remote WriteTxnMarkers RPC to {addr} failed: {err}"),
                ));
            }
        }
    }

    // Apply staged consumer group offsets atomically on Commit ONLY after Raft confirms them.
    if plan.is_commit && !plan.group_offsets_to_commit.is_empty() {
        for (group_id, commits) in plan.group_offsets_to_commit {
            let repl_recs: Vec<(TopicPartition, ReplicatedOffsetRecord)> = commits
                .iter()
                .map(|(tp, co)| {
                    (
                        tp.clone(),
                        ReplicatedOffsetRecord {
                            offset: co.offset,
                            leader_epoch: co.leader_epoch,
                            metadata: co.metadata.clone(),
                            commit_timestamp_ms: co.commit_timestamp_ms,
                        },
                    )
                })
                .collect();
            match inner
                .raft
                .propose(MetadataCommand::CommitGroupOffsets {
                    group_id: group_id.clone(),
                    offsets: repl_recs,
                })
                .await
            {
                Ok(MetadataApplyResult::Ok) => {
                    inner
                        .group_coordinator
                        .write()
                        .commit_offsets(&group_id, commits);
                    inner
                        .txn_coordinator
                        .write()
                        .mark_group_offsets_committed(transactional_id, &group_id);
                }
                Ok(MetadataApplyResult::Error(ec, msg)) => {
                    all_ok = false;
                    last_err = Some(RkError::kafka(ec, msg));
                }
                Ok(_) => {
                    inner
                        .group_coordinator
                        .write()
                        .commit_offsets(&group_id, commits);
                    inner
                        .txn_coordinator
                        .write()
                        .mark_group_offsets_committed(transactional_id, &group_id);
                }
                Err(err) => {
                    all_ok = false;
                    last_err = Some(RkError::kafka(
                        ErrorCode::CoordinatorNotAvailable,
                        format!("raft CommitGroupOffsets failed for '{group_id}': {err}"),
                    ));
                }
            }
        }
    }

    if !all_ok {
        // Persist partial progress while keeping transaction in PrepareCommit/PrepareAbort so
        // Controller recovery retries only the remaining partitions/groups.
        let _ = replicate_txn_state(inner, transactional_id).await;
        return Err(last_err.unwrap_or_else(|| {
            RkError::kafka(
                ErrorCode::CoordinatorNotAvailable,
                format!("EndTxn for '{transactional_id}' did not complete all partitions"),
            )
        }));
    }

    inner.txn_coordinator.write().complete_end_txn_checked(
        transactional_id,
        plan.producer_id,
        plan.producer_epoch,
        plan.is_commit,
        now_ms,
    );
    replicate_txn_state(inner, transactional_id).await?;
    Ok(())
}

pub(super) async fn write_marker_to_partition(
    inner: &Arc<BrokerInner>,
    params: MarkerWriteParams<'_>,
) -> RkResult<()> {
    let tp = params.tp;
    let pmeta = params.pmeta;
    let single_replica = pmeta.replicas.len() <= 1;
    let effective_min_isr = if single_replica {
        1
    } else {
        params.min_isr.max(1)
    };
    if (pmeta.isr.len() as i16) < effective_min_isr {
        return Err(RkError::kafka(
            ErrorCode::NotEnoughReplicas,
            format!(
                "ISR size {} below min.insync.replicas {effective_min_isr} for marker write on {tp}",
                pmeta.isr.len()
            ),
        ));
    }

    let log_arc = inner.get_or_create_topic_partition(tp, params.topic_id)?;
    let single_isr = pmeta.isr.len() <= 1;
    let (next_offset, target_hw) = {
        let mut log = log_arc.write();
        let next_offset = log.log_end_offset();
        let marker = build_txn_control_batch(
            next_offset,
            params.leader_epoch,
            params.now_ms,
            params.producer_id,
            params.producer_epoch,
            params.coordinator_epoch,
            params.is_commit,
        )?;
        let ar = log.append_raw(marker, params.leader_epoch, params.now_ms, single_isr)?;
        if single_isr {
            log.set_high_watermark(ar.next_offset);
        } else {
            let persisted_hw = log.high_watermark();
            let mut lst = inner.leader_states.entry(tp.clone()).or_insert_with(|| {
                LeaderReplicaState::from_metadata_with_hw(
                    pmeta,
                    ar.base_offset,
                    persisted_hw,
                    params.now_ms,
                )
            });
            lst.sync_metadata(pmeta, params.now_ms);
            let new_hw = lst.update_leader_leo(ar.next_offset);
            log.set_high_watermark(new_hw);
        }
        (next_offset, ar.next_offset)
    };
    inner.purgatory.notify_new_data(tp);

    // For multi-replica partitions, wait until the marker is durably replicated past HW across
    // at least `min.insync.replicas` BEFORE marking the transaction complete on this partition.
    if !single_replica && !single_isr {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut hw_rx = inner.purgatory.subscribe_hw(tp);
        loop {
            let latest_meta = inner.metadata_cache.load();
            let Some(cur_pm) = latest_meta
                .topics
                .get(&tp.topic)
                .and_then(|t| t.partitions.get(&tp.partition))
            else {
                return Err(RkError::kafka(
                    ErrorCode::UnknownTopicOrPartition,
                    format!("partition {tp} disappeared during marker replication"),
                ));
            };
            if cur_pm.leader != inner.config.node_id {
                return Err(RkError::kafka(
                    ErrorCode::NotLeaderOrFollower,
                    format!("lost leadership on {tp} before marker replicated"),
                ));
            }
            if (cur_pm.isr.len() as i16) < effective_min_isr {
                return Err(RkError::kafka(
                    ErrorCode::NotEnoughReplicasAfterAppend,
                    format!(
                        "ISR shrunk below min.insync.replicas {effective_min_isr} before marker replicated on {tp}"
                    ),
                ));
            }
            let cur_hw = log_arc.read().high_watermark();
            let rep_ok = inner
                .leader_states
                .get(tp)
                .map(|lst| lst.replicated_count_at_least(target_hw) >= effective_min_isr as usize)
                .unwrap_or(cur_hw >= target_hw);
            if cur_hw >= target_hw && rep_ok {
                break;
            }
            let now_inst = tokio::time::Instant::now();
            if now_inst >= deadline {
                return Err(RkError::kafka(
                    ErrorCode::RequestTimedOut,
                    format!("timed out waiting for marker replication to HW {target_hw} on {tp}"),
                ));
            }
            let wait_dur = (deadline - now_inst).min(Duration::from_millis(50));
            let _ = Purgatory::wait_changed_with_timeout(&mut hw_rx, wait_dur).await;
        }
    }

    {
        let mut log = log_arc.write();
        if !params.is_commit {
            let first_offset = inner.producer_states.get(tp).and_then(|psm| {
                psm.open_txn_first_offset_for_epoch(params.producer_id, params.producer_epoch)
            });
            if let Some(first_off) = first_offset {
                let hw = log.high_watermark();
                log.record_aborted_txn(AbortedTxn {
                    producer_id: params.producer_id,
                    first_offset: first_off,
                    last_offset: next_offset,
                    last_stable_offset: hw,
                })?;
            }
        }

        // Complete the open transaction and advance LSO atomically under `log_arc.write()`
        // AFTER `.txnindex` is durably recorded so concurrent `Produce`/`Fetch` can never
        // observe an advanced LSO without the corresponding aborted transaction entry.
        let mut psm = inner.producer_states.entry(tp.clone()).or_default();
        let _ = psm.complete_txn_with_epoch(params.producer_id, params.producer_epoch);
        let lso = psm.compute_lso(log.high_watermark());
        drop(psm);
        log.set_last_stable_offset(lso);
    }
    inner.purgatory.notify_hw_advanced(tp);
    Ok(())
}
