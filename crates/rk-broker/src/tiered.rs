use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rk_common::RkResult;
use rk_metadata::{MetadataCommand, RemoteSegmentMetadata, ReplicatedAbortedTxn};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::broker::BrokerInner;

/// Spawns the isolated KIP-405 Tiered Storage offload loop so slow object-storage I/O
/// never stalls local segment flushing or group/transaction expiry.
pub(crate) fn spawn_tiered_storage_loop(
    inner: Arc<BrokerInner>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let offload_interval =
            Duration::from_millis(inner.config.tiered_storage.offload_interval_ms.max(200));
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(offload_interval) => {
                    if let Err(err) = inner.run_tiered_storage_cycle().await {
                        tracing::warn!("tiered storage cycle failed: {err}");
                    }
                }
            }
        }
    })
}

impl BrokerInner {
    /// Executes one KIP-405 Tiered Storage cycle across all leader partitions:
    /// 1. Uploads newly sealed segments to remote object storage (S3 SigV4 or LocalDir).
    /// 2. Records `RemoteSegmentMetadata` in Control Plane Raft so all brokers can serve cold reads.
    /// 3. Evicts already-offloaded local segments exceeding `local.retention.ms` / `local.retention.bytes`.
    /// 4. Expires remote segments past global `retention.ms`.
    pub async fn run_tiered_storage_cycle(&self) -> RkResult<usize> {
        let Some(remote) = &self.remote_storage else {
            return Ok(0);
        };
        let now_ms = self.clock.now_ms();
        let meta = self.metadata_cache.load();
        let mut uploaded_count = 0usize;

        for tp in self.storage.list_partitions() {
            let Some(tmeta) = meta.topics.get(&tp.topic) else {
                continue;
            };
            let Some(pmeta) = tmeta.partitions.get(&tp.partition) else {
                continue;
            };
            if pmeta.leader != self.config.node_id {
                continue;
            }
            let topic_tiered = match tmeta
                .configs
                .get("remote.storage.enable")
                .map(String::as_str)
            {
                Some("false") => false,
                Some("true") => true,
                _ => self.config.tiered_storage.enabled,
            };
            if !topic_tiered {
                continue;
            }

            let Some(log_arc) = self.storage.get_partition(&tp) else {
                continue;
            };

            let mut uploaded_bases: BTreeSet<i64> = meta
                .remote_segments_for(&tp)
                .map(|v| v.iter().map(|s| s.base_offset).collect())
                .unwrap_or_default();

            let snapshots = {
                let log = log_arc.read();
                match log.sealed_segments_for_offload(&uploaded_bases) {
                    Ok(s) => s,
                    Err(err) => {
                        tracing::warn!(
                            partition = %tp,
                            %err,
                            "failed to snapshot sealed segments for tiered offload"
                        );
                        continue;
                    }
                }
            };

            let mut upload_failed = false;
            for snap in snapshots {
                let seg_id = Uuid::new_v4().to_string();
                let prefix = self.config.tiered_storage.s3_prefix.trim_matches('/');
                let object_key = format!(
                    "{prefix}/{}-{}/{:020}-{seg_id}.log",
                    tp.topic, tp.partition, snap.base_offset
                );
                if let Err(err) = remote.upload_segment(&object_key, snap.raw_log_bytes).await {
                    tracing::warn!(
                        partition = %tp,
                        object_key = %object_key,
                        %err,
                        "tiered segment upload failed"
                    );
                    upload_failed = true;
                    break;
                }
                let rmeta = RemoteSegmentMetadata {
                    segment_id: seg_id,
                    topic: tp.topic.clone(),
                    partition: tp.partition,
                    base_offset: snap.base_offset,
                    end_offset: snap.end_offset,
                    max_timestamp: snap.max_timestamp,
                    size_bytes: snap.size_bytes,
                    object_key: object_key.clone(),
                    aborted_txns: snap
                        .aborted_txns
                        .into_iter()
                        .map(|a| ReplicatedAbortedTxn {
                            producer_id: a.producer_id,
                            first_offset: a.first_offset,
                            last_offset: a.last_offset,
                            last_stable_offset: a.last_stable_offset,
                        })
                        .collect(),
                };
                if let Err(err) = self
                    .raft
                    .propose(MetadataCommand::AddRemoteSegment(rmeta))
                    .await
                {
                    tracing::warn!(
                        partition = %tp,
                        %err,
                        "failed to record remote segment metadata in Raft"
                    );
                    let _ = remote.delete_segment(&object_key).await;
                    upload_failed = true;
                    break;
                }
                uploaded_bases.insert(snap.base_offset);
                uploaded_count += 1;
            }
            if upload_failed {
                continue;
            }

            // Local eviction for segments already safely stored remotely
            let local_ret_ms = tmeta
                .configs
                .get("local.retention.ms")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(-1);
            let local_ret_bytes = tmeta
                .configs
                .get("local.retention.bytes")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(-1);
            if (local_ret_ms >= 0 || local_ret_bytes >= 0)
                && let Err(err) = log_arc.write().evict_offloaded_local_segments(
                    &uploaded_bases,
                    local_ret_ms,
                    local_ret_bytes,
                    now_ms,
                )
            {
                tracing::warn!(partition = %tp, %err, "local tiered segment eviction failed");
            }

            // Global retention cleanup for expired remote segments (strictly contiguous prefix only!)
            let global_ret_ms = tmeta
                .configs
                .get("retention.ms")
                .and_then(|v| v.parse::<i64>().ok())
                .or_else(|| self.config.retention_ms().ok())
                .unwrap_or(-1);
            if global_ret_ms >= 0 {
                let latest_meta = self.metadata_cache.load();
                if let Some(rsegs) = latest_meta.remote_segments_for(&tp) {
                    let mut new_global_start: Option<i64> = None;
                    for rs in rsegs {
                        if rs.max_timestamp < 0
                            || now_ms.saturating_sub(rs.max_timestamp) <= global_ret_ms
                        {
                            // Strictly stop at first non-expired segment so we never punch offset holes
                            break;
                        }
                        if let Err(err) = remote.delete_segment(&rs.object_key).await {
                            tracing::warn!(
                                partition = %tp,
                                key = %rs.object_key,
                                %err,
                                "remote segment delete failed"
                            );
                            break;
                        }
                        if let Err(err) = self
                            .raft
                            .propose(MetadataCommand::DeleteRemoteSegment {
                                topic: tp.topic.clone(),
                                partition: tp.partition,
                                segment_id: rs.segment_id.clone(),
                            })
                            .await
                        {
                            tracing::warn!(
                                partition = %tp,
                                %err,
                                "failed to remove remote segment from Raft"
                            );
                            break;
                        }
                        new_global_start = Some(rs.end_offset);
                    }
                    if let Some(ns) = new_global_start {
                        log_arc.write().set_log_start_offset(ns);
                    }
                }
            }
        }

        Ok(uploaded_count)
    }
}
