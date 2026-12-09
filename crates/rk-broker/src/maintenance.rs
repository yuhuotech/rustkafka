use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rk_config::FlushPolicy;
use rk_metadata::MetadataCommand;
use rk_storage::prepare_compaction;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::broker::BrokerInner;

/// Default retention for completed transaction metadata, idle producer IDs, and expired group offsets (7 days).
const DEFAULT_METADATA_GC_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// RAII guard that unconditionally clears an in-flight background worker flag on drop.
struct ResetFlag(Arc<AtomicBool>);

impl Drop for ResetFlag {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Spawns the background maintenance worker with decoupled wall-clock schedules:
/// 1. Periodic segment fsync + high-watermark persistence.
/// 2. ~1s coordinator sync, transaction timeout/recovery, and off-thread log compaction.
/// 3. ~5s group/share/streams/fetch-session expiry and topic-aware retention enforcement.
/// 4. ~30s off-thread local consumer-offsets backup snapshot.
/// 5. ~60s 24/7 TTL GC for idle producers, completed transactions, idle groups, Raft metadata,
///    and mimalloc arena purge re-arm safeguard.
pub(crate) fn spawn_maintenance_loop(
    inner: Arc<BrokerInner>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let flush_interval = Duration::from_millis(inner.config.advanced.flush_interval_ms.max(50));
        let tick_sleep = flush_interval.min(Duration::from_millis(250));
        let mut last_flush = Instant::now();
        let mut last_txn_compact = Instant::now();
        let mut last_expiry_retention = Instant::now();
        let mut last_gc = Instant::now();
        let mut last_offsets_backup = Instant::now();

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(tick_sleep) => {
                    let now_inst = Instant::now();

                    if inner.config.advanced.flush_policy == FlushPolicy::Periodic
                        && now_inst.duration_since(last_flush) >= flush_interval
                    {
                        last_flush = now_inst;
                        maybe_spawn_periodic_flush(&inner);
                    }

                    if now_inst.duration_since(last_txn_compact) >= Duration::from_secs(1) {
                        last_txn_compact = now_inst;
                        inner.sync_coordinators_if_needed();
                        let _ = inner.abort_expired_ongoing_transactions().await;
                        let _ = inner.recover_pending_transactions().await;
                        maybe_spawn_compaction(&inner);
                    }

                    if now_inst.duration_since(last_expiry_retention) >= Duration::from_secs(5) {
                        last_expiry_retention = now_inst;
                        run_expiry_and_retention(&inner);
                    }

                    if inner.offsets_path.is_some()
                        && now_inst.duration_since(last_offsets_backup) >= Duration::from_secs(30)
                    {
                        last_offsets_backup = now_inst;
                        let b_backup = Arc::clone(&inner);
                        tokio::task::spawn_blocking(move || b_backup.persist_offsets());
                    }

                    if now_inst.duration_since(last_gc) >= Duration::from_secs(60) {
                        last_gc = now_inst;
                        run_metadata_ttl_gc(&inner).await;
                    }
                }
            }
        }
    })
}

fn maybe_spawn_periodic_flush(inner: &BrokerInner) {
    if inner
        .flush_in_flight
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }

    let mut targets = Vec::new();
    for tp in inner.storage.list_partitions() {
        if let Some(log) = inner.storage.get_partition(&tp) {
            let maybe = log.read().take_dirty_flush_targets();
            if let Some((io, paths)) = maybe {
                targets.push((tp, log, io, paths));
            }
        }
    }
    if targets.is_empty() {
        inner.flush_in_flight.store(false, Ordering::Release);
        return;
    }

    let flag = Arc::clone(&inner.flush_in_flight);
    tokio::task::spawn_blocking(move || {
        let _guard = ResetFlag(flag);
        for (tp, log, io, paths) in targets {
            for path in paths {
                if io.exists(&path) && io.sync_file(&path).is_err() {
                    log.read().requeue_failed_flush(path);
                }
            }
            if let Err(err) = log.read().persist_high_watermark_if_dirty() {
                tracing::warn!(
                    partition = %tp,
                    %err,
                    "failed to persist high-watermark checkpoint during periodic flush"
                );
            }
        }
    });
}

fn maybe_spawn_compaction(inner: &BrokerInner) {
    if inner
        .compact_in_flight
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }

    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();
    let mut jobs = Vec::new();
    for tp in inner.storage.list_partitions() {
        if let Some(tmeta) = meta.topics.get(&tp.topic)
            && tmeta
                .configs
                .get("cleanup.policy")
                .is_some_and(|v| v.split(',').any(|p| p.trim() == "compact"))
        {
            let del_ret = tmeta
                .configs
                .get("delete.retention.ms")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(86_400_000);
            if let Some(log) = inner.storage.get_partition(&tp) {
                let snap = log
                    .read()
                    .snapshot_sealed_for_compaction_at(now_ms, del_ret);
                if let Some((io, inputs, aborted_txns)) = snap {
                    jobs.push((tp, log, io, inputs, aborted_txns, del_ret));
                }
            }
        }
    }
    if jobs.is_empty() {
        inner.compact_in_flight.store(false, Ordering::Release);
        return;
    }

    let flag = Arc::clone(&inner.compact_in_flight);
    tokio::task::spawn_blocking(move || {
        let _guard = ResetFlag(flag);
        for (tp, log_arc, io, inputs, aborted_txns, del_ret) in jobs {
            let t0 = Instant::now();
            match prepare_compaction(&inputs, &aborted_txns, now_ms, del_ret, io.as_ref()) {
                Ok(staged) => match log_arc.write().apply_staged_compaction(staged) {
                    Ok(stats) if stats.segments_cleaned > 0 => {
                        tracing::info!(
                            partition = %tp,
                            segments_cleaned = stats.segments_cleaned,
                            records_in = stats.records_in,
                            records_out = stats.records_out,
                            tombstones_removed = stats.tombstones_removed,
                            elapsed_ms = t0.elapsed().as_millis() as u64,
                            "log compaction completed"
                        );
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::error!(
                            partition = %tp,
                            %err,
                            "failed to apply compacted segments"
                        );
                    }
                },
                Err(err) => {
                    tracing::error!(
                        partition = %tp,
                        %err,
                        "log compaction staging failed; existing segments preserved"
                    );
                }
            }
        }
    });
}

fn run_expiry_and_retention(inner: &BrokerInner) {
    let now_ms = inner.clock.now_ms();
    let meta = inner.metadata_cache.load();

    let (_, affected_classic) = inner
        .group_coordinator
        .write()
        .expire_timed_out_members_with_metadata_detailed(now_ms, &meta, 45_000);
    for gid in affected_classic {
        inner.purgatory.notify_group_join(&gid);
    }
    inner
        .share_coordinator
        .write()
        .expire_timed_out_members_and_locks(now_ms, &meta, 45_000);
    inner
        .streams_coordinator
        .write()
        .expire_timed_out_members(now_ms, &meta, 45_000);
    inner.fetch_sessions.write().evict_expired(now_ms);

    let global_ret_ms = inner.config.retention_ms().unwrap_or(-1);
    let global_ret_bytes = inner.config.retention_bytes().unwrap_or(-1);
    let mut retention_cleaned_partitions = 0usize;
    let mut retention_deleted_segments = 0usize;

    for tp in inner.storage.list_partitions() {
        let tmeta = meta.topics.get(&tp.topic);
        let cleanup_policy = tmeta
            .and_then(|t| t.configs.get("cleanup.policy"))
            .map(String::as_str)
            .unwrap_or("delete");
        if !cleanup_policy.split(',').any(|p| p.trim() == "delete") {
            continue;
        }
        let is_tiered = inner.remote_storage.is_some()
            && tmeta
                .and_then(|t| t.configs.get("remote.storage.enable"))
                .map(String::as_str)
                != Some("false");
        if is_tiered {
            continue;
        }
        let ret_ms = tmeta
            .and_then(|t| t.configs.get("retention.ms"))
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(global_ret_ms);
        let ret_bytes = tmeta
            .and_then(|t| t.configs.get("retention.bytes"))
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(global_ret_bytes);

        if let Some(log) = inner.storage.get_partition(&tp) {
            match log.write().enforce_retention(ret_ms, ret_bytes, now_ms) {
                Ok(deleted) if deleted > 0 => {
                    retention_cleaned_partitions += 1;
                    retention_deleted_segments += deleted;
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(partition = %tp, %err, "retention enforcement failed");
                }
            }
        }
    }
    if retention_deleted_segments > 0 {
        tracing::info!(
            partitions = retention_cleaned_partitions,
            deleted_segments = retention_deleted_segments,
            "retention cycle removed expired segments"
        );
    }
}

async fn run_metadata_ttl_gc(inner: &BrokerInner) {
    let now_ms = inner.clock.now_ms();
    let cutoff_ms = now_ms.saturating_sub(DEFAULT_METADATA_GC_TTL_MS);

    for mut entry in inner.producer_states.iter_mut() {
        entry.value_mut().expire_producers(cutoff_ms);
    }
    inner
        .txn_coordinator
        .write()
        .expire_completed_txns(cutoff_ms);
    inner
        .group_coordinator
        .write()
        .expire_idle_groups_and_offsets(cutoff_ms);
    inner.quotas.expire_stale_windows(now_ms);

    // Prune unheld per-txn mutexes for expired transactional IDs
    {
        let tc = inner.txn_coordinator.read();
        inner
            .txn_end_locks
            .retain(|tid, lock| tc.describe(tid).is_some() || Arc::strong_count(lock) > 1);
    }

    if inner.raft.current_leader_id().await == Some(inner.config.node_id) {
        let _ = inner
            .raft
            .propose_if_leader(MetadataCommand::ExpireTransactions { cutoff_ms })
            .await;
        let _ = inner
            .raft
            .propose_if_leader(MetadataCommand::ExpireGroupOffsets { cutoff_ms })
            .await;
        let _ = inner
            .raft
            .propose_if_leader(MetadataCommand::ExpireDelegationTokens { now_ms })
            .await;
    }

    let _ = tokio::task::spawn_blocking(rearm_allocator_arena_purge).await;
}

/// Guards against an upstream `mimalloc v3` `subproc->purge_expire` race where an arena keeps
/// a non-zero `arena->purge_expire` while `subproc->purge_expire` is cleared to `0`, disarming
/// delayed OS page purging indefinitely on fixed worker thread pools.
///
/// Spawning and joining a short-lived OS thread that performs a minimal non-elidable heap
/// allocation triggers mimalloc's thread-exit hook (`_mi_thread_done` ->
/// `_mi_theap_collect_abandon` -> `mi_arenas_try_purge(force=false, visit_all=true)`), which
/// sweeps and re-arms only arenas whose purge delay has actually expired — without requiring
/// `unsafe` FFI or forcibly evicting hot unexpired pages.
pub(crate) fn rearm_allocator_arena_purge() {
    let Ok(handle) = std::thread::Builder::new()
        .name("rk-alloc-rearm".into())
        .spawn(|| {
            let cap = std::hint::black_box(64usize);
            let mut probe = Vec::<u8>::with_capacity(cap);
            probe.push(std::hint::black_box(1u8));
            let _ = std::hint::black_box(probe[0]);
        })
    else {
        return;
    };
    let _ = handle.join();
}

#[cfg(test)]
mod tests {
    use super::rearm_allocator_arena_purge;

    #[test]
    fn rearm_allocator_arena_purge_completes_cleanly() {
        for _ in 0..4 {
            rearm_allocator_arena_purge();
        }
    }
}
