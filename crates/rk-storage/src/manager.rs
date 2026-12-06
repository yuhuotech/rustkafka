use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rk_common::{ErrorCode, RkError, RkResult, TopicId, TopicPartition};
use uuid::Uuid;

use crate::hot_tail::GlobalHotTailBudget;
use crate::io::{PosixIo, StorageIo};
use crate::log::{PartitionLog, PartitionLogConfig};

const TOPIC_ID_MARKER_FILE: &str = ".topic_id";
const FUTURE_DIR_MARKER: &str = ".future.";

fn parse_partition_dir_name(name: &str) -> Option<(TopicPartition, Option<TopicId>)> {
    if name.contains(FUTURE_DIR_MARKER) {
        return None;
    }
    let (base, dir_tid) = if let Some((prefix, hex_id)) = name.rsplit_once("__")
        && let Ok(uuid) = Uuid::parse_str(hex_id)
    {
        (prefix, Some(uuid))
    } else {
        (name, None)
    };
    let (topic, part_str) = base.rsplit_once('-')?;
    let partition = part_str.parse::<i32>().ok()?;
    if topic.is_empty() || topic == rk_common::INTERNAL_CLUSTER_METADATA_TOPIC {
        return None;
    }
    Some((TopicPartition::new(topic, partition), dir_tid))
}

fn read_topic_id_marker(dir: &Path, io: &dyn StorageIo) -> Option<TopicId> {
    let p = dir.join(TOPIC_ID_MARKER_FILE);
    if !io.exists(&p) {
        return None;
    }
    let raw = io.read_all(&p).ok()?;
    let text = std::str::from_utf8(&raw).ok()?.trim();
    Uuid::parse_str(text).ok()
}

fn write_topic_id_marker(dir: &Path, tid: TopicId, io: &dyn StorageIo) -> RkResult<()> {
    let p = dir.join(TOPIC_ID_MARKER_FILE);
    let payload = format!("{tid}\n");
    io.write_atomic_durable(&p, payload.as_bytes())
}

fn format_partition_dir_name(tp: &TopicPartition, topic_id: Option<TopicId>) -> String {
    match topic_id {
        Some(tid) => format!("{}__{}", tp, tid.simple()),
        None => tp.to_string(),
    }
}

fn copy_and_sync_file(src: &Path, dst: &Path) -> RkResult<()> {
    std::fs::copy(src, dst)?;
    let f = std::fs::OpenOptions::new().write(true).open(dst)?;
    f.sync_all()?;
    Ok(())
}

type DeferredGeneration = (TopicPartition, Option<TopicId>, PathBuf, PathBuf, bool);

/// JBOD multi-data-directory storage manager with bad-disk isolation, topic-ID generation
/// isolation, and clean-shutdown markers.
#[derive(Debug)]
pub struct StorageManager {
    data_dirs: Vec<PathBuf>,
    offline_dirs: RwLock<HashSet<PathBuf>>,
    offline_partitions: DashMap<TopicPartition, String>,
    io: Arc<dyn StorageIo>,
    default_log_config: PartitionLogConfig,
    partitions: DashMap<TopicPartition, Arc<RwLock<PartitionLog>>>,
    partition_dirs: DashMap<TopicPartition, PathBuf>,
    partition_paths: DashMap<TopicPartition, PathBuf>,
    partition_topic_ids: DashMap<TopicPartition, Option<TopicId>>,
    /// Additional on-disk generations discovered for the same `(topic, partition)` before
    /// metadata reconciliation determines which `topic_id` is currently active.
    extra_generations: RwLock<Vec<DeferredGeneration>>,
    /// Serializes partition creation/move operations so concurrent callers never double-open
    /// the same `(topic, partition)` in two separate instances or JBOD directories.
    lifecycle_lock: Mutex<()>,
}

impl StorageManager {
    pub fn open(data_dirs: Vec<PathBuf>, default_log_config: PartitionLogConfig) -> RkResult<Self> {
        Self::open_with_io(data_dirs, default_log_config, Arc::new(PosixIo::new()))
    }

    pub fn open_with_io(
        data_dirs: Vec<PathBuf>,
        mut default_log_config: PartitionLogConfig,
        io: Arc<dyn StorageIo>,
    ) -> RkResult<Self> {
        if data_dirs.is_empty() {
            return Err(RkError::Config("at least one data_dir required".into()));
        }
        let mut clean_dirs = HashSet::new();
        let mut initial_offline_dirs = HashSet::new();
        for dir in &data_dirs {
            if let Err(err) = io.create_dir_all(dir) {
                tracing::error!(dir = %dir.display(), %err, "JBOD data_dir unavailable on startup; marking offline");
                initial_offline_dirs.insert(dir.clone());
                continue;
            }
            let marker = dir.join(".rustkafka_cleanshutdown");
            if io.exists(&marker) {
                clean_dirs.insert(dir.clone());
                let _ = io.remove_file(&marker);
            }
        }
        if initial_offline_dirs.len() == data_dirs.len() {
            return Err(RkError::Io(std::io::Error::other(
                "all configured storage data_dirs failed to initialize",
            )));
        }

        // Enforce a single broker-wide shared hot-tail RAM budget across all partitions
        // and bound each partition's individual ring so multi-partition workloads stay lean.
        let global_cap = default_log_config.hot_tail_cache_bytes;
        if default_log_config.global_hot_tail_budget.is_none() && global_cap > 0 {
            default_log_config.global_hot_tail_budget =
                Some(Arc::new(GlobalHotTailBudget::new(global_cap)));
            let per_part = (global_cap / 8).clamp(2 * 1024 * 1024, 32 * 1024 * 1024);
            default_log_config.hot_tail_cache_bytes = per_part.min(global_cap);
        }

        let mgr = Self {
            data_dirs,
            offline_dirs: RwLock::new(initial_offline_dirs),
            offline_partitions: DashMap::new(),
            io,
            default_log_config,
            partitions: DashMap::new(),
            partition_dirs: DashMap::new(),
            partition_paths: DashMap::new(),
            partition_topic_ids: DashMap::new(),
            extra_generations: RwLock::new(Vec::new()),
            lifecycle_lock: Mutex::new(()),
        };
        mgr.discover_existing_partitions(&clean_dirs)?;
        Ok(mgr)
    }

    fn discover_existing_partitions(&self, clean_dirs: &HashSet<PathBuf>) -> RkResult<()> {
        for base_dir in &self.data_dirs {
            if self.is_dir_offline(base_dir) {
                continue;
            }
            let read_dir = match std::fs::read_dir(base_dir) {
                Ok(rd) => rd,
                Err(err) => {
                    tracing::error!(dir = %base_dir.display(), %err, "failed to read JBOD data_dir on startup; marking offline");
                    self.offline_dirs.write().insert(base_dir.clone());
                    continue;
                }
            };
            let clean_shutdown = clean_dirs.contains(base_dir);
            for entry in read_dir {
                let Ok(entry) = entry else {
                    continue;
                };
                if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                // Clean up abandoned `.future.` JBOD staging directories left by an interrupted move.
                if name.contains(FUTURE_DIR_MARKER) {
                    let _ = std::fs::remove_dir_all(entry.path());
                    continue;
                }
                let Some((tp, dir_tid)) = parse_partition_dir_name(&name) else {
                    continue;
                };
                let path = entry.path();
                let tid = dir_tid.or_else(|| read_topic_id_marker(&path, self.io.as_ref()));
                if self.partitions.contains_key(&tp) || self.offline_partitions.contains_key(&tp) {
                    // Defer resolving duplicate generations until metadata tells us the active topic_id.
                    self.extra_generations.write().push((
                        tp,
                        tid,
                        base_dir.clone(),
                        path,
                        clean_shutdown,
                    ));
                    continue;
                }
                self.open_discovered_partition(tp, tid, base_dir.clone(), path, clean_shutdown)?;
            }
        }
        if !self.has_healthy_data_dir() {
            return Err(RkError::Io(std::io::Error::other(
                "all configured storage data_dirs are offline after discovery",
            )));
        }
        Ok(())
    }

    fn open_discovered_partition(
        &self,
        tp: TopicPartition,
        tid: Option<TopicId>,
        base_dir: PathBuf,
        path: PathBuf,
        clean_shutdown: bool,
    ) -> RkResult<()> {
        match PartitionLog::open_with_clean_flag(
            &path,
            self.default_log_config.clone(),
            Arc::clone(&self.io),
            clean_shutdown,
        ) {
            Ok(log) => {
                self.partitions
                    .insert(tp.clone(), Arc::new(RwLock::new(log)));
                self.partition_dirs.insert(tp.clone(), base_dir);
                self.partition_paths.insert(tp.clone(), path);
                self.partition_topic_ids.insert(tp, tid);
            }
            Err(RkError::CorruptData(reason)) => {
                tracing::error!(
                    partition = %tp,
                    path = %path.display(),
                    reason = %reason,
                    "quarantining corrupt partition offline instead of truncating data"
                );
                self.partition_dirs.insert(tp.clone(), base_dir);
                self.partition_paths.insert(tp.clone(), path);
                self.partition_topic_ids.insert(tp.clone(), tid);
                self.offline_partitions.insert(tp, reason);
            }
            Err(err) => return Err(err),
        }
        Ok(())
    }

    pub fn get_or_create_partition(
        &self,
        tp: &TopicPartition,
    ) -> RkResult<Arc<RwLock<PartitionLog>>> {
        self.get_or_create_partition_with_id(tp, None)
    }

    pub fn get_or_create_partition_with_id(
        &self,
        tp: &TopicPartition,
        topic_id: Option<TopicId>,
    ) -> RkResult<Arc<RwLock<PartitionLog>>> {
        // Fast path: already open and matching topic generation.
        let generation_mismatch = topic_id.is_some_and(|req_tid| {
            self.partition_topic_ids
                .get(tp)
                .and_then(|r| *r.value())
                .is_some_and(|cur_tid| cur_tid != req_tid)
        });
        if !generation_mismatch {
            if let Some(reason) = self.offline_partitions.get(tp) {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    format!(
                        "partition {tp} is offline due to corruption: {}",
                        reason.value()
                    ),
                ));
            }
            if let Some(existing) = self.partitions.get(tp) {
                if let Some(req_tid) = topic_id
                    && self
                        .partition_topic_ids
                        .get(tp)
                        .map(|r| r.value().is_none())
                        .unwrap_or(true)
                {
                    if let Some(p) = self.partition_paths.get(tp) {
                        let _ = write_topic_id_marker(p.value(), req_tid, self.io.as_ref());
                    }
                    self.partition_topic_ids.insert(tp.clone(), Some(req_tid));
                }
                return Ok(Arc::clone(existing.value()));
            }
        }

        // Slow path: serialize creation / generation transition so two threads never double-open.
        let _guard = self.lifecycle_lock.lock();
        if let Some(req_tid) = topic_id
            && let Some(existing_tid) = self.partition_topic_ids.get(tp).map(|r| *r.value())
            && let Some(cur_tid) = existing_tid
            && cur_tid != req_tid
        {
            let _ = self.delete_partition_locked(tp);
        }
        if let Some(reason) = self.offline_partitions.get(tp) {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!(
                    "partition {tp} is offline due to corruption: {}",
                    reason.value()
                ),
            ));
        }
        if let Some(existing) = self.partitions.get(tp) {
            return Ok(Arc::clone(existing.value()));
        }
        // Respect any healthy JBOD directory previously pinned by `AlterReplicaLogDirs`.
        let target_base = match self.partition_dirs.get(tp).map(|e| e.value().clone()) {
            Some(pinned) if !self.is_dir_offline(&pinned) => pinned,
            _ => self.choose_healthy_dir()?,
        };
        let part_dir = target_base.join(format_partition_dir_name(tp, topic_id));
        let log = PartitionLog::open(
            &part_dir,
            self.default_log_config.clone(),
            Arc::clone(&self.io),
        )?;
        if let Some(tid) = topic_id {
            write_topic_id_marker(&part_dir, tid, self.io.as_ref())?;
        }
        let arc = Arc::new(RwLock::new(log));
        self.partitions.insert(tp.clone(), Arc::clone(&arc));
        self.partition_dirs.insert(tp.clone(), target_base);
        self.partition_paths.insert(tp.clone(), part_dir);
        self.partition_topic_ids.insert(tp.clone(), topic_id);
        Ok(arc)
    }

    pub fn get_partition(&self, tp: &TopicPartition) -> Option<Arc<RwLock<PartitionLog>>> {
        self.partitions.get(tp).map(|r| Arc::clone(r.value()))
    }

    pub fn get_partition_for_topic_id(
        &self,
        tp: &TopicPartition,
        topic_id: TopicId,
    ) -> Option<Arc<RwLock<PartitionLog>>> {
        if let Some(cur) = self.partition_topic_ids.get(tp).and_then(|r| *r.value())
            && cur != topic_id
        {
            return None;
        }
        self.partitions.get(tp).map(|r| Arc::clone(r.value()))
    }

    /// Reconciles on-disk partitions against active cluster topics and their `TopicId`s.
    /// Purges partitions belonging to deleted topics or superseded topic generations so
    /// recreating a topic with the same name can never leak stale data on any broker.
    pub fn reconcile_topics(
        &self,
        active_topics: &BTreeMap<String, TopicId>,
    ) -> Vec<TopicPartition> {
        let mut purged = Vec::new();
        let all_known: Vec<TopicPartition> = self
            .partitions
            .iter()
            .map(|e| e.key().clone())
            .chain(self.offline_partitions.iter().map(|e| e.key().clone()))
            .collect();

        for tp in all_known {
            match active_topics.get(&tp.topic) {
                None => {
                    if let Err(err) = self.delete_partition(&tp) {
                        tracing::warn!(partition = %tp, %err, "failed to purge deleted topic partition during reconcile");
                    }
                    purged.push(tp);
                }
                Some(&active_tid) => {
                    let stored_tid = self.partition_topic_ids.get(&tp).and_then(|r| *r.value());
                    match stored_tid {
                        Some(cur_tid) if cur_tid != active_tid => {
                            if let Err(err) = self.delete_partition(&tp) {
                                tracing::warn!(partition = %tp, %err, "failed to purge superseded topic generation during reconcile");
                            }
                            purged.push(tp);
                        }
                        None => {
                            if let Some(p) = self.partition_paths.get(&tp)
                                && let Err(err) =
                                    write_topic_id_marker(p.value(), active_tid, self.io.as_ref())
                            {
                                tracing::warn!(
                                    partition = %tp,
                                    path = %p.value().display(),
                                    %err,
                                    "failed to write topic_id marker during reconcile"
                                );
                            }
                            self.partition_topic_ids.insert(tp, Some(active_tid));
                        }
                        Some(_) => {}
                    }
                }
            }
        }

        // Resolve any duplicate on-disk generations discovered during startup under lifecycle_lock
        // so concurrent callers cannot double-open the same partition.
        let extras = std::mem::take(&mut *self.extra_generations.write());
        if !extras.is_empty() {
            let _guard = self.lifecycle_lock.lock();
            for (tp, opt_tid, base_dir, path, clean_shutdown) in extras {
                let matches_active = active_topics
                    .get(&tp.topic)
                    .is_some_and(|&active_tid| opt_tid == Some(active_tid));
                if matches_active
                    && !self.partitions.contains_key(&tp)
                    && !self.offline_partitions.contains_key(&tp)
                {
                    if let Err(err) = self.open_discovered_partition(
                        tp.clone(),
                        opt_tid,
                        base_dir,
                        path,
                        clean_shutdown,
                    ) {
                        tracing::warn!(partition = %tp, %err, "failed to open deferred partition generation during reconcile");
                    }
                } else if path.exists() {
                    self.io.close_dir(&path);
                    if let Err(err) = std::fs::remove_dir_all(&path) {
                        tracing::warn!(
                            path = %path.display(),
                            %err,
                            "failed to remove stale deferred partition directory during reconcile"
                        );
                    }
                }
            }
        }
        purged
    }

    pub fn delete_partition(&self, tp: &TopicPartition) -> RkResult<()> {
        let _guard = self.lifecycle_lock.lock();
        self.delete_partition_locked(tp)
    }

    fn delete_partition_locked(&self, tp: &TopicPartition) -> RkResult<()> {
        if let Some((_, log_arc)) = self.partitions.remove(tp) {
            // Mark deleted under partition write lock so concurrent holders cannot recreate
            // segment files inside the directory while/after it is being removed.
            log_arc.write().mark_deleted();
        }
        self.offline_partitions.remove(tp);
        self.partition_topic_ids.remove(tp);
        let removed_path = self.partition_paths.remove(tp).map(|(_, p)| p);
        let removed_base = self.partition_dirs.remove(tp).map(|(_, b)| b);
        if let Some(dir) = removed_path {
            self.io.close_dir(&dir);
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
        } else if let Some(base) = removed_base {
            let dir = base.join(tp.to_string());
            self.io.close_dir(&dir);
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
        }
        Ok(())
    }

    /// Quarantines a partition offline (e.g. if startup producer-state scan hits unreadable data).
    pub fn mark_partition_offline(&self, tp: &TopicPartition, reason: String) {
        let _guard = self.lifecycle_lock.lock();
        if let Some((_, log_arc)) = self.partitions.remove(tp) {
            log_arc.write().mark_deleted();
        }
        if let Some(path) = self.partition_paths.get(tp) {
            self.io.close_dir(path.value());
        }
        self.offline_partitions.insert(tp.clone(), reason);
    }

    /// Moves a partition's on-disk log directory to another healthy configured JBOD `data_dir`
    /// (`AlterReplicaLogDirs`, API 34) safely without losing concurrent writes:
    /// 1. Pre-copies files into a `.future.` staging directory (ignored on crash recovery) with fsync.
    /// 2. Under the partition write lock, flushes & syncs any tail writes appended during pre-copy,
    ///    renames staging -> target, reopens cleanly, and swaps `PartitionLog` IN-PLACE so existing
    ///    `Arc<RwLock<PartitionLog>>` holders seamlessly target the new directory.
    /// 3. Closes old FDs and removes the old directory only after the new directory is durable.
    pub fn alter_replica_log_dir(&self, tp: &TopicPartition, target_dir: &Path) -> RkResult<()> {
        static NEXT_MOVE_SEQ: AtomicU64 = AtomicU64::new(0);
        let target_canonical = self
            .data_dirs
            .iter()
            .find(|d| d.as_path() == target_dir)
            .cloned()
            .ok_or_else(|| {
                RkError::kafka(
                    ErrorCode::LogDirNotFound,
                    format!(
                        "log directory '{}' not configured on this broker",
                        target_dir.display()
                    ),
                )
            })?;
        if self.is_dir_offline(&target_canonical) {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!(
                    "target log directory '{}' is offline",
                    target_canonical.display()
                ),
            ));
        }

        let _life = self.lifecycle_lock.lock();
        if let Some(cur_base) = self.partition_dirs.get(tp)
            && cur_base.value() == &target_canonical
        {
            return Ok(());
        }

        let Some(existing_log) = self.partitions.get(tp).map(|e| Arc::clone(e.value())) else {
            // Partition not yet materialized on disk: pin its preferred data_dir for future opens.
            self.partition_dirs.insert(tp.clone(), target_canonical);
            return Ok(());
        };

        let old_path = self
            .partition_paths
            .get(tp)
            .map(|p| p.value().clone())
            .ok_or_else(|| RkError::Internal("partition path missing from manager".into()))?;
        let leaf_name = old_path
            .file_name()
            .ok_or_else(|| RkError::Internal("partition path missing directory name".into()))?
            .to_os_string();
        let new_path = target_canonical.join(&leaf_name);
        if new_path == old_path {
            self.partition_dirs.insert(tp.clone(), target_canonical);
            return Ok(());
        }

        let seq = NEXT_MOVE_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut stage_name = leaf_name.clone();
        stage_name.push(format!("{FUTURE_DIR_MARKER}{}.{seq}", std::process::id()));
        let stage_path = target_canonical.join(&stage_name);

        let copy_and_sync_dir = |src_dir: &Path, dst_dir: &Path| -> RkResult<()> {
            self.io.create_dir_all(dst_dir)?;
            for entry in std::fs::read_dir(src_dir)? {
                let entry = entry?;
                let src = entry.path();
                if src.is_file() {
                    copy_and_sync_file(&src, &dst_dir.join(entry.file_name()))?;
                }
            }
            self.io.sync_dir(dst_dir)?;
            Ok(())
        };

        // Phase 1: Flush and pre-copy outside the write lock to minimize pause duration.
        {
            let g = existing_log.read();
            g.flush()?;
        }
        if let Err(err) = copy_and_sync_dir(&old_path, &stage_path) {
            let _ = std::fs::remove_dir_all(&stage_path);
            return Err(err);
        }

        // Phase 2: Acquire partition write lock to catch up any concurrent writes atomically,
        // promote staging dir -> final dir, and swap PartitionLog in-place.
        let mut promoted_to_new_path = false;
        let swap_res: RkResult<()> = (|| {
            let mut log_guard = existing_log.write();
            log_guard.flush()?;
            let preserved_hw = log_guard.high_watermark();
            let preserved_lso = log_guard.last_stable_offset();

            // Re-copy any files created/modified during Phase 1 (and remove deleted ones).
            let mut src_files = HashSet::new();
            for entry in std::fs::read_dir(&old_path)? {
                let entry = entry?;
                let src = entry.path();
                if src.is_file() {
                    let fname = entry.file_name();
                    src_files.insert(fname.clone());
                    let dst = stage_path.join(&fname);
                    let need_copy = match (std::fs::metadata(&src), std::fs::metadata(&dst)) {
                        (Ok(sm), Ok(dm)) => {
                            sm.len() != dm.len() || sm.modified().ok() != dm.modified().ok()
                        }
                        _ => true,
                    };
                    if need_copy {
                        copy_and_sync_file(&src, &dst)?;
                    }
                }
            }
            for entry in std::fs::read_dir(&stage_path)? {
                let entry = entry?;
                if entry.path().is_file() && !src_files.contains(&entry.file_name()) {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
            self.io.sync_dir(&stage_path)?;

            if new_path.exists() {
                std::fs::remove_dir_all(&new_path)?;
            }
            std::fs::rename(&stage_path, &new_path)?;
            promoted_to_new_path = true;
            self.io.sync_dir(&target_canonical)?;

            let mut reopened = PartitionLog::open_with_clean_flag(
                &new_path,
                self.default_log_config.clone(),
                Arc::clone(&self.io),
                true,
            )?;
            reopened.set_high_watermark(preserved_hw);
            reopened.set_last_stable_offset(preserved_lso);

            self.io.close_dir(&old_path);
            log_guard.replace_in_place(reopened);
            self.partition_dirs.insert(tp.clone(), target_canonical);
            self.partition_paths.insert(tp.clone(), new_path.clone());
            Ok(())
        })();

        if let Err(err) = swap_res {
            let _ = std::fs::remove_dir_all(&stage_path);
            if promoted_to_new_path {
                // Clean up the orphaned target directory so old_path remains the sole copy.
                self.io.close_dir(&new_path);
                let _ = std::fs::remove_dir_all(&new_path);
            }
            return Err(err);
        }

        if old_path.exists() {
            let _ = std::fs::remove_dir_all(&old_path);
        }
        Ok(())
    }

    pub fn list_partitions(&self) -> Vec<TopicPartition> {
        self.partitions.iter().map(|e| e.key().clone()).collect()
    }

    pub fn data_dirs(&self) -> &[PathBuf] {
        &self.data_dirs
    }

    pub fn partition_dir(&self, tp: &TopicPartition) -> Option<PathBuf> {
        self.partition_dirs.get(tp).map(|e| e.value().clone())
    }

    /// Total bytes currently held in partition hot-tail RAM caches across this broker.
    pub fn hot_tail_used_bytes(&self) -> usize {
        if let Some(ref g) = self.default_log_config.global_hot_tail_budget {
            return g.used_bytes();
        }
        // Snapshot Arcs before acquiring per-partition RwLocks so DashMap shard locks are never
        // held across inner partition locks.
        let logs: Vec<Arc<RwLock<PartitionLog>>> = self
            .partitions
            .iter()
            .map(|e| Arc::clone(e.value()))
            .collect();
        logs.into_iter()
            .map(|log| log.read().hot_tail_used_bytes())
            .sum()
    }

    /// Resident RAM accounted for by storage caches (hot-tail ring + I/O read buffer pool).
    pub fn resident_memory_bytes(&self) -> usize {
        self.hot_tail_used_bytes()
            .saturating_add(self.io.pooled_memory_bytes())
    }

    pub fn mark_dir_offline(&self, dir: PathBuf) -> Vec<TopicPartition> {
        let _guard = self.lifecycle_lock.lock();
        self.offline_dirs.write().insert(dir.clone());
        self.io.close_dir(&dir);
        let affected: Vec<TopicPartition> = self
            .partition_dirs
            .iter()
            .filter(|e| e.value() == &dir)
            .map(|e| e.key().clone())
            .collect();
        for tp in &affected {
            if let Some((_, log_arc)) = self.partitions.remove(tp) {
                log_arc.write().mark_deleted();
            }
            self.offline_partitions.insert(
                tp.clone(),
                format!("storage directory '{}' marked offline", dir.display()),
            );
        }
        affected
    }

    pub fn is_dir_offline(&self, dir: &Path) -> bool {
        self.offline_dirs.read().contains(dir)
    }

    pub fn offline_partitions(&self) -> Vec<TopicPartition> {
        self.offline_partitions
            .iter()
            .map(|e| e.key().clone())
            .collect()
    }

    pub fn has_healthy_data_dir(&self) -> bool {
        let offline = self.offline_dirs.read();
        self.data_dirs.iter().any(|d| !offline.contains(d))
    }

    fn choose_healthy_dir(&self) -> RkResult<PathBuf> {
        let offline = self.offline_dirs.read();
        let healthy: Vec<&PathBuf> = self
            .data_dirs
            .iter()
            .filter(|d| !offline.contains(*d))
            .collect();
        if healthy.is_empty() {
            return Err(RkError::Io(std::io::Error::other(
                "all storage data directories are offline",
            )));
        }
        // Round-robin balance across healthy JBOD disks based on partition count
        let idx = self.partitions.len() % healthy.len();
        Ok(healthy[idx].clone())
    }

    pub fn flush_all_and_mark_clean_shutdown(&self) -> RkResult<()> {
        let logs: Vec<Arc<RwLock<PartitionLog>>> = self
            .partitions
            .iter()
            .map(|e| Arc::clone(e.value()))
            .collect();
        for log in logs {
            log.read().flush()?;
        }
        let offline = self.offline_dirs.read();
        for dir in &self.data_dirs {
            if !offline.contains(dir) {
                self.io
                    .write_all_overwrite(&dir.join(".rustkafka_cleanshutdown"), b"clean\n")?;
            }
        }
        Ok(())
    }
}
