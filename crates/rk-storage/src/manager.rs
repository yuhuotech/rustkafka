use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;
use rk_common::{ErrorCode, RkError, RkResult, TopicId, TopicPartition};
use uuid::Uuid;

use crate::hot_tail::GlobalHotTailBudget;
use crate::io::{PosixIo, StorageIo};
use crate::log::{PartitionLog, PartitionLogConfig};

const TOPIC_ID_MARKER_FILE: &str = ".topic_id";

fn parse_partition_dir_name(name: &str) -> Option<(TopicPartition, Option<TopicId>)> {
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
}

impl StorageManager {
    pub fn open(
        data_dirs: Vec<PathBuf>,
        default_log_config: PartitionLogConfig,
    ) -> RkResult<Self> {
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
        for dir in &data_dirs {
            io.create_dir_all(dir)?;
            let marker = dir.join(".rustkafka_cleanshutdown");
            if io.exists(&marker) {
                clean_dirs.insert(dir.clone());
                let _ = io.remove_file(&marker);
            }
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
            offline_dirs: RwLock::new(HashSet::new()),
            offline_partitions: DashMap::new(),
            io,
            default_log_config,
            partitions: DashMap::new(),
            partition_dirs: DashMap::new(),
            partition_paths: DashMap::new(),
            partition_topic_ids: DashMap::new(),
            extra_generations: RwLock::new(Vec::new()),
        };
        mgr.discover_existing_partitions(&clean_dirs)?;
        Ok(mgr)
    }

    fn discover_existing_partitions(&self, clean_dirs: &HashSet<PathBuf>) -> RkResult<()> {
        for base_dir in &self.data_dirs {
            let clean_shutdown = clean_dirs.contains(base_dir);
            for entry in std::fs::read_dir(base_dir)? {
                let entry = entry?;
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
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
        if let Some(req_tid) = topic_id
            && let Some(existing_tid) = self.partition_topic_ids.get(tp).map(|r| *r.value())
            && let Some(cur_tid) = existing_tid
            && cur_tid != req_tid
        {
            // Stale topic generation on disk — purge it before opening the new generation.
            let _ = self.delete_partition(tp);
        }
        if let Some(reason) = self.offline_partitions.get(tp) {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!("partition {tp} is offline due to corruption: {}", reason.value()),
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
        let target_base = self.choose_healthy_dir()?;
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
    pub fn reconcile_topics(&self, active_topics: &BTreeMap<String, TopicId>) -> Vec<TopicPartition> {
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
                    let _ = self.delete_partition(&tp);
                    purged.push(tp);
                }
                Some(&active_tid) => {
                    let stored_tid = self.partition_topic_ids.get(&tp).and_then(|r| *r.value());
                    match stored_tid {
                        Some(cur_tid) if cur_tid != active_tid => {
                            let _ = self.delete_partition(&tp);
                            purged.push(tp);
                        }
                        None => {
                            if let Some(p) = self.partition_paths.get(&tp) {
                                let _ = write_topic_id_marker(p.value(), active_tid, self.io.as_ref());
                            }
                            self.partition_topic_ids.insert(tp, Some(active_tid));
                        }
                        Some(_) => {}
                    }
                }
            }
        }

        // Resolve any duplicate on-disk generations discovered during startup.
        let extras = std::mem::take(&mut *self.extra_generations.write());
        for (tp, opt_tid, base_dir, path, clean_shutdown) in extras {
            let matches_active = active_topics
                .get(&tp.topic)
                .is_some_and(|&active_tid| opt_tid == Some(active_tid));
            if matches_active
                && !self.partitions.contains_key(&tp)
                && !self.offline_partitions.contains_key(&tp)
            {
                let _ = self.open_discovered_partition(tp, opt_tid, base_dir, path, clean_shutdown);
            } else if path.exists() {
                self.io.close_dir(&path);
                let _ = std::fs::remove_dir_all(&path);
            }
        }
        purged
    }

    pub fn delete_partition(&self, tp: &TopicPartition) -> RkResult<()> {
        self.partitions.remove(tp);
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
        self.partitions.remove(tp);
        self.offline_partitions.insert(tp.clone(), reason);
    }

    /// Moves a partition's on-disk log directory to another healthy configured JBOD `data_dir`
    /// (`AlterReplicaLogDirs`, API 34). Copies all segment/checkpoint files into the destination
    /// directory before swapping the open `PartitionLog` and removing the old directory.
    pub fn alter_replica_log_dir(&self, tp: &TopicPartition, target_dir: &Path) -> RkResult<()> {
        let target_canonical = self
            .data_dirs
            .iter()
            .find(|d| d.as_path() == target_dir)
            .cloned()
            .ok_or_else(|| {
                RkError::kafka(
                    ErrorCode::LogDirNotFound,
                    format!("log directory '{}' not configured on this broker", target_dir.display()),
                )
            })?;
        if self.is_dir_offline(&target_canonical) {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!("target log directory '{}' is offline", target_canonical.display()),
            ));
        }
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

        // Flush existing partition to ensure all checkpoints/segments are up to date before copy.
        let (preserved_hw, preserved_lso) = {
            let g = existing_log.write();
            g.flush()?;
            (g.high_watermark(), g.last_stable_offset())
        };
        let old_path = self
            .partition_paths
            .get(tp)
            .map(|p| p.value().clone())
            .ok_or_else(|| RkError::Internal("partition path missing from manager".into()))?;
        let leaf_name = old_path
            .file_name()
            .ok_or_else(|| RkError::Internal("partition path missing directory name".into()))?;
        let new_path = target_canonical.join(leaf_name);
        if new_path == old_path {
            self.partition_dirs.insert(tp.clone(), target_canonical);
            return Ok(());
        }

        self.io.create_dir_all(&new_path)?;
        for entry in std::fs::read_dir(&old_path)? {
            let entry = entry?;
            let src = entry.path();
            if src.is_file() {
                let dst = new_path.join(entry.file_name());
                std::fs::copy(&src, &dst)?;
            }
        }
        self.io.sync_dir(&new_path)?;

        let mut reopened = PartitionLog::open_with_clean_flag(
            &new_path,
            self.default_log_config.clone(),
            Arc::clone(&self.io),
            true,
        )?;
        reopened.set_high_watermark(preserved_hw);
        reopened.set_last_stable_offset(preserved_lso);

        self.io.close_dir(&old_path);
        self.partitions
            .insert(tp.clone(), Arc::new(RwLock::new(reopened)));
        self.partition_dirs.insert(tp.clone(), target_canonical);
        self.partition_paths.insert(tp.clone(), new_path);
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
        self.partitions
            .iter()
            .map(|e| e.value().read().hot_tail_used_bytes())
            .sum()
    }

    /// Resident RAM accounted for by storage caches (hot-tail ring + I/O read buffer pool).
    pub fn resident_memory_bytes(&self) -> usize {
        self.hot_tail_used_bytes()
            .saturating_add(self.io.pooled_memory_bytes())
    }

    pub fn mark_dir_offline(&self, dir: PathBuf) -> Vec<TopicPartition> {
        self.offline_dirs.write().insert(dir.clone());
        let affected: Vec<TopicPartition> = self
            .partition_dirs
            .iter()
            .filter(|e| e.value() == &dir)
            .map(|e| e.key().clone())
            .collect();
        for tp in &affected {
            self.partitions.remove(tp);
        }
        affected
    }

    pub fn is_dir_offline(&self, dir: &PathBuf) -> bool {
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
        for entry in self.partitions.iter() {
            entry.value().read().flush()?;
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
