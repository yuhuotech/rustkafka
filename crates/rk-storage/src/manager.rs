use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;
use rk_common::{ErrorCode, RkError, RkResult, TopicPartition};

use crate::hot_tail::GlobalHotTailBudget;
use crate::io::{PosixIo, StorageIo};
use crate::log::{PartitionLog, PartitionLogConfig};

/// JBOD multi-data-directory storage manager with bad-disk isolation and clean-shutdown markers.
#[derive(Debug)]
pub struct StorageManager {
    data_dirs: Vec<PathBuf>,
    offline_dirs: RwLock<HashSet<PathBuf>>,
    offline_partitions: DashMap<TopicPartition, String>,
    io: Arc<dyn StorageIo>,
    default_log_config: PartitionLogConfig,
    partitions: DashMap<TopicPartition, Arc<RwLock<PartitionLog>>>,
    partition_dirs: DashMap<TopicPartition, PathBuf>,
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
                if let Some((topic, part_str)) = name.rsplit_once('-')
                    && let Ok(partition) = part_str.parse::<i32>()
                    && !topic.is_empty()
                    && topic != rk_common::INTERNAL_CLUSTER_METADATA_TOPIC
                {
                    let tp = TopicPartition::new(topic, partition);
                    match PartitionLog::open_with_clean_flag(
                        entry.path(),
                        self.default_log_config.clone(),
                        Arc::clone(&self.io),
                        clean_shutdown,
                    ) {
                        Ok(log) => {
                            self.partitions
                                .insert(tp.clone(), Arc::new(RwLock::new(log)));
                            self.partition_dirs.insert(tp, base_dir.clone());
                        }
                        Err(RkError::CorruptData(reason)) => {
                            tracing::error!(
                                partition = %tp,
                                path = %entry.path().display(),
                                reason = %reason,
                                "quarantining corrupt partition offline instead of truncating data"
                            );
                            self.offline_partitions.insert(tp, reason);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }
        Ok(())
    }

    pub fn get_or_create_partition(
        &self,
        tp: &TopicPartition,
    ) -> RkResult<Arc<RwLock<PartitionLog>>> {
        if let Some(reason) = self.offline_partitions.get(tp) {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!("partition {tp} is offline due to corruption: {}", reason.value()),
            ));
        }
        if let Some(existing) = self.partitions.get(tp) {
            return Ok(Arc::clone(existing.value()));
        }
        let target_base = self.choose_healthy_dir()?;
        let part_dir = target_base.join(tp.to_string());
        let log = PartitionLog::open(
            part_dir,
            self.default_log_config.clone(),
            Arc::clone(&self.io),
        )?;
        let arc = Arc::new(RwLock::new(log));
        self.partitions.insert(tp.clone(), Arc::clone(&arc));
        self.partition_dirs.insert(tp.clone(), target_base);
        Ok(arc)
    }

    pub fn get_partition(&self, tp: &TopicPartition) -> Option<Arc<RwLock<PartitionLog>>> {
        self.partitions.get(tp).map(|r| Arc::clone(r.value()))
    }

    pub fn delete_partition(&self, tp: &TopicPartition) -> RkResult<()> {
        self.partitions.remove(tp);
        if let Some((_, base)) = self.partition_dirs.remove(tp) {
            let dir = base.join(tp.to_string());
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
        }
        Ok(())
    }

    pub fn list_partitions(&self) -> Vec<TopicPartition> {
        self.partitions.iter().map(|e| e.key().clone()).collect()
    }

    pub fn data_dirs(&self) -> &[PathBuf] {
        &self.data_dirs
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
