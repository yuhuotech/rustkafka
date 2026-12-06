use std::collections::{BTreeMap, BTreeSet};
use std::io::IoSlice;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rk_common::{
    Clock, ErrorCode, MemoryBudget, NO_PRODUCER_ID, RkError, RkResult, SystemClock, TopicId,
    TopicPartition,
};
use rk_config::{AuthMode, Config, FlushPolicy, HardwareProfile, RunMode};
use rk_coordinator::{
    GroupCoordinator, ProducerStateManager, ShareGroupCoordinator, StreamsGroup,
    StreamsGroupCoordinator, TransactionCoordinator,
};
use rk_metadata::{
    BrokerInfo, ClusterMetadata, MetadataCache, MetadataCommand, RemoteSegmentMetadata,
    ReplicatedAbortedTxn,
};
use rk_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use rk_protocol::{
    FrameDecodeResult, RequestBody, ResponseBody, decode_request_frame,
    encode_response_frame_vectored, encode_unsupported_api_versions_response,
    parse_control_batch_is_commit, split_raw_batches,
};
use rk_raft::{ChaosNetworkController, ClusterTransportSecurity, ControllerRaftNode};
use rk_replication::{LeaderReplicaState, plan_controlled_shutdown_transfers};
use rk_security::{
    Authorizer, JwksValidator, KerberosAuthenticator, QuotaEnforcer, build_tls_acceptor,
    build_tls_connector,
};
use rk_storage::{
    AbortedTxn, PartitionLog, PartitionLogConfig, PosixIo, RemoteStorageManager, StorageIo,
    StorageManager, build_remote_storage, prepare_compaction,
};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use uuid::Uuid;

use crate::connection::ConnectionContext;
use crate::dispatcher::{build_api_versions_response, dispatch_request};
use crate::metrics::BrokerMetrics;
use crate::purgatory::Purgatory;
use crate::replication_task::run_replication_loop;

pub struct BrokerInner {
    pub config: Config,
    pub kafka_port: u16,
    pub max_message_bytes: usize,
    pub clock: Arc<dyn Clock>,
    pub memory_budget: Arc<MemoryBudget>,
    pub storage: Arc<StorageManager>,
    pub metadata_cache: Arc<MetadataCache>,
    pub raft: Arc<ControllerRaftNode>,
    pub chaos: Option<Arc<ChaosNetworkController>>,
    pub group_coordinator: RwLock<GroupCoordinator>,
    pub share_coordinator: RwLock<ShareGroupCoordinator>,
    pub streams_coordinator: RwLock<StreamsGroupCoordinator>,
    pub txn_coordinator: RwLock<TransactionCoordinator>,
    pub producer_states: DashMap<TopicPartition, ProducerStateManager>,
    pub leader_states: DashMap<TopicPartition, LeaderReplicaState>,
    pub purgatory: Arc<Purgatory>,
    pub authorizer: Authorizer,
    pub jwks_validator: Arc<JwksValidator>,
    pub kerberos_auth: Option<Arc<KerberosAuthenticator>>,
    pub quotas: QuotaEnforcer,
    pub metrics: Arc<BrokerMetrics>,
    pub tls_acceptor: Option<TlsAcceptor>,
    pub tls_connector: Option<TlsConnector>,
    pub remote_storage: Option<Arc<dyn RemoteStorageManager>>,
    pub offsets_path: Option<PathBuf>,
    offsets_persist_lock: Mutex<()>,
    pub last_synced_meta_version: AtomicU64,
}

impl BrokerInner {
    /// Opens or creates a partition log scoped to its active `TopicId` so deleted/recreated
    /// topics with the same name never reuse stale on-disk generations.
    pub fn get_or_create_topic_partition(
        &self,
        tp: &TopicPartition,
        topic_id: Option<TopicId>,
    ) -> RkResult<Arc<RwLock<PartitionLog>>> {
        let resolved = topic_id.or_else(|| {
            self.metadata_cache
                .load()
                .topics
                .get(&tp.topic)
                .map(|t| t.topic_id)
        });
        self.storage.get_or_create_partition_with_id(tp, resolved)
    }

    /// Reports total broker-tracked RAM including active in-flight request permits and
    /// resident storage caches (hot-tail rings + I/O read buffer pool).
    pub fn reported_memory_allocated_bytes(&self) -> usize {
        self.memory_budget
            .allocated_bytes()
            .saturating_add(self.storage.resident_memory_bytes())
    }

    /// Rebuilds per-partition `ProducerStateManager`, `.txnindex`, and `LSO` by scanning
    /// existing local segments on startup or after follower truncation.
    /// If scanning fails, the partition is quarantined offline rather than publishing partial state.
    pub fn rebuild_partition_producer_state(
        &self,
        tp: &TopicPartition,
        log_arc: &Arc<RwLock<PartitionLog>>,
    ) {
        let mut psm = ProducerStateManager::new();
        let mut aborted_to_record: Vec<AbortedTxn> = Vec::new();
        let scan_res = {
            let log = log_arc.read();
            log.scan_all_batches(|hdr, raw| {
                if hdr.producer_id == NO_PRODUCER_ID {
                    return Ok(());
                }
                if hdr.is_control() {
                    if let Some(is_commit) = parse_control_batch_is_commit(raw)? {
                        let first_off =
                            psm.complete_txn_with_epoch(hdr.producer_id, hdr.producer_epoch);
                        if !is_commit && let Some(first_offset) = first_off {
                            aborted_to_record.push(AbortedTxn {
                                producer_id: hdr.producer_id,
                                first_offset,
                                last_offset: hdr.base_offset,
                                last_stable_offset: hdr.next_offset(),
                            });
                        }
                    }
                } else {
                    psm.record_batch(
                        hdr.producer_id,
                        hdr.producer_epoch,
                        hdr.base_sequence,
                        hdr.base_offset,
                        hdr.last_offset(),
                        hdr.max_timestamp,
                        hdr.is_transactional(),
                    );
                }
                Ok(())
            })
        };
        if let Err(err) = scan_res {
            tracing::error!(
                partition = %tp,
                %err,
                "failed to scan batches while rebuilding producer state; quarantining partition offline"
            );
            self.producer_states.remove(tp);
            self.leader_states.remove(tp);
            self.storage
                .mark_partition_offline(tp, format!("producer state scan failed: {err}"));
            return;
        }

        let is_multi_replica = self
            .metadata_cache
            .load()
            .topics
            .get(&tp.topic)
            .and_then(|t| t.partitions.get(&tp.partition))
            .is_some_and(|p| p.replicas.len() > 1);

        let mut log = log_arc.write();
        if is_multi_replica && !log.has_persisted_high_watermark() {
            // Never treat an unverified local tail as committed HW on a multi-replica partition
            // after an unclean restart without a high-watermark checkpoint.
            let conservative_hw = log.log_start_offset();
            log.reset_high_watermark_for_recovery(conservative_hw);
        }
        for ab in aborted_to_record {
            if let Err(err) = log.record_aborted_txn(ab) {
                tracing::error!(
                    partition = %tp,
                    %err,
                    "failed to persist rebuilt aborted txn index entry"
                );
            }
        }
        let lso = psm.compute_lso(log.high_watermark());
        log.set_last_stable_offset(lso);
        self.producer_states.insert(tp.clone(), psm);
    }

    /// Rebuilds producer state & LSO across all partitions discovered on local disk.
    pub fn recover_all_partition_producer_states(&self) {
        for tp in self.storage.list_partitions() {
            if let Some(log_arc) = self.storage.get_partition(&tp) {
                self.rebuild_partition_producer_state(&tp, &log_arc);
            }
        }
    }

    /// Updates follower `ProducerStateManager`, `.txnindex`, and `LSO` when replicated batches
    /// arrive so a promoted leader preserves exact idempotence and `read_committed` isolation.
    pub fn apply_follower_batches_to_producer_state(
        &self,
        tp: &TopicPartition,
        raw_payload: &Bytes,
        log: &mut PartitionLog,
    ) {
        let Ok(batches) = split_raw_batches(raw_payload.clone()) else {
            return;
        };
        let mut psm = self.producer_states.entry(tp.clone()).or_default();
        for (hdr, frame) in &batches {
            if hdr.producer_id == NO_PRODUCER_ID {
                continue;
            }
            if hdr.is_control() {
                if let Ok(Some(is_commit)) = parse_control_batch_is_commit(frame) {
                    let first_off =
                        psm.complete_txn_with_epoch(hdr.producer_id, hdr.producer_epoch);
                    if !is_commit && let Some(first_offset) = first_off {
                        let _ = log.record_aborted_txn(AbortedTxn {
                            producer_id: hdr.producer_id,
                            first_offset,
                            last_offset: hdr.base_offset,
                            last_stable_offset: hdr.next_offset(),
                        });
                    }
                }
            } else {
                psm.record_batch(
                    hdr.producer_id,
                    hdr.producer_epoch,
                    hdr.base_sequence,
                    hdr.base_offset,
                    hdr.last_offset(),
                    hdr.max_timestamp,
                    hdr.is_transactional(),
                );
            }
        }
        let lso = psm.compute_lso(log.high_watermark());
        log.set_last_stable_offset(lso);
    }

    /// Synchronizes local storage generations, group offsets, share states & transaction state
    /// from the latest Raft `ClusterMetadata` whenever `metadata_version` advances.
    pub fn sync_coordinators_if_needed(&self) {
        let meta = self.metadata_cache.load();
        let ver = meta.metadata_version;
        let prev = self.last_synced_meta_version.load(Ordering::Acquire);
        if prev == ver {
            return;
        }
        if ver > 0 {
            let active_topics: BTreeMap<String, TopicId> = meta
                .topics
                .iter()
                .map(|(name, tmeta)| (name.clone(), tmeta.topic_id))
                .collect();
            let purged = self.storage.reconcile_topics(&active_topics);
            for tp in purged {
                self.leader_states.remove(&tp);
                self.producer_states.remove(&tp);
            }
        }
        if !meta.group_offsets.is_empty() || prev != 0 {
            self.group_coordinator
                .write()
                .sync_replicated_offsets(&meta.group_offsets);
        }
        if !meta.transactions.is_empty() {
            self.txn_coordinator
                .write()
                .import_replicated(&meta.transactions);
        }
        if !meta.share_states.is_empty() {
            self.share_coordinator
                .write()
                .import_replicated_states(&meta.share_states);
        }
        if !meta.streams_groups.is_empty() {
            let mut sc = self.streams_coordinator.write();
            for bytes in meta.streams_groups.values() {
                if let Ok(group) = serde_json::from_slice::<StreamsGroup>(bytes) {
                    sc.import_group(group);
                }
            }
        }
        self.last_synced_meta_version.store(ver, Ordering::Release);
    }

    /// Aborts any `Ongoing` transactions whose `transaction.timeout.ms` has expired so stale
    /// abandoned transactions cannot permanently block `read_committed` consumers on their partitions.
    pub async fn abort_expired_ongoing_transactions(self: &Arc<Self>) -> usize {
        self.sync_coordinators_if_needed();
        if self.raft.current_leader_id().await != Some(self.config.node_id) {
            return 0;
        }
        let now_ms = self.clock.now_ms();
        let (expired_plans, coord_epoch) = {
            let mut tc = self.txn_coordinator.write();
            let expired = tc.prepare_expired_ongoing_aborts(now_ms);
            (expired, tc.coordinator_epoch())
        };
        if expired_plans.is_empty() {
            return 0;
        }
        let mut aborted = 0usize;
        for (tid, prev_epoch, plan) in expired_plans {
            if let Err(err) = crate::dispatcher::txn::replicate_txn_state_pub(self, &tid).await {
                tracing::warn!(
                    transactional_id = %tid,
                    %err,
                    "failed to persist PrepareAbort for expired transaction; rolling back"
                );
                self.txn_coordinator
                    .write()
                    .rollback_fenced_abort(&tid, prev_epoch);
                continue;
            }
            match crate::dispatcher::txn::execute_end_txn_plan(
                self,
                &tid,
                plan,
                coord_epoch,
                now_ms,
            )
            .await
            {
                Ok(()) => aborted += 1,
                Err(err) => {
                    tracing::warn!(
                        transactional_id = %tid,
                        %err,
                        "expired transaction abort incomplete; PrepareAbort recovery will retry"
                    );
                }
            }
        }
        aborted
    }

    /// When this broker becomes the active Raft Controller, finishes any in-flight
    /// `PrepareCommit`/`PrepareAbort` transactions left behind by a crashed prior Controller.
    pub async fn recover_pending_transactions(self: &Arc<Self>) -> usize {
        self.sync_coordinators_if_needed();
        if self.raft.current_leader_id().await != Some(self.config.node_id) {
            return 0;
        }
        let (plans, coord_epoch) = {
            let tc = self.txn_coordinator.read();
            (tc.pending_prepare_plans(), tc.coordinator_epoch())
        };
        if plans.is_empty() {
            return 0;
        }
        let now_ms = self.clock.now_ms();
        let mut recovered = 0usize;
        for (tid, plan) in plans {
            match crate::dispatcher::txn::execute_end_txn_plan(
                self,
                &tid,
                plan,
                coord_epoch,
                now_ms,
            )
            .await
            {
                Ok(()) => recovered += 1,
                Err(err) => {
                    tracing::warn!(
                        transactional_id = %tid,
                        %err,
                        "pending transaction recovery incomplete; will retry on next tick"
                    );
                }
            }
        }
        recovered
    }
    /// Produces a single pre-built RecordBatch through the full Kafka Broker produce contract
    /// (`acks=-1`): executes locally when this node is the partition leader (enforcing
    /// `min.insync.replicas` & HW replication) or forwards over Kafka RPC to the actual leader.
    pub async fn produce_single_record(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
        raw_batch: Bytes,
    ) -> RkResult<i64> {
        self.sync_coordinators_if_needed();
        let meta = self.metadata_cache.load();
        let Some(tmeta) = meta.topics.get(topic) else {
            return Err(RkError::kafka(
                ErrorCode::UnknownTopicOrPartition,
                format!("unknown topic '{topic}'"),
            ));
        };
        let Some(pmeta) = tmeta.partitions.get(&partition) else {
            return Err(RkError::kafka(
                ErrorCode::UnknownTopicOrPartition,
                format!("unknown partition {topic}-{partition}"),
            ));
        };
        if pmeta.leader < 0 {
            return Err(RkError::kafka(
                ErrorCode::LeaderNotAvailable,
                format!("partition {topic}-{partition} currently has no active leader"),
            ));
        }

        let produce_req = ProduceRequest {
            transactional_id: None,
            acks: -1,
            timeout_ms: 10_000,
            topic_data: vec![TopicProduceData {
                name: topic.to_string(),
                partition_data: vec![PartitionProduceData {
                    index: partition,
                    records: Some(raw_batch),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };

        let resp = if pmeta.leader == self.config.node_id {
            let super_principal = self
                .config
                .security
                .super_users
                .first()
                .cloned()
                .unwrap_or_else(|| "User:ANONYMOUS".to_string());
            let mut conn = ConnectionContext::new("127.0.0.1".into(), false);
            conn.principal = super_principal;
            match crate::dispatcher::data::handle_produce(
                self,
                &conn,
                Some("rustkafka-admin-http"),
                9,
                produce_req,
            )
            .await?
            {
                Some(ResponseBody::Produce(r)) => r,
                _ => {
                    return Err(RkError::Internal(
                        "unexpected empty produce response on local leader".into(),
                    ));
                }
            }
        } else {
            let Some(leader_broker) = meta.brokers.get(&pmeta.leader) else {
                return Err(RkError::kafka(
                    ErrorCode::LeaderNotAvailable,
                    format!(
                        "leader broker {} not found in cluster metadata",
                        pmeta.leader
                    ),
                ));
            };
            let leader_addr = format!("{}:{}", leader_broker.host, leader_broker.port);
            match crate::replication_task::send_kafka_rpc(
                self.as_ref(),
                &leader_addr,
                9,
                1,
                &RequestBody::Produce(produce_req),
            )
            .await?
            {
                ResponseBody::Produce(r) => r,
                _ => {
                    return Err(RkError::Internal(format!(
                        "unexpected response forwarding Produce to leader {leader_addr}"
                    )));
                }
            }
        };

        let Some(pr) = resp
            .responses
            .first()
            .and_then(|tr| tr.partition_responses.first())
        else {
            return Err(RkError::Internal("empty produce partition response".into()));
        };
        if pr.error_code != ErrorCode::None.code() {
            let ec = ErrorCode::from_code(pr.error_code);
            return Err(RkError::kafka(
                ec,
                pr.error_message
                    .clone()
                    .unwrap_or_else(|| format!("produce failed with error code {}", pr.error_code)),
            ));
        }
        Ok(pr.base_offset)
    }

    pub fn persist_offsets(&self) {
        let Some(path) = &self.offsets_path else {
            return;
        };
        // Serialize backup writes and snapshot export under a lock so concurrent
        // OffsetCommits never race on the shared `.tmp` file or overwrite newer
        // snapshots with stale ones.
        let _guard = self.offsets_persist_lock.lock();
        let snapshot = self.group_coordinator.read().export_all_offsets();
        match serde_json::to_vec(&snapshot) {
            Ok(bytes) => {
                let tmp = path.with_extension("json.tmp");
                let res: std::io::Result<()> = (|| {
                    use std::io::Write;
                    let mut f = std::fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(&tmp)?;
                    f.write_all(&bytes)?;
                    f.sync_all()?;
                    drop(f);
                    std::fs::rename(&tmp, path)?;
                    #[cfg(unix)]
                    if let Some(parent) = path.parent() {
                        std::fs::File::open(parent)?.sync_all()?;
                    }
                    Ok(())
                })();
                if let Err(err) = res {
                    let _ = std::fs::remove_file(&tmp);
                    tracing::warn!(path = %path.display(), %err, "failed to persist local offsets backup");
                }
            }
            Err(err) => {
                tracing::warn!(%err, "failed to serialize local offsets backup");
            }
        }
    }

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
            let topic_tiered = match tmeta.configs.get("remote.storage.enable").map(String::as_str)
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
                log.sealed_segments_for_offload(&uploaded_bases)?
            };

            for snap in snapshots {
                let seg_id = Uuid::new_v4().to_string();
                let prefix = self.config.tiered_storage.s3_prefix.trim_matches('/');
                let object_key = format!(
                    "{prefix}/{}-{}/{:020}-{seg_id}.log",
                    tp.topic, tp.partition, snap.base_offset
                );
                remote.upload_segment(&object_key, snap.raw_log_bytes).await?;
                let rmeta = RemoteSegmentMetadata {
                    segment_id: seg_id,
                    topic: tp.topic.clone(),
                    partition: tp.partition,
                    base_offset: snap.base_offset,
                    end_offset: snap.end_offset,
                    max_timestamp: snap.max_timestamp,
                    size_bytes: snap.size_bytes,
                    object_key,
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
                self.raft
                    .propose(MetadataCommand::AddRemoteSegment(rmeta))
                    .await?;
                uploaded_bases.insert(snap.base_offset);
                uploaded_count += 1;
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
            if local_ret_ms >= 0 || local_ret_bytes >= 0 {
                let _ = log_arc.write().evict_offloaded_local_segments(
                    &uploaded_bases,
                    local_ret_ms,
                    local_ret_bytes,
                    now_ms,
                );
            }

            // Global retention cleanup for expired remote segments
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
                        if rs.max_timestamp >= 0
                            && now_ms.saturating_sub(rs.max_timestamp) > global_ret_ms
                        {
                            let _ = remote.delete_segment(&rs.object_key).await;
                            let _ = self
                                .raft
                                .propose(MetadataCommand::DeleteRemoteSegment {
                                    topic: tp.topic.clone(),
                                    partition: tp.partition,
                                    segment_id: rs.segment_id.clone(),
                                })
                                .await;
                            new_global_start = Some(rs.end_offset);
                        }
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

/// Complete RustKafka Broker runtime supporting Standalone, Ephemeral, and Multi-Node Cluster modes.
pub struct Broker {
    inner: Arc<BrokerInner>,
    kafka_addr: SocketAddr,
    cluster_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    _ephemeral_dir: Option<TempDir>,
}

impl Broker {
    /// Starts a zero-config ephemeral Broker on random local ports (ideal for tests & CI).
    pub async fn start_ephemeral() -> RkResult<Self> {
        Self::start(Config::ephemeral()).await
    }

    /// Starts the Broker using the supplied configuration.
    pub async fn start(config: Config) -> RkResult<Self> {
        Self::start_with_faults(config, Arc::new(PosixIo::new()), None).await
    }

    /// Starts the Broker with injectable storage I/O and network chaos hooks for fault testing.
    pub async fn start_with_faults(
        config: Config,
        io: Arc<dyn StorageIo>,
        chaos: Option<Arc<ChaosNetworkController>>,
    ) -> RkResult<Self> {
        config.validate()?;
        let hw = HardwareProfile::detect();
        let mem_budget_bytes = config.effective_memory_budget_bytes(&hw)?;
        let hot_tail_bytes = config.effective_hot_tail_cache_bytes(&hw)?;
        let segment_size_bytes = config.segment_size_bytes()?;
        let max_message_bytes = config.max_message_bytes()?;

        let (data_dirs, ephemeral_dir) = if config.mode == RunMode::Ephemeral {
            let td = tempfile::tempdir()?;
            (vec![td.path().to_path_buf()], Some(td))
        } else {
            (config.data_dirs.clone(), None)
        };

        let log_cfg = PartitionLogConfig {
            segment_size_bytes,
            hot_tail_cache_bytes: hot_tail_bytes,
            global_hot_tail_budget: None,
            flush_policy: config.advanced.flush_policy,
            log_append_time: false,
        };
        let storage = Arc::new(StorageManager::open_with_io(data_dirs.clone(), log_cfg, io)?);

        // Bind Kafka listener first so port=0 ephemeral binds resolve before broker registration
        let kafka_listener = TcpListener::bind(&config.listen_addr).await?;
        let kafka_addr = kafka_listener.local_addr()?;

        let tls_acceptor = if config.security.tls {
            let cert = config.security.cert_path.as_ref().unwrap();
            let key = config.security.key_path.as_ref().unwrap();
            Some(build_tls_acceptor(
                cert,
                key,
                config.security.ca_cert_path.as_deref(),
                config.security.require_client_cert,
            )?)
        } else {
            None
        };
        let tls_connector = if config.security.tls {
            Some(build_tls_connector(
                config.security.ca_cert_path.as_deref(),
                config.security.cert_path.as_deref(),
                config.security.key_path.as_deref(),
            )?)
        } else {
            None
        };
        let cluster_tls_enabled = config.security.tls || config.security.cluster_tls;
        let cluster_security = if cluster_tls_enabled || config.security.cluster_auth_token.is_some() {
            let (acceptor, connector) = if cluster_tls_enabled {
                let cert = config.security.cert_path.as_ref().unwrap();
                let key = config.security.key_path.as_ref().unwrap();
                let acc = build_tls_acceptor(
                    cert,
                    key,
                    config.security.ca_cert_path.as_deref(),
                    config.security.require_client_cert,
                )?;
                let conn = build_tls_connector(
                    config.security.ca_cert_path.as_deref(),
                    config.security.cert_path.as_deref(),
                    config.security.key_path.as_deref(),
                )?;
                (Some(acc), Some(conn))
            } else {
                (None, None)
            };
            ClusterTransportSecurity {
                acceptor,
                connector,
                server_name_override: config.security.inter_broker_tls_server_name.clone(),
                auth_token: config.security.cluster_auth_token.clone(),
            }
        } else {
            ClusterTransportSecurity::default()
        };

        let cluster_id = config
            .cluster_id
            .clone()
            .unwrap_or_else(|| format!("rk-{}", Uuid::new_v4()));
        let metadata_cache = MetadataCache::new(ClusterMetadata::new(cluster_id));

        let raft_dir: Option<PathBuf> = if config.mode == RunMode::Ephemeral {
            None
        } else {
            Some(data_dirs[0].join(format!("{}-0", rk_common::INTERNAL_CLUSTER_METADATA_TOPIC)))
        };

        let raft = ControllerRaftNode::start_with_security(
            config.node_id,
            &config.cluster_addr,
            raft_dir.as_deref(),
            Arc::clone(&metadata_cache),
            chaos.clone(),
            cluster_security,
        )
        .await?;
        let cluster_addr = raft.local_rpc_addr();
        let advertise_cluster_addr = format!("{}:{}", config.advertise_host, cluster_addr.port());

        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let broker_info = BrokerInfo {
            node_id: config.node_id,
            host: config.advertise_host.clone(),
            port: kafka_addr.port() as i32,
            cluster_addr: advertise_cluster_addr.clone(),
            rack: config.rack.clone(),
            epoch: 1,
            fenced: false,
            last_heartbeat_ms: clock.now_ms(),
        };

        // Join existing seed cluster OR bootstrap fresh 1-voter Raft quorum
        let other_seeds: Vec<&String> = config
            .seed_nodes
            .iter()
            .filter(|s| s.as_str() != advertise_cluster_addr.as_str() && s.as_str() != cluster_addr.to_string().as_str())
            .collect();

        if config.mode == RunMode::Cluster && !other_seeds.is_empty() {
            let mut joined = false;
            for seed in other_seeds {
                if raft
                    .join_cluster(seed, advertise_cluster_addr.clone(), broker_info.clone(), 5)
                    .await
                    .is_ok()
                {
                    joined = true;
                    break;
                }
            }
            if !joined {
                let effective_cid = metadata_cache.load().cluster_id.clone();
                raft.bootstrap_single_node(advertise_cluster_addr).await?;
                let _ = raft.propose(MetadataCommand::SetClusterId(effective_cid)).await?;
                let _ = raft.propose(MetadataCommand::RegisterBroker(broker_info)).await?;
            }
        } else {
            let effective_cid = metadata_cache.load().cluster_id.clone();
            raft.bootstrap_single_node(advertise_cluster_addr).await?;
            let _ = raft.propose(MetadataCommand::SetClusterId(effective_cid)).await?;
            let _ = raft.propose(MetadataCommand::RegisterBroker(broker_info)).await?;
        }

        let authorizer = Authorizer::new(
            config.security.acl_enabled,
            config.security.super_users.clone(),
        );
        let jwks_validator = Arc::new(JwksValidator::from_security_config(&config.security));
        let kerberos_auth = if let Some(kt_path) = &config.security.kerberos_keytab_path {
            Some(Arc::new(KerberosAuthenticator::from_keytab_file(
                kt_path,
                config.security.kerberos_service_name.clone(),
                config.security.kerberos_allowed_clock_skew_secs,
            )?))
        } else {
            None
        };
        let remote_storage = build_remote_storage(
            &config.tiered_storage,
            config.security.ca_cert_path.as_deref(),
        )?;

        let offsets_path = if config.mode == RunMode::Ephemeral {
            None
        } else {
            Some(data_dirs[0].join("consumer_offsets.json"))
        };
        let mut group_coord = GroupCoordinator::new(
            config.advanced.group_min_session_timeout_ms,
            config.advanced.group_max_session_timeout_ms,
        );
        if let Some(path) = &offsets_path
            && let Ok(bytes) = std::fs::read(path)
            && let Ok(loaded) = serde_json::from_slice(&bytes)
        {
            group_coord.import_all_offsets(loaded);
        }

        let inner = Arc::new(BrokerInner {
            group_coordinator: RwLock::new(group_coord),
            share_coordinator: RwLock::new(ShareGroupCoordinator::default()),
            streams_coordinator: RwLock::new(StreamsGroupCoordinator::default()),
            txn_coordinator: RwLock::new(TransactionCoordinator::new(10_000)),
            producer_states: DashMap::new(),
            leader_states: DashMap::new(),
            purgatory: Arc::new(Purgatory::new()),
            authorizer,
            jwks_validator,
            kerberos_auth,
            quotas: QuotaEnforcer::new(),
            metrics: Arc::new(BrokerMetrics::default()),
            memory_budget: MemoryBudget::new(mem_budget_bytes),
            kafka_port: kafka_addr.port(),
            max_message_bytes,
            clock,
            storage,
            metadata_cache,
            raft,
            chaos,
            tls_acceptor,
            tls_connector,
            remote_storage,
            offsets_path,
            offsets_persist_lock: Mutex::new(()),
            last_synced_meta_version: AtomicU64::new(0),
            config,
        });
        inner.sync_coordinators_if_needed();
        inner.recover_all_partition_producer_states();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // Spawn Kafka TCP/TLS accept loop
        let accept_inner = Arc::clone(&inner);
        let mut accept_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accept_shutdown.changed() => break,
                    res = kafka_listener.accept() => {
                        match res {
                            Ok((stream, peer)) => {
                                let _ = stream.set_nodelay(true);
                                let b = Arc::clone(&accept_inner);
                                let peer_host = peer.ip().to_string();
                                tokio::spawn(async move {
                                    b.metrics.active_connections.fetch_add(1, Ordering::Relaxed);
                                    if let Some(acceptor) = &b.tls_acceptor {
                                        if let Ok(tls_stream) = acceptor.accept(stream).await {
                                            let _ = handle_connection(b.clone(), tls_stream, peer_host).await;
                                        }
                                    } else {
                                        let _ = handle_connection(b.clone(), stream, peer_host).await;
                                    }
                                    b.metrics.active_connections.fetch_sub(1, Ordering::Relaxed);
                                });
                            }
                            Err(err) => {
                                tracing::warn!(%err, "Kafka TCP accept error; backing off briefly");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
        });

        // Spawn multi-node data-plane ReplicaFetcher & ISR monitor
        let repl_inner = Arc::clone(&inner);
        let repl_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            run_replication_loop(repl_inner, repl_shutdown).await;
        });

        // Spawn background maintenance loop (periodic flush, retention, consumer session expiry)
        let maint_inner = Arc::clone(&inner);
        let mut maint_shutdown = shutdown_rx;
        tokio::spawn(async move {
            let flush_interval = Duration::from_millis(
                maint_inner.config.advanced.flush_interval_ms.max(50),
            );
            let flush_in_flight = Arc::new(AtomicBool::new(false));
            let compact_in_flight = Arc::new(AtomicBool::new(false));
            let mut ticks = 0u64;
            loop {
                tokio::select! {
                    _ = maint_shutdown.changed() => break,
                    _ = tokio::time::sleep(flush_interval) => {
                        ticks += 1;
                        if maint_inner.config.advanced.flush_policy == FlushPolicy::Periodic
                            && flush_in_flight
                                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                        {
                            let mut targets = Vec::new();
                            for tp in maint_inner.storage.list_partitions() {
                                if let Some(l) = maint_inner.storage.get_partition(&tp) {
                                    let maybe = l.read().take_dirty_flush_targets();
                                    if let Some((io, paths)) = maybe {
                                        targets.push((l, io, paths));
                                    }
                                }
                            }
                            if targets.is_empty() {
                                flush_in_flight.store(false, Ordering::Release);
                            } else {
                                let flag = Arc::clone(&flush_in_flight);
                                tokio::task::spawn_blocking(move || {
                                    struct ResetFlag(Arc<AtomicBool>);
                                    impl Drop for ResetFlag {
                                        fn drop(&mut self) {
                                            self.0.store(false, Ordering::Release);
                                        }
                                    }
                                    let _guard = ResetFlag(flag);
                                    for (log, io, paths) in targets {
                                        for path in paths {
                                            if io.exists(&path) && io.sync_file(&path).is_err() {
                                                log.read().mark_dirty();
                                            }
                                        }
                                        let _ = log.read().persist_high_watermark_if_dirty();
                                    }
                                });
                            }
                        }
                        // Every ~1 second sync topic generations, abort expired Ongoing txns,
                        // recover Prepare* txns, and compact sealed segments off-lock.
                        if ticks.is_multiple_of(10) {
                            maint_inner.sync_coordinators_if_needed();
                            let _ = maint_inner.abort_expired_ongoing_transactions().await;
                            let _ = maint_inner.recover_pending_transactions().await;
                            if compact_in_flight
                                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                            {
                                let now_ms = maint_inner.clock.now_ms();
                                let meta = maint_inner.metadata_cache.load();
                                let mut jobs = Vec::new();
                                for tp in maint_inner.storage.list_partitions() {
                                    if let Some(tmeta) = meta.topics.get(&tp.topic)
                                        && tmeta
                                            .configs
                                            .get("cleanup.policy")
                                            .is_some_and(|v| {
                                                v.split(',').any(|p| p.trim() == "compact")
                                            })
                                    {
                                        let del_ret = tmeta
                                            .configs
                                            .get("delete.retention.ms")
                                            .and_then(|v| v.parse::<i64>().ok())
                                            .unwrap_or(86_400_000);
                                        if let Some(l) = maint_inner.storage.get_partition(&tp) {
                                            let snap = l
                                                .read()
                                                .snapshot_sealed_for_compaction_at(now_ms, del_ret);
                                            if let Some((io, inputs, aborted_txns)) = snap {
                                                jobs.push((tp, l, io, inputs, aborted_txns, del_ret));
                                            }
                                        }
                                    }
                                }
                                if jobs.is_empty() {
                                    compact_in_flight.store(false, Ordering::Release);
                                } else {
                                    let flag = Arc::clone(&compact_in_flight);
                                    tokio::task::spawn_blocking(move || {
                                        struct ResetFlag(Arc<AtomicBool>);
                                        impl Drop for ResetFlag {
                                            fn drop(&mut self) {
                                                self.0.store(false, Ordering::Release);
                                            }
                                        }
                                        let _guard = ResetFlag(flag);
                                        for (tp, log_arc, io, inputs, aborted_txns, del_ret) in jobs {
                                            let t0 = std::time::Instant::now();
                                            match prepare_compaction(
                                                &inputs,
                                                &aborted_txns,
                                                now_ms,
                                                del_ret,
                                                io.as_ref(),
                                            ) {
                                                Ok(staged) => {
                                                    match log_arc
                                                        .write()
                                                        .apply_staged_compaction(staged)
                                                    {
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
                                                    }
                                                }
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
                            }
                        }
                        // Tiered storage offload cycle according to configured offload_interval_ms
                        let offload_ticks =
                            (maint_inner.config.tiered_storage.offload_interval_ms / 100).max(1);
                        if maint_inner.remote_storage.is_some()
                            && ticks.is_multiple_of(offload_ticks)
                            && let Err(err) = maint_inner.run_tiered_storage_cycle().await
                        {
                            tracing::warn!("tiered storage cycle failed: {err}");
                        }
                        // Every ~5 seconds check expired Classic & KIP-848 group members & topic-aware retention
                        if ticks.is_multiple_of(50) {
                            let now_ms = maint_inner.clock.now_ms();
                            let meta = maint_inner.metadata_cache.load();
                            maint_inner
                                .group_coordinator
                                .write()
                                .expire_timed_out_members_with_metadata(now_ms, &meta, 45_000);
                            let global_ret_ms = maint_inner.config.retention_ms().unwrap_or(-1);
                            let global_ret_bytes = maint_inner.config.retention_bytes().unwrap_or(-1);
                            let mut retention_cleaned_partitions = 0usize;
                            let mut retention_deleted_segments = 0usize;
                            for tp in maint_inner.storage.list_partitions() {
                                let tmeta = meta.topics.get(&tp.topic);
                                let cleanup_policy = tmeta
                                    .and_then(|t| t.configs.get("cleanup.policy"))
                                    .map(String::as_str)
                                    .unwrap_or("delete");
                                if !cleanup_policy
                                    .split(',')
                                    .any(|p| p.trim() == "delete")
                                {
                                    continue;
                                }
                                let is_tiered = maint_inner.remote_storage.is_some()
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
                                if let Some(l) = maint_inner.storage.get_partition(&tp) {
                                    match l.write().enforce_retention(ret_ms, ret_bytes, now_ms) {
                                        Ok(deleted) if deleted > 0 => {
                                            retention_cleaned_partitions += 1;
                                            retention_deleted_segments += deleted;
                                        }
                                        Ok(_) => {}
                                        Err(err) => {
                                            tracing::warn!(
                                                partition = %tp,
                                                %err,
                                                "retention enforcement failed"
                                            );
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
                    }
                }
            }
        });

        Ok(Self {
            inner,
            kafka_addr,
            cluster_addr,
            shutdown_tx,
            _ephemeral_dir: ephemeral_dir,
        })
    }

    pub fn kafka_addr(&self) -> SocketAddr {
        self.kafka_addr
    }

    pub fn cluster_addr(&self) -> SocketAddr {
        self.cluster_addr
    }

    pub fn inner(&self) -> &Arc<BrokerInner> {
        &self.inner
    }

    /// Graceful Controlled Shutdown:
    /// 1. Transfers partition leadership to healthy ISR peers (zero downtime rolling upgrade).
    /// 2. Stops accept & background loops.
    /// 3. Flushes all partition segments and writes `.rustkafka_cleanshutdown`.
    /// 4. Shuts down Control Plane Raft node.
    pub async fn shutdown(self) -> RkResult<()> {
        let meta = self.inner.metadata_cache.load();
        let transfers = plan_controlled_shutdown_transfers(&meta, self.inner.config.node_id);
        for (tp, _) in transfers {
            let _ = tokio::time::timeout(
                Duration::from_millis(500),
                self.inner.raft.propose(MetadataCommand::ElectLeader {
                    topic: tp.topic,
                    partition: tp.partition,
                    preferred_only: false,
                    allow_unclean: false,
                }),
            )
            .await;
        }

        if meta.active_brokers().len() > 1 {
            let _ = tokio::time::timeout(
                Duration::from_millis(500),
                self.inner.raft.propose(MetadataCommand::FenceBroker {
                    node_id: self.inner.config.node_id,
                }),
            )
            .await;
        }

        let _ = self.shutdown_tx.send(true);
        self.inner.persist_offsets();
        self.inner.storage.flush_all_and_mark_clean_shutdown()?;
        let _ = tokio::time::timeout(Duration::from_secs(2), self.inner.raft.shutdown()).await;
        Ok(())
    }

    /// Simulates an abrupt `SIGKILL` crash without controlled leadership transfer or fencing.
    pub async fn crash_ungracefully(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(1), self.inner.raft.shutdown()).await;
    }
}

async fn handle_connection<S>(
    inner: Arc<BrokerInner>,
    mut stream: S,
    peer_host: String,
) -> RkResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let require_auth = inner.config.security.auth != AuthMode::None;
    let mut conn = ConnectionContext::new(peer_host, require_auth);
    let mut read_buf = BytesMut::with_capacity(64 * 1024);

    loop {
        while read_buf.len() < 4 {
            match stream.read_buf(&mut read_buf).await {
                Ok(0) | Err(_) => return Ok(()),
                Ok(_) => {}
            }
        }
        let frame_len =
            u32::from_be_bytes([read_buf[0], read_buf[1], read_buf[2], read_buf[3]]) as usize;
        if frame_len == 0 || frame_len > inner.max_message_bytes.saturating_add(1024 * 1024) {
            break;
        }

        // Backpressure: acquire global memory permit before buffering frame payload in RAM
        let _permit = inner.memory_budget.acquire(frame_len).await?;
        let total_needed = 4 + frame_len;
        if read_buf.len() < total_needed {
            read_buf.reserve(total_needed - read_buf.len());
            while read_buf.len() < total_needed {
                match stream.read_buf(&mut read_buf).await {
                    Ok(0) | Err(_) => return Ok(()),
                    Ok(_) => {}
                }
            }
        }
        read_buf.advance(4);
        let payload = read_buf.split_to(frame_len).freeze();

        match decode_request_frame(payload) {
            Ok(FrameDecodeResult::UnsupportedApiVersions { correlation_id }) => {
                let frame = encode_unsupported_api_versions_response(
                    correlation_id,
                    build_api_versions_response(),
                )?;
                stream.write_all(&frame).await?;
            }
            Ok(FrameDecodeResult::Request(req)) => {
                let api_key = req.api_key;
                let api_version = req.api_version;
                let correlation_id = req.correlation_id;
                match dispatch_request(&inner, &mut conn, *req).await {
                    Ok(Some(resp_body)) => {
                        let chunks = encode_response_frame_vectored(
                            api_key,
                            api_version,
                            correlation_id,
                            &resp_body,
                        )?;
                        write_all_vectored(&mut stream, &chunks).await?;
                    }
                    Ok(None) => {
                        // Produce with acks=0 sends no response
                    }
                    Err(e) => {
                        tracing::debug!(?api_key, err = %e, "request failed");
                        break;
                    }
                }
            }
            Err(e) => {
                tracing::debug!(err = %e, "protocol decode failed");
                break;
            }
        }
    }
    Ok(())
}

async fn write_all_vectored<S>(stream: &mut S, chunks: &[Bytes]) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut idx = 0usize;
    let mut offset = 0usize;
    while idx < chunks.len() {
        while idx < chunks.len() && offset >= chunks[idx].len() {
            idx += 1;
            offset = 0;
        }
        if idx >= chunks.len() {
            break;
        }
        let remaining = (chunks.len() - idx).min(64);
        let mut slices = [IoSlice::new(&[]); 64];
        slices[0] = IoSlice::new(&chunks[idx][offset..]);
        for k in 1..remaining {
            slices[k] = IoSlice::new(&chunks[idx + k]);
        }
        let written = stream.write_vectored(&slices[..remaining]).await?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write_vectored returned 0 bytes",
            ));
        }
        let mut rem = written;
        while rem > 0 && idx < chunks.len() {
            let avail = chunks[idx].len() - offset;
            if rem >= avail {
                rem -= avail;
                idx += 1;
                offset = 0;
            } else {
                offset += rem;
                rem = 0;
            }
        }
    }
    Ok(())
}
