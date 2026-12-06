use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rk_common::fs::write_atomic_durable;
use rk_common::{
    Clock, ErrorCode, MemoryBudget, NO_PRODUCER_ID, Offset, RkError, RkResult, SystemClock,
    TopicId, TopicPartition,
};
use rk_config::{Config, HardwareProfile, RunMode, SecurityConfig};
use rk_coordinator::{
    GroupCoordinator, ProducerStateManager, ShareGroupCoordinator, StreamsGroup,
    StreamsGroupCoordinator, TransactionCoordinator,
};
use rk_metadata::{
    BrokerInfo, ClusterMetadata, MetadataApplyResult, MetadataCache, MetadataCommand,
};
use rk_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use rk_protocol::{
    RecordBatchHeader, RequestBody, ResponseBody, decode_batch_records,
    parse_control_batch_is_commit, split_raw_batches,
};
use rk_raft::{ChaosNetworkController, ClusterTransportSecurity, ControllerRaftNode};
use rk_replication::{LeaderReplicaState, plan_controlled_shutdown_transfers};
use rk_security::{
    Authorizer, JwksValidator, KerberosAuthenticator, OP_WRITE, QuotaEnforcer, RESOURCE_TOPIC,
    build_tls_acceptor, build_tls_connector, extract_peer_principal,
};
use rk_storage::{
    AbortedTxn, PartitionLog, PartitionLogConfig, PosixIo, RemoteStorageManager, StorageIo,
    StorageManager, build_remote_storage,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinHandle;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use uuid::Uuid;

use crate::connection::{ConnectionContext, TLS_HANDSHAKE_TIMEOUT, handle_connection};
use crate::fetch_session::FetchSessionCache;
use crate::inter_broker_client::send_kafka_rpc;
use crate::maintenance::spawn_maintenance_loop;
use crate::metrics::BrokerMetrics;
use crate::purgatory::Purgatory;
use crate::replication_task::run_replication_loop;
use crate::tiered::spawn_tiered_storage_loop;

/// Single committed, non-aborted record decoded for admin preview APIs.
#[derive(Debug, Clone)]
pub struct PreviewedRecord {
    pub partition: i32,
    pub offset: Offset,
    pub timestamp: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Option<Bytes>)>,
}

/// Applies a single record batch header + raw frame to a `ProducerStateManager`, returning
/// an `AbortedTxn` index entry whenever an ABORT control marker completes an open transaction.
fn apply_batch_to_producer_state(
    psm: &mut ProducerStateManager,
    hdr: &RecordBatchHeader,
    raw: &[u8],
) -> RkResult<Option<AbortedTxn>> {
    if hdr.producer_id == NO_PRODUCER_ID {
        return Ok(None);
    }
    if hdr.is_control() {
        if let Some(is_commit) = parse_control_batch_is_commit(raw)? {
            let first_off = psm.complete_txn_with_epoch(hdr.producer_id, hdr.producer_epoch);
            if !is_commit && let Some(first_offset) = first_off {
                return Ok(Some(AbortedTxn {
                    producer_id: hdr.producer_id,
                    first_offset,
                    last_offset: hdr.base_offset,
                    last_stable_offset: hdr.next_offset(),
                }));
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
    Ok(None)
}

fn build_tls_pair(sec: &SecurityConfig) -> RkResult<(TlsAcceptor, TlsConnector)> {
    let cert = sec
        .cert_path
        .as_ref()
        .ok_or_else(|| RkError::Config("TLS enabled without security.cert_path".into()))?;
    let key = sec
        .key_path
        .as_ref()
        .ok_or_else(|| RkError::Config("TLS enabled without security.key_path".into()))?;
    let acceptor = build_tls_acceptor(
        cert,
        key,
        sec.ca_cert_path.as_deref(),
        sec.require_client_cert,
    )?;
    let connector = build_tls_connector(sec.ca_cert_path.as_deref(), Some(cert), Some(key))?;
    Ok((acceptor, connector))
}

async fn bootstrap_single_node_and_register(
    raft: &ControllerRaftNode,
    metadata_cache: &MetadataCache,
    advertise_cluster_addr: String,
    broker_info: BrokerInfo,
) -> RkResult<()> {
    let effective_cid = metadata_cache.load().cluster_id.clone();
    raft.bootstrap_single_node(advertise_cluster_addr).await?;
    let _ = raft
        .propose(MetadataCommand::SetClusterId(effective_cid))
        .await?;
    let _ = raft
        .propose(MetadataCommand::RegisterBroker(broker_info))
        .await?;
    Ok(())
}

pub struct BrokerInner {
    pub config: Config,
    pub kafka_port: u16,
    pub max_message_bytes: usize,
    pub socket_request_max_bytes: usize,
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
    pub fetch_sessions: RwLock<FetchSessionCache>,
    /// Per-transactional_id async mutex preventing concurrent `EndTxn` / background timeout abort races.
    pub txn_end_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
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
    sync_coordinators_lock: Mutex<()>,
    pub last_synced_meta_version: AtomicU64,
    pub connection_semaphore: Arc<Semaphore>,
    connection_drained: Arc<Notify>,
    pub(crate) flush_in_flight: Arc<AtomicBool>,
    pub(crate) compact_in_flight: Arc<AtomicBool>,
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

    /// Removes a partition's local log files and purges all associated in-memory runtime state
    /// (`leader_states`, `producer_states`, and `purgatory` waiters).
    pub fn purge_local_partition(&self, tp: &TopicPartition) {
        let _ = self.storage.delete_partition(tp);
        self.leader_states.remove(tp);
        self.producer_states.remove(tp);
        self.purgatory.remove_partition(tp);
    }

    /// Proposes a Raft metadata command that expects `MetadataApplyResult::Ok`, mapping
    /// consensus or application errors into `(ErrorCode, message)` for Kafka RPC handlers.
    pub(crate) async fn propose_unit(
        &self,
        cmd: MetadataCommand,
    ) -> Result<(), (ErrorCode, String)> {
        match self.raft.propose(cmd).await {
            Ok(MetadataApplyResult::Ok) => Ok(()),
            Ok(MetadataApplyResult::Error(ec, msg)) => Err((ec, msg)),
            Ok(_) => Err((
                ErrorCode::UnknownServerError,
                "unexpected metadata apply result".into(),
            )),
            Err(err) => Err((err.to_error_code(), err.to_string())),
        }
    }

    /// Updates a partition log's high watermark and recomputes its `read_committed` LSO
    /// consistently from `producer_states`.
    pub(crate) fn advance_hw_and_lso(
        &self,
        tp: &TopicPartition,
        log: &mut PartitionLog,
        new_hw: Offset,
    ) {
        log.set_high_watermark(new_hw);
        let lso = self
            .producer_states
            .get(tp)
            .map(|psm| psm.compute_lso(log.high_watermark()))
            .unwrap_or_else(|| log.high_watermark());
        log.set_last_stable_offset(lso);
    }

    /// Reads committed, non-aborted records from a locally hosted partition up to LSO
    /// (`read_committed` isolation) for Admin HTTP message preview, propagating storage or
    /// batch decode errors explicitly instead of silently returning partial results.
    pub fn preview_committed_messages(
        &self,
        tp: &TopicPartition,
        requested_offset: Option<Offset>,
        per_partition_limit: i64,
    ) -> RkResult<Vec<PreviewedRecord>> {
        let Some(log_arc) = self.storage.get_partition(tp) else {
            return Ok(Vec::new());
        };
        let log = log_arc.read();
        let log_start = log.log_start_offset();
        let visible_end = log.last_stable_offset();
        if visible_end <= log_start {
            return Ok(Vec::new());
        }
        let start = match requested_offset {
            Some(req_off) => req_off.clamp(log_start, visible_end),
            None => visible_end
                .saturating_sub(per_partition_limit.max(1))
                .max(log_start),
        };
        let fr = log.read(start, 1024 * 1024, true, false)?;
        let mut aborted_ranges: HashMap<i64, Vec<(i64, i64)>> = HashMap::new();
        for at in &fr.aborted_txns {
            aborted_ranges
                .entry(at.producer_id)
                .or_default()
                .push((at.first_offset, at.last_offset));
        }

        let mut records = Vec::new();
        for (_, frame) in fr.batches {
            let (hdr, recs) = decode_batch_records(&frame)?;
            if hdr.is_control() {
                continue;
            }
            if hdr.is_transactional()
                && aborted_ranges.get(&hdr.producer_id).is_some_and(|ranges| {
                    ranges
                        .iter()
                        .any(|&(lo, hi)| hdr.base_offset >= lo && hdr.base_offset <= hi)
                })
            {
                continue;
            }
            for r in recs {
                let off = hdr.base_offset + i64::from(r.offset_delta);
                if off < start || off >= visible_end {
                    continue;
                }
                records.push(PreviewedRecord {
                    partition: tp.partition,
                    offset: off,
                    timestamp: hdr.base_timestamp + r.timestamp_delta,
                    key: r.key,
                    value: r.value,
                    headers: r.headers.into_iter().map(|h| (h.key, h.value)).collect(),
                });
            }
        }
        Ok(records)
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
                if let Some(ab) = apply_batch_to_producer_state(&mut psm, hdr, raw)? {
                    aborted_to_record.push(ab);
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
            match apply_batch_to_producer_state(&mut psm, hdr, frame) {
                Ok(Some(ab)) => {
                    if let Err(err) = log.record_aborted_txn(ab) {
                        tracing::error!(
                            partition = %tp,
                            %err,
                            "failed to persist follower aborted txn index entry"
                        );
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        partition = %tp,
                        %err,
                        "failed to parse control batch while updating follower producer state"
                    );
                }
            }
        }
        let lso = psm.compute_lso(log.high_watermark());
        log.set_last_stable_offset(lso);
    }

    /// Synchronizes local storage generations, group offsets, share states, streams groups &
    /// transaction state from the latest Raft `ClusterMetadata` strictly monotonically.
    pub fn sync_coordinators_if_needed(&self) {
        let fast_ver = self.metadata_cache.load().metadata_version;
        if fast_ver <= self.last_synced_meta_version.load(Ordering::Acquire) {
            return;
        }
        let _sync_guard = self.sync_coordinators_lock.lock();
        let meta = self.metadata_cache.load();
        let ver = meta.metadata_version;
        let prev = self.last_synced_meta_version.load(Ordering::Acquire);
        if ver <= prev {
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
                self.purgatory.remove_partition(&tp);
            }
        }
        if !meta.group_offsets.is_empty() || prev != 0 {
            self.group_coordinator
                .write()
                .sync_replicated_offsets(&meta.group_offsets);
        }
        if !meta.transactions.is_empty() || prev != 0 {
            self.txn_coordinator
                .write()
                .import_replicated(&meta.transactions);
        }
        if !meta.share_states.is_empty() || prev != 0 {
            self.share_coordinator
                .write()
                .import_replicated_states(&meta.share_states);
        }
        if !meta.streams_groups.is_empty() || prev != 0 {
            let mut decoded = BTreeMap::new();
            for (gid, bytes) in &meta.streams_groups {
                if let Ok(group) = serde_json::from_slice::<StreamsGroup>(bytes) {
                    decoded.insert(gid.clone(), group);
                }
            }
            self.streams_coordinator
                .write()
                .sync_replicated_groups(&decoded);
        }
        self.last_synced_meta_version.store(ver, Ordering::Release);
    }

    /// Returns the per-`transactional_id` serialization mutex used to guard `EndTxn`,
    /// `InitProducerId` abort takeover, and background timeout/failover recovery.
    pub fn txn_end_lock(&self, transactional_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.txn_end_locks
            .entry(transactional_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Returns the monotonic coordinator epoch tied to the current Control Plane Raft term.
    pub fn current_coordinator_epoch(&self) -> i32 {
        let raft_ep = self.raft.current_term_epoch();
        let mut tc = self.txn_coordinator.write();
        tc.set_coordinator_epoch(raft_ep);
        tc.coordinator_epoch()
    }

    /// Aborts any `Ongoing` transactions whose `transaction.timeout.ms` has expired so stale
    /// abandoned transactions cannot permanently block `read_committed` consumers on their partitions.
    pub async fn abort_expired_ongoing_transactions(self: &Arc<Self>) -> usize {
        self.sync_coordinators_if_needed();
        if self.raft.current_leader_id().await != Some(self.config.node_id) {
            return 0;
        }
        let now_ms = self.clock.now_ms();
        let coord_epoch = self.current_coordinator_epoch();
        let expired_plans = self
            .txn_coordinator
            .write()
            .prepare_expired_ongoing_aborts(now_ms);
        if expired_plans.is_empty() {
            return 0;
        }
        let mut aborted = 0usize;
        for (tid, prev_epoch, plan) in expired_plans {
            let lock = self.txn_end_lock(&tid);
            let _guard = lock.lock().await;
            if let Err(err) = crate::dispatcher::txn::replicate_txn_state(self, &tid).await {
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
        let coord_epoch = self.current_coordinator_epoch();
        let plans = self.txn_coordinator.read().pending_prepare_plans();
        if plans.is_empty() {
            return 0;
        }
        let now_ms = self.clock.now_ms();
        let mut recovered = 0usize;
        for (tid, plan) in plans {
            let lock = self.txn_end_lock(&tid);
            let _guard = lock.lock().await;
            // Re-verify the transaction is still in Prepare* after acquiring the per-tid lock
            let still_pending = self.txn_coordinator.read().describe(&tid).is_some_and(|m| {
                m.producer_id == plan.producer_id
                    && m.producer_epoch == plan.producer_epoch
                    && matches!(
                        m.state,
                        rk_coordinator::TxnState::PrepareCommit
                            | rk_coordinator::TxnState::PrepareAbort
                    )
            });
            if !still_pending {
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

    /// Produces a single pre-built RecordBatch using the caller's authenticated principal and
    /// host so Topic `OP_WRITE` ACLs are enforced before local append OR leader forwarding.
    pub async fn produce_single_record_as(
        self: &Arc<Self>,
        principal: &str,
        peer_host: &str,
        topic: &str,
        partition: i32,
        raw_batch: Bytes,
    ) -> RkResult<i64> {
        self.sync_coordinators_if_needed();
        let meta = self.metadata_cache.load();
        if !self.authorizer.is_allowed(
            principal,
            peer_host,
            RESOURCE_TOPIC,
            topic,
            OP_WRITE,
            &meta.acls,
        ) {
            return Err(RkError::kafka(
                ErrorCode::TopicAuthorizationFailed,
                format!("principal '{principal}' not authorized to write topic '{topic}'"),
            ));
        }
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
            let mut conn = ConnectionContext::new(peer_host.to_string(), false);
            conn.principal = principal.to_string();
            match crate::dispatcher::data::handle_produce(
                self,
                &mut conn,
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
            match send_kafka_rpc(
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

    /// Produces a single pre-built RecordBatch using the configured superuser (internal helper).
    pub async fn produce_single_record(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
        raw_batch: Bytes,
    ) -> RkResult<i64> {
        let super_principal = self
            .config
            .security
            .super_users
            .first()
            .cloned()
            .unwrap_or_else(|| "User:ANONYMOUS".to_string());
        self.produce_single_record_as(&super_principal, "127.0.0.1", topic, partition, raw_batch)
            .await
    }

    pub fn persist_offsets(&self) {
        let Some(path) = &self.offsets_path else {
            return;
        };
        // Serialize backup writes and snapshot export under a lock so concurrent
        // OffsetCommits never race or overwrite newer snapshots with stale ones.
        let _guard = self.offsets_persist_lock.lock();
        let snapshot = self.group_coordinator.read().export_all_offsets();
        match serde_json::to_vec(&snapshot) {
            Ok(bytes) => {
                if let Err(err) = write_atomic_durable(path, &bytes) {
                    tracing::warn!(
                        path = %path.display(),
                        %err,
                        "failed to persist local offsets backup"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(%err, "failed to serialize local offsets backup");
            }
        }
    }
}

/// Complete RustKafka Broker runtime supporting Standalone, Ephemeral, and Multi-Node Cluster modes.
pub struct Broker {
    inner: Arc<BrokerInner>,
    kafka_addr: SocketAddr,
    cluster_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    background_tasks: Vec<JoinHandle<()>>,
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
        let socket_request_max_bytes = config
            .socket_request_max_bytes()?
            .max(max_message_bytes.saturating_add(1024 * 1024));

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
        let storage = Arc::new(StorageManager::open_with_io(
            data_dirs.clone(),
            log_cfg,
            io,
        )?);

        // Bind Kafka listener first so port=0 ephemeral binds resolve before broker registration
        let kafka_listener = TcpListener::bind(&config.listen_addr).await?;
        let kafka_addr = kafka_listener.local_addr()?;

        let (tls_acceptor, tls_connector) = if config.security.tls {
            let (acc, conn) = build_tls_pair(&config.security)?;
            (Some(acc), Some(conn))
        } else {
            (None, None)
        };
        let cluster_tls_enabled = config.security.tls || config.security.cluster_tls;
        let cluster_security =
            if cluster_tls_enabled || config.security.cluster_auth_token.is_some() {
                let (acceptor, connector) = if cluster_tls_enabled {
                    if let (Some(acc), Some(conn)) = (&tls_acceptor, &tls_connector) {
                        (Some(acc.clone()), Some(conn.clone()))
                    } else {
                        let (acc, conn) = build_tls_pair(&config.security)?;
                        (Some(acc), Some(conn))
                    }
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

        // Join existing seed cluster OR bootstrap fresh 1-voter Raft quorum (split-brain safe!)
        let other_seeds: Vec<&String> = config
            .seed_nodes
            .iter()
            .filter(|s| {
                s.as_str() != advertise_cluster_addr.as_str()
                    && s.as_str() != cluster_addr.to_string().as_str()
            })
            .collect();
        let already_initialized = raft.is_initialized().await;

        if already_initialized {
            // Restarting an existing persisted Raft node: NEVER call bootstrap_single_node!
            // Wait briefly for quorum leader election and re-register this broker's live address.
            for _ in 0..30 {
                if raft.current_leader_id().await.is_some()
                    && raft
                        .propose(MetadataCommand::RegisterBroker(broker_info.clone()))
                        .await
                        .is_ok()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        } else if config.mode == RunMode::Cluster && !other_seeds.is_empty() {
            let mut joined = false;
            let self_in_seeds = config.seed_nodes.iter().any(|s| {
                s.as_str() == advertise_cluster_addr.as_str()
                    || s.as_str() == cluster_addr.to_string().as_str()
            });
            let is_primary_seed = config.seed_nodes.first().is_some_and(|s| {
                s.as_str() == advertise_cluster_addr.as_str()
                    || s.as_str() == cluster_addr.to_string().as_str()
            });
            let max_attempts = if is_primary_seed { 2 } else { 8 };
            'join_retry: for attempt in 0..max_attempts {
                for seed in &other_seeds {
                    if raft
                        .join_cluster(seed, advertise_cluster_addr.clone(), broker_info.clone(), 5)
                        .await
                        .is_ok()
                    {
                        joined = true;
                        break 'join_retry;
                    }
                }
                if attempt + 1 < max_attempts {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
            if !joined {
                if self_in_seeds && is_primary_seed {
                    bootstrap_single_node_and_register(
                        &raft,
                        &metadata_cache,
                        advertise_cluster_addr,
                        broker_info,
                    )
                    .await?;
                } else {
                    let _ = raft.shutdown().await;
                    return Err(RkError::Consensus(format!(
                        "node {} failed to join any seed node {:?}; refusing to bootstrap split-brain cluster",
                        config.node_id, other_seeds
                    )));
                }
            }
        } else {
            bootstrap_single_node_and_register(
                &raft,
                &metadata_cache,
                advertise_cluster_addr,
                broker_info,
            )
            .await?;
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

        let max_conns = config.advanced.max_connections.max(1);
        let inner = Arc::new(BrokerInner {
            group_coordinator: RwLock::new(group_coord),
            share_coordinator: RwLock::new(ShareGroupCoordinator::default()),
            streams_coordinator: RwLock::new(StreamsGroupCoordinator::default()),
            txn_coordinator: RwLock::new(TransactionCoordinator::new(10_000)),
            fetch_sessions: RwLock::new(FetchSessionCache::new()),
            txn_end_locks: DashMap::new(),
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
            socket_request_max_bytes,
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
            sync_coordinators_lock: Mutex::new(()),
            last_synced_meta_version: AtomicU64::new(0),
            connection_semaphore: Arc::new(Semaphore::new(max_conns)),
            connection_drained: Arc::new(Notify::new()),
            flush_in_flight: Arc::new(AtomicBool::new(false)),
            compact_in_flight: Arc::new(AtomicBool::new(false)),
            config,
        });
        inner.sync_coordinators_if_needed();
        inner.recover_all_partition_producer_states();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut background_tasks: Vec<JoinHandle<()>> = Vec::new();

        // Spawn Kafka TCP/TLS accept loop with max_connections enforcement, TLS timeout & mTLS identity
        background_tasks.push(spawn_accept_loop(
            Arc::clone(&inner),
            kafka_listener,
            shutdown_rx.clone(),
        ));

        // Spawn multi-node data-plane ReplicaFetcher & ISR monitor
        let repl_inner = Arc::clone(&inner);
        let repl_shutdown = shutdown_rx.clone();
        background_tasks.push(tokio::spawn(async move {
            run_replication_loop(repl_inner, repl_shutdown).await;
        }));

        // Spawn isolated Tiered Storage offload loop so slow S3 I/O never stalls flush/expiry
        if inner.remote_storage.is_some() {
            background_tasks.push(spawn_tiered_storage_loop(
                Arc::clone(&inner),
                shutdown_rx.clone(),
            ));
        }

        // Spawn background maintenance loop with decoupled wall-clock schedules
        background_tasks.push(spawn_maintenance_loop(Arc::clone(&inner), shutdown_rx));

        Ok(Self {
            inner,
            kafka_addr,
            cluster_addr,
            shutdown_tx,
            background_tasks,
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
    /// 2. Stops accept & background loops and drains in-flight client connections & flush/compaction jobs.
    /// 3. Persists offsets, flushes all partition segments, and writes `.rustkafka_cleanshutdown`.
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

        // Drain background worker loops cleanly; abort any task that misses the shutdown budget.
        let drain_deadline = Instant::now() + Duration::from_secs(3);
        for handle in self.background_tasks {
            let rem = drain_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                handle.abort();
            } else {
                let abort = handle.abort_handle();
                if tokio::time::timeout(rem, handle).await.is_err() {
                    abort.abort();
                }
            }
        }

        // Wait briefly for active client connections & off-thread flush/compaction jobs to finish
        while self
            .inner
            .metrics
            .active_connections
            .load(Ordering::Acquire)
            > 0
            || self.inner.flush_in_flight.load(Ordering::Acquire)
            || self.inner.compact_in_flight.load(Ordering::Acquire)
        {
            let rem = drain_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            let _ = tokio::time::timeout(
                rem.min(Duration::from_millis(50)),
                self.inner.connection_drained.notified(),
            )
            .await;
        }

        let inner_for_offsets = Arc::clone(&self.inner);
        let _ = tokio::task::spawn_blocking(move || inner_for_offsets.persist_offsets()).await;
        self.inner.storage.flush_all_and_mark_clean_shutdown()?;
        let _ = tokio::time::timeout(Duration::from_secs(2), self.inner.raft.shutdown()).await;
        Ok(())
    }

    /// Simulates an abrupt `SIGKILL` crash without controlled leadership transfer or fencing.
    pub async fn crash_ungracefully(self) {
        let _ = self.shutdown_tx.send(true);
        for handle in self.background_tasks {
            handle.abort();
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), self.inner.raft.shutdown()).await;
    }
}

fn spawn_accept_loop(
    accept_inner: Arc<BrokerInner>,
    kafka_listener: TcpListener,
    mut accept_shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = accept_shutdown.changed() => break,
                res = kafka_listener.accept() => {
                    match res {
                        Ok((stream, peer)) => {
                            let Ok(conn_permit) = Arc::clone(&accept_inner.connection_semaphore).try_acquire_owned() else {
                                tracing::warn!(
                                    peer = %peer,
                                    max_connections = accept_inner.config.advanced.max_connections,
                                    "rejecting connection: max_connections limit reached"
                                );
                                drop(stream);
                                continue;
                            };
                            let _ = stream.set_nodelay(true);
                            let b = Arc::clone(&accept_inner);
                            let conn_shutdown = accept_shutdown.clone();
                            let peer_host = peer.ip().to_string();
                            tokio::spawn(async move {
                                let _permit = conn_permit;
                                b.metrics.active_connections.fetch_add(1, Ordering::Relaxed);
                                if let Some(acceptor) = &b.tls_acceptor {
                                    match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                                        Ok(Ok(tls_stream)) => {
                                            let tls_principal = tls_stream
                                                .get_ref()
                                                .1
                                                .peer_certificates()
                                                .and_then(extract_peer_principal);
                                            let _ = Box::pin(handle_connection(
                                                b.clone(),
                                                tls_stream,
                                                peer_host,
                                                tls_principal,
                                                conn_shutdown,
                                            ))
                                            .await;
                                        }
                                        Ok(Err(err)) => {
                                            tracing::warn!(peer = %peer_host, %err, "TLS handshake failed");
                                        }
                                        Err(_) => {
                                            tracing::warn!(peer = %peer_host, "TLS handshake timed out");
                                        }
                                    }
                                } else {
                                    let _ = Box::pin(handle_connection(
                                        b.clone(),
                                        stream,
                                        peer_host,
                                        None,
                                        conn_shutdown,
                                    ))
                                    .await;
                                }
                                if b.metrics.active_connections.fetch_sub(1, Ordering::AcqRel) == 1 {
                                    b.connection_drained.notify_waiters();
                                }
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
    })
}

#[cfg(test)]
mod tests {
    use rk_config::Config;

    use super::Broker;

    #[tokio::test]
    async fn concurrent_persist_offsets_is_serialized_and_preserves_valid_json() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::standalone();
        cfg.listen_addr = "127.0.0.1:0".into();
        cfg.cluster_addr = "127.0.0.1:0".into();
        cfg.http_addr = "127.0.0.1:0".into();
        cfg.data_dirs = vec![dir.path().to_path_buf()];

        let broker = Broker::start(cfg).await.unwrap();
        let inner = std::sync::Arc::clone(broker.inner());
        let offsets_path = inner
            .offsets_path
            .clone()
            .expect("standalone has offsets_path");

        let mut handles = Vec::new();
        for g in 0..8i64 {
            let inner = std::sync::Arc::clone(&inner);
            handles.push(tokio::task::spawn_blocking(move || {
                let gid = format!("cg-race-{g}");
                for step in 1..=20i64 {
                    inner.group_coordinator.write().commit_offsets(
                        &gid,
                        vec![(
                            rk_common::TopicPartition::new("t-offsets", g as i32),
                            rk_coordinator::CommittedOffset {
                                offset: step * 10,
                                leader_epoch: 0,
                                metadata: None,
                                commit_timestamp_ms: 1000 + step,
                            },
                        )],
                    );
                    inner.persist_offsets();
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        let raw = std::fs::read(&offsets_path).expect("consumer_offsets.json must exist");
        let parsed: std::collections::BTreeMap<
            String,
            Vec<(String, i32, rk_coordinator::CommittedOffset)>,
        > = serde_json::from_slice(&raw).expect("consumer_offsets.json must be valid JSON");
        assert_eq!(parsed.len(), 8);
        for g in 0..8i64 {
            let gid = format!("cg-race-{g}");
            let entries = parsed.get(&gid).expect("group offsets persisted");
            assert_eq!(
                entries[0].2.offset, 200,
                "latest offset for {gid} must not be overwritten by stale snapshot"
            );
        }
        let leftover_tmp = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .contains("consumer_offsets.json.tmp")
            });
        assert!(
            !leftover_tmp,
            "temporary offsets file must not remain after persist"
        );

        broker.shutdown().await.unwrap();
    }
}
