use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::RwLock;
use rk_common::{Clock, MemoryBudget, RkResult, SystemClock, TopicPartition};
use rk_config::{AuthMode, Config, FlushPolicy, HardwareProfile, RunMode};
use rk_coordinator::{GroupCoordinator, ProducerStateManager, TransactionCoordinator};
use rk_metadata::{BrokerInfo, ClusterMetadata, MetadataCache, MetadataCommand};
use rk_protocol::{
    FrameDecodeResult, decode_request_frame, encode_response_frame,
    encode_unsupported_api_versions_response,
};
use rk_raft::ControllerRaftNode;
use rk_replication::{LeaderReplicaState, plan_controlled_shutdown_transfers};
use rk_security::{Authorizer, QuotaEnforcer, build_tls_acceptor};
use rk_storage::{PartitionLogConfig, StorageManager};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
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
    pub group_coordinator: RwLock<GroupCoordinator>,
    pub txn_coordinator: RwLock<TransactionCoordinator>,
    pub producer_states: DashMap<TopicPartition, ProducerStateManager>,
    pub leader_states: DashMap<TopicPartition, LeaderReplicaState>,
    pub purgatory: Arc<Purgatory>,
    pub authorizer: Authorizer,
    pub quotas: QuotaEnforcer,
    pub metrics: Arc<BrokerMetrics>,
    pub tls_acceptor: Option<TlsAcceptor>,
    pub offsets_path: Option<PathBuf>,
}

impl BrokerInner {
    pub fn persist_offsets(&self) {
        let Some(path) = &self.offsets_path else {
            return;
        };
        let snapshot = self.group_coordinator.read().export_all_offsets();
        if let Ok(bytes) = serde_json::to_vec(&snapshot) {
            let tmp = path.with_extension("json.tmp");
            if std::fs::write(&tmp, bytes).is_ok() {
                let _ = std::fs::rename(&tmp, path);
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
    _ephemeral_dir: Option<TempDir>,
}

impl Broker {
    /// Starts a zero-config ephemeral Broker on random local ports (ideal for tests & CI).
    pub async fn start_ephemeral() -> RkResult<Self> {
        Self::start(Config::ephemeral()).await
    }

    /// Starts the Broker using the supplied configuration.
    pub async fn start(config: Config) -> RkResult<Self> {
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
            hot_tail_cache_bytes: (hot_tail_bytes / 16).max(256 * 1024),
            flush_policy: config.advanced.flush_policy,
            log_append_time: false,
        };
        let storage = Arc::new(StorageManager::open(data_dirs.clone(), log_cfg)?);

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

        let raft = ControllerRaftNode::start(
            config.node_id,
            &config.cluster_addr,
            raft_dir.as_deref(),
            Arc::clone(&metadata_cache),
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
                raft.bootstrap_single_node(advertise_cluster_addr).await?;
                let _ = raft.propose(MetadataCommand::RegisterBroker(broker_info)).await?;
            }
        } else {
            raft.bootstrap_single_node(advertise_cluster_addr).await?;
            let _ = raft.propose(MetadataCommand::RegisterBroker(broker_info)).await?;
        }

        let authorizer = Authorizer::new(
            config.security.acl_enabled,
            config.security.super_users.clone(),
        );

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
            txn_coordinator: RwLock::new(TransactionCoordinator::new(10_000)),
            producer_states: DashMap::new(),
            leader_states: DashMap::new(),
            purgatory: Arc::new(Purgatory::new()),
            authorizer,
            quotas: QuotaEnforcer::new(),
            metrics: Arc::new(BrokerMetrics::default()),
            memory_budget: MemoryBudget::new(mem_budget_bytes),
            kafka_port: kafka_addr.port(),
            max_message_bytes,
            clock,
            storage,
            metadata_cache,
            raft,
            tls_acceptor,
            offsets_path,
            config,
        });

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
                            Err(_) => break,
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
            let mut ticks = 0u64;
            loop {
                tokio::select! {
                    _ = maint_shutdown.changed() => break,
                    _ = tokio::time::sleep(flush_interval) => {
                        ticks += 1;
                        if maint_inner.config.advanced.flush_policy == FlushPolicy::Periodic {
                            for tp in maint_inner.storage.list_partitions() {
                                if let Some(l) = maint_inner.storage.get_partition(&tp) {
                                    let _ = l.read().flush();
                                }
                            }
                        }
                        // Every ~1 second compact sealed segments for cleanup.policy=compact topics
                        if ticks.is_multiple_of(10) {
                            let now_ms = maint_inner.clock.now_ms();
                            let meta = maint_inner.metadata_cache.load();
                            for tp in maint_inner.storage.list_partitions() {
                                if let Some(tmeta) = meta.topics.get(&tp.topic)
                                    && tmeta
                                        .configs
                                        .get("cleanup.policy")
                                        .is_some_and(|v| v.contains("compact"))
                                {
                                    let del_ret = tmeta
                                        .configs
                                        .get("delete.retention.ms")
                                        .and_then(|v| v.parse::<i64>().ok())
                                        .unwrap_or(86_400_000);
                                    if let Some(l) = maint_inner.storage.get_partition(&tp) {
                                        let _ = l.write().compact(now_ms, del_ret);
                                    }
                                }
                            }
                        }
                        // Every ~5 seconds check expired classic group members & retention
                        if ticks.is_multiple_of(50) {
                            let now_ms = maint_inner.clock.now_ms();
                            maint_inner.group_coordinator.write().expire_timed_out_members(now_ms);
                            if let (Ok(ret_ms), Ok(ret_bytes)) = (
                                maint_inner.config.retention_ms(),
                                maint_inner.config.retention_bytes(),
                            ) {
                                for tp in maint_inner.storage.list_partitions() {
                                    if let Some(l) = maint_inner.storage.get_partition(&tp) {
                                        let _ = l.write().enforce_retention(ret_ms, ret_bytes, now_ms);
                                    }
                                }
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

    loop {
        let mut size_buf = [0u8; 4];
        if stream.read_exact(&mut size_buf).await.is_err() {
            break;
        }
        let frame_len = u32::from_be_bytes(size_buf) as usize;
        if frame_len == 0 || frame_len > inner.max_message_bytes.saturating_add(1024 * 1024) {
            break;
        }

        // Backpressure: acquire global memory permit before reading frame payload into RAM
        let _permit = inner.memory_budget.acquire(frame_len).await?;
        let mut payload = vec![0u8; frame_len];
        if stream.read_exact(&mut payload).await.is_err() {
            break;
        }

        match decode_request_frame(Bytes::from(payload)) {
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
                        let frame =
                            encode_response_frame(api_key, api_version, correlation_id, &resp_body)?;
                        stream.write_all(&frame).await?;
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
