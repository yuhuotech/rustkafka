//! `ControllerRaftNode` lifecycle, transparent leader forwarding, dynamic voter membership,
//! and built-in cluster RPC server loop.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use openraft::error::{ClientWriteError, InitializeError, RaftError};
use openraft::{BasicNode, Raft};
use parking_lot::RwLock;
use rk_common::{ErrorCode, NodeId, RkError, RkResult, system_now_ms};
use rk_metadata::{BrokerInfo, MetadataApplyResult, MetadataCache, MetadataCommand};
use rk_security::constant_time_token_eq;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, oneshot};

use crate::chaos::ChaosNetworkController;
use crate::log_store::FileRaftLogStore;
use crate::network::TcpNetworkFactory;
use crate::rpc::{
    CLUSTER_RPC_IDLE_TIMEOUT, CLUSTER_RPC_IO_TIMEOUT, ClusterRpcRequest, ClusterRpcResponse,
    ClusterTransportSecurity, MAX_CLUSTER_RPC_CONNS, read_bounded_rpc_payload, send_cluster_rpc,
    write_rpc_response,
};
use crate::state_machine::MetadataStateMachine;
use crate::types::{QuorumStatus, QuorumVoterStatus, RaftNodeId, TypeConfig, node_id_to_raft};

/// Complete Control-Plane Raft node with built-in TCP RPC listener, transparent leader forwarding,
/// and seamless 1-node -> multi-node online cluster join.
pub struct ControllerRaftNode {
    node_id: NodeId,
    raft_id: RaftNodeId,
    raft: Raft<TypeConfig>,
    state_machine: MetadataStateMachine,
    cache: Arc<MetadataCache>,
    local_rpc_addr: SocketAddr,
    chaos: Option<Arc<ChaosNetworkController>>,
    security: Arc<ClusterTransportSecurity>,
    peer_ack_ms: Arc<RwLock<BTreeMap<NodeId, i64>>>,
    /// Serializes dynamic voter/membership changes (`AddRaftVoter`, `RemoveRaftVoter`, `JoinCluster`)
    /// so concurrent calls can never overwrite each other's voter sets.
    membership_lock: tokio::sync::Mutex<()>,
    shutdown_tx: RwLock<Option<oneshot::Sender<()>>>,
}

impl std::fmt::Debug for ControllerRaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControllerRaftNode")
            .field("node_id", &self.node_id)
            .field("local_rpc_addr", &self.local_rpc_addr)
            .finish()
    }
}

impl ControllerRaftNode {
    pub async fn start(
        node_id: NodeId,
        bind_cluster_addr: &str,
        storage_dir: Option<&Path>,
        cache: Arc<MetadataCache>,
    ) -> RkResult<Arc<Self>> {
        Self::start_with_chaos(node_id, bind_cluster_addr, storage_dir, cache, None).await
    }

    pub async fn start_with_chaos(
        node_id: NodeId,
        bind_cluster_addr: &str,
        storage_dir: Option<&Path>,
        cache: Arc<MetadataCache>,
        chaos: Option<Arc<ChaosNetworkController>>,
    ) -> RkResult<Arc<Self>> {
        Self::start_with_security(
            node_id,
            bind_cluster_addr,
            storage_dir,
            cache,
            chaos,
            ClusterTransportSecurity::default(),
        )
        .await
    }

    pub async fn start_with_security(
        node_id: NodeId,
        bind_cluster_addr: &str,
        storage_dir: Option<&Path>,
        cache: Arc<MetadataCache>,
        chaos: Option<Arc<ChaosNetworkController>>,
        security: ClusterTransportSecurity,
    ) -> RkResult<Arc<Self>> {
        let raft_id = node_id_to_raft(node_id)?;
        let raft_cfg = openraft::Config {
            cluster_name: "rustkafka-controller".into(),
            heartbeat_interval: 150,
            election_timeout_min: 450,
            election_timeout_max: 900,
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(2000),
            ..Default::default()
        }
        .validate()
        .map_err(|e| RkError::Consensus(format!("invalid raft config: {e}")))?;

        let log_store = FileRaftLogStore::open(storage_dir)?;
        let sm = MetadataStateMachine::open(storage_dir, Arc::clone(&cache))?;
        sm.catch_up_from_log_store(&log_store)?;
        let peer_ack_ms = Arc::new(RwLock::new(BTreeMap::new()));
        let security = Arc::new(security);
        let network = TcpNetworkFactory {
            from_node: node_id,
            chaos: chaos.clone(),
            peer_ack_ms: Arc::clone(&peer_ack_ms),
            security: Arc::clone(&security),
        };
        let raft = Raft::new(raft_id, Arc::new(raft_cfg), network, log_store, sm.clone())
            .await
            .map_err(|e| RkError::Consensus(format!("failed to start openraft: {e}")))?;

        let listener = TcpListener::bind(bind_cluster_addr).await?;
        let local_rpc_addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let node = Arc::new(Self {
            node_id,
            raft_id,
            raft,
            state_machine: sm,
            cache,
            local_rpc_addr,
            chaos,
            security,
            peer_ack_ms,
            membership_lock: tokio::sync::Mutex::new(()),
            shutdown_tx: RwLock::new(Some(shutdown_tx)),
        });

        let conn_sem = Arc::new(Semaphore::new(MAX_CLUSTER_RPC_CONNS));
        let server_node = Arc::clone(&node);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accept_res = listener.accept() => {
                        match accept_res {
                            Ok((stream, _)) => {
                                let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                                    tracing::warn!("cluster RPC connection limit reached; rejecting peer");
                                    drop(stream);
                                    continue;
                                };
                                let _ = stream.set_nodelay(true);
                                let n = Arc::clone(&server_node);
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    if let Some(acceptor) = &n.security.acceptor {
                                        match tokio::time::timeout(
                                            Duration::from_secs(5),
                                            acceptor.accept(stream),
                                        )
                                        .await
                                        {
                                            Ok(Ok(tls_stream)) => {
                                                if let Err(err) = n.handle_rpc_conn(tls_stream).await {
                                                    tracing::debug!(%err, "cluster TLS RPC connection ended");
                                                }
                                            }
                                            Ok(Err(err)) => {
                                                tracing::warn!(%err, "cluster RPC TLS accept failed");
                                            }
                                            Err(_) => {
                                                tracing::warn!("cluster RPC TLS accept timed out");
                                            }
                                        }
                                    } else if let Err(err) = n.handle_rpc_conn(stream).await {
                                        tracing::debug!(%err, "cluster RPC connection ended");
                                    }
                                });
                            }
                            Err(err) => {
                                tracing::warn!(%err, "Cluster Raft TCP accept error; backing off briefly");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(node)
    }

    pub fn local_rpc_addr(&self) -> SocketAddr {
        self.local_rpc_addr
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn metadata_cache(&self) -> &Arc<MetadataCache> {
        &self.cache
    }

    /// Initializes a 1-node voter quorum (used by Standalone mode and first Cluster bootstrap node).
    pub async fn bootstrap_single_node(&self, advertise_cluster_addr: String) -> RkResult<()> {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            self.raft_id,
            BasicNode {
                addr: advertise_cluster_addr,
            },
        );
        if !self.raft.is_initialized().await.unwrap_or(false) {
            match self.raft.initialize(nodes).await {
                Ok(()) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
                Err(e) => {
                    return Err(RkError::Consensus(format!("raft initialize failed: {e}")));
                }
            }
        }
        self.wait_for_leader(Duration::from_secs(5)).await
    }

    /// Joins an existing cluster by contacting a seed peer's `cluster_addr`.
    pub async fn join_cluster(
        &self,
        seed_addr: &str,
        advertise_cluster_addr: String,
        broker: BrokerInfo,
        max_voters: usize,
    ) -> RkResult<String> {
        let resp = send_cluster_rpc(
            seed_addr,
            &ClusterRpcRequest::JoinCluster {
                node_id: self.node_id,
                cluster_addr: advertise_cluster_addr,
                broker,
                max_voters,
            },
            &self.security,
        )
        .await?;
        match resp {
            ClusterRpcResponse::Joined { cluster_id, .. } => {
                self.wait_for_leader(Duration::from_secs(5)).await?;
                Ok(cluster_id)
            }
            ClusterRpcResponse::Error(e) => Err(RkError::Consensus(e)),
            other => Err(RkError::Consensus(format!(
                "unexpected join response: {other:?}"
            ))),
        }
    }

    pub async fn wait_for_leader(&self, timeout: Duration) -> RkResult<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.raft.current_leader().await.is_some() {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RkError::Timeout(
                    "timed out waiting for Raft controller leader".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub async fn current_leader_id(&self) -> Option<NodeId> {
        self.raft.current_leader().await.map(|id| id as NodeId)
    }

    pub fn current_leader_addr(&self) -> Option<String> {
        let metrics = self.raft.metrics().borrow().clone();
        let lid = metrics.current_leader?;
        metrics
            .membership_config
            .membership()
            .get_node(&lid)
            .map(|n| n.addr.clone())
    }

    pub fn voter_ids(&self) -> Vec<NodeId> {
        let metrics = self.raft.metrics().borrow().clone();
        metrics
            .membership_config
            .membership()
            .voter_ids()
            .map(|id| id as NodeId)
            .collect()
    }

    /// Returns true if this Raft node already has persisted or initialized quorum state.
    pub async fn is_initialized(&self) -> bool {
        self.raft.is_initialized().await.unwrap_or(false)
    }

    /// Returns the current OpenRaft term as an `i32` coordinator epoch (>= 1).
    pub fn current_term_epoch(&self) -> i32 {
        let term = self.raft.metrics().borrow().current_term;
        i32::try_from(term.max(1)).unwrap_or(i32::MAX)
    }

    /// Dynamically adds a voter to the OpenRaft controller quorum (`AddRaftVoter`, API 80).
    pub async fn add_raft_voter(&self, node_id: NodeId, addr: String) -> RkResult<()> {
        if node_id < 0 || addr.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "voter_id must be non-negative and listener address non-empty",
            ));
        }
        let rid = node_id_to_raft(node_id)?;
        let _mem_guard = self.membership_lock.lock().await;
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.current_leader != Some(self.raft_id) {
            return Err(RkError::kafka(
                ErrorCode::NotController,
                "AddRaftVoter must be handled by the active controller",
            ));
        }
        let current_voters: BTreeSet<RaftNodeId> =
            metrics.membership_config.membership().voter_ids().collect();
        if current_voters.contains(&rid) {
            return Err(RkError::kafka(
                ErrorCode::DuplicateVoter,
                format!("voter {node_id} is already in the controller quorum"),
            ));
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            self.raft.add_learner(rid, BasicNode { addr }, true),
        )
        .await
        .map_err(|_| {
            RkError::kafka(
                ErrorCode::RequestTimedOut,
                format!("add_learner({node_id}) timed out"),
            )
        })?
        .map_err(|e| {
            RkError::kafka(
                ErrorCode::InconsistentVoterSet,
                format!("add_learner({node_id}) failed: {e}"),
            )
        })?;
        let mut next_voters = current_voters;
        next_voters.insert(rid);
        tokio::time::timeout(
            Duration::from_secs(10),
            self.raft.change_membership(next_voters, true),
        )
        .await
        .map_err(|_| {
            RkError::kafka(
                ErrorCode::RequestTimedOut,
                format!("change_membership add({node_id}) timed out"),
            )
        })?
        .map_err(|e| {
            RkError::kafka(
                ErrorCode::InconsistentVoterSet,
                format!("change_membership add({node_id}) failed: {e}"),
            )
        })?;
        Ok(())
    }

    /// Dynamically removes a voter from the OpenRaft controller quorum (`RemoveRaftVoter`, API 81).
    pub async fn remove_raft_voter(&self, node_id: NodeId) -> RkResult<()> {
        let rid = node_id_to_raft(node_id)?;
        let _mem_guard = self.membership_lock.lock().await;
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.current_leader != Some(self.raft_id) {
            return Err(RkError::kafka(
                ErrorCode::NotController,
                "RemoveRaftVoter must be handled by the active controller",
            ));
        }
        let mut voters: BTreeSet<RaftNodeId> =
            metrics.membership_config.membership().voter_ids().collect();
        if !voters.contains(&rid) {
            return Err(RkError::kafka(
                ErrorCode::VoterNotFound,
                format!("voter {node_id} is not part of the controller quorum"),
            ));
        }
        if voters.len() <= 1 {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "cannot remove the last remaining controller voter",
            ));
        }
        voters.remove(&rid);
        tokio::time::timeout(
            Duration::from_secs(10),
            self.raft.change_membership(voters, false),
        )
        .await
        .map_err(|_| {
            RkError::kafka(
                ErrorCode::RequestTimedOut,
                format!("change_membership remove({node_id}) timed out"),
            )
        })?
        .map_err(|e| {
            RkError::kafka(
                ErrorCode::InconsistentVoterSet,
                format!("change_membership remove({node_id}) failed: {e}"),
            )
        })?;
        Ok(())
    }

    /// Returns real OpenRaft term, committed log index, and per-voter replication progress.
    pub fn quorum_status(&self) -> QuorumStatus {
        let metrics = self.raft.metrics().borrow().clone();
        let leader_id = metrics.current_leader.map(|id| id as NodeId);
        let leader_epoch = i32::try_from(metrics.current_term).unwrap_or(i32::MAX);
        let last_log = metrics.last_log_index.unwrap_or(0) as i64;
        let high_watermark = metrics
            .last_applied
            .or_else(|| self.state_machine.last_applied_log_id())
            .map(|id| id.index as i64)
            .unwrap_or(0);
        let now = system_now_ms();
        let acks = self.peer_ack_ms.read();

        let voters = metrics
            .membership_config
            .membership()
            .voter_ids()
            .map(|rid| {
                let nid = rid as NodeId;
                if nid == self.node_id {
                    QuorumVoterStatus {
                        node_id: nid,
                        log_end_offset: last_log,
                        last_fetch_timestamp_ms: now,
                        last_caught_up_timestamp_ms: now,
                    }
                } else if let Some(ref repl) = metrics.replication {
                    let matched = repl
                        .get(&rid)
                        .and_then(|opt| opt.map(|id| id.index as i64))
                        .unwrap_or(-1);
                    let last_ack = acks.get(&nid).copied().unwrap_or(-1);
                    let caught_up = if matched >= high_watermark && last_ack > 0 {
                        last_ack
                    } else {
                        -1
                    };
                    QuorumVoterStatus {
                        node_id: nid,
                        log_end_offset: matched,
                        last_fetch_timestamp_ms: last_ack,
                        last_caught_up_timestamp_ms: caught_up,
                    }
                } else {
                    QuorumVoterStatus {
                        node_id: nid,
                        log_end_offset: -1,
                        last_fetch_timestamp_ms: -1,
                        last_caught_up_timestamp_ms: -1,
                    }
                }
            })
            .collect();

        QuorumStatus {
            leader_id,
            leader_epoch,
            high_watermark,
            voters,
        }
    }

    /// Proposes a `MetadataCommand` through Raft; automatically forwards to leader if called on follower.
    pub async fn propose(&self, cmd: MetadataCommand) -> RkResult<MetadataApplyResult> {
        let write_fut = self.raft.client_write(cmd.clone());
        match tokio::time::timeout(Duration::from_secs(4), write_fut).await {
            Err(_) => Err(RkError::Timeout(
                "raft client_write timed out (possible network partition)".into(),
            )),
            Ok(Ok(resp)) => Ok(resp.data),
            Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)))) => {
                if let Some(lid) = fwd.leader_id
                    && let Some(c) = &self.chaos
                    && c.is_blocked(self.node_id, lid as NodeId)
                {
                    return Err(RkError::Consensus(format!(
                        "network partition blocks proposal forward {} -> {lid}",
                        self.node_id
                    )));
                }
                let target_addr = fwd
                    .leader_node
                    .map(|n| n.addr)
                    .or_else(|| self.current_leader_addr())
                    .ok_or_else(|| RkError::Consensus("no controller leader available".into()))?;
                match send_cluster_rpc(
                    &target_addr,
                    &ClusterRpcRequest::ForwardProposal(cmd),
                    &self.security,
                )
                .await?
                {
                    ClusterRpcResponse::Proposal(Ok(res)) => Ok(res),
                    ClusterRpcResponse::Proposal(Err(e)) => Err(RkError::Consensus(e)),
                    ClusterRpcResponse::Error(e) => Err(RkError::Consensus(e)),
                    other => Err(RkError::Consensus(format!(
                        "unexpected forward resp: {other:?}"
                    ))),
                }
            }
            Ok(Err(e)) => Err(RkError::Consensus(format!("raft client_write failed: {e}"))),
        }
    }

    /// Proposes a command ONLY if this node is currently the active Raft Leader, NEVER forwarding
    /// to another node. Essential for `FenceBroker` so a deposed minority leader cannot forward
    /// stale peer-failure suspicions to a newly elected majority leader after partition heal.
    pub async fn propose_if_leader(&self, cmd: MetadataCommand) -> RkResult<MetadataApplyResult> {
        let write_fut = self.raft.client_write(cmd);
        match tokio::time::timeout(Duration::from_secs(3), write_fut).await {
            Err(_) => Err(RkError::Timeout("raft leader-only write timed out".into())),
            Ok(Ok(resp)) => Ok(resp.data),
            Ok(Err(e)) => Err(RkError::Consensus(format!(
                "not active leader for local write: {e}"
            ))),
        }
    }

    async fn handle_join_on_leader(
        &self,
        node_id: NodeId,
        cluster_addr: String,
        broker: BrokerInfo,
        max_voters: usize,
    ) -> ClusterRpcResponse {
        let rid = match node_id_to_raft(node_id) {
            Ok(id) => id,
            Err(e) => return ClusterRpcResponse::Error(e.to_string()),
        };
        // Forward to actual leader if this seed node is a follower
        if self.raft.current_leader().await != Some(self.raft_id) {
            if let Some(leader_addr) = self.current_leader_addr() {
                return match send_cluster_rpc(
                    &leader_addr,
                    &ClusterRpcRequest::JoinCluster {
                        node_id,
                        cluster_addr,
                        broker,
                        max_voters,
                    },
                    &self.security,
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => ClusterRpcResponse::Error(e.to_string()),
                };
            }
            return ClusterRpcResponse::Error("controller leader not yet elected".into());
        }

        let promoted = {
            let _mem_guard = self.membership_lock.lock().await;
            let basic = BasicNode { addr: cluster_addr };
            let (mut voters, already_member) = {
                let metrics_rx = self.raft.metrics();
                let metrics = metrics_rx.borrow();
                let mem = metrics.membership_config.membership();
                (
                    mem.voter_ids().collect::<BTreeSet<RaftNodeId>>(),
                    mem.get_node(&rid).is_some(),
                )
            };

            let mut promoted = false;
            if !already_member {
                match tokio::time::timeout(
                    Duration::from_secs(10),
                    self.raft.add_learner(rid, basic, true),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        return ClusterRpcResponse::Error(format!("add_learner failed: {e}"));
                    }
                    Err(_) => {
                        return ClusterRpcResponse::Error("add_learner timed out".into());
                    }
                }
            }
            if voters.len() < max_voters && !voters.contains(&rid) {
                voters.insert(rid);
                match tokio::time::timeout(
                    Duration::from_secs(10),
                    self.raft.change_membership(voters, true),
                )
                .await
                {
                    Ok(Ok(_)) => promoted = true,
                    Ok(Err(e)) => {
                        return ClusterRpcResponse::Error(format!("change_membership failed: {e}"));
                    }
                    Err(_) => {
                        return ClusterRpcResponse::Error("change_membership timed out".into());
                    }
                }
            }
            promoted
        }; // release membership_lock before proposing broker registration

        if let Err(e) = self.propose(MetadataCommand::RegisterBroker(broker)).await {
            return ClusterRpcResponse::Error(format!("register joined broker failed: {e}"));
        }

        ClusterRpcResponse::Joined {
            cluster_id: self.cache.load().cluster_id.clone(),
            leader_id: Some(self.node_id),
            promoted_to_voter: promoted,
        }
    }

    async fn handle_rpc_conn<S>(&self, mut stream: S) -> RkResult<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        loop {
            let mut len_buf = [0u8; 4];
            match tokio::time::timeout(CLUSTER_RPC_IDLE_TIMEOUT, stream.read_exact(&mut len_buf))
                .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => return Ok(()), // idle keep-alive timeout
            }
            let req_len = u32::from_be_bytes(len_buf) as usize;
            let buf = tokio::time::timeout(
                CLUSTER_RPC_IO_TIMEOUT,
                read_bounded_rpc_payload(&mut stream, req_len),
            )
            .await
            .map_err(|_| RkError::Timeout("cluster rpc payload read timed out".into()))??;
            let raw_req: ClusterRpcRequest = serde_json::from_slice(&buf)
                .map_err(|e| RkError::Consensus(format!("invalid cluster rpc json: {e}")))?;

            let req = match (&self.security.auth_token, raw_req) {
                (Some(expected), ClusterRpcRequest::Authenticated { token, inner }) => {
                    if !constant_time_token_eq(token.as_bytes(), expected.as_bytes()) {
                        let _ = write_rpc_response(
                            &mut stream,
                            &ClusterRpcResponse::Error("unauthorized cluster RPC token".into()),
                        )
                        .await;
                        return Ok(());
                    }
                    *inner
                }
                (Some(_), _) => {
                    let _ = write_rpc_response(
                        &mut stream,
                        &ClusterRpcResponse::Error(
                            "cluster RPC requires authentication token".into(),
                        ),
                    )
                    .await;
                    return Ok(());
                }
                (None, ClusterRpcRequest::Authenticated { inner, .. }) => *inner,
                (None, other) => other,
            };

            let resp = match req {
                ClusterRpcRequest::Vote(v) => ClusterRpcResponse::Vote(self.raft.vote(v).await),
                ClusterRpcRequest::AppendEntries(a) => {
                    ClusterRpcResponse::AppendEntries(self.raft.append_entries(a).await)
                }
                ClusterRpcRequest::InstallSnapshot(s) => {
                    ClusterRpcResponse::InstallSnapshot(self.raft.install_snapshot(s).await)
                }
                // Use leader-only local proposal to prevent forwarding ping-pong loops on step-down.
                ClusterRpcRequest::ForwardProposal(cmd) => {
                    match self.propose_if_leader(cmd).await {
                        Ok(res) => ClusterRpcResponse::Proposal(Ok(res)),
                        Err(e) => ClusterRpcResponse::Proposal(Err(e.to_string())),
                    }
                }
                ClusterRpcRequest::JoinCluster {
                    node_id,
                    cluster_addr,
                    broker,
                    max_voters,
                } => {
                    self.handle_join_on_leader(node_id, cluster_addr, broker, max_voters)
                        .await
                }
                ClusterRpcRequest::GetClusterLeader => ClusterRpcResponse::ClusterLeader {
                    leader_id: self.current_leader_id().await,
                    leader_addr: self.current_leader_addr(),
                    cluster_id: self.cache.load().cluster_id.clone(),
                },
                ClusterRpcRequest::Authenticated { .. } => {
                    ClusterRpcResponse::Error("nested authenticated cluster RPC not allowed".into())
                }
            };

            write_rpc_response(&mut stream, &resp).await?;
        }
    }

    pub async fn shutdown(&self) {
        if let Some(tx) = self.shutdown_tx.write().take() {
            let _ = tx.send(());
        }
        let _ = self.raft.shutdown().await;
        self.state_machine.flush_checkpoint().await;
    }
}
