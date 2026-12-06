//! OpenRaft `RaftNetworkFactory` and persistent keep-alive peer transport.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use rk_common::{NodeId, RkError, RkResult, system_now_ms};

use crate::chaos::ChaosNetworkController;
use crate::rpc::{
    ClusterRpcRequest, ClusterRpcResponse, ClusterTransportSecurity, PersistentClusterStream,
    wrap_authenticated,
};
use crate::types::{RaftNodeId, TypeConfig};

#[derive(Clone)]
pub(crate) struct TcpNetworkFactory {
    pub(crate) from_node: NodeId,
    pub(crate) chaos: Option<Arc<ChaosNetworkController>>,
    pub(crate) peer_ack_ms: Arc<RwLock<BTreeMap<NodeId, i64>>>,
    pub(crate) security: Arc<ClusterTransportSecurity>,
}

pub(crate) struct TcpNetworkClient {
    from_node: NodeId,
    target: RaftNodeId,
    addr: String,
    chaos: Option<Arc<ChaosNetworkController>>,
    peer_ack_ms: Arc<RwLock<BTreeMap<NodeId, i64>>>,
    security: Arc<ClusterTransportSecurity>,
    /// Persistent keep-alive connection reused across Raft heartbeats & AppendEntries RPCs
    /// to eliminate per-heartbeat TCP+mTLS handshake storms and TIME_WAIT port exhaustion.
    conn: Option<PersistentClusterStream>,
}

impl RaftNetworkFactory<TypeConfig> for TcpNetworkFactory {
    type Network = TcpNetworkClient;

    async fn new_client(&mut self, target: RaftNodeId, node: &BasicNode) -> Self::Network {
        TcpNetworkClient {
            from_node: self.from_node,
            target,
            addr: node.addr.clone(),
            chaos: self.chaos.clone(),
            peer_ack_ms: Arc::clone(&self.peer_ack_ms),
            security: Arc::clone(&self.security),
            conn: None,
        }
    }
}

impl TcpNetworkClient {
    fn check_partition(&self) -> Result<(), RkError> {
        if let Some(c) = &self.chaos
            && c.is_blocked(self.from_node, self.target as NodeId)
        {
            return Err(RkError::Consensus(format!(
                "network partition drops Raft RPC {} -> {}",
                self.from_node, self.target
            )));
        }
        Ok(())
    }

    async fn send_persistent(
        &mut self,
        req: &ClusterRpcRequest,
        timeout: Duration,
    ) -> RkResult<ClusterRpcResponse> {
        let outbound = wrap_authenticated(req, &self.security);

        // Try existing persistent stream once; transparently reconnect on stale/closed socket.
        if let Some(stream) = self.conn.as_mut() {
            match tokio::time::timeout(timeout, stream.exchange(outbound.as_ref())).await {
                Ok(Ok(resp)) => return Ok(resp),
                _ => {
                    self.conn = None;
                }
            }
        }

        let mut fresh = tokio::time::timeout(
            timeout,
            PersistentClusterStream::connect(&self.addr, &self.security),
        )
        .await
        .map_err(|_| RkError::Timeout(format!("cluster connect to {} timed out", self.addr)))??;

        let resp = tokio::time::timeout(timeout, fresh.exchange(outbound.as_ref()))
            .await
            .map_err(|_| RkError::Timeout(format!("cluster rpc to {} timed out", self.addr)))??;
        self.conn = Some(fresh);
        Ok(resp)
    }

    async fn send_raft_rpc<Res, Err, F>(
        &mut self,
        req: ClusterRpcRequest,
        timeout: Duration,
        label: &str,
        extract: F,
    ) -> Result<Res, Box<RPCError<RaftNodeId, BasicNode, Err>>>
    where
        Err: std::error::Error + 'static,
        F: FnOnce(ClusterRpcResponse) -> Result<Result<Res, Err>, Box<ClusterRpcResponse>>,
    {
        if let Err(e) = self.check_partition() {
            self.conn = None;
            return Err(Box::new(RPCError::Unreachable(Unreachable::new(&e))));
        }
        match self.send_persistent(&req, timeout).await {
            Ok(resp) => match extract(resp) {
                Ok(Ok(val)) => Ok(val),
                Ok(Err(remote_err)) => Err(Box::new(RPCError::RemoteError(RemoteError::new(
                    self.target,
                    remote_err,
                )))),
                Err(other) => {
                    self.conn = None;
                    Err(Box::new(RPCError::Network(NetworkError::new(
                        &std::io::Error::other(format!("unexpected {label} response: {other:?}")),
                    ))))
                }
            },
            Err(e) => {
                self.conn = None;
                Err(Box::new(RPCError::Unreachable(Unreachable::new(&e))))
            }
        }
    }
}

impl RaftNetwork<TypeConfig> for TcpNetworkClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        AppendEntriesResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>,
    > {
        let resp = self
            .send_raft_rpc(
                ClusterRpcRequest::AppendEntries(rpc),
                Duration::from_secs(3),
                "append_entries",
                |r| match r {
                    ClusterRpcResponse::AppendEntries(res) => Ok(res),
                    other => Err(Box::new(other)),
                },
            )
            .await
            .map_err(|e| *e)?;
        self.peer_ack_ms
            .write()
            .insert(self.target as NodeId, system_now_ms());
        Ok(resp)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId, InstallSnapshotError>>,
    > {
        self.send_raft_rpc(
            ClusterRpcRequest::InstallSnapshot(rpc),
            Duration::from_secs(15),
            "install_snapshot",
            |r| match r {
                ClusterRpcResponse::InstallSnapshot(res) => Ok(res),
                other => Err(Box::new(other)),
            },
        )
        .await
        .map_err(|e| *e)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RaftNodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>>
    {
        self.send_raft_rpc(
            ClusterRpcRequest::Vote(rpc),
            Duration::from_secs(3),
            "vote",
            |r| match r {
                ClusterRpcResponse::Vote(res) => Ok(res),
                other => Err(Box::new(other)),
            },
        )
        .await
        .map_err(|e| *e)
    }
}
