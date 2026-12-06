//! Control-plane Raft RPC wire framing, authentication wrapping, and persistent TLS/TCP transport.

use std::borrow::Cow;
use std::fmt;
use std::time::Duration;

use openraft::error::{InstallSnapshotError, RaftError};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use rk_common::{NodeId, RkError, RkResult};
use rk_metadata::{BrokerInfo, MetadataApplyResult, MetadataCommand};
use rk_security::resolve_tls_server_name;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::types::{RaftNodeId, TypeConfig};

pub(crate) const MAX_CLUSTER_RPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_CLUSTER_RPC_CONNS: usize = 256;
pub(crate) const CLUSTER_RPC_IO_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const CLUSTER_RPC_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Optional TLS/mTLS and shared-secret authentication settings for Control Plane Raft RPCs.
#[derive(Clone, Default)]
pub struct ClusterTransportSecurity {
    pub acceptor: Option<TlsAcceptor>,
    pub connector: Option<TlsConnector>,
    pub server_name_override: Option<String>,
    pub auth_token: Option<String>,
}

impl fmt::Debug for ClusterTransportSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterTransportSecurity")
            .field("tls_acceptor", &self.acceptor.is_some())
            .field("tls_connector", &self.connector.is_some())
            .field("server_name_override", &self.server_name_override)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

/// Wire RPC protocol exchanged between cluster nodes on `cluster_addr` (default `:9093`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterRpcRequest {
    Vote(VoteRequest<RaftNodeId>),
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    InstallSnapshot(InstallSnapshotRequest<TypeConfig>),
    ForwardProposal(MetadataCommand),
    JoinCluster {
        node_id: NodeId,
        cluster_addr: String,
        broker: BrokerInfo,
        max_voters: usize,
    },
    GetClusterLeader,
    Authenticated {
        token: String,
        inner: Box<ClusterRpcRequest>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ClusterRpcResponse {
    Vote(Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>>),
    AppendEntries(Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>>),
    InstallSnapshot(
        Result<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>,
    ),
    Proposal(Result<MetadataApplyResult, String>),
    Joined {
        cluster_id: String,
        leader_id: Option<NodeId>,
        promoted_to_voter: bool,
    },
    ClusterLeader {
        leader_id: Option<NodeId>,
        leader_addr: Option<String>,
        cluster_id: String,
    },
    Error(String),
}

pub(crate) fn wrap_authenticated<'a>(
    req: &'a ClusterRpcRequest,
    security: &ClusterTransportSecurity,
) -> Cow<'a, ClusterRpcRequest> {
    if let Some(tok) = &security.auth_token {
        Cow::Owned(ClusterRpcRequest::Authenticated {
            token: tok.clone(),
            inner: Box::new(req.clone()),
        })
    } else {
        Cow::Borrowed(req)
    }
}

pub(crate) async fn read_bounded_rpc_payload<S: AsyncRead + Unpin>(
    stream: &mut S,
    expected_len: usize,
) -> RkResult<Vec<u8>> {
    if expected_len > MAX_CLUSTER_RPC_FRAME_BYTES {
        return Err(RkError::Consensus(format!(
            "cluster rpc frame too large: {expected_len}"
        )));
    }
    // Incrementally grow buffer so a 4-byte length prefix cannot pre-allocate 64 MiB before
    // any payload bytes actually arrive on the socket.
    let mut out = Vec::with_capacity(expected_len.min(64 * 1024));
    let mut remaining = expected_len;
    let mut chunk = [0u8; 16 * 1024];
    while remaining > 0 {
        let to_read = remaining.min(chunk.len());
        let n = stream.read(&mut chunk[..to_read]).await?;
        if n == 0 {
            return Err(RkError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated cluster rpc payload",
            )));
        }
        out.extend_from_slice(&chunk[..n]);
        remaining -= n;
    }
    Ok(out)
}

pub(crate) async fn write_rpc_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    resp: &ClusterRpcResponse,
) -> RkResult<()> {
    let out = serde_json::to_vec(resp)
        .map_err(|e| RkError::Consensus(format!("serialize cluster resp: {e}")))?;
    let out_len = u32::try_from(out.len())
        .map_err(|_| RkError::Consensus("cluster rpc response exceeds u32::MAX".into()))?;
    tokio::time::timeout(CLUSTER_RPC_IO_TIMEOUT, async {
        stream.write_all(&out_len.to_be_bytes()).await?;
        stream.write_all(&out).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| RkError::Timeout("cluster rpc response write timed out".into()))??;
    Ok(())
}

async fn exchange_cluster_rpc_on_stream<S>(
    stream: &mut S,
    req: &ClusterRpcRequest,
) -> RkResult<ClusterRpcResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let payload = serde_json::to_vec(req)
        .map_err(|e| RkError::Consensus(format!("serialize cluster rpc: {e}")))?;
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| RkError::Consensus("cluster rpc request exceeds u32::MAX".into()))?;
    stream.write_all(&payload_len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let resp_buf = read_bounded_rpc_payload(stream, resp_len).await?;
    serde_json::from_slice(&resp_buf)
        .map_err(|e| RkError::Consensus(format!("decode cluster rpc response: {e}")))
}

pub(crate) enum PersistentClusterStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl PersistentClusterStream {
    pub(crate) async fn connect(addr: &str, security: &ClusterTransportSecurity) -> RkResult<Self> {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|e| RkError::Consensus(format!("connect cluster peer {addr}: {e}")))?;
        let _ = tcp.set_nodelay(true);
        if let Some(connector) = &security.connector {
            let server_name =
                resolve_tls_server_name(addr, security.server_name_override.as_deref())?;
            let tls = connector.connect(server_name, tcp).await.map_err(|e| {
                RkError::Consensus(format!("TLS handshake with cluster peer {addr}: {e}"))
            })?;
            Ok(Self::Tls(Box::new(tls)))
        } else {
            Ok(Self::Plain(tcp))
        }
    }

    pub(crate) async fn exchange(
        &mut self,
        req: &ClusterRpcRequest,
    ) -> RkResult<ClusterRpcResponse> {
        match self {
            Self::Plain(s) => exchange_cluster_rpc_on_stream(s, req).await,
            Self::Tls(s) => exchange_cluster_rpc_on_stream(s.as_mut(), req).await,
        }
    }
}

/// Sends a single authenticated (if configured) cluster RPC to `addr` with a 3-second timeout.
pub async fn send_cluster_rpc(
    addr: &str,
    req: &ClusterRpcRequest,
    security: &ClusterTransportSecurity,
) -> RkResult<ClusterRpcResponse> {
    let outbound = wrap_authenticated(req, security);
    let io_future = async {
        let mut conn = PersistentClusterStream::connect(addr, security).await?;
        conn.exchange(outbound.as_ref()).await
    };
    tokio::time::timeout(Duration::from_secs(3), io_future)
        .await
        .map_err(|_| RkError::Timeout(format!("cluster rpc to {addr} timed out")))?
}
