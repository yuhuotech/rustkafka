//! Control-plane Raft consensus engine built on OpenRaft v2 with crash-safe CRC32C WAL,
//! immutable snapshots, mTLS + token-authenticated peer RPC, and deterministic chaos hooks.

mod chaos;
mod log_store;
mod network;
mod node;
mod rpc;
mod state_machine;
mod types;

pub use chaos::ChaosNetworkController;
pub use log_store::FileRaftLogStore;
pub use node::ControllerRaftNode;
pub use rpc::{ClusterRpcRequest, ClusterRpcResponse, ClusterTransportSecurity, send_cluster_rpc};
pub use state_machine::MetadataStateMachine;
pub use types::{QuorumStatus, QuorumVoterStatus, RaftNodeId, TypeConfig};
