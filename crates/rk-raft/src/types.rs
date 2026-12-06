//! OpenRaft type configuration, quorum status views, and checked `NodeId` conversion.

use std::io::Cursor;

use openraft::{BasicNode, Entry};
use rk_common::{ErrorCode, NodeId, RkError, RkResult};
use rk_metadata::{MetadataApplyResult, MetadataCommand};

/// Unsigned 64-bit node identifier required by OpenRaft.
pub type RaftNodeId = u64;

/// Safely converts a signed Kafka broker [`NodeId`] into a [`RaftNodeId`], rejecting negative IDs.
pub(crate) fn node_id_to_raft(node_id: NodeId) -> RkResult<RaftNodeId> {
    RaftNodeId::try_from(node_id).map_err(|_| {
        RkError::kafka(
            ErrorCode::InvalidRequest,
            format!("node_id must be non-negative, got {node_id}"),
        )
    })
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = MetadataCommand,
        R = MetadataApplyResult,
        NodeId = RaftNodeId,
        Node = BasicNode,
        Entry = Entry<TypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
);

/// Per-voter replication progress reported in [`QuorumStatus`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumVoterStatus {
    pub node_id: NodeId,
    pub log_end_offset: i64,
    pub last_fetch_timestamp_ms: i64,
    pub last_caught_up_timestamp_ms: i64,
}

/// Snapshot of the Control-Plane Raft quorum term, watermark, and voter states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumStatus {
    pub leader_id: Option<NodeId>,
    pub leader_epoch: i32,
    pub high_watermark: i64,
    pub voters: Vec<QuorumVoterStatus>,
}
