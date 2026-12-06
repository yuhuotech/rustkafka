//! Broker-side group, transaction, share, streams, and idempotent producer coordinators.
//!
//! Implements Kafka Classic consumer groups, KIP-848 server-side consumer groups, KIP-932
//! share groups with record-level locks, KIP-1071 streams groups, EOS two-phase transactions
//! (KIP-360 / KIP-890 / KIP-939), and per-partition 5-batch idempotent sequence tracking.

pub mod group;
pub mod idempotent;
pub mod share;
pub mod streams;
pub mod transaction;

pub use group::{
    ClassicGroup, ClassicMember, CommittedOffset, GroupCoordinator, GroupState, JoinBarrierAction,
    JoinGroupInput, JoinGroupOutput, Kip848Group, Kip848HeartbeatInput, Kip848HeartbeatOutput,
    Kip848Member,
};
pub use idempotent::{
    BatchSeqEntry, ProducerEntry, ProducerStateManager, SequenceCheckResult, wrap_add_seq,
};
pub use share::{
    AcquiredRange, DEFAULT_SHARE_MAX_DELIVERY_COUNT, DEFAULT_SHARE_RECORD_LOCK_MS, ShareAckBatch,
    ShareAckType, ShareGroup, ShareGroupCoordinator, ShareGroupMember, ShareHeartbeatInput,
    ShareHeartbeatOutput, SharePartitionState, ShareRecordState,
};
pub use streams::{
    StreamsAssignment, StreamsEndpoint, StreamsEndpointPartitions, StreamsGroup,
    StreamsGroupCoordinator, StreamsHeartbeatInput, StreamsHeartbeatOutput, StreamsMember,
    StreamsSubtopology, StreamsTaskOffset, StreamsTopicInfo, StreamsTopology,
    StreamsTopologyDescGlobalStore, StreamsTopologyDescNode, StreamsTopologyDescSubtopology,
    StreamsTopologyDescription,
};
pub use transaction::{
    EndTxnPlan, InitProducerAction, TransactionCoordinator, TxnMetadata, TxnState,
};

/// Advances a positive Kafka epoch/generation counter, wrapping safely from `i32::MAX` to `1`.
pub(crate) fn next_positive_i32(v: i32) -> i32 {
    if !(0..i32::MAX).contains(&v) {
        1
    } else {
        v + 1
    }
}
