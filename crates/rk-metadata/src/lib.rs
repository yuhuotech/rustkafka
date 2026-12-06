//! Deterministic cluster metadata state machine and lock-free `ArcSwap` snapshot cache
//! replicated via RustKafka's Control Plane Raft quorum.

mod acl;
mod apply;
mod cache;
mod command;
mod model;

pub use acl::{
    ACL_OPERATION_ANY, ACL_PATTERN_ANY, ACL_PATTERN_LITERAL, ACL_PATTERN_MATCH,
    ACL_PATTERN_PREFIXED, ACL_PERMISSION_ANY, ACL_RESOURCE_ANY, AclFilter,
};
pub use cache::MetadataCache;
pub use command::{MetadataApplyResult, MetadataCommand};
pub use model::{
    AclBinding, BrokerInfo, ClientQuotaEntry, ClusterMetadata, DelegationTokenRecord,
    MAX_PRODUCER_ID_BLOCK, MAX_TOPIC_PARTITIONS, PartitionMetadata, RemoteSegmentMetadata,
    ReplicatedAbortedTxn, ReplicatedOffsetRecord, ReplicatedSharePartitionState,
    ReplicatedTxnRecord, ScramCredentialRecord, TXN_STATE_ONGOING, TXN_STATE_PREPARE_ABORT,
    TopicMetadata, is_valid_topic_name,
};
