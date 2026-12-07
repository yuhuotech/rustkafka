use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ProducerEpoch, ProducerId, TimestampMs, TopicPartition};
use serde::{Deserialize, Serialize};

use crate::group::CommittedOffset;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxnState {
    Empty,
    Ongoing,
    PrepareCommit,
    PrepareAbort,
    CompleteCommit,
    CompleteAbort,
    Dead,
}

impl TxnState {
    pub fn as_kafka_str(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Ongoing => "Ongoing",
            Self::PrepareCommit => "PrepareCommit",
            Self::PrepareAbort => "PrepareAbort",
            Self::CompleteCommit => "CompleteCommit",
            Self::CompleteAbort => "CompleteAbort",
            Self::Dead => "Dead",
        }
    }

    pub fn to_code(self) -> u8 {
        match self {
            Self::Empty => 0,
            Self::Ongoing => 1,
            Self::PrepareCommit => 2,
            Self::PrepareAbort => 3,
            Self::CompleteCommit => 4,
            Self::CompleteAbort => 5,
            Self::Dead => 6,
        }
    }

    pub fn from_code(c: u8) -> Self {
        match c {
            0 => Self::Empty,
            1 => Self::Ongoing,
            2 => Self::PrepareCommit,
            3 => Self::PrepareAbort,
            4 => Self::CompleteCommit,
            5 => Self::CompleteAbort,
            _ => Self::Dead,
        }
    }

    pub fn is_terminal_or_idle(self) -> bool {
        matches!(
            self,
            Self::Empty | Self::CompleteCommit | Self::CompleteAbort | Self::Dead
        )
    }

    pub(super) fn progression_rank(self) -> u8 {
        match self {
            Self::Empty => 0,
            Self::Ongoing => 1,
            Self::PrepareCommit | Self::PrepareAbort => 2,
            Self::CompleteCommit | Self::CompleteAbort => 3,
            Self::Dead => 4,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TxnMetadata {
    pub transactional_id: String,
    pub producer_id: ProducerId,
    pub producer_epoch: ProducerEpoch,
    pub txn_timeout_ms: i32,
    pub state: TxnState,
    pub partitions: BTreeSet<TopicPartition>,
    /// Deduplicated per-group pending transactional offsets (last write per TopicPartition wins).
    pub pending_group_offsets: BTreeMap<String, BTreeMap<TopicPartition, CommittedOffset>>,
    pub txn_start_ms: TimestampMs,
    pub last_update_ms: TimestampMs,
    /// Strictly monotonic local/replicated mutation counter preventing stale Raft snapshots
    /// from ever clobbering newer in-memory transaction partitions or state transitions.
    pub state_version: u64,
    /// Highest `state_version` observed in Raft metadata for this `transactional_id`.
    /// Prevents `import_replicated` GC pruning from deleting locally created/bumped idle
    /// transactions before their `UpsertTransaction` commits to Raft.
    pub(super) synced_raft_version: Option<u64>,
    /// KIP-890 EndTxn v5 retry cache: stores the prior `(pid, epoch, is_commit)` before the
    /// automatic post-completion epoch bump so duplicate EndTxn retries return idempotently.
    pub prev_end_txn_v5: Option<(ProducerId, ProducerEpoch, bool)>,
}

/// Decision returned by `prepare_init_producer_id` so the broker can finish aborting or
/// completing any in-flight transaction BEFORE issuing a fenced epoch to a new producer.
#[derive(Debug, Clone)]
pub enum InitProducerAction {
    Ready {
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
    },
    /// Caller must allocate a cluster-unique ProducerId from Raft before retrying.
    NeedRaftPidAllocation,
    /// An existing transaction for this `transactional_id` is `Ongoing`, `PrepareCommit`, or
    /// `PrepareAbort` and MUST be completed (writing all control markers & replicating to Raft)
    /// before a new epoch is granted.
    FinishPending {
        plan: EndTxnPlan,
        /// True when we just transitioned `Ongoing -> PrepareAbort` and must roll back to
        /// `Ongoing` if Raft persistence fails prior to dispatching markers.
        newly_prepared_abort: bool,
        previous_epoch: ProducerEpoch,
    },
}

#[derive(Debug, Clone)]
pub struct EndTxnPlan {
    pub producer_id: ProducerId,
    pub producer_epoch: ProducerEpoch,
    pub is_commit: bool,
    pub partitions: Vec<TopicPartition>,
    pub group_offsets_to_commit: BTreeMap<String, Vec<(TopicPartition, CommittedOffset)>>,
    /// True if THIS call performed `Ongoing -> Prepare*`; only newly prepared plans may be rolled back.
    pub newly_prepared: bool,
    /// True if the transaction was already completed (idempotent retry, including KIP-890 v5 retry).
    pub already_completed: bool,
}

impl EndTxnPlan {
    pub(super) fn from_metadata(meta: &TxnMetadata, is_commit: bool, newly_prepared: bool) -> Self {
        let group_offsets_to_commit = if is_commit {
            flatten_pending_offsets(&meta.pending_group_offsets)
        } else {
            BTreeMap::new()
        };
        Self {
            producer_id: meta.producer_id,
            producer_epoch: meta.producer_epoch,
            is_commit,
            partitions: meta.partitions.iter().cloned().collect(),
            group_offsets_to_commit,
            newly_prepared,
            already_completed: false,
        }
    }

    pub(super) fn completed(
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        is_commit: bool,
    ) -> Self {
        Self {
            producer_id,
            producer_epoch,
            is_commit,
            partitions: Vec::new(),
            group_offsets_to_commit: BTreeMap::new(),
            newly_prepared: false,
            already_completed: true,
        }
    }
}

pub(super) fn flatten_pending_offsets(
    src: &BTreeMap<String, BTreeMap<TopicPartition, CommittedOffset>>,
) -> BTreeMap<String, Vec<(TopicPartition, CommittedOffset)>> {
    src.iter()
        .map(|(gid, map)| {
            (
                gid.clone(),
                map.iter()
                    .map(|(tp, co)| (tp.clone(), co.clone()))
                    .collect(),
            )
        })
        .collect()
}
