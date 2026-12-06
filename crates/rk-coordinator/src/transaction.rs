use std::collections::{BTreeMap, BTreeSet};

use rk_common::{
    ErrorCode, ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs, TopicPartition,
};
use rk_metadata::{ReplicatedOffsetRecord, ReplicatedTxnRecord};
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
}

#[derive(Debug, Clone)]
pub struct TxnMetadata {
    pub transactional_id: String,
    pub producer_id: ProducerId,
    pub producer_epoch: ProducerEpoch,
    pub txn_timeout_ms: i32,
    pub state: TxnState,
    pub partitions: BTreeSet<TopicPartition>,
    pub pending_group_offsets: BTreeMap<String, Vec<(TopicPartition, CommittedOffset)>>,
    pub txn_start_ms: TimestampMs,
    pub last_update_ms: TimestampMs,
}

/// Decision returned by `prepare_init_producer_id` so the broker can finish aborting or
/// completing any in-flight transaction BEFORE issuing a fenced epoch to a new producer.
#[derive(Debug, Clone)]
pub enum InitProducerAction {
    Ready {
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
    },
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
}

/// Complete Kafka EOS Transaction Coordinator managing InitProducerId,
/// AddPartitions/AddOffsets/TxnOffsetCommit, and Two-Phase Commit/Abort.
#[derive(Debug, Default)]
pub struct TransactionCoordinator {
    next_ephemeral_pid: ProducerId,
    coordinator_epoch: i32,
    txns: BTreeMap<String, TxnMetadata>,
}

impl TransactionCoordinator {
    pub fn new(initial_pid_base: ProducerId) -> Self {
        Self {
            next_ephemeral_pid: initial_pid_base.max(1),
            coordinator_epoch: 1,
            txns: BTreeMap::new(),
        }
    }

    pub fn coordinator_epoch(&self) -> i32 {
        self.coordinator_epoch
    }

    /// Handles `InitProducerId` for both idempotent-only (`transactional_id = None`)
    /// and transactional EOS producers, ensuring any active `Ongoing`/`Prepare*` transaction
    /// is properly aborted/completed before issuing a new fenced epoch.
    pub fn prepare_init_producer_id(
        &mut self,
        transactional_id: Option<&str>,
        txn_timeout_ms: i32,
        current_pid: ProducerId,
        current_epoch: ProducerEpoch,
        now_ms: TimestampMs,
    ) -> RkResult<InitProducerAction> {
        let Some(tid) = transactional_id else {
            let pid = self.next_ephemeral_pid;
            self.next_ephemeral_pid += 1;
            return Ok(InitProducerAction::Ready {
                producer_id: pid,
                producer_epoch: 0,
            });
        };

        if tid.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "transactional_id cannot be empty",
            ));
        }
        if txn_timeout_ms <= 0 || txn_timeout_ms > 900_000 {
            return Err(RkError::kafka(
                ErrorCode::InvalidTransactionTimeout,
                format!("invalid transaction timeout {txn_timeout_ms}"),
            ));
        }

        if let Some(existing) = self.txns.get_mut(tid) {
            if current_pid >= 0
                && current_pid == existing.producer_id
                && current_epoch < existing.producer_epoch
            {
                return Err(RkError::kafka(
                    ErrorCode::ProducerFenced,
                    format!("producer fenced for transactional_id '{tid}'"),
                ));
            }
            match existing.state {
                TxnState::Ongoing => {
                    // Fence the old zombie producer by bumping epoch before writing Abort markers.
                    let previous_epoch = existing.producer_epoch;
                    existing.producer_epoch = existing.producer_epoch.saturating_add(1);
                    existing.state = TxnState::PrepareAbort;
                    existing.pending_group_offsets.clear();
                    existing.last_update_ms = now_ms;
                    let plan = EndTxnPlan {
                        producer_id: existing.producer_id,
                        producer_epoch: existing.producer_epoch,
                        is_commit: false,
                        partitions: existing.partitions.iter().cloned().collect(),
                        group_offsets_to_commit: BTreeMap::new(),
                    };
                    return Ok(InitProducerAction::FinishPending {
                        plan,
                        newly_prepared_abort: true,
                        previous_epoch,
                    });
                }
                TxnState::PrepareCommit | TxnState::PrepareAbort => {
                    let is_commit = existing.state == TxnState::PrepareCommit;
                    let plan = EndTxnPlan {
                        producer_id: existing.producer_id,
                        producer_epoch: existing.producer_epoch,
                        is_commit,
                        partitions: existing.partitions.iter().cloned().collect(),
                        group_offsets_to_commit: if is_commit {
                            existing.pending_group_offsets.clone()
                        } else {
                            BTreeMap::new()
                        },
                    };
                    return Ok(InitProducerAction::FinishPending {
                        plan,
                        newly_prepared_abort: false,
                        previous_epoch: existing.producer_epoch,
                    });
                }
                TxnState::Empty | TxnState::CompleteCommit | TxnState::CompleteAbort | TxnState::Dead => {
                    if existing.producer_epoch == i16::MAX {
                        existing.producer_id = self.next_ephemeral_pid;
                        self.next_ephemeral_pid += 1;
                        existing.producer_epoch = 0;
                    } else {
                        existing.producer_epoch += 1;
                    }
                    existing.txn_timeout_ms = txn_timeout_ms;
                    existing.state = TxnState::Empty;
                    existing.partitions.clear();
                    existing.pending_group_offsets.clear();
                    existing.last_update_ms = now_ms;
                    return Ok(InitProducerAction::Ready {
                        producer_id: existing.producer_id,
                        producer_epoch: existing.producer_epoch,
                    });
                }
            }
        }

        let pid = self.next_ephemeral_pid;
        self.next_ephemeral_pid += 1;
        self.txns.insert(
            tid.to_string(),
            TxnMetadata {
                transactional_id: tid.to_string(),
                producer_id: pid,
                producer_epoch: 0,
                txn_timeout_ms,
                state: TxnState::Empty,
                partitions: BTreeSet::new(),
                pending_group_offsets: BTreeMap::new(),
                txn_start_ms: now_ms,
                last_update_ms: now_ms,
            },
        );
        Ok(InitProducerAction::Ready {
            producer_id: pid,
            producer_epoch: 0,
        })
    }

    /// Reverts a newly prepared takeover/timeout abort if Raft persistence failed before markers ran.
    pub fn rollback_fenced_abort(&mut self, transactional_id: &str, previous_epoch: ProducerEpoch) {
        if let Some(meta) = self.txns.get_mut(transactional_id)
            && meta.state == TxnState::PrepareAbort
        {
            meta.state = TxnState::Ongoing;
            meta.producer_epoch = previous_epoch;
        }
    }

    /// Scans all `Ongoing` transactions whose `txn_timeout_ms` has elapsed, fences each producer
    /// by bumping its epoch, transitions it to `PrepareAbort`, and returns `(tid, prev_epoch, plan)`
    /// for durable Raft persistence and marker execution.
    pub fn prepare_expired_ongoing_aborts(
        &mut self,
        now_ms: TimestampMs,
    ) -> Vec<(String, ProducerEpoch, EndTxnPlan)> {
        let mut expired = Vec::new();
        for (tid, meta) in &mut self.txns {
            if meta.state == TxnState::Ongoing
                && now_ms.saturating_sub(meta.txn_start_ms) > i64::from(meta.txn_timeout_ms)
            {
                let prev_epoch = meta.producer_epoch;
                meta.producer_epoch = meta.producer_epoch.saturating_add(1);
                meta.state = TxnState::PrepareAbort;
                meta.pending_group_offsets.clear();
                meta.last_update_ms = now_ms;
                let plan = EndTxnPlan {
                    producer_id: meta.producer_id,
                    producer_epoch: meta.producer_epoch,
                    is_commit: false,
                    partitions: meta.partitions.iter().cloned().collect(),
                    group_offsets_to_commit: BTreeMap::new(),
                };
                expired.push((tid.clone(), prev_epoch, plan));
            }
        }
        expired
    }

    /// Convenience wrapper for unit tests and non-active transactions.
    pub fn init_producer_id(
        &mut self,
        transactional_id: Option<&str>,
        txn_timeout_ms: i32,
        current_pid: ProducerId,
        current_epoch: ProducerEpoch,
        now_ms: TimestampMs,
    ) -> RkResult<(ProducerId, ProducerEpoch)> {
        match self.prepare_init_producer_id(
            transactional_id,
            txn_timeout_ms,
            current_pid,
            current_epoch,
            now_ms,
        )? {
            InitProducerAction::Ready {
                producer_id,
                producer_epoch,
            } => Ok((producer_id, producer_epoch)),
            InitProducerAction::FinishPending { .. } => Err(RkError::kafka(
                ErrorCode::ConcurrentTransactions,
                "existing transaction must finish aborting before new producer epoch can be issued",
            )),
        }
    }

    fn get_validated_mut(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
    ) -> RkResult<&mut TxnMetadata> {
        let meta = self.txns.get_mut(transactional_id).ok_or_else(|| {
            RkError::kafka(
                ErrorCode::TransactionalIdNotFound,
                format!("unknown transactional_id '{transactional_id}'"),
            )
        })?;
        if meta.producer_id != producer_id {
            return Err(RkError::kafka(
                ErrorCode::InvalidProducerIdMapping,
                "producer_id mismatch",
            ));
        }
        if meta.producer_epoch != producer_epoch {
            return Err(RkError::kafka(
                ErrorCode::ProducerFenced,
                format!(
                    "producer fenced: got epoch {producer_epoch}, expected {}",
                    meta.producer_epoch
                ),
            ));
        }
        Ok(meta)
    }

    pub fn add_partitions_to_txn(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        partitions: &[TopicPartition],
        now_ms: TimestampMs,
    ) -> RkResult<()> {
        let meta = self.get_validated_mut(transactional_id, producer_id, producer_epoch)?;
        match meta.state {
            TxnState::Empty | TxnState::CompleteCommit | TxnState::CompleteAbort => {
                meta.state = TxnState::Ongoing;
                meta.txn_start_ms = now_ms;
            }
            TxnState::Ongoing => {}
            TxnState::PrepareCommit | TxnState::PrepareAbort => {
                return Err(RkError::kafka(
                    ErrorCode::ConcurrentTransactions,
                    "transaction commit/abort in progress",
                ));
            }
            TxnState::Dead => {
                return Err(RkError::kafka(
                    ErrorCode::InvalidTxnState,
                    "transaction state is Dead",
                ));
            }
        }
        for tp in partitions {
            meta.partitions.insert(tp.clone());
        }
        meta.last_update_ms = now_ms;
        Ok(())
    }

    pub fn add_offsets_to_txn(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        group_id: &str,
        now_ms: TimestampMs,
    ) -> RkResult<()> {
        let meta = self.get_validated_mut(transactional_id, producer_id, producer_epoch)?;
        if matches!(
            meta.state,
            TxnState::Empty | TxnState::CompleteCommit | TxnState::CompleteAbort
        ) {
            meta.state = TxnState::Ongoing;
            meta.txn_start_ms = now_ms;
        }
        meta.pending_group_offsets
            .entry(group_id.to_string())
            .or_default();
        meta.last_update_ms = now_ms;
        Ok(())
    }

    pub fn stage_txn_offsets(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        group_id: &str,
        offsets: Vec<(TopicPartition, CommittedOffset)>,
        now_ms: TimestampMs,
    ) -> RkResult<()> {
        let meta = self.get_validated_mut(transactional_id, producer_id, producer_epoch)?;
        if meta.state != TxnState::Ongoing {
            return Err(RkError::kafka(
                ErrorCode::InvalidTxnState,
                "cannot commit transactional offsets outside Ongoing state",
            ));
        }
        meta.pending_group_offsets
            .entry(group_id.to_string())
            .or_default()
            .extend(offsets);
        meta.last_update_ms = now_ms;
        Ok(())
    }

    /// Transitions transaction into PrepareCommit/PrepareAbort and returns the marker write plan.
    pub fn prepare_end_txn(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        is_commit: bool,
        now_ms: TimestampMs,
    ) -> RkResult<EndTxnPlan> {
        let meta = self.get_validated_mut(transactional_id, producer_id, producer_epoch)?;
        if meta.state != TxnState::Ongoing {
            // Idempotent re-delivery of commit/abort on already completed txn
            if (is_commit && meta.state == TxnState::CompleteCommit)
                || (!is_commit && meta.state == TxnState::CompleteAbort)
            {
                return Ok(EndTxnPlan {
                    producer_id,
                    producer_epoch,
                    is_commit,
                    partitions: Vec::new(),
                    group_offsets_to_commit: BTreeMap::new(),
                });
            }
            // Resumable re-delivery while a previous EndTxn is still finishing markers/offsets
            if (is_commit && meta.state == TxnState::PrepareCommit)
                || (!is_commit && meta.state == TxnState::PrepareAbort)
            {
                let partitions = meta.partitions.iter().cloned().collect();
                let group_offsets_to_commit = if is_commit {
                    meta.pending_group_offsets.clone()
                } else {
                    BTreeMap::new()
                };
                return Ok(EndTxnPlan {
                    producer_id,
                    producer_epoch,
                    is_commit,
                    partitions,
                    group_offsets_to_commit,
                });
            }
            return Err(RkError::kafka(
                ErrorCode::InvalidTxnState,
                format!("cannot end txn in state {:?}", meta.state),
            ));
        }

        meta.state = if is_commit {
            TxnState::PrepareCommit
        } else {
            TxnState::PrepareAbort
        };
        meta.last_update_ms = now_ms;

        let partitions = meta.partitions.iter().cloned().collect();
        // Keep pending_group_offsets intact during PrepareCommit so a newly elected Controller
        // recovering from a crash during marker propagation can still commit them atomically.
        let group_offsets_to_commit = if is_commit {
            meta.pending_group_offsets.clone()
        } else {
            meta.pending_group_offsets.clear();
            BTreeMap::new()
        };

        Ok(EndTxnPlan {
            producer_id,
            producer_epoch,
            is_commit,
            partitions,
            group_offsets_to_commit,
        })
    }

    /// Reverts an unpersisted `Prepare*` transition back to `Ongoing` if Raft persistence fails
    /// before any markers are dispatched.
    pub fn rollback_prepare(&mut self, transactional_id: &str) {
        if let Some(meta) = self.txns.get_mut(transactional_id)
            && matches!(meta.state, TxnState::PrepareCommit | TxnState::PrepareAbort)
        {
            meta.state = TxnState::Ongoing;
        }
    }

    /// Removes a partition whose Commit/Abort marker has been durably acknowledged so retries
    /// are strictly idempotent and only target remaining partitions.
    pub fn mark_partition_marker_written(&mut self, transactional_id: &str, tp: &TopicPartition) {
        if let Some(meta) = self.txns.get_mut(transactional_id) {
            meta.partitions.remove(tp);
        }
    }

    /// Removes a consumer group's staged transactional offsets once durably committed via Raft.
    pub fn mark_group_offsets_committed(&mut self, transactional_id: &str, group_id: &str) {
        if let Some(meta) = self.txns.get_mut(transactional_id) {
            meta.pending_group_offsets.remove(group_id);
        }
    }

    pub fn complete_end_txn(
        &mut self,
        transactional_id: &str,
        is_commit: bool,
        now_ms: TimestampMs,
    ) {
        if let Some(meta) = self.txns.get_mut(transactional_id) {
            meta.state = if is_commit {
                TxnState::CompleteCommit
            } else {
                TxnState::CompleteAbort
            };
            meta.partitions.clear();
            meta.pending_group_offsets.clear();
            meta.last_update_ms = now_ms;
        }
    }

    /// KIP-890 (`EndTxn` v5+): bumps `producer_epoch` after completing a transaction (or allocates
    /// a fresh `producer_id` with epoch 0 if epoch is at `i16::MAX`) and returns the new `(pid, epoch)`.
    pub fn bump_epoch_for_end_txn_v5(
        &mut self,
        transactional_id: &str,
        now_ms: TimestampMs,
    ) -> Option<(ProducerId, ProducerEpoch)> {
        let next_pid = self.next_ephemeral_pid;
        let meta = self.txns.get_mut(transactional_id)?;
        if meta.producer_epoch == i16::MAX {
            meta.producer_id = next_pid;
            self.next_ephemeral_pid += 1;
            meta.producer_epoch = 0;
        } else {
            meta.producer_epoch += 1;
        }
        meta.last_update_ms = now_ms;
        Some((meta.producer_id, meta.producer_epoch))
    }

    pub fn describe(&self, transactional_id: &str) -> Option<&TxnMetadata> {
        self.txns.get(transactional_id)
    }

    /// Validates that a transactional produce batch is not from a fenced zombie epoch.
    pub fn validate_producer_epoch(
        &self,
        transactional_id: Option<&str>,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
    ) -> RkResult<()> {
        if let Some(tid) = transactional_id
            && let Some(meta) = self.txns.get(tid)
        {
            if meta.producer_id == producer_id && producer_epoch < meta.producer_epoch {
                return Err(RkError::kafka(
                    ErrorCode::ProducerFenced,
                    format!(
                        "producer fenced for '{tid}': got epoch {producer_epoch}, current {}",
                        meta.producer_epoch
                    ),
                ));
            }
            return Ok(());
        }
        // Also check by producer_id when ProduceRequest omits transactional_id (e.g., some clients)
        for meta in self.txns.values() {
            if meta.producer_id == producer_id && producer_epoch < meta.producer_epoch {
                return Err(RkError::kafka(
                    ErrorCode::ProducerFenced,
                    format!(
                        "producer fenced for pid {producer_id}: got epoch {producer_epoch}, current {}",
                        meta.producer_epoch
                    ),
                ));
            }
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<&TxnMetadata> {
        self.txns.values().collect()
    }

    /// Exports a single transaction record for Control Plane Raft replication.
    pub fn export_replicated(&self, transactional_id: &str) -> Option<ReplicatedTxnRecord> {
        let m = self.txns.get(transactional_id)?;
        let pending_group_offsets = m
            .pending_group_offsets
            .iter()
            .map(|(gid, list)| {
                let recs = list
                    .iter()
                    .map(|(tp, co)| {
                        (
                            tp.clone(),
                            ReplicatedOffsetRecord {
                                offset: co.offset,
                                leader_epoch: co.leader_epoch,
                                metadata: co.metadata.clone(),
                                commit_timestamp_ms: co.commit_timestamp_ms,
                            },
                        )
                    })
                    .collect();
                (gid.clone(), recs)
            })
            .collect();
        Some(ReplicatedTxnRecord {
            transactional_id: m.transactional_id.clone(),
            producer_id: m.producer_id,
            producer_epoch: m.producer_epoch,
            txn_timeout_ms: m.txn_timeout_ms,
            state_code: m.state.to_code(),
            partitions: m.partitions.iter().cloned().collect(),
            pending_group_offsets,
            txn_start_ms: m.txn_start_ms,
            last_update_ms: m.last_update_ms,
        })
    }

    /// Imports Raft-replicated transaction records so a standby broker seamlessly inherits
    /// live transaction state upon Controller failover.
    pub fn import_replicated(&mut self, records: &BTreeMap<String, ReplicatedTxnRecord>) {
        for (tid, r) in records {
            if r.producer_id >= self.next_ephemeral_pid {
                self.next_ephemeral_pid = r.producer_id + 1;
            }
            let pending_group_offsets = r
                .pending_group_offsets
                .iter()
                .map(|(gid, list)| {
                    let converted = list
                        .iter()
                        .map(|(tp, co)| {
                            (
                                tp.clone(),
                                CommittedOffset {
                                    offset: co.offset,
                                    leader_epoch: co.leader_epoch,
                                    metadata: co.metadata.clone(),
                                    commit_timestamp_ms: co.commit_timestamp_ms,
                                },
                            )
                        })
                        .collect();
                    (gid.clone(), converted)
                })
                .collect();
            let imported = TxnMetadata {
                transactional_id: r.transactional_id.clone(),
                producer_id: r.producer_id,
                producer_epoch: r.producer_epoch,
                txn_timeout_ms: r.txn_timeout_ms,
                state: TxnState::from_code(r.state_code),
                partitions: r.partitions.iter().cloned().collect(),
                pending_group_offsets,
                txn_start_ms: r.txn_start_ms,
                last_update_ms: r.last_update_ms,
            };
            self.txns.insert(tid.clone(), imported);
        }
    }

    /// Returns any in-flight `PrepareCommit` / `PrepareAbort` transactions that need
    /// `WriteTxnMarkers` completion after a Controller crash & failover.
    pub fn pending_prepare_plans(&self) -> Vec<(String, EndTxnPlan)> {
        let mut out = Vec::new();
        for (tid, m) in &self.txns {
            match m.state {
                TxnState::PrepareCommit | TxnState::PrepareAbort => {
                    let is_commit = m.state == TxnState::PrepareCommit;
                    out.push((
                        tid.clone(),
                        EndTxnPlan {
                            producer_id: m.producer_id,
                            producer_epoch: m.producer_epoch,
                            is_commit,
                            partitions: m.partitions.iter().cloned().collect(),
                            group_offsets_to_commit: if is_commit {
                                m.pending_group_offsets.clone()
                            } else {
                                BTreeMap::new()
                            },
                        },
                    ));
                }
                _ => {}
            }
        }
        out
    }
}
