mod replication;
mod state;

use std::collections::{BTreeMap, BTreeSet};

use rk_common::{
    ErrorCode, ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs, TopicPartition,
};

pub use state::{EndTxnPlan, InitProducerAction, TxnMetadata, TxnState};

use crate::group::CommittedOffset;

/// Complete Kafka EOS Transaction Coordinator managing InitProducerId,
/// AddPartitions/AddOffsets/TxnOffsetCommit, and Two-Phase Commit/Abort.
#[derive(Debug, Default)]
pub struct TransactionCoordinator {
    pub(super) next_ephemeral_pid: ProducerId,
    pub(super) coordinator_epoch: i32,
    pub(super) txns: BTreeMap<String, TxnMetadata>,
    pub(super) pid_to_tid: BTreeMap<ProducerId, String>,
}

impl TransactionCoordinator {
    pub fn new(initial_pid_base: ProducerId) -> Self {
        Self {
            next_ephemeral_pid: initial_pid_base.max(1),
            coordinator_epoch: 1,
            txns: BTreeMap::new(),
            pid_to_tid: BTreeMap::new(),
        }
    }

    pub fn coordinator_epoch(&self) -> i32 {
        self.coordinator_epoch
    }

    /// Updates the coordinator epoch from the active Raft term/epoch so markers carry monotonic epochs.
    pub fn set_coordinator_epoch(&mut self, epoch: i32) {
        if epoch > self.coordinator_epoch {
            self.coordinator_epoch = epoch;
        }
    }

    fn allocate_pid(
        &mut self,
        allocated_pid: Option<ProducerId>,
        require_allocated_pid: bool,
    ) -> Option<ProducerId> {
        match allocated_pid {
            Some(p) => {
                if p >= self.next_ephemeral_pid {
                    self.next_ephemeral_pid = p.saturating_add(1);
                }
                Some(p)
            }
            None if require_allocated_pid => None,
            None => {
                let p = self.next_ephemeral_pid;
                self.next_ephemeral_pid = self.next_ephemeral_pid.saturating_add(1);
                Some(p)
            }
        }
    }

    /// Transitions an `Empty`/`Complete*` transaction into `Ongoing`, validating it is neither
    /// `Prepare*` nor `Dead`.
    fn ensure_ongoing(
        meta: &mut TxnMetadata,
        now_ms: TimestampMs,
        prepare_err: ErrorCode,
        prepare_msg: &'static str,
    ) -> RkResult<()> {
        match meta.state {
            TxnState::Empty | TxnState::CompleteCommit | TxnState::CompleteAbort => {
                meta.state = TxnState::Ongoing;
                meta.txn_start_ms = now_ms;
                meta.prev_end_txn_v5 = None;
                Ok(())
            }
            TxnState::Ongoing => Ok(()),
            TxnState::PrepareCommit | TxnState::PrepareAbort => {
                Err(RkError::kafka(prepare_err, prepare_msg))
            }
            TxnState::Dead => Err(RkError::kafka(
                ErrorCode::InvalidTxnState,
                "transaction state is Dead",
            )),
        }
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
        self.prepare_init_producer_id_v2(
            transactional_id,
            txn_timeout_ms,
            current_pid,
            current_epoch,
            false,
            false,
            None,
            false,
            now_ms,
        )
    }

    /// Full KIP-360 / KIP-890 / KIP-939 `InitProducerId` state transition.
    /// When `require_allocated_pid` is `true`, never falls back to a local unpersisted PID counter;
    /// instead returns `InitProducerAction::NeedRaftPidAllocation` if a fresh PID is needed and
    /// `allocated_pid` is `None`.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_init_producer_id_v2(
        &mut self,
        transactional_id: Option<&str>,
        txn_timeout_ms: i32,
        current_pid: ProducerId,
        current_epoch: ProducerEpoch,
        _enable_2pc: bool,
        keep_prepared_txn: bool,
        allocated_pid: Option<ProducerId>,
        require_allocated_pid: bool,
        now_ms: TimestampMs,
    ) -> RkResult<InitProducerAction> {
        let Some(tid) = transactional_id else {
            let Some(pid) = self.allocate_pid(allocated_pid, require_allocated_pid) else {
                return Ok(InitProducerAction::NeedRaftPidAllocation);
            };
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

        if let Some(existing) = self.txns.get(tid) {
            if current_pid >= 0 {
                if current_pid != existing.producer_id {
                    return Err(RkError::kafka(
                        ErrorCode::ProducerFenced,
                        format!(
                            "producer_id mismatch for transactional_id '{tid}': got {current_pid}, current {}",
                            existing.producer_id
                        ),
                    ));
                }
                if current_epoch != existing.producer_epoch {
                    return Err(RkError::kafka(
                        ErrorCode::ProducerFenced,
                        format!(
                            "producer fenced for transactional_id '{tid}': got epoch {current_epoch}, current {}",
                            existing.producer_epoch
                        ),
                    ));
                }
            }
            let cur_state = existing.state;
            let at_max_epoch = existing.producer_epoch == i16::MAX;
            if cur_state.is_terminal_or_idle() {
                let rollover_pid = if at_max_epoch {
                    let Some(new_pid) = self.allocate_pid(allocated_pid, require_allocated_pid)
                    else {
                        return Ok(InitProducerAction::NeedRaftPidAllocation);
                    };
                    Some(new_pid)
                } else {
                    None
                };
                if let Some(existing) = self.txns.get_mut(tid) {
                    if let Some(new_pid) = rollover_pid {
                        let old_pid = existing.producer_id;
                        existing.producer_id = new_pid;
                        existing.producer_epoch = 0;
                        self.pid_to_tid.remove(&old_pid);
                        self.pid_to_tid.insert(new_pid, tid.to_string());
                    } else {
                        existing.producer_epoch += 1;
                    }
                    let out_pid = existing.producer_id;
                    let out_epoch = existing.producer_epoch;
                    existing.txn_timeout_ms = txn_timeout_ms;
                    existing.state = TxnState::Empty;
                    existing.partitions.clear();
                    existing.pending_group_offsets.clear();
                    existing.prev_end_txn_v5 = None;
                    existing.last_update_ms = now_ms;
                    existing.state_version = existing.state_version.saturating_add(1);
                    return Ok(InitProducerAction::Ready {
                        producer_id: out_pid,
                        producer_epoch: out_epoch,
                    });
                }
            }
        }

        if let Some(existing) = self.txns.get_mut(tid) {
            match existing.state {
                TxnState::Ongoing => {
                    // Fence the old zombie producer by bumping epoch before writing Abort markers.
                    // At `i16::MAX`, the marker writes at `i16::MAX` and the subsequent re-init
                    // rolls over to a fresh PID via `is_terminal_or_idle()`. Keep
                    // `pending_group_offsets` intact until `CompleteAbort` so rollback never loses
                    // staged offsets if Raft persistence fails.
                    let previous_epoch = existing.producer_epoch;
                    existing.producer_epoch = existing.producer_epoch.saturating_add(1);
                    existing.state = TxnState::PrepareAbort;
                    existing.prev_end_txn_v5 = None;
                    existing.last_update_ms = now_ms;
                    existing.state_version = existing.state_version.saturating_add(1);
                    let plan = EndTxnPlan::from_metadata(existing, false, true);
                    return Ok(InitProducerAction::FinishPending {
                        plan,
                        newly_prepared_abort: true,
                        previous_epoch,
                    });
                }
                TxnState::PrepareCommit | TxnState::PrepareAbort => {
                    if keep_prepared_txn {
                        // KIP-939 2PC: keep prepared txn intact and return current (pid, epoch)
                        return Ok(InitProducerAction::Ready {
                            producer_id: existing.producer_id,
                            producer_epoch: existing.producer_epoch,
                        });
                    }
                    let is_commit = existing.state == TxnState::PrepareCommit;
                    let plan = EndTxnPlan::from_metadata(existing, is_commit, false);
                    return Ok(InitProducerAction::FinishPending {
                        plan,
                        newly_prepared_abort: false,
                        previous_epoch: existing.producer_epoch,
                    });
                }
                _ => {}
            }
        }

        let Some(pid) = self.allocate_pid(allocated_pid, require_allocated_pid) else {
            return Ok(InitProducerAction::NeedRaftPidAllocation);
        };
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
                state_version: 1,
                synced_raft_version: None,
                prev_end_txn_v5: None,
            },
        );
        self.pid_to_tid.insert(pid, tid.to_string());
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
            meta.state_version = meta.state_version.saturating_add(1);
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
                meta.prev_end_txn_v5 = None;
                meta.last_update_ms = now_ms;
                meta.state_version = meta.state_version.saturating_add(1);
                let plan = EndTxnPlan::from_metadata(meta, false, true);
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
            InitProducerAction::NeedRaftPidAllocation
            | InitProducerAction::FinishPending { .. } => Err(RkError::kafka(
                ErrorCode::ConcurrentTransactions,
                "existing transaction must finish aborting before new producer epoch can be issued",
            )),
        }
    }

    fn check_pid_and_epoch(
        meta: &TxnMetadata,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
    ) -> RkResult<()> {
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
        Ok(())
    }

    fn get_validated(
        &self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
    ) -> RkResult<&TxnMetadata> {
        let meta = self.txns.get(transactional_id).ok_or_else(|| {
            RkError::kafka(
                ErrorCode::TransactionalIdNotFound,
                format!("unknown transactional_id '{transactional_id}'"),
            )
        })?;
        Self::check_pid_and_epoch(meta, producer_id, producer_epoch)?;
        Ok(meta)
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
        Self::check_pid_and_epoch(meta, producer_id, producer_epoch)?;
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
        Self::ensure_ongoing(
            meta,
            now_ms,
            ErrorCode::ConcurrentTransactions,
            "transaction commit/abort in progress",
        )?;
        for tp in partitions {
            meta.partitions.insert(tp.clone());
        }
        meta.last_update_ms = now_ms;
        meta.state_version = meta.state_version.saturating_add(1);
        Ok(())
    }

    /// KIP-890: verifies (or implicitly registers) that `tp` is part of the active transaction for
    /// `(transactional_id, producer_id, producer_epoch)` before accepting a transactional `Produce`.
    /// Returns `Ok(Some(tid))` if the partition was newly added and must be replicated to Raft,
    /// `Ok(None)` if it was already registered.
    pub fn verify_or_implicitly_add_partition(
        &mut self,
        transactional_id: Option<&str>,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        tp: &TopicPartition,
        now_ms: TimestampMs,
    ) -> RkResult<Option<String>> {
        let tid = match transactional_id {
            Some(t) => t.to_string(),
            None => match self.pid_to_tid.get(&producer_id) {
                Some(t) => t.clone(),
                None => {
                    return Err(RkError::kafka(
                        ErrorCode::InvalidTxnState,
                        format!("transactional produce for unknown producer_id {producer_id}"),
                    ));
                }
            },
        };
        let meta = self.get_validated_mut(&tid, producer_id, producer_epoch)?;
        let was_ongoing = meta.state == TxnState::Ongoing;
        Self::ensure_ongoing(
            meta,
            now_ms,
            ErrorCode::InvalidTxnState,
            "cannot produce to transaction while commit/abort is in progress",
        )?;
        if was_ongoing && meta.partitions.contains(tp) {
            return Ok(None);
        }
        meta.partitions.insert(tp.clone());
        meta.last_update_ms = now_ms;
        meta.state_version = meta.state_version.saturating_add(1);
        Ok(Some(tid))
    }

    /// Returns `true` if `tp` is currently registered in an active `Ongoing` transaction for `(tid, pid, epoch)`.
    pub fn verify_partition_in_txn(
        &self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        tp: &TopicPartition,
    ) -> RkResult<bool> {
        let meta = self.get_validated(transactional_id, producer_id, producer_epoch)?;
        match meta.state {
            TxnState::Ongoing => Ok(meta.partitions.contains(tp)),
            TxnState::PrepareCommit | TxnState::PrepareAbort => Err(RkError::kafka(
                ErrorCode::ConcurrentTransactions,
                "transaction commit/abort in progress",
            )),
            _ => Ok(false),
        }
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
        Self::ensure_ongoing(
            meta,
            now_ms,
            ErrorCode::ConcurrentTransactions,
            "transaction commit/abort in progress",
        )?;
        meta.pending_group_offsets
            .entry(group_id.to_string())
            .or_default();
        meta.last_update_ms = now_ms;
        meta.state_version = meta.state_version.saturating_add(1);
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
        let group_map = meta
            .pending_group_offsets
            .entry(group_id.to_string())
            .or_default();
        for (tp, co) in offsets {
            group_map.insert(tp, co);
        }
        meta.last_update_ms = now_ms;
        meta.state_version = meta.state_version.saturating_add(1);
        Ok(())
    }

    /// Returns `true` if any in-flight `Ongoing`/`PrepareCommit`/`PrepareAbort` transaction has
    /// pending uncommitted offsets for `(group_id, tp)` (used by `OffsetFetch` `require_stable`).
    pub fn has_pending_offsets(&self, group_id: &str, tp: &TopicPartition) -> bool {
        self.txns.values().any(|m| {
            matches!(
                m.state,
                TxnState::Ongoing | TxnState::PrepareCommit | TxnState::PrepareAbort
            ) && m
                .pending_group_offsets
                .get(group_id)
                .is_some_and(|map| map.contains_key(tp))
        })
    }

    /// Transitions transaction into PrepareCommit/PrepareAbort and returns the marker write plan.
    /// Supports idempotent retries (including KIP-890 EndTxn v5 retries with the prior epoch).
    pub fn prepare_end_txn(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        is_commit: bool,
        now_ms: TimestampMs,
    ) -> RkResult<EndTxnPlan> {
        // KIP-890 EndTxn v5 idempotent retry check BEFORE fencing against bumped epoch
        if let Some(meta) = self.txns.get(transactional_id)
            && meta.prev_end_txn_v5 == Some((producer_id, producer_epoch, is_commit))
            && matches!(
                meta.state,
                TxnState::CompleteCommit | TxnState::CompleteAbort | TxnState::Empty
            )
        {
            return Ok(EndTxnPlan::completed(
                meta.producer_id,
                meta.producer_epoch,
                is_commit,
            ));
        }

        let meta = self.get_validated_mut(transactional_id, producer_id, producer_epoch)?;
        if meta.state != TxnState::Ongoing {
            // Idempotent re-delivery of commit/abort on already completed txn
            if (is_commit && meta.state == TxnState::CompleteCommit)
                || (!is_commit && meta.state == TxnState::CompleteAbort)
            {
                return Ok(EndTxnPlan::completed(
                    producer_id,
                    producer_epoch,
                    is_commit,
                ));
            }
            // Resumable re-delivery while a previous EndTxn is still finishing markers/offsets
            if (is_commit && meta.state == TxnState::PrepareCommit)
                || (!is_commit && meta.state == TxnState::PrepareAbort)
            {
                return Ok(EndTxnPlan::from_metadata(meta, is_commit, false));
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
        meta.state_version = meta.state_version.saturating_add(1);
        // Keep pending_group_offsets intact in both PrepareCommit AND PrepareAbort until
        // complete_end_txn so a Raft rollback on PrepareAbort never wipes staged offsets.
        Ok(EndTxnPlan::from_metadata(meta, is_commit, true))
    }

    /// Reverts an unpersisted `Prepare*` transition back to `Ongoing` if Raft persistence fails
    /// before any markers are dispatched.
    pub fn rollback_prepare(&mut self, transactional_id: &str) {
        if let Some(meta) = self.txns.get_mut(transactional_id)
            && matches!(meta.state, TxnState::PrepareCommit | TxnState::PrepareAbort)
        {
            meta.state = TxnState::Ongoing;
            meta.state_version = meta.state_version.saturating_add(1);
        }
    }

    /// Removes a partition whose Commit/Abort marker has been durably acknowledged so retries
    /// are strictly idempotent and only target remaining partitions.
    pub fn mark_partition_marker_written(&mut self, transactional_id: &str, tp: &TopicPartition) {
        if let Some(meta) = self.txns.get_mut(transactional_id)
            && meta.partitions.remove(tp)
        {
            meta.state_version = meta.state_version.saturating_add(1);
        }
    }

    /// Removes a consumer group's staged transactional offsets once durably committed via Raft.
    pub fn mark_group_offsets_committed(&mut self, transactional_id: &str, group_id: &str) {
        if let Some(meta) = self.txns.get_mut(transactional_id)
            && meta.pending_group_offsets.remove(group_id).is_some()
        {
            meta.state_version = meta.state_version.saturating_add(1);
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
            meta.state_version = meta.state_version.saturating_add(1);
        }
    }

    /// Guarded completion verifying `(producer_id, producer_epoch)` and expected `Prepare*` state
    /// so a delayed background recovery task can never clobber a newer transaction epoch.
    pub fn complete_end_txn_checked(
        &mut self,
        transactional_id: &str,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        is_commit: bool,
        now_ms: TimestampMs,
    ) -> bool {
        let expected_state = if is_commit {
            TxnState::PrepareCommit
        } else {
            TxnState::PrepareAbort
        };
        if let Some(meta) = self.txns.get_mut(transactional_id)
            && meta.producer_id == producer_id
            && meta.producer_epoch == producer_epoch
            && meta.state == expected_state
        {
            meta.state = if is_commit {
                TxnState::CompleteCommit
            } else {
                TxnState::CompleteAbort
            };
            meta.partitions.clear();
            meta.pending_group_offsets.clear();
            meta.last_update_ms = now_ms;
            meta.state_version = meta.state_version.saturating_add(1);
            return true;
        }
        false
    }

    /// KIP-890 (`EndTxn` v5+): bumps `producer_epoch` after completing a transaction (or adopts
    /// `allocated_pid` with epoch 0 if epoch is at `i16::MAX`), caches prior `(pid, epoch, is_commit)`
    /// for idempotent retries, and returns the new `(pid, epoch)`.
    pub fn bump_epoch_for_end_txn_v5(
        &mut self,
        transactional_id: &str,
        now_ms: TimestampMs,
    ) -> Option<(ProducerId, ProducerEpoch)> {
        self.bump_epoch_for_end_txn_v5_with_pid(transactional_id, None, true, now_ms)
    }

    pub fn bump_epoch_for_end_txn_v5_with_pid(
        &mut self,
        transactional_id: &str,
        allocated_pid: Option<ProducerId>,
        is_commit: bool,
        now_ms: TimestampMs,
    ) -> Option<(ProducerId, ProducerEpoch)> {
        let at_max_epoch = self.txns.get(transactional_id)?.producer_epoch == i16::MAX;
        let rollover_pid = if at_max_epoch {
            self.allocate_pid(allocated_pid, false)
        } else {
            None
        };
        let meta = self.txns.get_mut(transactional_id)?;
        let old_pid = meta.producer_id;
        let old_epoch = meta.producer_epoch;
        meta.prev_end_txn_v5 = Some((old_pid, old_epoch, is_commit));
        if let Some(new_pid) = rollover_pid {
            meta.producer_id = new_pid;
            meta.producer_epoch = 0;
            self.pid_to_tid.remove(&old_pid);
            self.pid_to_tid
                .insert(new_pid, transactional_id.to_string());
        } else {
            meta.producer_epoch += 1;
        }
        meta.last_update_ms = now_ms;
        meta.state_version = meta.state_version.saturating_add(1);
        Some((meta.producer_id, meta.producer_epoch))
    }

    /// Returns `true` if `transactional_id` is currently at `i16::MAX` epoch and needs a fresh
    /// Raft-allocated ProducerId on its next bump.
    pub fn needs_pid_rollover(&self, transactional_id: &str) -> bool {
        self.txns
            .get(transactional_id)
            .is_some_and(|m| m.producer_epoch == i16::MAX)
    }

    pub fn describe(&self, transactional_id: &str) -> Option<&TxnMetadata> {
        self.txns.get(transactional_id)
    }

    /// Validates that a transactional produce batch is not from a fenced zombie epoch (`O(log N)`).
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
        // O(log N) lookup by producer_id when ProduceRequest omits transactional_id
        if let Some(tid) = self.pid_to_tid.get(&producer_id)
            && let Some(meta) = self.txns.get(tid)
            && producer_epoch < meta.producer_epoch
        {
            return Err(RkError::kafka(
                ErrorCode::ProducerFenced,
                format!(
                    "producer fenced for pid {producer_id}: got epoch {producer_epoch}, current {}",
                    meta.producer_epoch
                ),
            ));
        }
        Ok(())
    }

    /// Expires completed/idle transaction records older than `cutoff_ms` to prevent unbounded RAM growth.
    pub fn expire_completed_txns(&mut self, cutoff_ms: TimestampMs) -> usize {
        let expired_tids: Vec<String> = self
            .txns
            .iter()
            .filter(|(_, m)| m.state.is_terminal_or_idle() && m.last_update_ms < cutoff_ms)
            .map(|(tid, _)| tid.clone())
            .collect();
        let count = expired_tids.len();
        for tid in expired_tids {
            if let Some(m) = self.txns.remove(&tid) {
                self.pid_to_tid.remove(&m.producer_id);
            }
        }
        count
    }

    pub fn list(&self) -> Vec<&TxnMetadata> {
        self.txns.values().collect()
    }
}
