use std::collections::BTreeMap;

use rk_common::TopicPartition;
use rk_metadata::{ReplicatedOffsetRecord, ReplicatedTxnRecord};

use super::{EndTxnPlan, TransactionCoordinator, TxnMetadata, TxnState};
use crate::group::CommittedOffset;

impl TransactionCoordinator {
    /// Exports a single transaction record for Control Plane Raft replication.
    pub fn export_replicated(&self, transactional_id: &str) -> Option<ReplicatedTxnRecord> {
        let m = self.txns.get(transactional_id)?;
        let pending_group_offsets = m
            .pending_group_offsets
            .iter()
            .map(|(gid, map)| {
                let recs = map
                    .iter()
                    .map(|(tp, co)| (tp.clone(), ReplicatedOffsetRecord::from(co)))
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
            state_version: m.state_version,
        })
    }

    /// Imports Raft-replicated transaction records so a standby broker seamlessly inherits
    /// live transaction state upon Controller failover without clobbering newer in-flight
    /// leader state.
    pub fn import_replicated(&mut self, records: &BTreeMap<String, ReplicatedTxnRecord>) {
        for (tid, r) in records {
            if r.producer_id >= self.next_ephemeral_pid {
                self.next_ephemeral_pid = r.producer_id.saturating_add(1);
            }
            let incoming_state = TxnState::from_code(r.state_code);
            let should_apply = match self.txns.get(tid) {
                None => true,
                Some(cur) => {
                    // Never clobber newer or equal in-memory state with a stale Raft snapshot
                    // (e.g. a partition just added within the same millisecond before Raft commits,
                    // or a brand-new Ongoing txn started within the same ms as CompleteCommit/Abort).
                    if r.state_version > 0 || cur.state_version > 0 {
                        r.state_version > cur.state_version
                    } else if r.producer_id != cur.producer_id {
                        r.last_update_ms > cur.last_update_ms
                    } else if r.producer_epoch != cur.producer_epoch {
                        r.producer_epoch > cur.producer_epoch
                    } else if r.txn_start_ms != cur.txn_start_ms {
                        r.txn_start_ms > cur.txn_start_ms
                    } else if r.last_update_ms != cur.last_update_ms {
                        r.last_update_ms > cur.last_update_ms
                    } else if incoming_state.progression_rank() != cur.state.progression_rank() {
                        incoming_state.progression_rank() > cur.state.progression_rank()
                    } else {
                        r.partitions.len() > cur.partitions.len()
                            || r.pending_group_offsets.len() > cur.pending_group_offsets.len()
                    }
                }
            };
            if !should_apply {
                if let Some(cur) = self.txns.get_mut(tid) {
                    cur.synced_raft_version =
                        Some(cur.synced_raft_version.unwrap_or(0).max(r.state_version));
                }
                continue;
            }
            let pending_group_offsets = r
                .pending_group_offsets
                .iter()
                .map(|(gid, list)| {
                    let converted: BTreeMap<TopicPartition, CommittedOffset> = list
                        .iter()
                        .map(|(tp, co)| (tp.clone(), CommittedOffset::from(co)))
                        .collect();
                    (gid.clone(), converted)
                })
                .collect();
            let prev_end_txn_v5 = self.txns.get(tid).and_then(|c| c.prev_end_txn_v5);
            if let Some(old) = self.txns.get(tid)
                && old.producer_id != r.producer_id
            {
                self.pid_to_tid.remove(&old.producer_id);
            }
            let imported = TxnMetadata {
                transactional_id: r.transactional_id.clone(),
                producer_id: r.producer_id,
                producer_epoch: r.producer_epoch,
                txn_timeout_ms: r.txn_timeout_ms,
                state: incoming_state,
                partitions: r.partitions.iter().cloned().collect(),
                pending_group_offsets,
                txn_start_ms: r.txn_start_ms,
                last_update_ms: r.last_update_ms,
                state_version: r.state_version,
                synced_raft_version: Some(r.state_version),
                prev_end_txn_v5,
            };
            self.pid_to_tid.insert(r.producer_id, tid.clone());
            self.txns.insert(tid.clone(), imported);
        }

        // Prune expired transactions removed via Raft GC (never drop actively in-flight ones
        // or locally created/updated entries whose latest `state_version` hasn't reached Raft yet)
        let to_prune: Vec<String> = self
            .txns
            .iter()
            .filter(|(tid, m)| {
                !records.contains_key(*tid)
                    && m.state.is_terminal_or_idle()
                    && m.synced_raft_version == Some(m.state_version)
            })
            .map(|(tid, _)| tid.clone())
            .collect();
        for tid in to_prune {
            if let Some(old) = self.txns.remove(&tid) {
                self.pid_to_tid.remove(&old.producer_id);
            }
        }
    }

    /// Returns any in-flight `PrepareCommit` / `PrepareAbort` transactions that need
    /// `WriteTxnMarkers` completion after a Controller crash & failover.
    pub fn pending_prepare_plans(&self) -> Vec<(String, EndTxnPlan)> {
        self.txns
            .iter()
            .filter_map(|(tid, m)| match m.state {
                TxnState::PrepareCommit => {
                    Some((tid.clone(), EndTxnPlan::from_metadata(m, true, false)))
                }
                TxnState::PrepareAbort => {
                    Some((tid.clone(), EndTxnPlan::from_metadata(m, false, false)))
                }
                _ => None,
            })
            .collect()
    }
}
