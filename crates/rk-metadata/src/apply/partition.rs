//! Partition ISR alteration, leader election, and KIP-455 3-phase reassignment handlers.

use std::collections::BTreeSet;

use rk_common::{ErrorCode, LeaderEpoch, NodeId, PartitionId};

use crate::command::MetadataApplyResult;
use crate::model::{ClusterMetadata, PartitionMetadata};

fn finalize_target_replicas(
    part: &mut PartitionMetadata,
    target_replicas: Vec<NodeId>,
    active_ids: &BTreeSet<NodeId>,
) {
    if !target_replicas.contains(&part.leader) {
        part.leader = target_replicas
            .iter()
            .copied()
            .find(|id| active_ids.contains(id))
            .unwrap_or(target_replicas[0]);
        part.leader_epoch += 1;
    }
    part.replicas = target_replicas;
    part.isr.retain(|id| part.replicas.contains(id));
    part.elr.retain(|id| part.replicas.contains(id));
    part.adding_replicas.clear();
    part.removing_replicas.clear();
}

impl ClusterMetadata {
    pub(super) fn apply_alter_partition(
        &mut self,
        topic: String,
        partition: PartitionId,
        leader_epoch: LeaderEpoch,
        new_isr: Vec<NodeId>,
    ) -> MetadataApplyResult {
        if new_isr.is_empty() {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidUpdateVersion,
                "new_isr cannot be empty".into(),
            );
        }
        let unique_isr: BTreeSet<NodeId> = new_isr.iter().copied().collect();
        if unique_isr.len() != new_isr.len() {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidRequest,
                "duplicate broker ids in new_isr".into(),
            );
        }
        let active_ids = self.active_broker_ids();
        let part = match self.partition_mut(&topic, partition) {
            Ok(p) => p,
            Err(err) => return err,
        };
        if part.leader_epoch != leader_epoch {
            return MetadataApplyResult::Error(
                ErrorCode::FencedLeaderEpoch,
                format!(
                    "fenced leader epoch {leader_epoch}, current {}",
                    part.leader_epoch
                ),
            );
        }
        if !new_isr.contains(&part.leader)
            || new_isr.iter().any(|id| !part.replicas.contains(id))
            || new_isr.iter().any(|id| !active_ids.contains(id))
        {
            return MetadataApplyResult::Error(
                ErrorCode::IneligibleReplica,
                format!("invalid new_isr {new_isr:?} for {topic}-{partition}"),
            );
        }
        // Per KIP-966: preserve removed ISR member in ELR when ISR shrinks to 1, and
        // clear stale ELR completely once ISR recovers to >= 2 replicas.
        if new_isr.len() == 1 {
            for &old in &part.isr {
                if !new_isr.contains(&old) && !part.elr.contains(&old) {
                    part.elr.push(old);
                }
            }
            part.last_known_elr = part.elr.clone();
        } else {
            part.elr.clear();
            part.last_known_elr.clear();
        }
        part.isr = new_isr;

        // Phase 3 of 3-phase partition reassignment: once all target replicas have
        // caught up and joined ISR, transfer leadership if needed and drop removing replicas.
        if !part.adding_replicas.is_empty() || !part.removing_replicas.is_empty() {
            let target_replicas: Vec<NodeId> = part
                .replicas
                .iter()
                .copied()
                .filter(|id| !part.removing_replicas.contains(id))
                .collect();
            if !target_replicas.is_empty() && target_replicas.iter().all(|id| part.isr.contains(id))
            {
                finalize_target_replicas(part, target_replicas, &active_ids);
            }
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_elect_leader(
        &mut self,
        topic: String,
        partition: PartitionId,
        preferred_only: bool,
        allow_unclean: bool,
    ) -> MetadataApplyResult {
        let active_ids = self.active_broker_ids();
        let part = match self.partition_mut(&topic, partition) {
            Ok(p) => p,
            Err(err) => return err,
        };
        let preferred = part.replicas.first().copied();
        if preferred_only {
            if let Some(pref) = preferred
                && part.leader != pref
                && part.isr.contains(&pref)
                && active_ids.contains(&pref)
            {
                part.leader = pref;
                part.leader_epoch += 1;
                return MetadataApplyResult::Ok;
            }
            return MetadataApplyResult::Error(
                ErrorCode::ElectionNotNeeded,
                "preferred leader already active or unavailable".into(),
            );
        }
        if let Some(&cand) = part
            .isr
            .iter()
            .find(|id| **id != part.leader && active_ids.contains(id))
        {
            part.leader = cand;
            part.leader_epoch += 1;
            MetadataApplyResult::Ok
        } else if let Some(&elr_cand) = part.elr.iter().find(|id| active_ids.contains(id)) {
            Self::promote_elr_leader(part, elr_cand);
            MetadataApplyResult::Ok
        } else if allow_unclean
            && let Some(&unclean) = part.replicas.iter().find(|id| active_ids.contains(id))
        {
            part.leader = unclean;
            part.leader_epoch += 1;
            part.isr = vec![unclean];
            MetadataApplyResult::Ok
        } else {
            MetadataApplyResult::Error(
                ErrorCode::EligibleLeadersNotAvailable,
                format!("no eligible leader for {topic}-{partition}"),
            )
        }
    }

    pub(super) fn apply_reassign_partition(
        &mut self,
        topic: String,
        partition: PartitionId,
        new_replicas: Vec<NodeId>,
    ) -> MetadataApplyResult {
        if let Err(err) = self.validate_active_unique_replicas(&new_replicas, "reassignment") {
            return err;
        }
        let active_ids = self.active_broker_ids();
        let part = match self.partition_mut(&topic, partition) {
            Ok(p) => p,
            Err(err) => return err,
        };

        // Preserve true original OAR when updating an already-in-progress reassignment
        // by excluding previously uncompleted `adding_replicas`.
        let oar: Vec<NodeId> = part
            .replicas
            .iter()
            .copied()
            .filter(|id| !part.adding_replicas.contains(id))
            .collect();
        if oar == new_replicas {
            part.replicas = oar;
            part.isr.retain(|id| part.replicas.contains(id));
            part.adding_replicas.clear();
            part.removing_replicas.clear();
            return MetadataApplyResult::Ok;
        }

        // If every target replica is ALREADY in ISR (e.g. shrinking RF or reordering
        // among caught-up replicas), complete safely right away without losing data.
        if new_replicas.iter().all(|id| part.isr.contains(id)) {
            finalize_target_replicas(part, new_replicas, &active_ids);
            return MetadataApplyResult::Ok;
        }

        // Phase 1 (KIP-455 safe reassignment): expand replicas to RAR U OAR, preserve
        // current leader & ISR, and let adding_replicas replicate & join ISR before
        // Phase 3 transfers leadership and removes old replicas.
        let adding: Vec<NodeId> = new_replicas
            .iter()
            .copied()
            .filter(|id| !oar.contains(id))
            .collect();
        let removing: Vec<NodeId> = oar
            .iter()
            .copied()
            .filter(|id| !new_replicas.contains(id))
            .collect();
        let mut union = new_replicas;
        for &old_id in &oar {
            if !union.contains(&old_id) {
                union.push(old_id);
            }
        }
        part.replicas = union;
        part.adding_replicas = adding;
        part.removing_replicas = removing;
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_cancel_reassignment(
        &mut self,
        topic: String,
        partition: PartitionId,
    ) -> MetadataApplyResult {
        let active_ids = self.active_broker_ids();
        let part = match self.partition_mut(&topic, partition) {
            Ok(p) => p,
            Err(err) => return err,
        };
        if part.adding_replicas.is_empty() && part.removing_replicas.is_empty() {
            return MetadataApplyResult::Error(
                ErrorCode::NoReassignmentInProgress,
                format!("no reassignment in progress for {topic}-{partition}"),
            );
        }
        let adding: BTreeSet<NodeId> = part.adding_replicas.iter().copied().collect();
        part.replicas.retain(|id| !adding.contains(id));
        part.isr.retain(|id| part.replicas.contains(id));
        part.elr.retain(|id| part.replicas.contains(id));
        if !part.replicas.contains(&part.leader) {
            part.leader = part
                .isr
                .iter()
                .copied()
                .find(|id| active_ids.contains(id))
                .or_else(|| part.elr.iter().copied().find(|id| active_ids.contains(id)))
                .unwrap_or(rk_common::NO_LEADER);
            part.leader_epoch += 1;
        }
        part.adding_replicas.clear();
        part.removing_replicas.clear();
        MetadataApplyResult::Ok
    }
}
