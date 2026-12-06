use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, PartitionId, TimestampMs, TopicPartition};
use rk_metadata::ReplicatedOffsetRecord;

use super::{CommittedOffset, GroupCoordinator};

impl GroupCoordinator {
    fn is_non_empty_group(&self, group_id: &str) -> bool {
        self.classic_groups
            .get(group_id)
            .is_some_and(|g| !g.members.is_empty())
            || self
                .kip848_groups
                .get(group_id)
                .is_some_and(|g| !g.members.is_empty())
    }

    /// Validates group generation / member epoch and membership before committing offsets.
    /// Allows standalone/admin offset commits when `generation_id < 0` and `member_id` is empty.
    pub fn validate_offset_commit(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> ErrorCode {
        if generation_id < 0 && member_id.is_empty() {
            return ErrorCode::None;
        }
        if let Some(g848) = self.kip848_groups.get(group_id) {
            let Some(member) = g848.members.get(member_id) else {
                return ErrorCode::UnknownMemberId;
            };
            if let Some(inst) = group_instance_id
                && member.instance_id.as_deref() != Some(inst)
            {
                return ErrorCode::FencedInstanceId;
            }
            if generation_id != member.member_epoch {
                return ErrorCode::StaleMemberEpoch;
            }
            return ErrorCode::None;
        }
        if let Some(group) = self.classic_groups.get(group_id) {
            if let Some(inst) = group_instance_id
                && let Some(expected_mid) = group.static_members.get(inst)
                && expected_mid != member_id
            {
                return ErrorCode::FencedInstanceId;
            }
            if member_id.is_empty() && generation_id <= 0 && group.members.is_empty() {
                return ErrorCode::None;
            }
            if !group.members.contains_key(member_id) {
                return ErrorCode::UnknownMemberId;
            }
            if generation_id != group.generation_id {
                return ErrorCode::IllegalGeneration;
            }
            return ErrorCode::None;
        }
        // Group not yet created: allow simple consumer commits (empty member_id), reject stale
        // member commits that claim an active membership/generation.
        if !member_id.is_empty() || generation_id > 0 {
            return ErrorCode::UnknownMemberId;
        }
        ErrorCode::None
    }

    pub fn commit_offsets(
        &mut self,
        group_id: &str,
        commits: Vec<(TopicPartition, CommittedOffset)>,
    ) {
        let entry = self.group_offsets.entry(group_id.to_string()).or_default();
        for (tp, co) in commits {
            entry.insert(tp, co);
        }
    }

    pub fn export_all_offsets(
        &self,
    ) -> BTreeMap<String, Vec<(String, PartitionId, CommittedOffset)>> {
        let mut out = BTreeMap::new();
        for (gid, map) in &self.group_offsets {
            if !map.is_empty() {
                out.insert(
                    gid.clone(),
                    map.iter()
                        .map(|(tp, co)| (tp.topic.clone(), tp.partition, co.clone()))
                        .collect(),
                );
            }
        }
        out
    }

    pub fn import_all_offsets(
        &mut self,
        data: BTreeMap<String, Vec<(String, PartitionId, CommittedOffset)>>,
    ) {
        for (gid, entries) in data {
            let commits: Vec<_> = entries
                .into_iter()
                .map(|(t, p, co)| (TopicPartition::new(t, p), co))
                .collect();
            self.commit_offsets(&gid, commits);
        }
    }

    /// Synchronizes locally cached group offsets from Raft-replicated `ClusterMetadata`
    /// into the protocol-agnostic offset store so Classic, KIP-848, and standalone groups
    /// never lose committed offsets across restarts or Controller failovers.
    pub fn sync_replicated_offsets(
        &mut self,
        replicated: &BTreeMap<
            String,
            BTreeMap<String, BTreeMap<PartitionId, ReplicatedOffsetRecord>>,
        >,
    ) {
        let mut next: BTreeMap<String, BTreeMap<TopicPartition, CommittedOffset>> = BTreeMap::new();
        for (gid, topic_map) in replicated {
            let mut converted: BTreeMap<TopicPartition, CommittedOffset> = BTreeMap::new();
            for (topic, part_map) in topic_map {
                for (&partition, r) in part_map {
                    converted.insert(
                        TopicPartition::new(topic, partition),
                        CommittedOffset::from(r),
                    );
                }
            }
            if !converted.is_empty() {
                next.insert(gid.clone(), converted);
            }
        }
        self.group_offsets = next;
    }

    pub fn fetch_offsets(
        &self,
        group_id: &str,
        partitions: Option<&[TopicPartition]>,
    ) -> BTreeMap<TopicPartition, CommittedOffset> {
        let Some(map) = self.group_offsets.get(group_id) else {
            return BTreeMap::new();
        };
        match partitions {
            None => map.clone(),
            Some(wanted) => {
                let mut out = BTreeMap::new();
                for tp in wanted {
                    if let Some(v) = map.get(tp) {
                        out.insert(tp.clone(), v.clone());
                    }
                }
                out
            }
        }
    }

    /// Validates `OffsetFetch v9+` `member_id` and `member_epoch` when supplied.
    pub fn validate_offset_fetch_member(
        &self,
        group_id: &str,
        member_id: Option<&str>,
        member_epoch: i32,
    ) -> ErrorCode {
        let Some(mid) = member_id.filter(|s| !s.is_empty()) else {
            return ErrorCode::None;
        };
        if member_epoch < 0 {
            return ErrorCode::None;
        }
        if let Some(g848) = self.kip848_groups.get(group_id) {
            let Some(m) = g848.members.get(mid) else {
                return ErrorCode::UnknownMemberId;
            };
            if member_epoch != m.member_epoch {
                return ErrorCode::StaleMemberEpoch;
            }
            return ErrorCode::None;
        }
        if let Some(gc) = self.classic_groups.get(group_id) {
            if !gc.members.contains_key(mid) {
                return ErrorCode::UnknownMemberId;
            }
            if member_epoch != gc.generation_id {
                return ErrorCode::IllegalGeneration;
            }
            return ErrorCode::None;
        }
        ErrorCode::UnknownMemberId
    }

    pub fn delete_offsets(&mut self, group_id: &str, partitions: &[TopicPartition]) -> ErrorCode {
        if self.is_non_empty_group(group_id) {
            return ErrorCode::NonEmptyGroup;
        }
        let exists = self.classic_groups.contains_key(group_id)
            || self.kip848_groups.contains_key(group_id)
            || self.group_offsets.contains_key(group_id);
        if !exists {
            return ErrorCode::GroupIdNotFound;
        }
        if let Some(map) = self.group_offsets.get_mut(group_id) {
            for tp in partitions {
                map.remove(tp);
            }
            if map.is_empty() {
                self.group_offsets.remove(group_id);
            }
        }
        ErrorCode::None
    }

    pub fn delete_group(&mut self, group_id: &str) -> ErrorCode {
        if self.is_non_empty_group(group_id) {
            return ErrorCode::NonEmptyGroup;
        }
        let removed_classic = self.classic_groups.remove(group_id).is_some();
        let removed_848 = self.kip848_groups.remove(group_id).is_some();
        let removed_offsets = self.group_offsets.remove(group_id).is_some();
        if removed_classic || removed_848 || removed_offsets {
            ErrorCode::None
        } else {
            ErrorCode::GroupIdNotFound
        }
    }

    pub fn list_groups(&self) -> Vec<(String, String, String, String)> {
        let mut out = Vec::new();
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for g in self.kip848_groups.values() {
            let state = if g.members.is_empty() {
                "Empty"
            } else {
                "Stable"
            };
            seen.insert(g.group_id.as_str());
            out.push((
                g.group_id.clone(),
                "consumer".to_string(),
                state.to_string(),
                "consumer".to_string(),
            ));
        }
        for g in self.classic_groups.values() {
            if seen.insert(g.group_id.as_str()) {
                out.push((
                    g.group_id.clone(),
                    g.protocol_type.clone(),
                    g.state.as_kafka_str().to_string(),
                    "classic".to_string(),
                ));
            }
        }
        for (gid, offsets) in &self.group_offsets {
            if !offsets.is_empty() && seen.insert(gid.as_str()) {
                out.push((
                    gid.clone(),
                    "consumer".to_string(),
                    "Empty".to_string(),
                    "classic".to_string(),
                ));
            }
        }
        out
    }

    /// Expires empty idle groups and old committed offsets beyond `cutoff_ms` to prevent 24/7 RAM leaks.
    pub fn expire_idle_groups_and_offsets(&mut self, cutoff_ms: TimestampMs) -> usize {
        let mut pruned = 0usize;
        self.group_offsets.retain(|_, map| {
            let before = map.len();
            map.retain(|_, co| co.commit_timestamp_ms == 0 || co.commit_timestamp_ms >= cutoff_ms);
            pruned += before.saturating_sub(map.len());
            !map.is_empty()
        });
        let offsets_ref = &self.group_offsets;
        let before_c = self.classic_groups.len();
        self.classic_groups
            .retain(|gid, g| !g.members.is_empty() || offsets_ref.contains_key(gid));
        pruned += before_c.saturating_sub(self.classic_groups.len());

        let before_k = self.kip848_groups.len();
        self.kip848_groups
            .retain(|gid, g| !g.members.is_empty() || offsets_ref.contains_key(gid));
        pruned += before_k.saturating_sub(self.kip848_groups.len());
        pruned
    }
}
