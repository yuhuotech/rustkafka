use std::collections::{BTreeMap, BTreeSet};

use rk_common::{BoundedRegex, ErrorCode, PartitionId, TimestampMs, TopicId};
use rk_metadata::ClusterMetadata;
use uuid::Uuid;

use super::{
    GroupCoordinator, Kip848Group, Kip848HeartbeatInput, Kip848HeartbeatOutput, Kip848Member,
};
use crate::next_positive_i32;

impl Kip848HeartbeatOutput {
    fn err(code: ErrorCode, msg: impl Into<String>, member_id: String, member_epoch: i32) -> Self {
        Self {
            error_code: code,
            error_message: Some(msg.into()),
            member_id,
            member_epoch,
            heartbeat_interval_ms: 5000,
            assignment: None,
        }
    }
}

impl GroupCoordinator {
    /// Expires timed-out members across BOTH Classic groups (strictly isolated per group) and
    /// KIP-848 consumer groups (removing crashed members and recomputing partition assignments).
    /// Returns `(total_expired_members, affected_classic_group_ids)`.
    pub fn expire_timed_out_members_with_metadata_detailed(
        &mut self,
        now_ms: TimestampMs,
        metadata: &ClusterMetadata,
        kip848_session_timeout_ms: i64,
    ) -> (usize, Vec<String>) {
        let (mut total_expired, affected_classic) = self.expire_classic_members(now_ms);
        let default_timeout = kip848_session_timeout_ms.max(1000);
        for group in self.kip848_groups.values_mut() {
            let dead: Vec<String> = group
                .members
                .iter()
                .filter(|(_, m)| {
                    let limit = if m.rebalance_timeout_ms > 0 {
                        i64::from(m.rebalance_timeout_ms).clamp(1_000, default_timeout)
                    } else {
                        default_timeout
                    };
                    now_ms.saturating_sub(m.last_heartbeat_ms) > limit
                })
                .map(|(id, _)| id.clone())
                .collect();
            let mut group_expired = 0usize;
            for mid in dead {
                if let Some(m) = group.members.remove(&mid) {
                    if let Some(inst) = m.instance_id {
                        group.static_members.remove(&inst);
                    }
                    group_expired += 1;
                }
            }
            if group_expired > 0 {
                group.group_epoch = next_positive_i32(group.group_epoch);
                recompute_kip848_assignments(group, metadata);
                total_expired += group_expired;
            }
        }
        (total_expired, affected_classic)
    }

    pub fn expire_timed_out_members_with_metadata(
        &mut self,
        now_ms: TimestampMs,
        metadata: &ClusterMetadata,
        kip848_session_timeout_ms: i64,
    ) -> usize {
        self.expire_timed_out_members_with_metadata_detailed(
            now_ms,
            metadata,
            kip848_session_timeout_ms,
        )
        .0
    }

    /// KIP-848 Server-Side ConsumerGroupHeartbeat handler with Uniform & Range assignors,
    /// regex subscriptions, static membership fencing, cooperative handoff, and metadata-driven rebalance.
    pub fn kip848_heartbeat(
        &mut self,
        input: Kip848HeartbeatInput,
        metadata: &ClusterMetadata,
    ) -> Kip848HeartbeatOutput {
        if input.group_id.is_empty() {
            return Kip848HeartbeatOutput::err(
                ErrorCode::InvalidGroupId,
                "group_id cannot be empty",
                input.member_id,
                -1,
            );
        }

        // Validate regex early before mutating any group state
        if let Some(ref pattern) = input.subscribed_topic_regex
            && !pattern.is_empty()
            && let Err(err) = BoundedRegex::compile(pattern)
        {
            return Kip848HeartbeatOutput::err(
                ErrorCode::InvalidRegularExpression,
                format!("invalid subscribed_topic_regex: {err}"),
                input.member_id,
                -1,
            );
        }

        // Leave request (epoch == -1 or -2): do NOT create an empty ghost group if absent
        if input.member_epoch < 0 {
            if let Some(group) = self.kip848_groups.get_mut(&input.group_id)
                && let Some(m) = group.members.remove(&input.member_id)
            {
                if let Some(inst) = m.instance_id
                    && input.member_epoch == -1
                {
                    group.static_members.remove(&inst);
                }
                group.group_epoch = next_positive_i32(group.group_epoch);
                recompute_kip848_assignments(group, metadata);
            }
            return Kip848HeartbeatOutput {
                error_code: ErrorCode::None,
                error_message: None,
                member_id: input.member_id,
                member_epoch: input.member_epoch,
                heartbeat_interval_ms: 5000,
                assignment: None,
            };
        }

        let assignor = input
            .server_assignor
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("uniform")
            .to_string();
        if assignor != "uniform" && assignor != "range" {
            return Kip848HeartbeatOutput::err(
                ErrorCode::UnsupportedAssignor,
                format!("unsupported assignor '{assignor}'"),
                input.member_id,
                -1,
            );
        }

        // Remove any empty classic placeholder with same group_id when adopting KIP-848
        if self
            .classic_groups
            .get(&input.group_id)
            .is_some_and(|g| g.members.is_empty())
        {
            self.classic_groups.remove(&input.group_id);
        }

        let group = self
            .kip848_groups
            .entry(input.group_id.clone())
            .or_insert_with(|| Kip848Group {
                group_id: input.group_id.clone(),
                group_epoch: 0,
                target_assignment_epoch: 0,
                assignor: assignor.clone(),
                members: BTreeMap::new(),
                static_members: BTreeMap::new(),
                last_metadata_version: metadata.metadata_version,
            });

        let member_id = if input.member_id.is_empty() {
            format!("{}-{}", input.client_id, Uuid::new_v4())
        } else {
            input.member_id.clone()
        };

        let reported_owned_set: Option<BTreeSet<(TopicId, PartitionId)>> =
            input.owned_partitions.map(|map| {
                map.into_iter()
                    .flat_map(|(tid, pids)| pids.into_iter().map(move |p| (tid, p)))
                    .collect()
            });

        let mut changed = false;
        if input.member_epoch == 0 {
            // Static membership replacement
            if let Some(ref inst) = input.instance_id {
                if let Some(old_mid) = group.static_members.get(inst).cloned()
                    && old_mid != member_id
                {
                    group.members.remove(&old_mid);
                }
                group.static_members.insert(inst.clone(), member_id.clone());
            }
            let topics = input.subscribed_topic_names.unwrap_or_default();
            let regex = input.subscribed_topic_regex.filter(|s| !s.is_empty());
            group.group_epoch = next_positive_i32(group.group_epoch);
            group.members.insert(
                member_id.clone(),
                Kip848Member {
                    member_id: member_id.clone(),
                    instance_id: input.instance_id,
                    member_epoch: group.group_epoch,
                    client_id: input.client_id,
                    client_host: input.client_host,
                    rack_id: input.rack_id,
                    rebalance_timeout_ms: input.rebalance_timeout_ms,
                    subscribed_topics: topics,
                    subscribed_topic_regex: regex,
                    server_assignor: assignor,
                    assigned_partitions: BTreeMap::new(),
                    target_assignment: BTreeMap::new(),
                    reported_owned_partitions: reported_owned_set,
                    last_heartbeat_ms: input.now_ms,
                },
            );
            changed = true;
        } else {
            if let Some(ref inst) = input.instance_id
                && let Some(expected_mid) = group.static_members.get(inst)
                && expected_mid != &member_id
            {
                return Kip848HeartbeatOutput::err(
                    ErrorCode::FencedInstanceId,
                    format!("static instance '{inst}' fenced"),
                    member_id,
                    -1,
                );
            }
            let Some(member) = group.members.get_mut(&member_id) else {
                return Kip848HeartbeatOutput::err(
                    ErrorCode::UnknownMemberId,
                    "unknown KIP-848 member",
                    member_id,
                    -1,
                );
            };
            if input.member_epoch != member.member_epoch {
                return Kip848HeartbeatOutput::err(
                    ErrorCode::FencedMemberEpoch,
                    format!(
                        "fenced member epoch {}, expected {}",
                        input.member_epoch, member.member_epoch
                    ),
                    member_id,
                    member.member_epoch,
                );
            }
            member.last_heartbeat_ms = input.now_ms;
            if let Some(owned) = reported_owned_set {
                member.reported_owned_partitions = Some(owned);
            }
            if let Some(new_topics) = input.subscribed_topic_names
                && new_topics != member.subscribed_topics
            {
                member.subscribed_topics = new_topics;
                group.group_epoch = next_positive_i32(group.group_epoch);
                changed = true;
            }
            if let Some(new_regex_raw) = input.subscribed_topic_regex {
                let new_regex = if new_regex_raw.is_empty() {
                    None
                } else {
                    Some(new_regex_raw)
                };
                if new_regex != member.subscribed_topic_regex {
                    member.subscribed_topic_regex = new_regex;
                    group.group_epoch = next_positive_i32(group.group_epoch);
                    changed = true;
                }
            }
        }

        // Metadata-driven automatic rebalance (e.g., topic created/deleted or partitions added)
        if !changed && metadata.metadata_version != group.last_metadata_version {
            let old_targets: BTreeMap<String, BTreeMap<TopicId, Vec<PartitionId>>> = group
                .members
                .iter()
                .map(|(id, m)| (id.clone(), m.target_assignment.clone()))
                .collect();
            recompute_kip848_assignments(group, metadata);
            group.last_metadata_version = metadata.metadata_version;
            let targets_differ = group
                .members
                .iter()
                .any(|(id, m)| old_targets.get(id) != Some(&m.target_assignment));
            if targets_differ {
                group.group_epoch = next_positive_i32(group.group_epoch);
                group.target_assignment_epoch = group.group_epoch;
            }
        } else if changed {
            recompute_kip848_assignments(group, metadata);
            group.last_metadata_version = metadata.metadata_version;
        }

        // Cooperative handoff: never grant a partition to `member_id` while another active
        // member still reports owning it in `reported_owned_partitions`.
        let held_by_others: BTreeSet<(TopicId, PartitionId)> = group
            .members
            .iter()
            .filter(|(mid, _)| mid.as_str() != member_id.as_str())
            .flat_map(|(_, m)| {
                m.reported_owned_partitions
                    .iter()
                    .flat_map(|s| s.iter().copied())
            })
            .collect();

        let (epoch, assignment) = group
            .members
            .get_mut(&member_id)
            .map(|m| {
                let mut granted: BTreeMap<TopicId, Vec<PartitionId>> = BTreeMap::new();
                let mut pending_handoff = false;
                for (&tid, pids) in &m.target_assignment {
                    let allowed: Vec<PartitionId> = pids
                        .iter()
                        .copied()
                        .filter(|&p| {
                            if held_by_others.contains(&(tid, p)) {
                                pending_handoff = true;
                                false
                            } else {
                                true
                            }
                        })
                        .collect();
                    if !allowed.is_empty() {
                        granted.insert(tid, allowed);
                    }
                }
                m.assigned_partitions = granted.clone();
                if !pending_handoff {
                    m.member_epoch = group.target_assignment_epoch;
                }
                (m.member_epoch, granted)
            })
            .unwrap_or((0, BTreeMap::new()));

        Kip848HeartbeatOutput {
            error_code: ErrorCode::None,
            error_message: None,
            member_id,
            member_epoch: epoch,
            heartbeat_interval_ms: 1000,
            assignment: Some(assignment),
        }
    }
}

fn recompute_kip848_assignments(group: &mut Kip848Group, metadata: &ClusterMetadata) {
    let member_ids: Vec<String> = group.members.keys().cloned().collect();
    for m in group.members.values_mut() {
        m.target_assignment.clear();
    }
    if member_ids.is_empty() {
        group.target_assignment_epoch = group.group_epoch;
        return;
    }

    // Resolve each member's effective topic set (explicit names UNION compiled regex matches)
    let mut member_effective_topics: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut all_topics: BTreeSet<String> = BTreeSet::new();
    for (mid, m) in &group.members {
        let mut set: BTreeSet<String> = m.subscribed_topics.iter().cloned().collect();
        if let Some(ref pat) = m.subscribed_topic_regex
            && let Ok(re) = BoundedRegex::compile(pat)
        {
            for tname in metadata.topics.keys() {
                if re.is_full_match(tname) {
                    set.insert(tname.clone());
                }
            }
        }
        for t in &set {
            all_topics.insert(t.clone());
        }
        member_effective_topics.insert(mid.clone(), set);
    }

    let mut rr_cursor = 0usize;
    for topic_name in all_topics {
        let Some(tmeta) = metadata.topics.get(&topic_name) else {
            continue;
        };
        let interested: Vec<String> = member_ids
            .iter()
            .filter(|mid| {
                member_effective_topics
                    .get(*mid)
                    .is_some_and(|s| s.contains(&topic_name))
            })
            .cloned()
            .collect();
        if interested.is_empty() {
            continue;
        }
        let pids: Vec<PartitionId> = tmeta.partitions.keys().copied().collect();
        if group.assignor == "range" {
            let per = pids.len() / interested.len();
            let extra = pids.len() % interested.len();
            let mut idx = 0usize;
            for (i, mid) in interested.iter().enumerate() {
                let count = per + usize::from(i < extra);
                let slice = &pids[idx..idx + count];
                if !slice.is_empty()
                    && let Some(member) = group.members.get_mut(mid)
                {
                    member
                        .target_assignment
                        .entry(tmeta.topic_id)
                        .or_default()
                        .extend_from_slice(slice);
                }
                idx += count;
            }
        } else {
            // Uniform balanced assignor
            for pid in pids {
                let target = &interested[rr_cursor % interested.len()];
                rr_cursor += 1;
                if let Some(member) = group.members.get_mut(target) {
                    member
                        .target_assignment
                        .entry(tmeta.topic_id)
                        .or_default()
                        .push(pid);
                }
            }
        }
    }
    // Keep `assigned_partitions` aligned for members that don't use cooperative owned_partitions tracking
    for m in group.members.values_mut() {
        if m.reported_owned_partitions.is_none() {
            m.assigned_partitions = m.target_assignment.clone();
        }
    }
    group.target_assignment_epoch = group.group_epoch;
}
