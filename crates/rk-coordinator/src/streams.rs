use std::collections::{BTreeMap, BTreeSet};

use rk_common::{ErrorCode, PartitionId, TimestampMs};
use rk_metadata::ClusterMetadata;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::next_positive_i32;

/// Endpoint advertised by a KIP-1071 Streams member for interactive queries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamsEndpoint {
    pub host: String,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTopicInfo {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i16,
    pub topic_configs: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsSubtopology {
    pub subtopology_id: String,
    pub source_topics: Vec<String>,
    pub source_topic_regex: Vec<String>,
    pub state_changelog_topics: Vec<StreamsTopicInfo>,
    pub repartition_sink_topics: Vec<String>,
    pub repartition_source_topics: Vec<StreamsTopicInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTopology {
    pub epoch: i32,
    pub subtopologies: Vec<StreamsSubtopology>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTopologyDescNode {
    pub name: String,
    pub node_type: i8,
    pub source_topics: Vec<String>,
    pub sink_topic: Option<String>,
    pub stores: Vec<String>,
    pub successors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTopologyDescSubtopology {
    pub subtopology_id: String,
    pub nodes: Vec<StreamsTopologyDescNode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTopologyDescGlobalStore {
    pub source: StreamsTopologyDescNode,
    pub processor: StreamsTopologyDescNode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTopologyDescription {
    pub subtopologies: Vec<StreamsTopologyDescSubtopology>,
    pub global_stores: Vec<StreamsTopologyDescGlobalStore>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamsTaskOffset {
    pub subtopology_id: String,
    pub partition: PartitionId,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StreamsAssignment {
    /// `subtopology_id -> sorted partition IDs`
    pub active_tasks: BTreeMap<String, Vec<PartitionId>>,
    pub standby_tasks: BTreeMap<String, Vec<PartitionId>>,
    pub warmup_tasks: BTreeMap<String, Vec<PartitionId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamsMember {
    pub member_id: String,
    pub member_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub rebalance_timeout_ms: i32,
    pub topology_epoch: i32,
    pub process_id: String,
    pub user_endpoint: Option<StreamsEndpoint>,
    pub client_tags: BTreeMap<String, String>,
    pub task_offsets: Vec<StreamsTaskOffset>,
    pub task_end_offsets: Vec<StreamsTaskOffset>,
    pub assignment: StreamsAssignment,
    pub target_assignment: StreamsAssignment,
    #[serde(default)]
    pub reported_owned_active_tasks: Option<BTreeSet<(String, PartitionId)>>,
    pub last_heartbeat_ms: TimestampMs,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamsGroup {
    pub group_id: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub endpoint_information_epoch: i32,
    pub topology: Option<StreamsTopology>,
    pub topology_description: Option<StreamsTopologyDescription>,
    pub topology_description_status: i8,
    pub assignor_name: String,
    pub members: BTreeMap<String, StreamsMember>,
    pub shutdown_requested: bool,
}

impl StreamsGroup {
    pub fn new(group_id: String) -> Self {
        Self {
            group_id,
            group_epoch: 0,
            assignment_epoch: 0,
            endpoint_information_epoch: 0,
            topology: None,
            topology_description: None,
            topology_description_status: 0,
            assignor_name: "high_availability".to_string(),
            members: BTreeMap::new(),
            shutdown_requested: false,
        }
    }

    pub fn state_name(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else if self.topology.is_none() {
            "NotReady"
        } else {
            "Stable"
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamsHeartbeatInput {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub endpoint_information_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub rebalance_timeout_ms: i32,
    pub topology: Option<StreamsTopology>,
    pub process_id: Option<String>,
    pub user_endpoint: Option<StreamsEndpoint>,
    pub client_tags: Option<BTreeMap<String, String>>,
    pub task_offsets: Option<Vec<StreamsTaskOffset>>,
    pub task_end_offsets: Option<Vec<StreamsTaskOffset>>,
    pub owned_active_tasks: Option<BTreeMap<String, Vec<PartitionId>>>,
    pub shutdown_application: bool,
    pub client_id: String,
    pub client_host: String,
    pub now_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct StreamsEndpointPartitions {
    pub endpoint: StreamsEndpoint,
    pub active_partitions: BTreeMap<String, Vec<PartitionId>>,
    pub standby_partitions: BTreeMap<String, Vec<PartitionId>>,
}

#[derive(Debug, Clone)]
pub struct StreamsHeartbeatOutput {
    pub error_code: ErrorCode,
    pub error_message: Option<String>,
    pub member_id: String,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    pub acceptable_recovery_lag: i64,
    pub task_offset_interval_ms: i32,
    pub statuses: Vec<(i8, String)>,
    pub assignment: Option<StreamsAssignment>,
    pub topology_description_required: bool,
    pub endpoint_information_epoch: i32,
    pub partitions_by_user_endpoint: Option<Vec<StreamsEndpointPartitions>>,
}

/// KIP-1071 broker-side Streams Group Coordinator (`StreamsGroupHeartbeat` API 88,
/// `StreamsGroupDescribe` API 89, `StreamsGroupTopologyDescriptionUpdate` API 93).
#[derive(Debug, Default)]
pub struct StreamsGroupCoordinator {
    groups: BTreeMap<String, StreamsGroup>,
}

impl StreamsGroupCoordinator {
    pub fn heartbeat(
        &mut self,
        input: StreamsHeartbeatInput,
        meta: &ClusterMetadata,
    ) -> StreamsHeartbeatOutput {
        if input.group_id.is_empty() {
            return StreamsHeartbeatOutput::err(
                ErrorCode::InvalidGroupId,
                "group_id cannot be empty",
                input.member_id,
                input.member_epoch,
            );
        }

        // Member leaving group (member_epoch == -1 or -2 for static member pause)
        if input.member_epoch < 0 {
            if let Some(group) = self.groups.get_mut(&input.group_id) {
                let removed = group.members.remove(&input.member_id).is_some();
                if removed {
                    group.group_epoch = next_positive_i32(group.group_epoch);
                    Self::recompute_assignments(group, meta);
                }
            }
            return StreamsHeartbeatOutput {
                error_code: ErrorCode::None,
                error_message: None,
                member_id: input.member_id,
                member_epoch: -1,
                heartbeat_interval_ms: 5_000,
                acceptable_recovery_lag: 10_000,
                task_offset_interval_ms: 60_000,
                statuses: Vec::new(),
                assignment: None,
                topology_description_required: false,
                endpoint_information_epoch: 0,
                partitions_by_user_endpoint: None,
            };
        }

        let group = self
            .groups
            .entry(input.group_id.clone())
            .or_insert_with(|| StreamsGroup::new(input.group_id.clone()));

        if input.shutdown_application {
            group.shutdown_requested = true;
        }

        let mut topology_changed = false;
        if let Some(topo) = input.topology {
            if topo.epoch < 0 {
                return StreamsHeartbeatOutput::err(
                    ErrorCode::StreamsInvalidTopologyEpoch,
                    "topology epoch must be non-negative",
                    input.member_id,
                    input.member_epoch,
                );
            }
            if topo.subtopologies.is_empty() {
                return StreamsHeartbeatOutput::err(
                    ErrorCode::StreamsInvalidTopology,
                    "topology must contain at least one subtopology",
                    input.member_id,
                    input.member_epoch,
                );
            }
            match &group.topology {
                Some(cur) if topo.epoch < cur.epoch => {
                    return StreamsHeartbeatOutput::err(
                        ErrorCode::StreamsTopologyFenced,
                        format!(
                            "topology epoch {} behind active group topology epoch {}",
                            topo.epoch, cur.epoch
                        ),
                        input.member_id,
                        input.member_epoch,
                    );
                }
                Some(cur) if cur.epoch == topo.epoch && cur == &topo => {}
                Some(cur) if cur.epoch == topo.epoch => {
                    return StreamsHeartbeatOutput::err(
                        ErrorCode::StreamsInvalidTopology,
                        format!(
                            "conflicting topology definition submitted at unchanged epoch {}",
                            topo.epoch
                        ),
                        input.member_id,
                        input.member_epoch,
                    );
                }
                _ => {
                    group.topology = Some(topo);
                    group.topology_description = None;
                    group.topology_description_status = 0;
                    topology_changed = true;
                }
            }
        }

        let member_id = if input.member_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            input.member_id.clone()
        };

        let is_new = !group.members.contains_key(&member_id);
        if !is_new && input.member_epoch == 0 && input.instance_id.is_none() {
            // Fresh join with existing member id resets member cleanly
        } else if !is_new {
            let cur_ep = group.members[&member_id].member_epoch;
            if input.member_epoch != cur_ep {
                return StreamsHeartbeatOutput::err(
                    ErrorCode::FencedMemberEpoch,
                    format!(
                        "member epoch {} does not match coordinator epoch {cur_ep}",
                        input.member_epoch
                    ),
                    member_id,
                    cur_ep,
                );
            }
        } else if input.member_epoch > 0 {
            return StreamsHeartbeatOutput::err(
                ErrorCode::UnknownMemberId,
                format!("unknown streams member '{member_id}'"),
                member_id,
                input.member_epoch,
            );
        }

        let reported_owned_set: Option<BTreeSet<(String, PartitionId)>> =
            input.owned_active_tasks.map(|map| {
                let mut set = BTreeSet::new();
                for (stid, pids) in map {
                    for p in pids {
                        set.insert((stid.clone(), p));
                    }
                }
                set
            });

        let topo_epoch = group.topology.as_ref().map_or(0, |t| t.epoch);
        let endpoint_changed = match group.members.get(&member_id) {
            Some(existing) => {
                input.user_endpoint.is_some() && existing.user_endpoint != input.user_endpoint
            }
            None => input.user_endpoint.is_some(),
        };

        let member = group
            .members
            .entry(member_id.clone())
            .or_insert_with(|| StreamsMember {
                member_id: member_id.clone(),
                member_epoch: 0,
                instance_id: input.instance_id.clone(),
                rack_id: input.rack_id.clone(),
                client_id: input.client_id.clone(),
                client_host: input.client_host.clone(),
                rebalance_timeout_ms: if input.rebalance_timeout_ms > 0 {
                    input.rebalance_timeout_ms
                } else {
                    30_000
                },
                topology_epoch: topo_epoch,
                process_id: input
                    .process_id
                    .clone()
                    .unwrap_or_else(|| member_id.clone()),
                user_endpoint: input.user_endpoint.clone(),
                client_tags: input.client_tags.clone().unwrap_or_default(),
                task_offsets: Vec::new(),
                task_end_offsets: Vec::new(),
                assignment: StreamsAssignment::default(),
                target_assignment: StreamsAssignment::default(),
                reported_owned_active_tasks: reported_owned_set.clone(),
                last_heartbeat_ms: input.now_ms,
            });

        member.last_heartbeat_ms = input.now_ms;
        member.topology_epoch = topo_epoch;
        if let Some(owned) = reported_owned_set {
            member.reported_owned_active_tasks = Some(owned);
        }
        if let Some(inst) = input.instance_id {
            member.instance_id = Some(inst);
        }
        if let Some(rack) = input.rack_id {
            member.rack_id = Some(rack);
        }
        if let Some(pid) = input.process_id {
            member.process_id = pid;
        }
        if let Some(ep) = input.user_endpoint {
            member.user_endpoint = Some(ep);
        }
        if let Some(tags) = input.client_tags {
            member.client_tags = tags;
        }
        if let Some(offs) = input.task_offsets {
            member.task_offsets = offs;
        }
        if let Some(ends) = input.task_end_offsets {
            member.task_end_offsets = ends;
        }

        if is_new || topology_changed {
            group.group_epoch = next_positive_i32(group.group_epoch);
            Self::recompute_assignments(group, meta);
        }
        if is_new || topology_changed || endpoint_changed {
            group.endpoint_information_epoch = next_positive_i32(group.endpoint_information_epoch);
        }

        // Cooperative task handoff: hold back active tasks still reported as owned by another member
        let held_by_others: BTreeSet<(String, PartitionId)> = group
            .members
            .iter()
            .filter(|(mid, _)| mid.as_str() != member_id.as_str())
            .flat_map(|(_, m)| {
                m.reported_owned_active_tasks
                    .iter()
                    .flat_map(|s| s.iter().cloned())
            })
            .collect();

        let target_epoch = group.group_epoch;
        let (out_epoch, out_assignment) = if let Some(m) = group.members.get_mut(&member_id) {
            let mut granted = m.target_assignment.clone();
            let mut pending_handoff = false;
            for (stid, pids) in &mut granted.active_tasks {
                pids.retain(|&p| {
                    if held_by_others.contains(&(stid.clone(), p)) {
                        pending_handoff = true;
                        false
                    } else {
                        true
                    }
                });
            }
            granted.active_tasks.retain(|_, pids| !pids.is_empty());
            m.assignment = granted.clone();
            if !pending_handoff {
                m.member_epoch = target_epoch;
            }
            (m.member_epoch, Some(granted))
        } else {
            (target_epoch, None)
        };

        let mut statuses = Vec::new();
        if group.shutdown_requested {
            statuses.push((4i8, "Application shutdown requested".to_string()));
        }
        if let Some(topo) = &group.topology {
            let mut missing = Vec::new();
            for st in &topo.subtopologies {
                for src in &st.source_topics {
                    if !meta.topics.contains_key(src) {
                        missing.push(src.clone());
                    }
                }
            }
            if !missing.is_empty() {
                statuses.push((
                    1i8,
                    format!("Missing source topics: {}", missing.join(", ")),
                ));
            }
        }

        let send_endpoints = input.endpoint_information_epoch != group.endpoint_information_epoch;
        let partitions_by_user_endpoint = if send_endpoints {
            Some(Self::build_endpoint_partitions(group))
        } else {
            None
        };

        let topology_description_required =
            group.topology.is_some() && group.topology_description.is_none();

        StreamsHeartbeatOutput {
            error_code: ErrorCode::None,
            error_message: None,
            member_id,
            member_epoch: out_epoch,
            heartbeat_interval_ms: 5_000,
            acceptable_recovery_lag: 10_000,
            task_offset_interval_ms: 60_000,
            statuses,
            assignment: out_assignment,
            topology_description_required,
            endpoint_information_epoch: group.endpoint_information_epoch,
            partitions_by_user_endpoint,
        }
    }

    pub fn update_topology_description(
        &mut self,
        group_id: &str,
        member_id: &str,
        topology_epoch: i32,
        description: StreamsTopologyDescription,
    ) -> Result<(), (ErrorCode, String)> {
        let Some(group) = self.groups.get_mut(group_id) else {
            return Err((
                ErrorCode::GroupIdNotFound,
                format!("streams group '{group_id}' not found"),
            ));
        };
        if !group.members.contains_key(member_id) {
            return Err((
                ErrorCode::UnknownMemberId,
                format!("unknown streams member '{member_id}'"),
            ));
        }
        let Some(topo) = &group.topology else {
            return Err((
                ErrorCode::StreamsInvalidTopology,
                "group has no initialized topology".into(),
            ));
        };
        if topology_epoch != topo.epoch {
            return Err((
                ErrorCode::StreamsTopologyFenced,
                format!(
                    "topology epoch {topology_epoch} does not match active epoch {}",
                    topo.epoch
                ),
            ));
        }
        group.topology_description = Some(description);
        group.topology_description_status = 1; // Available
        Ok(())
    }

    pub fn describe_group(&self, group_id: &str) -> Option<&StreamsGroup> {
        self.groups.get(group_id)
    }

    pub fn list_groups(&self) -> Vec<(String, String)> {
        self.groups
            .values()
            .map(|g| (g.group_id.clone(), g.state_name().to_string()))
            .collect()
    }

    pub fn delete_group(&mut self, group_id: &str) -> ErrorCode {
        let Some(g) = self.groups.get(group_id) else {
            return ErrorCode::GroupIdNotFound;
        };
        if !g.members.is_empty() {
            return ErrorCode::NonEmptyGroup;
        }
        self.groups.remove(group_id);
        ErrorCode::None
    }

    pub fn export_group(&self, group_id: &str) -> Option<&StreamsGroup> {
        self.describe_group(group_id)
    }

    /// Expires crashed KIP-1071 Streams members past `session_timeout_ms` and reassigns their tasks.
    pub fn expire_timed_out_members(
        &mut self,
        now_ms: TimestampMs,
        meta: &ClusterMetadata,
        session_timeout_ms: i64,
    ) -> usize {
        let default_timeout = session_timeout_ms.max(1_000);
        let mut total = 0usize;
        for group in self.groups.values_mut() {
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
            if !dead.is_empty() {
                for mid in &dead {
                    group.members.remove(mid);
                }
                group.group_epoch = next_positive_i32(group.group_epoch);
                group.endpoint_information_epoch =
                    next_positive_i32(group.endpoint_information_epoch);
                Self::recompute_assignments(group, meta);
                total += dead.len();
            }
        }
        total
    }

    pub fn import_group(&mut self, group: StreamsGroup) {
        let should_load = match self.groups.get(&group.group_id) {
            None => true,
            Some(cur) => {
                group.group_epoch > cur.group_epoch
                    || (group.group_epoch == cur.group_epoch
                        && (group.endpoint_information_epoch > cur.endpoint_information_epoch
                            || (group.topology_description.is_some()
                                && cur.topology_description.is_none())))
            }
        };
        if should_load {
            self.groups.insert(group.group_id.clone(), group);
        }
    }

    /// Reconciles local Streams groups with Raft-replicated state including deletions.
    pub fn sync_replicated_groups(&mut self, replicated: &BTreeMap<String, StreamsGroup>) {
        for group in replicated.values() {
            self.import_group(group.clone());
        }
        self.groups
            .retain(|gid, g| replicated.contains_key(gid) || !g.members.is_empty());
    }

    fn recompute_assignments(group: &mut StreamsGroup, meta: &ClusterMetadata) {
        let member_ids: Vec<String> = group.members.keys().cloned().collect();
        for m in group.members.values_mut() {
            m.target_assignment = StreamsAssignment::default();
        }
        if member_ids.is_empty() {
            return;
        }
        let Some(topo) = &group.topology else {
            return;
        };

        let mut rr = 0usize;
        for st in &topo.subtopologies {
            // Determine task count as max partition count across source/repartition topics (min 1 if declared)
            let mut max_parts: i32 = 0;
            for src in &st.source_topics {
                if let Some(tmeta) = meta.topics.get(src) {
                    max_parts = max_parts.max(tmeta.partitions.len() as i32);
                }
            }
            for rep in &st.repartition_source_topics {
                if rep.partitions > 0 {
                    max_parts = max_parts.max(rep.partitions);
                } else if let Some(tmeta) = meta.topics.get(&rep.name) {
                    max_parts = max_parts.max(tmeta.partitions.len() as i32);
                }
            }
            for ch in &st.state_changelog_topics {
                if ch.partitions > 0 {
                    max_parts = max_parts.max(ch.partitions);
                }
            }
            if max_parts == 0 && !st.source_topics.is_empty() {
                max_parts = 1;
            }
            for pid in 0..max_parts {
                let owner_idx = rr % member_ids.len();
                let owner_id = &member_ids[owner_idx];
                if let Some(m) = group.members.get_mut(owner_id) {
                    m.target_assignment
                        .active_tasks
                        .entry(st.subtopology_id.clone())
                        .or_default()
                        .push(pid);
                }
                rr += 1;
            }
        }
        group.assignment_epoch = group.group_epoch;
    }

    fn build_endpoint_partitions(group: &StreamsGroup) -> Vec<StreamsEndpointPartitions> {
        let Some(topo) = &group.topology else {
            return Vec::new();
        };
        let sub_topics: BTreeMap<&str, BTreeSet<&str>> = topo
            .subtopologies
            .iter()
            .map(|st| {
                let mut set = BTreeSet::new();
                for s in &st.source_topics {
                    set.insert(s.as_str());
                }
                for r in &st.repartition_source_topics {
                    set.insert(r.name.as_str());
                }
                (st.subtopology_id.as_str(), set)
            })
            .collect();

        type TopicPartitionsMap = BTreeMap<String, BTreeSet<PartitionId>>;
        let mut by_ep: BTreeMap<StreamsEndpoint, (TopicPartitionsMap, TopicPartitionsMap)> =
            BTreeMap::new();
        for m in group.members.values() {
            let Some(ep) = &m.user_endpoint else {
                continue;
            };
            let entry = by_ep.entry(ep.clone()).or_default();
            for (stid, pids) in &m.assignment.active_tasks {
                if let Some(topics) = sub_topics.get(stid.as_str()) {
                    for &t in topics {
                        entry
                            .0
                            .entry(t.to_string())
                            .or_default()
                            .extend(pids.iter().copied());
                    }
                }
            }
            for (stid, pids) in &m.assignment.standby_tasks {
                if let Some(topics) = sub_topics.get(stid.as_str()) {
                    for &t in topics {
                        entry
                            .1
                            .entry(t.to_string())
                            .or_default()
                            .extend(pids.iter().copied());
                    }
                }
            }
        }

        by_ep
            .into_iter()
            .map(|(endpoint, (act, stdby))| StreamsEndpointPartitions {
                endpoint,
                active_partitions: act
                    .into_iter()
                    .map(|(t, s)| (t, s.into_iter().collect()))
                    .collect(),
                standby_partitions: stdby
                    .into_iter()
                    .map(|(t, s)| (t, s.into_iter().collect()))
                    .collect(),
            })
            .collect()
    }
}

impl StreamsHeartbeatOutput {
    fn err(code: ErrorCode, msg: impl Into<String>, member_id: String, member_epoch: i32) -> Self {
        Self {
            error_code: code,
            error_message: Some(msg.into()),
            member_id,
            member_epoch,
            heartbeat_interval_ms: 5_000,
            acceptable_recovery_lag: 10_000,
            task_offset_interval_ms: 60_000,
            statuses: Vec::new(),
            assignment: None,
            topology_description_required: false,
            endpoint_information_epoch: 0,
            partitions_by_user_endpoint: None,
        }
    }
}
