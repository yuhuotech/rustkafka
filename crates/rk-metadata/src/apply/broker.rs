//! Broker registration, heartbeat, fencing, and unregistration handlers.

use rk_common::{ErrorCode, NodeId, TimestampMs};

use crate::command::MetadataApplyResult;
use crate::model::{BrokerInfo, ClusterMetadata};

impl ClusterMetadata {
    fn broker_owns_any_replica(&self, node_id: NodeId) -> bool {
        self.topics.values().any(|t| {
            t.partitions.values().any(|p| {
                p.leader == node_id
                    || p.replicas.contains(&node_id)
                    || p.isr.contains(&node_id)
                    || p.elr.contains(&node_id)
            })
        })
    }

    fn recover_offline_leaders_for_broker(&mut self, node_id: NodeId) {
        for topic in self.topics.values_mut() {
            for part in topic.partitions.values_mut() {
                if part.leader == rk_common::NO_LEADER {
                    if part.isr.contains(&node_id) {
                        part.leader = node_id;
                        part.leader_epoch += 1;
                    } else if part.elr.contains(&node_id) {
                        Self::promote_elr_leader(part, node_id);
                    }
                }
            }
        }
    }

    pub(super) fn apply_register_broker(&mut self, info: BrokerInfo) -> MetadataApplyResult {
        if let Some(existing) = self.brokers.get(&info.node_id)
            && info.epoch < existing.epoch
        {
            return MetadataApplyResult::Error(
                ErrorCode::StaleBrokerEpoch,
                format!(
                    "stale broker epoch {} < current {} for broker {}",
                    info.epoch, existing.epoch, info.node_id
                ),
            );
        }
        let node_id = info.node_id;
        let was_fenced = self.brokers.get(&node_id).is_some_and(|b| b.fenced);
        let now_active = !info.fenced;
        if self.brokers.is_empty() || (now_active && self.controller_id < 0) {
            self.controller_id = node_id;
        }
        self.brokers.insert(node_id, info);
        if was_fenced && now_active {
            self.recover_offline_leaders_for_broker(node_id);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_broker_heartbeat(
        &mut self,
        node_id: NodeId,
        now_ms: TimestampMs,
    ) -> MetadataApplyResult {
        let was_fenced = match self.brokers.get_mut(&node_id) {
            Some(b) => {
                let prev = b.fenced;
                b.last_heartbeat_ms = now_ms;
                b.fenced = false;
                prev
            }
            None => {
                return MetadataApplyResult::Error(
                    ErrorCode::BrokerIdNotRegistered,
                    format!("broker {node_id} not registered"),
                );
            }
        };
        if self.controller_id < 0 {
            self.controller_id = node_id;
        }
        if was_fenced {
            self.recover_offline_leaders_for_broker(node_id);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_fence_broker(&mut self, node_id: NodeId) -> MetadataApplyResult {
        if let Some(b) = self.brokers.get_mut(&node_id) {
            b.fenced = true;
        }
        if self.controller_id == node_id {
            self.controller_id = self
                .active_brokers()
                .first()
                .map(|b| b.node_id)
                .unwrap_or(-1);
        }
        // Trigger automatic leader failover for partitions led by the fenced broker
        let active_ids = self.active_broker_ids();
        for topic in self.topics.values_mut() {
            for part in topic.partitions.values_mut() {
                if part.isr.contains(&node_id) {
                    if part.isr.len() == 1 && !part.elr.contains(&node_id) {
                        part.elr.push(node_id);
                        part.last_known_elr = vec![node_id];
                    }
                    part.isr.retain(|&id| id != node_id);
                }
                if part.leader == node_id {
                    if let Some(&new_leader) = part.isr.iter().find(|id| active_ids.contains(id)) {
                        part.leader = new_leader;
                        part.leader_epoch += 1;
                    } else if let Some(&elr_leader) =
                        part.elr.iter().find(|id| active_ids.contains(id))
                    {
                        Self::promote_elr_leader(part, elr_leader);
                    } else {
                        part.leader = rk_common::NO_LEADER;
                        part.leader_epoch += 1;
                    }
                }
            }
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_unregister_broker(&mut self, node_id: NodeId) -> MetadataApplyResult {
        let Some(b) = self.brokers.get(&node_id) else {
            return MetadataApplyResult::Error(
                ErrorCode::BrokerIdNotRegistered,
                format!("broker {node_id} not registered"),
            );
        };
        if !b.fenced {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidRequest,
                format!("broker {node_id} is still active/unfenced; fence before unregistering"),
            );
        }
        if self.broker_owns_any_replica(node_id) {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidRequest,
                format!(
                    "broker {node_id} still owns partition replicas; reassign partitions before unregistering"
                ),
            );
        }
        self.brokers.remove(&node_id);
        self.broker_configs.remove(&node_id);
        if self.controller_id == node_id {
            self.controller_id = self
                .active_brokers()
                .first()
                .map(|b| b.node_id)
                .unwrap_or(-1);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_unregister_controller(
        &mut self,
        controller_id: NodeId,
    ) -> MetadataApplyResult {
        let Some(b) = self.brokers.get(&controller_id) else {
            return MetadataApplyResult::Error(
                ErrorCode::ControllerIdNotRegistered,
                format!("controller {controller_id} not registered"),
            );
        };
        if !b.fenced {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidRequest,
                format!(
                    "controller {controller_id} is still active; remove/fence before unregistering"
                ),
            );
        }
        if self.broker_owns_any_replica(controller_id) {
            return MetadataApplyResult::Error(
                ErrorCode::InvalidRequest,
                format!(
                    "controller {controller_id} still owns partition replicas; reassign partitions before unregistering"
                ),
            );
        }
        self.brokers.remove(&controller_id);
        self.broker_configs.remove(&controller_id);
        if self.controller_id == controller_id {
            self.controller_id = self
                .active_brokers()
                .first()
                .map(|b| b.node_id)
                .unwrap_or(-1);
        }
        MetadataApplyResult::Ok
    }
}
