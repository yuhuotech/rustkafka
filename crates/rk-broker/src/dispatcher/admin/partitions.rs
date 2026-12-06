use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_metadata::MetadataCommand;
use rk_protocol::messages::alter_partition_reassignments_request::AlterPartitionReassignmentsRequest;
use rk_protocol::messages::alter_partition_reassignments_response::{
    AlterPartitionReassignmentsResponse, ReassignablePartitionResponse, ReassignableTopicResponse,
};
use rk_protocol::messages::elect_leaders_request::ElectLeadersRequest;
use rk_protocol::messages::elect_leaders_response::{
    ElectLeadersResponse, PartitionResult as ElectPartRes, ReplicaElectionResult,
};
use rk_protocol::messages::list_partition_reassignments_request::ListPartitionReassignmentsRequest;
use rk_protocol::messages::list_partition_reassignments_response::{
    ListPartitionReassignmentsResponse, OngoingPartitionReassignment, OngoingTopicReassignment,
};
use rk_security::{OP_ALTER, OP_DESCRIBE};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

pub async fn handle_elect_leaders(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ElectLeadersRequest,
) -> ElectLeadersResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return ElectLeadersResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            ..Default::default()
        };
    }
    if req.election_type != 0 && req.election_type != 1 {
        return ElectLeadersResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            ..Default::default()
        };
    }
    let preferred_only = req.election_type == 0;
    let allow_unclean = req.election_type == 1;
    let targets: Vec<(String, Vec<i32>)> = match req.topic_partitions {
        Some(topics) => topics
            .into_iter()
            .map(|t| (t.topic, t.partitions))
            .collect(),
        None => meta
            .topics
            .iter()
            .map(|(name, tm)| (name.clone(), tm.partitions.keys().copied().collect()))
            .collect(),
    };
    let mut results = Vec::with_capacity(targets.len());
    for (topic, partitions) in targets {
        let mut pres = Vec::with_capacity(partitions.len());
        for pid in partitions {
            let code = match inner
                .propose_unit(MetadataCommand::ElectLeader {
                    topic: topic.clone(),
                    partition: pid,
                    preferred_only,
                    allow_unclean,
                })
                .await
            {
                Ok(()) => ErrorCode::None.code(),
                Err((c, _)) => c.code(),
            };
            pres.push(ElectPartRes {
                partition_id: pid,
                error_code: code,
                ..Default::default()
            });
        }
        results.push(ReplicaElectionResult {
            topic,
            partition_result: pres,
            ..Default::default()
        });
    }
    ElectLeadersResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        replica_election_results: results,
        ..Default::default()
    }
}

pub async fn handle_alter_partition_reassignments(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterPartitionReassignmentsRequest,
) -> AlterPartitionReassignmentsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        return AlterPartitionReassignmentsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to alter partition reassignments".into()),
            ..Default::default()
        };
    }
    let allow_rf_change = req.allow_replication_factor_change;
    let mut responses = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let mut pres = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let code = if let Some(replicas) = p.replicas {
                let current_rf = meta
                    .topics
                    .get(&t.name)
                    .and_then(|tm| tm.partitions.get(&p.partition_index))
                    .map(|pm| pm.replicas.len());
                if !allow_rf_change
                    && let Some(rf) = current_rf
                    && replicas.len() != rf
                {
                    ErrorCode::InvalidReplicaAssignment.code()
                } else {
                    match inner
                        .propose_unit(MetadataCommand::ReassignPartition {
                            topic: t.name.clone(),
                            partition: p.partition_index,
                            new_replicas: replicas,
                        })
                        .await
                    {
                        Ok(()) => ErrorCode::None.code(),
                        Err((c, _)) => c.code(),
                    }
                }
            } else {
                match inner
                    .propose_unit(MetadataCommand::CancelPartitionReassignment {
                        topic: t.name.clone(),
                        partition: p.partition_index,
                    })
                    .await
                {
                    Ok(()) => ErrorCode::None.code(),
                    Err((c, _)) => c.code(),
                }
            };
            pres.push(ReassignablePartitionResponse {
                partition_index: p.partition_index,
                error_code: code,
                ..Default::default()
            });
        }
        responses.push(ReassignableTopicResponse {
            name: t.name,
            partitions: pres,
            ..Default::default()
        });
    }
    AlterPartitionReassignmentsResponse {
        throttle_time_ms: 0,
        allow_replication_factor_change: allow_rf_change,
        error_code: ErrorCode::None.code(),
        responses,
        ..Default::default()
    }
}

pub fn handle_list_partition_reassignments(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ListPartitionReassignmentsRequest,
) -> ListPartitionReassignmentsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE) {
        return ListPartitionReassignmentsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to list partition reassignments".into()),
            ..Default::default()
        };
    }
    let filter: Option<BTreeMap<String, BTreeSet<i32>>> = req.topics.map(|list| {
        let mut map: BTreeMap<String, BTreeSet<i32>> = BTreeMap::new();
        for t in list {
            map.entry(t.name).or_default().extend(t.partition_indexes);
        }
        map
    });
    let mut topics = Vec::new();
    for t in meta.topics.values() {
        let part_filter = match &filter {
            None => None,
            Some(map) => match map.get(&t.name) {
                Some(pids) => Some(pids),
                None => continue,
            },
        };
        let ongoing: Vec<OngoingPartitionReassignment> = t
            .partitions
            .values()
            .filter(|p| {
                (!p.adding_replicas.is_empty() || !p.removing_replicas.is_empty())
                    && part_filter.is_none_or(|pids| pids.contains(&p.partition_id))
            })
            .map(|p| OngoingPartitionReassignment {
                partition_index: p.partition_id,
                replicas: p.replicas.clone(),
                adding_replicas: p.adding_replicas.clone(),
                removing_replicas: p.removing_replicas.clone(),
                ..Default::default()
            })
            .collect();
        if !ongoing.is_empty() {
            topics.push(OngoingTopicReassignment {
                name: t.name.clone(),
                partitions: ongoing,
                ..Default::default()
            });
        }
    }
    ListPartitionReassignmentsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        topics,
        ..Default::default()
    }
}
