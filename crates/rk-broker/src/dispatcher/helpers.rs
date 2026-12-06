use rk_common::ErrorCode;
use rk_metadata::ClusterMetadata;
use rk_security::{RESOURCE_CLUSTER, RESOURCE_GROUP, RESOURCE_TOPIC, RESOURCE_TRANSACTIONAL_ID};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

/// Kafka canonical resource name for cluster-level ACL checks.
pub(crate) const CLUSTER_RESOURCE_NAME: &str = "kafka-cluster";

/// Kafka wire sentinel (`i32::MIN`) meaning authorized operations were not requested/computed.
pub(crate) const AUTHORIZED_OPS_NOT_REQUESTED: i32 = i32::MIN;

/// Verifies this broker is currently the active Control Plane Raft Leader (authoritative Coordinator).
/// On a single-node broker this is always `Ok(())`; in a multi-node cluster, stale/follower nodes
/// return `NotCoordinator (16)` (or `CoordinatorNotAvailable (15)` during election) so clients
/// re-discover the live Coordinator via `FindCoordinator`.
pub(crate) async fn ensure_is_coordinator(inner: &BrokerInner) -> Result<(), ErrorCode> {
    match inner.raft.current_leader_id().await {
        Some(leader_id) if leader_id == inner.config.node_id => Ok(()),
        Some(_) => Err(ErrorCode::NotCoordinator),
        None => Err(ErrorCode::CoordinatorNotAvailable),
    }
}

/// Resolves the active unfenced Raft controller node ID, or `-1` if no live controller exists.
pub(crate) async fn active_controller_id(inner: &BrokerInner, meta: &ClusterMetadata) -> i32 {
    inner
        .raft
        .current_leader_id()
        .await
        .filter(|id| meta.brokers.get(id).is_some_and(|b| !b.fenced))
        .unwrap_or(-1)
}

#[inline]
pub(crate) fn authorize_cluster(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &ClusterMetadata,
    op: i8,
) -> bool {
    inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_CLUSTER,
        CLUSTER_RESOURCE_NAME,
        op,
        &meta.acls,
    )
}

#[inline]
pub(crate) fn authorize_topic(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &ClusterMetadata,
    topic: &str,
    op: i8,
) -> bool {
    inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_TOPIC,
        topic,
        op,
        &meta.acls,
    )
}

#[inline]
pub(crate) fn authorize_group(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &ClusterMetadata,
    group_id: &str,
    op: i8,
) -> bool {
    inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_GROUP,
        group_id,
        op,
        &meta.acls,
    )
}

#[inline]
pub(crate) fn authorize_txn(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &ClusterMetadata,
    transactional_id: &str,
    op: i8,
) -> bool {
    inner.authorizer.is_allowed(
        &conn.principal,
        &conn.peer_host,
        RESOURCE_TRANSACTIONAL_ID,
        transactional_id,
        op,
        &meta.acls,
    )
}

/// Downgrades `PRODUCER_FENCED (90)` to `INVALID_PRODUCER_EPOCH (47)` for legacy API versions
/// prior to KIP-588 (`Produce` < v8, `EndTxn`/`AddPartitionsToTxn`/`AddOffsetsToTxn` < v2,
/// `TxnOffsetCommit` < v3).
#[inline]
pub(crate) fn map_producer_fenced_error(
    err: ErrorCode,
    api_version: i16,
    min_fenced_version: i16,
) -> i16 {
    if err == ErrorCode::ProducerFenced && api_version < min_fenced_version {
        ErrorCode::InvalidProducerEpoch.code()
    } else {
        err.code()
    }
}
