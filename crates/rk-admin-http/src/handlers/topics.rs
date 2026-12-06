use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use rk_broker::BrokerInner;
use rk_common::TopicPartition;
use rk_metadata::{MAX_TOPIC_PARTITIONS, MetadataApplyResult, MetadataCommand};
use uuid::Uuid;

use crate::dto::{CreateTopicBody, PartitionSummary, ScalePartitionsBody, TopicSummary};

use super::raft_result_to_json;

pub(crate) async fn api_list_topics(
    State(broker): State<Arc<BrokerInner>>,
) -> Json<Vec<TopicSummary>> {
    let meta = broker.metadata_cache.load();
    let mut out = Vec::new();
    for t in meta.topics.values() {
        let mut parts = Vec::new();
        let mut total_msgs = 0i64;
        let mut total_bytes = 0u64;
        let mut rf = 0usize;
        for p in t.partitions.values() {
            rf = rf.max(p.replicas.len());
            let tp = TopicPartition::new(&t.name, p.partition_id);
            let (lso, leo, hw, size_bytes, segment_count) = broker
                .storage
                .get_partition(&tp)
                .map(|l| {
                    let g = l.read();
                    (
                        g.log_start_offset(),
                        g.log_end_offset(),
                        g.high_watermark(),
                        g.total_size_bytes(),
                        g.segment_count(),
                    )
                })
                .unwrap_or((0, 0, 0, 0, 0));
            total_msgs += leo.saturating_sub(lso);
            total_bytes += size_bytes;
            parts.push(PartitionSummary {
                partition_id: p.partition_id,
                leader: p.leader,
                leader_epoch: p.leader_epoch,
                replicas: p.replicas.clone(),
                isr: p.isr.clone(),
                elr: p.elr.clone(),
                log_start_offset: lso,
                log_end_offset: leo,
                high_watermark: hw,
                size_bytes,
                segment_count,
            });
        }
        out.push(TopicSummary {
            name: t.name.clone(),
            topic_id: t.topic_id.to_string(),
            is_internal: t.is_internal,
            replication_factor: rf,
            total_messages: total_msgs,
            size_bytes: total_bytes,
            configs: t.configs.clone(),
            partitions: parts,
        });
    }
    Json(out)
}

pub(crate) async fn api_create_topic(
    State(broker): State<Arc<BrokerInner>>,
    Json(body): Json<CreateTopicBody>,
) -> impl IntoResponse {
    let name = body.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "topic name must not be empty" })),
        );
    }
    if !(1..=MAX_TOPIC_PARTITIONS).contains(&body.num_partitions) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!("num_partitions must be in 1..={MAX_TOPIC_PARTITIONS}")
            })),
        );
    }
    let meta = broker.metadata_cache.load();
    let active = meta.active_brokers().len().max(1) as i16;
    let rf = match body.replication_factor {
        Some(req_rf) => {
            if req_rf <= 0 || req_rf > active {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!("replication_factor {req_rf} must be in 1..={active}")
                    })),
                );
            }
            req_rf
        }
        None => broker.config.defaults.replication_factor.min(active).max(1),
    };
    let res = broker
        .raft
        .propose(MetadataCommand::CreateTopic {
            name: name.clone(),
            topic_id: Uuid::new_v4(),
            num_partitions: body.num_partitions,
            replication_factor: rf,
            manual_assignments: None,
            configs: body.configs,
            is_internal: false,
        })
        .await;
    raft_result_to_json(res, StatusCode::CREATED, |applied| match applied {
        MetadataApplyResult::TopicCreated(id) => {
            serde_json::json!({ "name": name, "topic_id": id.to_string() })
        }
        _ => serde_json::json!({ "name": name }),
    })
}

pub(crate) async fn api_delete_topic(
    State(broker): State<Arc<BrokerInner>>,
    Path(topic): Path<String>,
) -> impl IntoResponse {
    let part_ids: Vec<i32> = broker
        .metadata_cache
        .load()
        .topics
        .get(&topic)
        .map(|t| t.partitions.keys().copied().collect())
        .unwrap_or_default();

    let res = broker
        .raft
        .propose(MetadataCommand::DeleteTopic {
            name: topic.clone(),
        })
        .await;
    raft_result_to_json(res, StatusCode::OK, |_| {
        for pid in part_ids {
            broker.purge_local_partition(&TopicPartition::new(&topic, pid));
        }
        serde_json::json!({ "deleted": topic })
    })
}

pub(crate) async fn api_scale_partitions(
    State(broker): State<Arc<BrokerInner>>,
    Path(topic): Path<String>,
    Json(body): Json<ScalePartitionsBody>,
) -> impl IntoResponse {
    let res = broker
        .raft
        .propose(MetadataCommand::CreatePartitions {
            topic: topic.clone(),
            new_total_count: body.new_total_count,
            assignments: None,
        })
        .await;
    raft_result_to_json(res, StatusCode::OK, |applied| match applied {
        MetadataApplyResult::Ok => serde_json::json!({
            "topic": topic,
            "new_total_count": body.new_total_count
        }),
        _ => serde_json::json!({ "topic": topic }),
    })
}
