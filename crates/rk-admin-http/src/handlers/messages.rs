use std::sync::Arc;

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use rk_broker::BrokerInner;
use rk_common::{ErrorCode, TopicPartition};
use rk_protocol::{Record, RecordBatchBuilder, RecordHeader};
use rk_security::{OP_READ, RESOURCE_TOPIC};

use crate::auth::AdminCaller;
use crate::dto::{MessageHeaderDto, MessagesQuery, PreviewMessage, ProduceMessageBody};

pub(crate) async fn api_preview_messages(
    State(broker): State<Arc<BrokerInner>>,
    Extension(caller): Extension<AdminCaller>,
    Path(topic): Path<String>,
    Query(query): Query<MessagesQuery>,
) -> Response {
    let meta = broker.metadata_cache.load();
    if !broker.authorizer.is_allowed(
        &caller.principal,
        &caller.peer_host,
        RESOURCE_TOPIC,
        &topic,
        OP_READ,
        &meta.acls,
    ) {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "error": "not authorized to read topic messages" })),
        )
            .into_response();
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let search_lower = query
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    let mut msgs = Vec::new();
    if let Some(tmeta) = meta.topics.get(&topic) {
        let part_ids: Vec<i32> = match query.partition {
            Some(pid) if tmeta.partitions.contains_key(&pid) => vec![pid],
            Some(_) => Vec::new(),
            None => tmeta.partitions.keys().copied().collect(),
        };
        let per_part = if part_ids.len() == 1 {
            limit as i64
        } else {
            ((limit / part_ids.len().max(1)).max(15)) as i64
        };
        for pid in part_ids {
            let tp = TopicPartition::new(&topic, pid);
            let records = match broker.preview_committed_messages(&tp, query.offset, per_part) {
                Ok(recs) => recs,
                Err(err) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({
                            "error": format!("failed to read messages for {tp}: {err}")
                        })),
                    )
                        .into_response();
                }
            };
            for r in records {
                let key_len = r.key.as_ref().map_or(0, Bytes::len);
                let val_len = r.value.as_ref().map_or(0, Bytes::len);
                let key = r.key.map(|b| String::from_utf8_lossy(&b).into_owned());
                let value = r.value.map(|b| String::from_utf8_lossy(&b).into_owned());
                if let Some(ref needle) = search_lower {
                    let hit_k = key
                        .as_deref()
                        .is_some_and(|s| s.to_ascii_lowercase().contains(needle));
                    let hit_v = value
                        .as_deref()
                        .is_some_and(|s| s.to_ascii_lowercase().contains(needle));
                    if !hit_k && !hit_v {
                        continue;
                    }
                }
                let headers = r
                    .headers
                    .into_iter()
                    .map(|(k, v)| MessageHeaderDto {
                        key: k,
                        value: v.map(|b| String::from_utf8_lossy(&b).into_owned()),
                    })
                    .collect();
                msgs.push(PreviewMessage {
                    partition: r.partition,
                    offset: r.offset,
                    timestamp: r.timestamp,
                    key,
                    value,
                    headers,
                    size_bytes: key_len + val_len,
                });
            }
        }
    }
    msgs.sort_by(|a, b| {
        b.timestamp
            .cmp(&a.timestamp)
            .then_with(|| b.offset.cmp(&a.offset))
    });
    msgs.truncate(limit);
    Json(msgs).into_response()
}

pub(crate) async fn api_produce_message(
    State(broker): State<Arc<BrokerInner>>,
    Extension(caller): Extension<AdminCaller>,
    Path(topic): Path<String>,
    Json(body): Json<ProduceMessageBody>,
) -> impl IntoResponse {
    let meta = broker.metadata_cache.load();
    let Some(tmeta) = meta.topics.get(&topic) else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("topic '{topic}' not found") })),
        );
    };
    if tmeta.partitions.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "topic has no partitions" })),
        );
    }

    let pid = match body.partition {
        Some(p) if tmeta.partitions.contains_key(&p) => p,
        Some(p) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": format!("partition {p} not found") })),
            );
        }
        None => {
            if let Some(ref k) = body.key {
                let mut h: u32 = 2166136261;
                for b in k.as_bytes() {
                    h ^= u32::from(*b);
                    h = h.wrapping_mul(16777619);
                }
                (h as usize % tmeta.partitions.len()) as i32
            } else {
                0
            }
        }
    };

    let now_ms = broker.clock.now_ms();
    let mut rb = RecordBatchBuilder::new(0, now_ms);
    let rec = Record {
        offset_delta: 0,
        timestamp_delta: 0,
        key: body.key.map(Bytes::from),
        value: body.value.map(Bytes::from),
        headers: body
            .headers
            .into_iter()
            .filter(|h| !h.key.is_empty())
            .map(|h| RecordHeader {
                key: h.key,
                value: h.value.map(Bytes::from),
            })
            .collect(),
    };
    rb.push_full_record(rec);
    let raw = match rb.build() {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e.to_string() })),
            );
        }
    };

    // Route through the full Broker produce contract with the authenticated HTTP caller's real
    // principal and IP (enforcing Topic WRITE ACL, local leader replication & minISR check, or
    // Kafka RPC forward to the true partition leader).
    match broker
        .produce_single_record_as(&caller.principal, &caller.peer_host, &topic, pid, raw)
        .await
    {
        Ok(base_offset) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "topic": topic,
                "partition": pid,
                "offset": base_offset,
                "timestamp": now_ms
            })),
        ),
        Err(e) => {
            let status = match e.to_error_code() {
                ErrorCode::TopicAuthorizationFailed | ErrorCode::ClusterAuthorizationFailed => {
                    StatusCode::FORBIDDEN
                }
                ErrorCode::UnknownTopicOrPartition => StatusCode::NOT_FOUND,
                ErrorCode::NotLeaderOrFollower
                | ErrorCode::LeaderNotAvailable
                | ErrorCode::NotEnoughReplicas
                | ErrorCode::NotEnoughReplicasAfterAppend => StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::MessageTooLarge | ErrorCode::InvalidRequest => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (
                status,
                Json(serde_json::json!({
                    "error": e.to_string(),
                    "error_code": e.to_error_code().code(),
                })),
            )
        }
    }
}
