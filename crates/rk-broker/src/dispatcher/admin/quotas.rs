use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_metadata::{ClientQuotaEntry, MetadataCommand};
use rk_protocol::messages::alter_client_quotas_request::AlterClientQuotasRequest;
use rk_protocol::messages::alter_client_quotas_response::{
    AlterClientQuotasResponse, EntityData as AlterQuotaEntity, EntryData as AlterQuotaEntryResp,
};
use rk_protocol::messages::describe_client_quotas_request::DescribeClientQuotasRequest;
use rk_protocol::messages::describe_client_quotas_response::{
    DescribeClientQuotasResponse, EntityData as DescQuotaEntity, EntryData as DescQuotaEntry,
    ValueData as DescQuotaValue,
};
use rk_security::{OP_ALTER_CONFIGS, OP_DESCRIBE_CONFIGS};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

pub fn handle_describe_client_quotas(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeClientQuotasRequest,
) -> DescribeClientQuotasResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE_CONFIGS) {
        return DescribeClientQuotasResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe client quotas".into()),
            ..Default::default()
        };
    }
    for c in &req.components {
        if !matches!(c.match_type, 0..=2)
            || (c.match_type == 0 && c.r#match.is_none())
            || (c.match_type != 0 && c.r#match.is_some())
        {
            return DescribeClientQuotasResponse {
                throttle_time_ms: 0,
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid client quota filter component".into()),
                entries: None,
                ..Default::default()
            };
        }
    }
    let mut grouped: BTreeMap<(String, Option<String>), Vec<DescQuotaValue>> = BTreeMap::new();
    for q in &meta.client_quotas {
        grouped
            .entry((q.entity_type.clone(), q.entity_name.clone()))
            .or_default()
            .push(DescQuotaValue {
                key: q.key.clone(),
                value: q.value(),
                ..Default::default()
            });
    }
    let entries: Vec<DescQuotaEntry> = grouped
        .into_iter()
        .filter(|((etype, ename), _)| {
            if req.strict && req.components.len() != 1 {
                return false;
            }
            req.components.iter().all(|c| {
                c.entity_type == *etype
                    && match c.match_type {
                        0 => c.r#match == *ename,
                        1 => ename.is_none(),
                        2 => true,
                        _ => false,
                    }
            })
        })
        .map(|((etype, ename), values)| DescQuotaEntry {
            entity: vec![DescQuotaEntity {
                entity_type: etype,
                entity_name: ename,
                ..Default::default()
            }],
            values,
            ..Default::default()
        })
        .collect();
    DescribeClientQuotasResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        entries: Some(entries),
        ..Default::default()
    }
}

pub async fn handle_alter_client_quotas(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterClientQuotasRequest,
) -> AlterClientQuotasResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER_CONFIGS) {
        let entries = req
            .entries
            .into_iter()
            .map(|e| AlterQuotaEntryResp {
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to alter client quotas".into()),
                entity: e
                    .entity
                    .into_iter()
                    .map(|en| AlterQuotaEntity {
                        entity_type: en.entity_type,
                        entity_name: en.entity_name,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return AlterClientQuotasResponse {
            throttle_time_ms: 0,
            entries,
            ..Default::default()
        };
    }
    let mut entries = Vec::with_capacity(req.entries.len());
    for e in req.entries {
        let entity_resp: Vec<AlterQuotaEntity> = e
            .entity
            .iter()
            .map(|en| AlterQuotaEntity {
                entity_type: en.entity_type.clone(),
                entity_name: en.entity_name.clone(),
                ..Default::default()
            })
            .collect();
        let Some(primary) = e.entity.first() else {
            entries.push(AlterQuotaEntryResp {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("quota entity cannot be empty".into()),
                entity: entity_resp,
                ..Default::default()
            });
            continue;
        };
        if !matches!(
            primary.entity_type.as_str(),
            "user" | "client-id" | "ip" | "group"
        ) {
            entries.push(AlterQuotaEntryResp {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some(format!(
                    "unsupported quota entity type '{}'",
                    primary.entity_type
                )),
                entity: entity_resp,
                ..Default::default()
            });
            continue;
        }
        let invalid_op = e.ops.iter().any(|op| {
            op.key.is_empty() || (!op.remove && (!op.value.is_finite() || op.value < 0.0))
        });
        if invalid_op {
            entries.push(AlterQuotaEntryResp {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid client quota operation".into()),
                entity: entity_resp,
                ..Default::default()
            });
            continue;
        }
        let etype = primary.entity_type.clone();
        let ename = primary.entity_name.clone();
        let mut entry_err: Option<(i16, Option<String>)> = None;
        if !req.validate_only {
            for op in e.ops {
                if let Err((code, msg)) = inner
                    .propose_unit(MetadataCommand::AlterClientQuota {
                        entry: ClientQuotaEntry {
                            entity_type: etype.clone(),
                            entity_name: ename.clone(),
                            key: op.key,
                            value_bits: op.value.to_bits(),
                        },
                        remove: op.remove,
                    })
                    .await
                {
                    entry_err = Some((code.code(), Some(msg)));
                    break;
                }
            }
        }
        let (code, msg) = entry_err.unwrap_or((ErrorCode::None.code(), None));
        entries.push(AlterQuotaEntryResp {
            error_code: code,
            error_message: msg,
            entity: entity_resp,
            ..Default::default()
        });
    }
    AlterClientQuotasResponse {
        throttle_time_ms: 0,
        entries,
        ..Default::default()
    }
}
