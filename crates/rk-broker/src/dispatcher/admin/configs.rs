use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_metadata::{ClusterMetadata, MetadataCommand};
use rk_protocol::messages::alter_configs_request::AlterConfigsRequest;
use rk_protocol::messages::alter_configs_response::{
    AlterConfigsResourceResponse, AlterConfigsResponse,
};
use rk_protocol::messages::describe_configs_request::DescribeConfigsRequest;
use rk_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
};
use rk_protocol::messages::incremental_alter_configs_request::IncrementalAlterConfigsRequest;
use rk_protocol::messages::incremental_alter_configs_response::{
    AlterConfigsResourceResponse as IncAlterRes, IncrementalAlterConfigsResponse,
};
use rk_security::{OP_ALTER_CONFIGS, OP_DESCRIBE_CONFIGS};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::{authorize_cluster, authorize_group, authorize_topic};

pub(super) const CONFIG_TYPE_TOPIC: i8 = 2;
pub(super) const CONFIG_TYPE_BROKER: i8 = 4;
pub(super) const CONFIG_TYPE_BROKER_LOGGER: i8 = 8;
pub(super) const CONFIG_TYPE_CLIENT_METRICS: i8 = 16;
pub(super) const CONFIG_TYPE_GROUP: i8 = 32;

pub fn handle_describe_configs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeConfigsRequest,
) -> DescribeConfigsResponse {
    let meta = inner.metadata_cache.load();
    let mut results = Vec::with_capacity(req.resources.len());
    for r in req.resources {
        if let Some(ec) =
            check_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name, false)
        {
            results.push(DescribeConfigsResult {
                error_code: ec.code(),
                error_message: Some("not authorized to describe configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let target_err = validate_config_target(&meta, r.resource_type, &r.resource_name);
        if target_err != ErrorCode::None.code() {
            results.push(DescribeConfigsResult {
                error_code: target_err,
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let mut entries: BTreeMap<String, (String, i8)> = BTreeMap::new();
        match r.resource_type {
            CONFIG_TYPE_TOPIC => {
                if let Some(t) = meta.topics.get(&r.resource_name) {
                    for (k, v) in &t.configs {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            CONFIG_TYPE_BROKER => {
                for (k, v) in &meta.cluster_broker_configs {
                    entries.insert(k.clone(), (v.clone(), 2));
                }
                if !r.resource_name.is_empty()
                    && let Ok(id) = r.resource_name.parse::<i32>()
                    && let Some(map) = meta.broker_configs.get(&id)
                {
                    for (k, v) in map {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            CONFIG_TYPE_CLIENT_METRICS => {
                if let Some(map) = meta.client_metrics_configs.get(&r.resource_name) {
                    for (k, v) in map {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            CONFIG_TYPE_GROUP => {
                if let Some(map) = meta.group_configs.get(&r.resource_name) {
                    for (k, v) in map {
                        entries.insert(k.clone(), (v.clone(), 1));
                    }
                }
            }
            _ => {}
        }
        let configs = entries
            .into_iter()
            .filter(|(k, _)| {
                r.configuration_keys
                    .as_ref()
                    .is_none_or(|keys| keys.iter().any(|wanted| wanted == k))
            })
            .map(|(k, (v, source))| DescribeConfigsResourceResult {
                name: k,
                value: Some(v),
                read_only: false,
                is_default: false,
                config_source: source,
                is_sensitive: false,
                ..Default::default()
            })
            .collect();
        results.push(DescribeConfigsResult {
            error_code: ErrorCode::None.code(),
            resource_type: r.resource_type,
            resource_name: r.resource_name,
            configs,
            ..Default::default()
        });
    }
    DescribeConfigsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub async fn handle_alter_configs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterConfigsRequest,
) -> AlterConfigsResponse {
    let meta = inner.metadata_cache.load();
    let mut responses = Vec::with_capacity(req.resources.len());
    for r in req.resources {
        if let Some(ec) =
            check_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name, true)
        {
            responses.push(AlterConfigsResourceResponse {
                error_code: ec.code(),
                error_message: Some("not authorized to alter configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let target_err = validate_config_target(&meta, r.resource_type, &r.resource_name);
        if target_err != ErrorCode::None.code() {
            responses.push(AlterConfigsResourceResponse {
                error_code: target_err,
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let mut updates = BTreeMap::new();
        for c in r.configs {
            if let Some(v) = c.value {
                updates.insert(c.name, v);
            }
        }
        // Apache Kafka AlterConfigs semantics: full replacement (keys omitted from the request are deleted).
        let existing = existing_configs_for(&meta, r.resource_type, &r.resource_name);
        let deletes: Vec<String> = existing
            .keys()
            .filter(|k| !updates.contains_key(*k))
            .cloned()
            .collect();
        let code = if req.validate_only {
            ErrorCode::None.code()
        } else {
            apply_config_cmd(inner, r.resource_type, &r.resource_name, updates, deletes).await
        };
        responses.push(AlterConfigsResourceResponse {
            error_code: code,
            resource_type: r.resource_type,
            resource_name: r.resource_name,
            ..Default::default()
        });
    }
    AlterConfigsResponse {
        throttle_time_ms: 0,
        responses,
        ..Default::default()
    }
}

pub async fn handle_incremental_alter_configs(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: IncrementalAlterConfigsRequest,
) -> IncrementalAlterConfigsResponse {
    let meta = inner.metadata_cache.load();
    let mut responses = Vec::with_capacity(req.resources.len());
    for r in req.resources {
        if let Some(ec) =
            check_config_auth(inner, conn, &meta, r.resource_type, &r.resource_name, true)
        {
            responses.push(IncAlterRes {
                error_code: ec.code(),
                error_message: Some("not authorized to alter configs".into()),
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let target_err = validate_config_target(&meta, r.resource_type, &r.resource_name);
        if target_err != ErrorCode::None.code() {
            responses.push(IncAlterRes {
                error_code: target_err,
                resource_type: r.resource_type,
                resource_name: r.resource_name,
                ..Default::default()
            });
            continue;
        }
        let mut working = existing_configs_for(&meta, r.resource_type, &r.resource_name);
        let mut updates = BTreeMap::new();
        let mut deletes = Vec::new();
        let mut invalid_op = false;
        for c in r.configs {
            match c.config_operation {
                0 => {
                    // SET
                    if let Some(v) = c.value {
                        working.insert(c.name.clone(), v.clone());
                        updates.insert(c.name, v);
                    } else {
                        invalid_op = true;
                        break;
                    }
                }
                1 => {
                    // DELETE
                    working.remove(&c.name);
                    updates.remove(&c.name);
                    deletes.push(c.name);
                }
                2 => {
                    // APPEND (comma-separated list)
                    let Some(add_raw) = c.value else {
                        invalid_op = true;
                        break;
                    };
                    let mut items: Vec<String> = working
                        .get(&c.name)
                        .map(|cur| {
                            cur.split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    for item in add_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        if !items.iter().any(|x| x == item) {
                            items.push(item.to_string());
                        }
                    }
                    let merged = items.join(",");
                    working.insert(c.name.clone(), merged.clone());
                    updates.insert(c.name, merged);
                }
                3 => {
                    // SUBTRACT (comma-separated list)
                    let Some(rem_raw) = c.value else {
                        invalid_op = true;
                        break;
                    };
                    let to_remove: Vec<&str> = rem_raw
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .collect();
                    let items: Vec<String> = working
                        .get(&c.name)
                        .map(|cur| {
                            cur.split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty() && !to_remove.contains(s))
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    let merged = items.join(",");
                    working.insert(c.name.clone(), merged.clone());
                    updates.insert(c.name, merged);
                }
                _ => {
                    invalid_op = true;
                    break;
                }
            }
        }
        let code = if invalid_op {
            ErrorCode::InvalidRequest.code()
        } else if req.validate_only {
            ErrorCode::None.code()
        } else {
            apply_config_cmd(inner, r.resource_type, &r.resource_name, updates, deletes).await
        };
        responses.push(IncAlterRes {
            error_code: code,
            resource_type: r.resource_type,
            resource_name: r.resource_name,
            ..Default::default()
        });
    }
    IncrementalAlterConfigsResponse {
        throttle_time_ms: 0,
        responses,
        ..Default::default()
    }
}

fn check_config_auth(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
    is_alter: bool,
) -> Option<ErrorCode> {
    let op = if is_alter {
        OP_ALTER_CONFIGS
    } else {
        OP_DESCRIBE_CONFIGS
    };
    match resource_type {
        CONFIG_TYPE_TOPIC => (!authorize_topic(inner, conn, meta, resource_name, op))
            .then_some(ErrorCode::TopicAuthorizationFailed),
        CONFIG_TYPE_GROUP => (!authorize_group(inner, conn, meta, resource_name, op))
            .then_some(ErrorCode::GroupAuthorizationFailed),
        // Broker (4), BrokerLogger (8), ClientMetrics (16), and any unknown config resource type
        // require Cluster-level config permissions so unknown types can never bypass ACL checks.
        _ => (!authorize_cluster(inner, conn, meta, op))
            .then_some(ErrorCode::ClusterAuthorizationFailed),
    }
}

fn existing_configs_for(
    meta: &ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
) -> BTreeMap<String, String> {
    match resource_type {
        CONFIG_TYPE_TOPIC => meta
            .topics
            .get(resource_name)
            .map(|t| t.configs.clone())
            .unwrap_or_default(),
        CONFIG_TYPE_BROKER => {
            if resource_name.is_empty() {
                meta.cluster_broker_configs.clone()
            } else {
                resource_name
                    .parse::<i32>()
                    .ok()
                    .and_then(|id| meta.broker_configs.get(&id))
                    .cloned()
                    .unwrap_or_default()
            }
        }
        CONFIG_TYPE_CLIENT_METRICS => meta
            .client_metrics_configs
            .get(resource_name)
            .cloned()
            .unwrap_or_default(),
        CONFIG_TYPE_GROUP => meta
            .group_configs
            .get(resource_name)
            .cloned()
            .unwrap_or_default(),
        _ => BTreeMap::new(),
    }
}

fn validate_config_target(meta: &ClusterMetadata, resource_type: i8, resource_name: &str) -> i16 {
    match resource_type {
        CONFIG_TYPE_TOPIC => {
            if meta.topics.contains_key(resource_name) {
                ErrorCode::None.code()
            } else {
                ErrorCode::UnknownTopicOrPartition.code()
            }
        }
        CONFIG_TYPE_BROKER => {
            if resource_name.is_empty() || resource_name.parse::<i32>().is_ok() {
                ErrorCode::None.code()
            } else {
                ErrorCode::InvalidRequest.code()
            }
        }
        CONFIG_TYPE_CLIENT_METRICS | CONFIG_TYPE_GROUP => {
            if resource_name.is_empty() {
                ErrorCode::InvalidRequest.code()
            } else {
                ErrorCode::None.code()
            }
        }
        _ => ErrorCode::InvalidRequest.code(),
    }
}

async fn apply_config_cmd(
    inner: &Arc<BrokerInner>,
    resource_type: i8,
    resource_name: &str,
    updates: BTreeMap<String, String>,
    deletes: Vec<String>,
) -> i16 {
    let cmd = match resource_type {
        CONFIG_TYPE_TOPIC => MetadataCommand::UpdateTopicConfigs {
            topic: resource_name.to_string(),
            updates,
            deletes,
        },
        CONFIG_TYPE_BROKER => {
            if resource_name.is_empty() {
                MetadataCommand::UpdateClusterBrokerConfigs { updates, deletes }
            } else {
                let Ok(node_id) = resource_name.parse::<i32>() else {
                    return ErrorCode::InvalidRequest.code();
                };
                MetadataCommand::UpdateBrokerConfigs {
                    node_id,
                    updates,
                    deletes,
                }
            }
        }
        CONFIG_TYPE_CLIENT_METRICS => MetadataCommand::UpdateClientMetricsConfigs {
            resource_name: resource_name.to_string(),
            updates,
            deletes,
        },
        CONFIG_TYPE_GROUP => MetadataCommand::UpdateGroupConfigs {
            group_id: resource_name.to_string(),
            updates,
            deletes,
        },
        _ => return ErrorCode::InvalidRequest.code(),
    };
    match inner.propose_unit(cmd).await {
        Ok(()) => ErrorCode::None.code(),
        Err((code, _)) => code.code(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_config_target_enforces_resource_type_rules() {
        let meta = ClusterMetadata::new("c1");
        assert_eq!(
            validate_config_target(&meta, CONFIG_TYPE_TOPIC, "missing"),
            ErrorCode::UnknownTopicOrPartition.code()
        );
        assert_eq!(
            validate_config_target(&meta, CONFIG_TYPE_BROKER, ""),
            ErrorCode::None.code()
        );
        assert_eq!(
            validate_config_target(&meta, CONFIG_TYPE_BROKER, "1"),
            ErrorCode::None.code()
        );
        assert_eq!(
            validate_config_target(&meta, CONFIG_TYPE_BROKER, "not-a-node"),
            ErrorCode::InvalidRequest.code()
        );
        assert_eq!(
            validate_config_target(&meta, CONFIG_TYPE_GROUP, ""),
            ErrorCode::InvalidRequest.code()
        );
        assert_eq!(
            validate_config_target(&meta, CONFIG_TYPE_GROUP, "cg-1"),
            ErrorCode::None.code()
        );
        assert_eq!(
            validate_config_target(&meta, 99, "x"),
            ErrorCode::InvalidRequest.code()
        );
    }
}
