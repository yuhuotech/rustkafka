use std::collections::BTreeMap;
use std::sync::Arc;

use rk_common::ErrorCode;
use rk_metadata::{AclBinding, AclFilter, MetadataApplyResult, MetadataCommand};
use rk_protocol::messages::create_acls_request::CreateAclsRequest;
use rk_protocol::messages::create_acls_response::{AclCreationResult, CreateAclsResponse};
use rk_protocol::messages::delete_acls_request::DeleteAclsRequest;
use rk_protocol::messages::delete_acls_response::{
    DeleteAclsFilterResult, DeleteAclsMatchingAcl, DeleteAclsResponse,
};
use rk_protocol::messages::describe_acls_request::DescribeAclsRequest;
use rk_protocol::messages::describe_acls_response::{
    AclDescription, DescribeAclsResource, DescribeAclsResponse,
};
use rk_security::{OP_ALTER, OP_DESCRIBE};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

fn is_valid_acl_filter(
    resource_type: i8,
    pattern_type: i8,
    operation: i8,
    permission_type: i8,
) -> bool {
    (1..=7).contains(&resource_type)
        && (1..=4).contains(&pattern_type)
        && (1..=13).contains(&operation)
        && (1..=3).contains(&permission_type)
}

fn is_valid_acl_creation(
    resource_type: i8,
    resource_name: &str,
    pattern_type: i8,
    principal: &str,
    host: &str,
    operation: i8,
    permission_type: i8,
) -> bool {
    let valid_principal = principal
        .split_once(':')
        .is_some_and(|(t, n)| !t.is_empty() && !n.is_empty());
    (2..=7).contains(&resource_type)
        && !resource_name.is_empty()
        && matches!(pattern_type, 3 | 4)
        && valid_principal
        && !host.is_empty()
        && (2..=13).contains(&operation)
        && matches!(permission_type, 2 | 3)
}

pub fn handle_describe_acls(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeAclsRequest,
) -> DescribeAclsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE) {
        return DescribeAclsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe ACLs".into()),
            ..Default::default()
        };
    }
    if !is_valid_acl_filter(
        req.resource_type_filter,
        req.pattern_type_filter,
        req.operation,
        req.permission_type,
    ) {
        return DescribeAclsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.code(),
            error_message: Some("invalid ACL filter field value".into()),
            ..Default::default()
        };
    }
    let filter = AclFilter {
        resource_type: req.resource_type_filter,
        resource_name: req.resource_name_filter,
        pattern_type: req.pattern_type_filter,
        principal: req.principal_filter,
        host: req.host_filter,
        operation: req.operation,
        permission_type: req.permission_type,
    };
    let mut grouped: BTreeMap<(i8, String, i8), Vec<AclDescription>> = BTreeMap::new();
    for a in &meta.acls {
        if filter.matches(a) {
            grouped
                .entry((a.resource_type, a.resource_name.clone(), a.pattern_type))
                .or_default()
                .push(AclDescription {
                    principal: a.principal.clone(),
                    host: a.host.clone(),
                    operation: a.operation,
                    permission_type: a.permission_type,
                    ..Default::default()
                });
        }
    }
    let resources = grouped
        .into_iter()
        .map(|((rt, rn, pt), acls)| DescribeAclsResource {
            resource_type: rt,
            resource_name: rn,
            pattern_type: pt,
            acls,
            ..Default::default()
        })
        .collect();
    DescribeAclsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        resources,
        ..Default::default()
    }
}

pub async fn handle_create_acls(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreateAclsRequest,
) -> CreateAclsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        let results = req
            .creations
            .into_iter()
            .map(|_| AclCreationResult {
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to create ACLs".into()),
                ..Default::default()
            })
            .collect();
        return CreateAclsResponse {
            throttle_time_ms: 0,
            results,
            ..Default::default()
        };
    }
    let mut results = Vec::with_capacity(req.creations.len());
    for c in req.creations {
        if !is_valid_acl_creation(
            c.resource_type,
            &c.resource_name,
            c.resource_pattern_type,
            &c.principal,
            &c.host,
            c.operation,
            c.permission_type,
        ) {
            results.push(AclCreationResult {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid ACL creation binding".into()),
                ..Default::default()
            });
            continue;
        }
        let cmd = MetadataCommand::CreateAcl(AclBinding {
            resource_type: c.resource_type,
            resource_name: c.resource_name,
            pattern_type: c.resource_pattern_type,
            principal: c.principal,
            host: c.host,
            operation: c.operation,
            permission_type: c.permission_type,
        });
        let (code, msg) = match inner.propose_unit(cmd).await {
            Ok(()) => (ErrorCode::None.code(), None),
            Err((e, m)) => (e.code(), Some(m)),
        };
        results.push(AclCreationResult {
            error_code: code,
            error_message: msg,
            ..Default::default()
        });
    }
    CreateAclsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}

pub async fn handle_delete_acls(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DeleteAclsRequest,
) -> DeleteAclsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        let filter_results = req
            .filters
            .into_iter()
            .map(|_| DeleteAclsFilterResult {
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to delete ACLs".into()),
                ..Default::default()
            })
            .collect();
        return DeleteAclsResponse {
            throttle_time_ms: 0,
            filter_results,
            ..Default::default()
        };
    }
    let mut filter_results = Vec::with_capacity(req.filters.len());
    for f in req.filters {
        if !is_valid_acl_filter(
            f.resource_type_filter,
            f.pattern_type_filter,
            f.operation,
            f.permission_type,
        ) {
            filter_results.push(DeleteAclsFilterResult {
                error_code: ErrorCode::InvalidRequest.code(),
                error_message: Some("invalid ACL delete filter".into()),
                ..Default::default()
            });
            continue;
        }
        let cmd = MetadataCommand::DeleteAcls {
            filter: AclFilter {
                resource_type: f.resource_type_filter,
                resource_name: f.resource_name_filter,
                pattern_type: f.pattern_type_filter,
                principal: f.principal_filter,
                host: f.host_filter,
                operation: f.operation,
                permission_type: f.permission_type,
            },
        };
        match inner.raft.propose(cmd).await {
            Ok(MetadataApplyResult::AclsDeleted(deleted)) => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: ErrorCode::None.code(),
                    matching_acls: deleted
                        .into_iter()
                        .map(|a| DeleteAclsMatchingAcl {
                            error_code: ErrorCode::None.code(),
                            resource_type: a.resource_type,
                            resource_name: a.resource_name,
                            pattern_type: a.pattern_type,
                            principal: a.principal,
                            host: a.host,
                            operation: a.operation,
                            permission_type: a.permission_type,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                });
            }
            Ok(MetadataApplyResult::Error(code, msg)) => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: code.code(),
                    error_message: Some(msg),
                    ..Default::default()
                });
            }
            Err(e) => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: e.to_error_code().code(),
                    error_message: Some(e.to_string()),
                    ..Default::default()
                });
            }
            _ => {
                filter_results.push(DeleteAclsFilterResult {
                    error_code: ErrorCode::UnknownServerError.code(),
                    error_message: Some("unexpected metadata result deleting ACLs".into()),
                    ..Default::default()
                });
            }
        }
    }
    DeleteAclsResponse {
        throttle_time_ms: 0,
        filter_results,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acl_filter_and_creation_validators_reject_out_of_range_values() {
        assert!(is_valid_acl_filter(1, 1, 1, 1));
        assert!(!is_valid_acl_filter(0, 1, 1, 1));
        assert!(!is_valid_acl_filter(2, 5, 3, 2));

        assert!(is_valid_acl_creation(
            2,
            "orders",
            3,
            "User:alice",
            "*",
            3,
            3
        ));
        assert!(!is_valid_acl_creation(
            1,
            "orders",
            3,
            "User:alice",
            "*",
            3,
            3
        ));
        assert!(!is_valid_acl_creation(2, "", 3, "User:alice", "*", 3, 3));
        assert!(!is_valid_acl_creation(2, "orders", 3, "alice", "*", 3, 3));
        assert!(!is_valid_acl_creation(2, "orders", 3, "User:", "*", 3, 3));
        assert!(!is_valid_acl_creation(
            2,
            "orders",
            3,
            "User:alice",
            "",
            3,
            3
        ));
    }
}
