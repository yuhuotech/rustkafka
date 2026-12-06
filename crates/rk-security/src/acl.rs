use std::collections::HashSet;
use std::net::IpAddr;

use rk_metadata::AclBinding;

pub const RESOURCE_TOPIC: i8 = 2;
pub const RESOURCE_GROUP: i8 = 3;
pub const RESOURCE_CLUSTER: i8 = 4;
pub const RESOURCE_TRANSACTIONAL_ID: i8 = 5;

pub const PATTERN_LITERAL: i8 = 3;
pub const PATTERN_PREFIXED: i8 = 4;

pub const OP_ALL: i8 = 2;
pub const OP_READ: i8 = 3;
pub const OP_WRITE: i8 = 4;
pub const OP_CREATE: i8 = 5;
pub const OP_DELETE: i8 = 6;
pub const OP_ALTER: i8 = 7;
pub const OP_DESCRIBE: i8 = 8;
pub const OP_CLUSTER_ACTION: i8 = 9;
pub const OP_DESCRIBE_CONFIGS: i8 = 10;
pub const OP_ALTER_CONFIGS: i8 = 11;
pub const OP_IDEMPOTENT_WRITE: i8 = 12;

pub const PERM_DENY: i8 = 2;
pub const PERM_ALLOW: i8 = 3;

/// Apache Kafka StandardAuthorizer-compatible ACL evaluator (DENY takes precedence over ALLOW).
#[derive(Debug, Clone)]
pub struct Authorizer {
    enabled: bool,
    super_users: HashSet<String>,
}

impl Authorizer {
    pub fn new(enabled: bool, super_users: Vec<String>) -> Self {
        Self {
            enabled,
            super_users: super_users.into_iter().collect(),
        }
    }

    pub fn is_allowed(
        &self,
        principal: &str,
        host: &str,
        resource_type: i8,
        resource_name: &str,
        operation: i8,
        acls: &[AclBinding],
    ) -> bool {
        if !self.enabled || self.super_users.contains(principal) {
            return true;
        }
        let mut allowed = false;
        for acl in acls {
            if acl.resource_type != resource_type {
                continue;
            }
            if !resource_matches(acl.pattern_type, &acl.resource_name, resource_name) {
                continue;
            }
            if acl.principal != "*" && acl.principal != "User:*" && acl.principal != principal {
                continue;
            }
            if acl.host != "*" && !hosts_match(&acl.host, host) {
                continue;
            }
            if acl.operation != OP_ALL && acl.operation != operation {
                continue;
            }
            if acl.permission_type == PERM_DENY {
                return false;
            }
            if acl.permission_type == PERM_ALLOW {
                allowed = true;
            }
        }
        allowed
    }
}

fn resource_matches(pattern_type: i8, acl_name: &str, target: &str) -> bool {
    match pattern_type {
        PATTERN_LITERAL => acl_name == "*" || acl_name == target,
        PATTERN_PREFIXED => target.starts_with(acl_name),
        _ => false,
    }
}

/// Compares ACL host rules against peer host with canonical IPv4-mapped IPv6 normalization
/// so `::ffff:10.0.0.1` cannot bypass a DENY rule on `10.0.0.1` (and vice versa).
fn hosts_match(acl_host: &str, peer_host: &str) -> bool {
    if acl_host == peer_host {
        return true;
    }
    if let (Ok(a), Ok(b)) = (acl_host.parse::<IpAddr>(), peer_host.parse::<IpAddr>()) {
        return a.to_canonical() == b.to_canonical();
    }
    false
}
