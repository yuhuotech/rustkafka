//! Kafka KIP-290 ACL filter matching logic and wire code constants.

use serde::{Deserialize, Serialize};

use crate::model::AclBinding;

pub const ACL_RESOURCE_ANY: i8 = 1;
pub const ACL_PATTERN_ANY: i8 = 1;
pub const ACL_PATTERN_MATCH: i8 = 2;
pub const ACL_PATTERN_LITERAL: i8 = 3;
pub const ACL_PATTERN_PREFIXED: i8 = 4;
pub const ACL_OPERATION_ANY: i8 = 1;
pub const ACL_PERMISSION_ANY: i8 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclFilter {
    pub resource_type: i8,
    pub resource_name: Option<String>,
    pub pattern_type: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission_type: i8,
}

impl AclFilter {
    /// Evaluates Apache Kafka KIP-290 `AclBindingFilter.matches(AclBinding)`.
    /// PatternType codes: 0=UNKNOWN, 1=ANY, 2=MATCH, 3=LITERAL, 4=PREFIXED.
    pub fn matches(&self, a: &AclBinding) -> bool {
        if self.resource_type != ACL_RESOURCE_ANY && a.resource_type != self.resource_type {
            return false;
        }
        let pattern_matches = match self.pattern_type {
            ACL_PATTERN_ANY => self
                .resource_name
                .as_ref()
                .is_none_or(|n| &a.resource_name == n),
            ACL_PATTERN_MATCH => match self.resource_name.as_deref() {
                None => true,
                Some(target) => match a.pattern_type {
                    ACL_PATTERN_LITERAL => a.resource_name == "*" || a.resource_name == target,
                    ACL_PATTERN_PREFIXED => target.starts_with(&a.resource_name),
                    _ => false,
                },
            },
            ACL_PATTERN_LITERAL | ACL_PATTERN_PREFIXED => {
                a.pattern_type == self.pattern_type
                    && self
                        .resource_name
                        .as_ref()
                        .is_none_or(|n| &a.resource_name == n)
            }
            _ => false,
        };
        if !pattern_matches {
            return false;
        }
        self.principal.as_ref().is_none_or(|p| &a.principal == p)
            && self.host.as_ref().is_none_or(|h| &a.host == h)
            && (self.operation == ACL_OPERATION_ANY || a.operation == self.operation)
            && (self.permission_type == ACL_PERMISSION_ANY
                || a.permission_type == self.permission_type)
    }
}
