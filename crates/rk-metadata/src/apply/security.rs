//! ACL, SCRAM credentials, client quotas, and delegation token metadata handlers.

use rk_common::{ErrorCode, TimestampMs};

use crate::acl::AclFilter;
use crate::command::MetadataApplyResult;
use crate::model::{
    AclBinding, ClientQuotaEntry, ClusterMetadata, DelegationTokenRecord, ScramCredentialRecord,
};

impl ClusterMetadata {
    pub(super) fn apply_create_acl(&mut self, acl: AclBinding) -> MetadataApplyResult {
        if !self.acls.contains(&acl) {
            self.acls.push(acl);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_delete_acls(&mut self, filter: AclFilter) -> MetadataApplyResult {
        let mut removed = Vec::new();
        self.acls.retain(|a| {
            if filter.matches(a) {
                removed.push(a.clone());
                false
            } else {
                true
            }
        });
        MetadataApplyResult::AclsDeleted(removed)
    }

    pub(super) fn apply_upsert_scram(
        &mut self,
        user: String,
        record: ScramCredentialRecord,
    ) -> MetadataApplyResult {
        self.scram_credentials
            .entry(user)
            .or_default()
            .insert(record.mechanism.clone(), record);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_delete_scram(
        &mut self,
        user: String,
        mechanism: String,
    ) -> MetadataApplyResult {
        if let Some(mechs) = self.scram_credentials.get_mut(&user) {
            mechs.remove(&mechanism);
            if mechs.is_empty() {
                self.scram_credentials.remove(&user);
            }
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_alter_client_quota(
        &mut self,
        entry: ClientQuotaEntry,
        remove: bool,
    ) -> MetadataApplyResult {
        self.client_quotas.retain(|q| {
            !(q.entity_type == entry.entity_type
                && q.entity_name == entry.entity_name
                && q.key == entry.key)
        });
        if !remove {
            self.client_quotas.push(entry);
        }
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_create_delegation_token(
        &mut self,
        tok: DelegationTokenRecord,
    ) -> MetadataApplyResult {
        self.delegation_tokens.insert(tok.token_id.clone(), tok);
        MetadataApplyResult::Ok
    }

    pub(super) fn apply_renew_delegation_token(
        &mut self,
        token_id: String,
        new_expiry_ms: TimestampMs,
    ) -> MetadataApplyResult {
        if let Some(tok) = self.delegation_tokens.get_mut(&token_id) {
            tok.expiry_timestamp_ms = new_expiry_ms.min(tok.max_timestamp_ms);
            MetadataApplyResult::Ok
        } else {
            MetadataApplyResult::Error(
                ErrorCode::DelegationTokenNotFound,
                format!("delegation token '{token_id}' not found"),
            )
        }
    }

    pub(super) fn apply_expire_delegation_token(
        &mut self,
        token_id: String,
    ) -> MetadataApplyResult {
        if self.delegation_tokens.remove(&token_id).is_some() {
            MetadataApplyResult::Ok
        } else {
            MetadataApplyResult::Error(
                ErrorCode::DelegationTokenNotFound,
                format!("delegation token '{token_id}' not found"),
            )
        }
    }

    pub(super) fn apply_expire_delegation_tokens(
        &mut self,
        now_ms: TimestampMs,
    ) -> MetadataApplyResult {
        self.delegation_tokens
            .retain(|_, tok| tok.expiry_timestamp_ms > now_ms);
        MetadataApplyResult::Ok
    }
}
