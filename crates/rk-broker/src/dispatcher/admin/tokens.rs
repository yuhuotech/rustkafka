use std::sync::Arc;

use bytes::Bytes;
use rand::RngCore;
use rk_common::ErrorCode;
use rk_metadata::{ClusterMetadata, DelegationTokenRecord, MetadataCommand};
use rk_protocol::messages::create_delegation_token_request::CreateDelegationTokenRequest;
use rk_protocol::messages::create_delegation_token_response::CreateDelegationTokenResponse;
use rk_protocol::messages::describe_delegation_token_request::DescribeDelegationTokenRequest;
use rk_protocol::messages::describe_delegation_token_response::{
    DescribeDelegationTokenResponse, DescribedDelegationToken, DescribedDelegationTokenRenewer,
};
use rk_protocol::messages::expire_delegation_token_request::ExpireDelegationTokenRequest;
use rk_protocol::messages::expire_delegation_token_response::ExpireDelegationTokenResponse;
use rk_protocol::messages::renew_delegation_token_request::RenewDelegationTokenRequest;
use rk_protocol::messages::renew_delegation_token_response::RenewDelegationTokenResponse;
use rk_security::{OP_ALTER, OP_DESCRIBE, constant_time_token_eq};
use uuid::Uuid;

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

fn is_token_owner_or_renewer(tok: &DelegationTokenRecord, principal: &str) -> bool {
    let is_owner =
        format!("{}:{}", tok.owner_principal_type, tok.owner_principal_name) == principal;
    let is_renewer = tok
        .renewers
        .iter()
        .any(|(pt, pn)| format!("{pt}:{pn}") == principal);
    is_owner || is_renewer
}

fn find_and_authorize_token<'a>(
    inner: &BrokerInner,
    conn: &ConnectionContext,
    meta: &'a ClusterMetadata,
    hmac: &[u8],
) -> Result<&'a DelegationTokenRecord, ErrorCode> {
    let tok = meta
        .delegation_tokens
        .values()
        .find(|t| constant_time_token_eq(&t.hmac, hmac))
        .ok_or(ErrorCode::DelegationTokenNotFound)?;
    if !is_token_owner_or_renewer(tok, &conn.principal)
        && !authorize_cluster(inner, conn, meta, OP_ALTER)
    {
        return Err(ErrorCode::DelegationTokenAuthorizationFailed);
    }
    Ok(tok)
}

pub async fn handle_create_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: CreateDelegationTokenRequest,
) -> CreateDelegationTokenResponse {
    if inner.config.security.acl_enabled && conn.principal == "User:ANONYMOUS" {
        return CreateDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenAuthorizationFailed.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
    }
    let now_ms = inner.clock.now_ms();
    let max_life = if req.max_lifetime_ms == -1 {
        7 * 86_400_000
    } else if req.max_lifetime_ms > 0 {
        req.max_lifetime_ms
    } else {
        return CreateDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let Some(max_ts) = now_ms.checked_add(max_life) else {
        return CreateDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let token_id = Uuid::new_v4().to_string();
    let mut hmac_bytes = vec![0u8; 32];
    rand::thread_rng().fill_bytes(&mut hmac_bytes);

    let owner_type = req
        .owner_principal_type
        .unwrap_or_else(|| "User".to_string());
    let owner_name = req.owner_principal_name.unwrap_or_else(|| {
        conn.principal
            .strip_prefix("User:")
            .unwrap_or(&conn.principal)
            .to_string()
    });
    let requested_owner = format!("{owner_type}:{owner_name}");
    if requested_owner != conn.principal {
        let meta = inner.metadata_cache.load();
        if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
            return CreateDelegationTokenResponse {
                error_code: ErrorCode::DelegationTokenAuthorizationFailed.code(),
                throttle_time_ms: 0,
                ..Default::default()
            };
        }
    }

    let (req_type, req_name) = conn
        .principal
        .split_once(':')
        .map(|(t, n)| (t.to_string(), n.to_string()))
        .unwrap_or_else(|| ("User".to_string(), conn.principal.clone()));

    let record = DelegationTokenRecord {
        token_id: token_id.clone(),
        owner_principal_type: owner_type.clone(),
        owner_principal_name: owner_name.clone(),
        requester_principal_type: Some(req_type.clone()),
        requester_principal_name: Some(req_name.clone()),
        renewers: req
            .renewers
            .into_iter()
            .map(|r| (r.principal_type, r.principal_name))
            .collect(),
        issue_timestamp_ms: now_ms,
        expiry_timestamp_ms: max_ts,
        max_timestamp_ms: max_ts,
        hmac: hmac_bytes.clone(),
    };
    if let Err((code, _)) = inner
        .propose_unit(MetadataCommand::CreateDelegationToken(record))
        .await
    {
        return CreateDelegationTokenResponse {
            error_code: code.code(),
            throttle_time_ms: 0,
            ..Default::default()
        };
    }

    CreateDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        principal_type: owner_type,
        principal_name: owner_name,
        token_requester_principal_type: req_type,
        token_requester_principal_name: req_name,
        issue_timestamp_ms: now_ms,
        expiry_timestamp_ms: max_ts,
        max_timestamp_ms: max_ts,
        token_id,
        hmac: Bytes::from(hmac_bytes),
        throttle_time_ms: 0,
        ..Default::default()
    }
}

pub async fn handle_renew_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: RenewDelegationTokenRequest,
) -> RenewDelegationTokenResponse {
    let meta = inner.metadata_cache.load();
    let tok = match find_and_authorize_token(inner, conn, &meta, req.hmac.as_ref()) {
        Ok(tok) => tok,
        Err(ec) => {
            return RenewDelegationTokenResponse {
                error_code: ec.code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            };
        }
    };
    let now_ms = inner.clock.now_ms();
    if tok.expiry_timestamp_ms <= now_ms {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::DelegationTokenExpired.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    }
    let renew_period = if req.renew_period_ms == -1 {
        86_400_000
    } else if req.renew_period_ms > 0 {
        req.renew_period_ms
    } else {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let Some(candidate) = now_ms.checked_add(renew_period) else {
        return RenewDelegationTokenResponse {
            error_code: ErrorCode::InvalidRequest.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        };
    };
    let new_exp = candidate.min(tok.max_timestamp_ms);
    match inner
        .propose_unit(MetadataCommand::RenewDelegationToken {
            token_id: tok.token_id.clone(),
            new_expiry_ms: new_exp,
        })
        .await
    {
        Ok(()) => RenewDelegationTokenResponse {
            error_code: ErrorCode::None.code(),
            expiry_timestamp_ms: new_exp,
            throttle_time_ms: 0,
            ..Default::default()
        },
        Err((code, _)) => RenewDelegationTokenResponse {
            error_code: code.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        },
    }
}

pub async fn handle_expire_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: ExpireDelegationTokenRequest,
) -> ExpireDelegationTokenResponse {
    let meta = inner.metadata_cache.load();
    let tok = match find_and_authorize_token(inner, conn, &meta, req.hmac.as_ref()) {
        Ok(tok) => tok,
        Err(ec) => {
            return ExpireDelegationTokenResponse {
                error_code: ec.code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            };
        }
    };
    let now_ms = inner.clock.now_ms();
    let (cmd, target_exp) = if req.expiry_time_period_ms <= 0 {
        (
            MetadataCommand::ExpireDelegationToken {
                token_id: tok.token_id.clone(),
            },
            now_ms,
        )
    } else {
        let Some(candidate) = now_ms.checked_add(req.expiry_time_period_ms) else {
            return ExpireDelegationTokenResponse {
                error_code: ErrorCode::InvalidRequest.code(),
                expiry_timestamp_ms: -1,
                throttle_time_ms: 0,
                ..Default::default()
            };
        };
        let new_exp = candidate.min(tok.expiry_timestamp_ms);
        (
            MetadataCommand::RenewDelegationToken {
                token_id: tok.token_id.clone(),
                new_expiry_ms: new_exp,
            },
            new_exp,
        )
    };
    match inner.propose_unit(cmd).await {
        Ok(()) => ExpireDelegationTokenResponse {
            error_code: ErrorCode::None.code(),
            expiry_timestamp_ms: target_exp,
            throttle_time_ms: 0,
            ..Default::default()
        },
        Err((code, _)) => ExpireDelegationTokenResponse {
            error_code: code.code(),
            expiry_timestamp_ms: -1,
            throttle_time_ms: 0,
            ..Default::default()
        },
    }
}

pub fn handle_describe_delegation_token(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeDelegationTokenRequest,
) -> DescribeDelegationTokenResponse {
    let meta = inner.metadata_cache.load();
    let cluster_desc_ok = authorize_cluster(inner, conn, &meta, OP_DESCRIBE);
    let tokens = meta
        .delegation_tokens
        .values()
        .filter(|t| {
            (cluster_desc_ok || is_token_owner_or_renewer(t, &conn.principal))
                && req.owners.as_ref().is_none_or(|owners| {
                    owners.is_empty()
                        || owners.iter().any(|o| {
                            o.principal_type == t.owner_principal_type
                                && o.principal_name == t.owner_principal_name
                        })
                })
        })
        .map(|t| DescribedDelegationToken {
            principal_type: t.owner_principal_type.clone(),
            principal_name: t.owner_principal_name.clone(),
            token_requester_principal_type: t
                .requester_principal_type
                .clone()
                .unwrap_or_else(|| t.owner_principal_type.clone()),
            token_requester_principal_name: t
                .requester_principal_name
                .clone()
                .unwrap_or_else(|| t.owner_principal_name.clone()),
            issue_timestamp: t.issue_timestamp_ms,
            expiry_timestamp: t.expiry_timestamp_ms,
            max_timestamp: t.max_timestamp_ms,
            token_id: t.token_id.clone(),
            hmac: Bytes::from(t.hmac.clone()),
            renewers: t
                .renewers
                .iter()
                .map(|(pt, pn)| DescribedDelegationTokenRenewer {
                    principal_type: pt.clone(),
                    principal_name: pn.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect();
    DescribeDelegationTokenResponse {
        error_code: ErrorCode::None.code(),
        tokens,
        throttle_time_ms: 0,
        ..Default::default()
    }
}
