use std::sync::Arc;

use rk_common::ErrorCode;
use rk_metadata::MetadataCommand;
use rk_protocol::messages::alter_user_scram_credentials_request::AlterUserScramCredentialsRequest;
use rk_protocol::messages::alter_user_scram_credentials_response::{
    AlterUserScramCredentialsResponse, AlterUserScramCredentialsResult,
};
use rk_protocol::messages::describe_user_scram_credentials_request::DescribeUserScramCredentialsRequest;
use rk_protocol::messages::describe_user_scram_credentials_response::{
    CredentialInfo, DescribeUserScramCredentialsResponse, DescribeUserScramCredentialsResult,
};
use rk_security::{OP_ALTER, OP_DESCRIBE, build_scram_credential_from_salted};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;
use crate::dispatcher::helpers::authorize_cluster;

pub fn handle_describe_scram(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: DescribeUserScramCredentialsRequest,
) -> DescribeUserScramCredentialsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_DESCRIBE) {
        return DescribeUserScramCredentialsResponse {
            throttle_time_ms: 0,
            error_code: ErrorCode::ClusterAuthorizationFailed.code(),
            error_message: Some("not authorized to describe SCRAM credentials".into()),
            ..Default::default()
        };
    }
    let users: Vec<String> = match req.users {
        Some(list) if !list.is_empty() => list.into_iter().map(|u| u.name).collect(),
        _ => meta.scram_credentials.keys().cloned().collect(),
    };
    let results = users
        .into_iter()
        .map(|user| match meta.scram_credentials.get(&user) {
            Some(mechs) => DescribeUserScramCredentialsResult {
                user,
                error_code: ErrorCode::None.code(),
                credential_infos: mechs
                    .values()
                    .map(|c| CredentialInfo {
                        mechanism: if c.mechanism == "SCRAM-SHA-512" { 2 } else { 1 },
                        iterations: c.iterations,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            None => DescribeUserScramCredentialsResult {
                user,
                error_code: ErrorCode::ResourceNotFound.code(),
                ..Default::default()
            },
        })
        .collect();
    DescribeUserScramCredentialsResponse {
        throttle_time_ms: 0,
        error_code: ErrorCode::None.code(),
        results,
        ..Default::default()
    }
}

pub async fn handle_alter_scram(
    inner: &Arc<BrokerInner>,
    conn: &ConnectionContext,
    req: AlterUserScramCredentialsRequest,
) -> AlterUserScramCredentialsResponse {
    let meta = inner.metadata_cache.load();
    if !authorize_cluster(inner, conn, &meta, OP_ALTER) {
        let mut results = Vec::new();
        for d in req.deletions {
            results.push(AlterUserScramCredentialsResult {
                user: d.name,
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to alter SCRAM credentials".into()),
                ..Default::default()
            });
        }
        for u in req.upsertions {
            results.push(AlterUserScramCredentialsResult {
                user: u.name,
                error_code: ErrorCode::ClusterAuthorizationFailed.code(),
                error_message: Some("not authorized to alter SCRAM credentials".into()),
                ..Default::default()
            });
        }
        return AlterUserScramCredentialsResponse {
            throttle_time_ms: 0,
            results,
            ..Default::default()
        };
    }
    let mut results = Vec::new();
    for d in req.deletions {
        if d.name.is_empty() {
            results.push(AlterUserScramCredentialsResult {
                user: d.name,
                error_code: ErrorCode::UnacceptableCredential.code(),
                error_message: Some("SCRAM user name cannot be empty".into()),
                ..Default::default()
            });
            continue;
        }
        let mech = match d.mechanism {
            1 => "SCRAM-SHA-256",
            2 => "SCRAM-SHA-512",
            other => {
                results.push(AlterUserScramCredentialsResult {
                    user: d.name,
                    error_code: ErrorCode::UnsupportedSaslMechanism.code(),
                    error_message: Some(format!("unsupported SCRAM mechanism code {other}")),
                    ..Default::default()
                });
                continue;
            }
        };
        let (code, msg) = match inner
            .propose_unit(MetadataCommand::DeleteScram {
                user: d.name.clone(),
                mechanism: mech.to_string(),
            })
            .await
        {
            Ok(()) => (ErrorCode::None.code(), None),
            Err((c, m)) => (c.code(), Some(m)),
        };
        results.push(AlterUserScramCredentialsResult {
            user: d.name,
            error_code: code,
            error_message: msg,
            ..Default::default()
        });
    }
    for u in req.upsertions {
        let (sha512, expected_len) = match u.mechanism {
            1 => (false, 32usize),
            2 => (true, 64usize),
            other => {
                results.push(AlterUserScramCredentialsResult {
                    user: u.name,
                    error_code: ErrorCode::UnsupportedSaslMechanism.code(),
                    error_message: Some(format!("unsupported SCRAM mechanism code {other}")),
                    ..Default::default()
                });
                continue;
            }
        };
        if u.name.is_empty()
            || !(4096..=1_000_000).contains(&u.iterations)
            || u.salt.is_empty()
            || u.salted_password.len() != expected_len
        {
            results.push(AlterUserScramCredentialsResult {
                user: u.name,
                error_code: ErrorCode::UnacceptableCredential.code(),
                error_message: Some(
                    "invalid SCRAM credential (requires non-empty user/salt, iterations in 4096..=1000000, and exact digest length)"
                        .into(),
                ),
                ..Default::default()
            });
            continue;
        }
        let record = build_scram_credential_from_salted(
            &u.salted_password,
            u.salt.to_vec(),
            u.iterations,
            sha512,
        );
        let (code, msg) = match inner
            .propose_unit(MetadataCommand::UpsertScram {
                user: u.name.clone(),
                record,
            })
            .await
        {
            Ok(()) => (ErrorCode::None.code(), None),
            Err((c, m)) => (c.code(), Some(m)),
        };
        results.push(AlterUserScramCredentialsResult {
            user: u.name,
            error_code: code,
            error_message: msg,
            ..Default::default()
        });
    }
    AlterUserScramCredentialsResponse {
        throttle_time_ms: 0,
        results,
        ..Default::default()
    }
}
