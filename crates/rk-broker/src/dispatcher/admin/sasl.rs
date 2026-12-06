use std::sync::Arc;

use bytes::Bytes;
use rk_common::ErrorCode;
use rk_config::AuthMode;
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_authenticate_response::SaslAuthenticateResponse;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::messages::sasl_handshake_response::SaslHandshakeResponse;
use rk_security::{SaslMechanism, ScramServerSession, authenticate_plain};

use crate::broker::BrokerInner;
use crate::connection::ConnectionContext;

fn enabled_sasl_mechanisms(inner: &BrokerInner) -> Vec<String> {
    let sec = &inner.config.security;
    if sec.auth == AuthMode::None {
        return Vec::new();
    }
    let meta = inner.metadata_cache.load();
    let mut mechs = Vec::new();
    if sec.auth == AuthMode::Plain || !sec.static_users.is_empty() {
        mechs.push("PLAIN".to_string());
    }
    if sec.auth == AuthMode::Scram || !meta.scram_credentials.is_empty() {
        mechs.push("SCRAM-SHA-256".to_string());
        mechs.push("SCRAM-SHA-512".to_string());
    }
    if sec.auth == AuthMode::Oauth
        || sec.oauth_shared_secret.is_some()
        || sec.oauth_jwks_endpoint_url.is_some()
    {
        mechs.push("OAUTHBEARER".to_string());
    }
    if sec.auth == AuthMode::Gssapi || inner.kerberos_auth.is_some() {
        mechs.push("GSSAPI".to_string());
    }
    mechs
}

pub fn handle_sasl_handshake(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    req: SaslHandshakeRequest,
) -> SaslHandshakeResponse {
    // Reset any partially completed SASL session state before starting a new handshake.
    conn.negotiated_mechanism = None;
    conn.scram_session = None;
    conn.gssapi_session = None;

    let supported = enabled_sasl_mechanisms(inner);
    if !supported.iter().any(|m| m == &req.mechanism) {
        return SaslHandshakeResponse {
            error_code: ErrorCode::UnsupportedSaslMechanism.code(),
            mechanisms: supported,
        };
    }
    match SaslMechanism::parse(&req.mechanism) {
        Ok(mech) => {
            conn.negotiated_mechanism = Some(mech);
            SaslHandshakeResponse {
                error_code: ErrorCode::None.code(),
                mechanisms: supported,
            }
        }
        Err(e) => SaslHandshakeResponse {
            error_code: e.to_error_code().code(),
            mechanisms: supported,
        },
    }
}

pub async fn handle_sasl_authenticate(
    inner: &Arc<BrokerInner>,
    conn: &mut ConnectionContext,
    req: SaslAuthenticateRequest,
) -> SaslAuthenticateResponse {
    let Some(mech) = conn.negotiated_mechanism else {
        conn.close_after_response = true;
        return SaslAuthenticateResponse {
            error_code: ErrorCode::IllegalSaslState.code(),
            error_message: Some("SaslHandshake required before SaslAuthenticate".into()),
            ..Default::default()
        };
    };

    let fail_auth = |conn: &mut ConnectionContext, code: i16, msg: String| {
        conn.negotiated_mechanism = None;
        conn.scram_session = None;
        conn.gssapi_session = None;
        conn.close_after_response = true;
        SaslAuthenticateResponse {
            error_code: code,
            error_message: Some(msg),
            ..Default::default()
        }
    };

    match mech {
        SaslMechanism::Plain => {
            match authenticate_plain(&req.auth_bytes, &inner.config.security.static_users) {
                Ok(principal) => {
                    conn.principal = principal;
                    conn.authenticated = true;
                    conn.negotiated_mechanism = None;
                    conn.session_expiry_ms = None;
                    SaslAuthenticateResponse {
                        error_code: ErrorCode::None.code(),
                        auth_bytes: Bytes::new(),
                        session_lifetime_ms: 0,
                        ..Default::default()
                    }
                }
                Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
            }
        }
        SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
            if let Some(session) = conn.scram_session.take() {
                match session.finish(&req.auth_bytes) {
                    Ok((principal, server_final)) => {
                        conn.principal = principal;
                        conn.authenticated = true;
                        conn.negotiated_mechanism = None;
                        conn.session_expiry_ms = None;
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(server_final),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
                }
            } else {
                let meta = inner.metadata_cache.load();
                match ScramServerSession::start(mech, &req.auth_bytes, |user, m| {
                    meta.scram_credentials
                        .get(user)
                        .and_then(|map| map.get(m))
                        .cloned()
                }) {
                    Ok((session, server_first)) => {
                        conn.scram_session = Some(session);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(server_first),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
                }
            }
        }
        SaslMechanism::OAuthBearer => {
            let now_ms = inner.clock.now_ms();
            match inner
                .jwks_validator
                .authenticate_with_expiry(&req.auth_bytes, now_ms)
                .await
            {
                Ok((principal, exp_ms)) => {
                    conn.principal = principal;
                    conn.authenticated = true;
                    conn.negotiated_mechanism = None;
                    conn.session_expiry_ms = Some(exp_ms);
                    let lifetime_ms = exp_ms.saturating_sub(now_ms).max(0);
                    SaslAuthenticateResponse {
                        error_code: ErrorCode::None.code(),
                        auth_bytes: Bytes::new(),
                        session_lifetime_ms: lifetime_ms,
                        ..Default::default()
                    }
                }
                Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
            }
        }
        SaslMechanism::Gssapi => {
            let Some(krb) = &inner.kerberos_auth else {
                return fail_auth(
                    conn,
                    ErrorCode::SaslAuthenticationFailed.code(),
                    "Kerberos/GSSAPI is not configured (set security.kerberos_keytab_path)".into(),
                );
            };
            if let Some(mut sess) = conn.gssapi_session.take() {
                match krb.continue_session(&mut sess, &req.auth_bytes) {
                    Ok((Some(principal), resp_bytes)) => {
                        let exp_ms = sess.ticket_endtime_ms();
                        let lifetime_ms = exp_ms.saturating_sub(inner.clock.now_ms()).max(0);
                        conn.principal = principal;
                        conn.authenticated = true;
                        conn.negotiated_mechanism = None;
                        conn.session_expiry_ms = Some(exp_ms);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(resp_bytes),
                            session_lifetime_ms: lifetime_ms,
                            ..Default::default()
                        }
                    }
                    Ok((None, challenge)) => {
                        conn.gssapi_session = Some(sess);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(challenge),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
                }
            } else {
                match krb.start_session(&req.auth_bytes, inner.clock.now_ms()) {
                    Ok((sess, challenge)) => {
                        conn.gssapi_session = Some(sess);
                        SaslAuthenticateResponse {
                            error_code: ErrorCode::None.code(),
                            auth_bytes: Bytes::from(challenge),
                            session_lifetime_ms: 0,
                            ..Default::default()
                        }
                    }
                    Err(e) => fail_auth(conn, e.to_error_code().code(), e.to_string()),
                }
            }
        }
    }
}
