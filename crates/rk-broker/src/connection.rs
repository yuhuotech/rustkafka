use rk_security::{GssapiServerSession, SaslMechanism, ScramServerSession};

/// Per-TCP-connection authentication, identity, session lifetime, and KIP-219 throttle state.
#[derive(Debug)]
pub struct ConnectionContext {
    pub peer_host: String,
    pub principal: String,
    pub authenticated: bool,
    pub negotiated_mechanism: Option<SaslMechanism>,
    pub scram_session: Option<ScramServerSession>,
    pub gssapi_session: Option<GssapiServerSession>,
    /// Optional absolute UTC epoch millis when the SASL session (OIDC JWT `exp` / Kerberos `endtime`) expires.
    pub session_expiry_ms: Option<i64>,
    /// Set to `true` after `SaslAuthenticationFailed` so the connection loop closes the socket immediately.
    pub close_after_response: bool,
    /// KIP-219 channel mute duration (ms) applied after writing the current response.
    pub pending_throttle_ms: i32,
}

impl ConnectionContext {
    pub fn new(peer_host: String, require_auth: bool) -> Self {
        Self::with_tls_principal(peer_host, require_auth, None)
    }

    pub fn with_tls_principal(
        peer_host: String,
        require_auth: bool,
        tls_principal: Option<String>,
    ) -> Self {
        let principal = tls_principal.unwrap_or_else(|| "User:ANONYMOUS".to_string());
        Self {
            peer_host,
            principal,
            authenticated: !require_auth,
            negotiated_mechanism: None,
            scram_session: None,
            gssapi_session: None,
            session_expiry_ms: None,
            close_after_response: false,
            pending_throttle_ms: 0,
        }
    }

    /// Returns `true` if this connection had an authenticated session with an expiration time that has elapsed.
    pub fn is_session_expired(&self, now_ms: i64) -> bool {
        self.session_expiry_ms
            .is_some_and(|exp| exp > 0 && now_ms >= exp)
    }
}
