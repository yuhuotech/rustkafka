use rk_security::{GssapiServerSession, SaslMechanism, ScramServerSession};

/// Per-TCP-connection authentication and identity state.
#[derive(Debug)]
pub struct ConnectionContext {
    pub peer_host: String,
    pub principal: String,
    pub authenticated: bool,
    pub negotiated_mechanism: Option<SaslMechanism>,
    pub scram_session: Option<ScramServerSession>,
    pub gssapi_session: Option<GssapiServerSession>,
}

impl ConnectionContext {
    pub fn new(peer_host: String, require_auth: bool) -> Self {
        Self {
            peer_host,
            principal: "User:ANONYMOUS".to_string(),
            authenticated: !require_auth,
            negotiated_mechanism: None,
            scram_session: None,
            gssapi_session: None,
        }
    }
}
