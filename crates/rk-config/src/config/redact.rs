//! Single-source-of-truth credential and URL userinfo redaction for safe config display.

use super::schema::Config;

const REDACTED: &str = "***";

/// Masks any `user:pass@` userinfo segment embedded in a URL authority while preserving scheme,
/// host, port, and path.
pub fn redact_url_userinfo(url: &str) -> String {
    if let Some((scheme, rest)) = url.split_once("://") {
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some((_, host_part)) = authority.rsplit_once('@') {
            return format!(
                "{scheme}://{REDACTED}@{host_part}{}",
                &rest[authority_end..]
            );
        }
    }
    url.to_string()
}

fn redact_opt(field: &mut Option<String>) {
    if field.is_some() {
        *field = Some(REDACTED.to_string());
    }
}

impl Config {
    /// Returns a cloned copy of this configuration with all secrets, passwords, tokens,
    /// and embedded URL credentials masked for safe display in CLI output or Web Console APIs.
    pub fn redacted(&self) -> Self {
        let mut cfg = self.clone();
        for v in cfg.security.static_users.values_mut() {
            *v = REDACTED.to_string();
        }
        redact_opt(&mut cfg.security.oauth_shared_secret);
        if let Some(ref url) = cfg.security.oauth_jwks_endpoint_url {
            cfg.security.oauth_jwks_endpoint_url = Some(redact_url_userinfo(url));
        }
        redact_opt(&mut cfg.security.admin_http_token);
        redact_opt(&mut cfg.security.inter_broker_password);
        redact_opt(&mut cfg.security.cluster_auth_token);
        redact_opt(&mut cfg.tiered_storage.s3_access_key);
        redact_opt(&mut cfg.tiered_storage.s3_secret_key);
        if let Some(ref ep) = cfg.tiered_storage.s3_endpoint {
            cfg.tiered_storage.s3_endpoint = Some(redact_url_userinfo(ep));
        }
        cfg
    }
}
