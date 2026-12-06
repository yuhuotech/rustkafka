mod http;
mod verify;

use std::fmt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use rk_common::{ErrorCode, RkError, RkResult, TimestampMs};
use rk_config::SecurityConfig;
use serde::Deserialize;
use sha2::Sha256;
use subtle::ConstantTimeEq;

use self::http::{build_jwks_tls_config, http_get_json};
pub use self::verify::{encode_rsa_public_key_der, verify_jwk_signature};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Deserialize)]
pub struct JwkSet {
    pub keys: Vec<JwkKey>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct JwkKey {
    pub kty: String,
    #[serde(default)]
    pub kid: Option<String>,
    #[serde(default)]
    pub alg: Option<String>,
    #[serde(rename = "use", default)]
    pub key_use: Option<String>,
    // RSA fields (base64url big-endian unsigned)
    #[serde(default)]
    pub n: Option<String>,
    #[serde(default)]
    pub e: Option<String>,
    // EC / OKP fields
    #[serde(default)]
    pub crv: Option<String>,
    #[serde(default)]
    pub x: Option<String>,
    #[serde(default)]
    pub y: Option<String>,
}

#[derive(Debug, Default)]
struct JwksCache {
    keys: Vec<JwkKey>,
    last_refresh_ms: TimestampMs,
}

/// Asynchronous RFC 7628 OAUTHBEARER validator supporting HS256 shared secrets and
/// remote OIDC JWKS asymmetric verification (RS256/RS384/RS512, ES256/ES384, EdDSA)
/// with automatic single-flight cache refresh & zero-downtime key rotation on unknown `kid`.
pub struct JwksValidator {
    shared_secret: Option<String>,
    endpoint_url: Option<String>,
    tls_config: Option<Arc<rustls::ClientConfig>>,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
    refresh_interval_ms: i64,
    min_force_refresh_gap_ms: i64,
    cache: RwLock<JwksCache>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl fmt::Debug for JwksValidator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JwksValidator")
            .field(
                "shared_secret",
                &self.shared_secret.as_ref().map(|_| "[REDACTED]"),
            )
            .field("endpoint_url", &self.endpoint_url)
            .field("expected_issuer", &self.expected_issuer)
            .field("expected_audience", &self.expected_audience)
            .field("refresh_interval_ms", &self.refresh_interval_ms)
            .field("cached_keys", &self.cached_key_count())
            .finish()
    }
}

impl JwksValidator {
    pub fn from_security_config(cfg: &SecurityConfig) -> Self {
        let tls_config = cfg
            .oauth_jwks_endpoint_url
            .as_deref()
            .filter(|u| u.starts_with("https://"))
            .map(|_| build_jwks_tls_config(cfg.ca_cert_path.as_deref()));
        Self {
            shared_secret: cfg.oauth_shared_secret.clone(),
            endpoint_url: cfg.oauth_jwks_endpoint_url.clone(),
            tls_config,
            expected_issuer: cfg.oauth_expected_issuer.clone(),
            expected_audience: cfg.oauth_expected_audience.clone(),
            refresh_interval_ms: (cfg.oauth_jwks_refresh_secs.max(1) as i64) * 1000,
            min_force_refresh_gap_ms: 250,
            cache: RwLock::new(JwksCache::default()),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn with_static_keys(
        keys: Vec<JwkKey>,
        expected_issuer: Option<String>,
        expected_audience: Option<String>,
    ) -> Self {
        Self {
            shared_secret: None,
            endpoint_url: None,
            tls_config: None,
            expected_issuer,
            expected_audience,
            refresh_interval_ms: 300_000,
            min_force_refresh_gap_ms: 250,
            cache: RwLock::new(JwksCache {
                keys,
                last_refresh_ms: i64::MAX / 2,
            }),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn cached_key_count(&self) -> usize {
        self.cache.read().keys.len()
    }

    /// Fetches the remote JWKS JSON over HTTP or HTTPS under a single-flight lock and updates the local key cache.
    pub async fn refresh_from_endpoint(&self, now_ms: TimestampMs) -> RkResult<usize> {
        let Some(url) = &self.endpoint_url else {
            return Ok(self.cache.read().keys.len());
        };
        let _guard = self.refresh_lock.lock().await;
        // Double-check if a peer task already refreshed the cache while we waited on the lock.
        {
            let cache = self.cache.read();
            if !cache.keys.is_empty()
                && now_ms.saturating_sub(cache.last_refresh_ms) < self.min_force_refresh_gap_ms
            {
                return Ok(cache.keys.len());
            }
        }
        let body = http_get_json(url, self.tls_config.clone()).await?;
        let jwks: JwkSet = serde_json::from_slice(&body).map_err(|e| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                format!("invalid JWKS JSON from {url}: {e}"),
            )
        })?;
        let count = jwks.keys.len();
        let mut cache = self.cache.write();
        cache.keys = jwks.keys;
        cache.last_refresh_ms = now_ms;
        Ok(count)
    }

    /// Authenticates an RFC 7628 OAUTHBEARER client frame (`n,,\x01auth=Bearer <jwt>\x01\x01`).
    pub async fn authenticate(&self, payload: &[u8], now_ms: TimestampMs) -> RkResult<String> {
        let (principal, _) = self.authenticate_with_expiry(payload, now_ms).await?;
        Ok(principal)
    }

    /// Authenticates an RFC 7628 OAUTHBEARER frame and returns `(principal, exp_ms)` so the
    /// broker can enforce KIP-368 session expiration.
    pub async fn authenticate_with_expiry(
        &self,
        payload: &[u8],
        now_ms: TimestampMs,
    ) -> RkResult<(String, i64)> {
        let token = extract_bearer_token(payload)?;
        let segments: Vec<&str> = token.split('.').collect();
        if segments.len() != 3 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "malformed JWT token",
            ));
        }
        let header_raw = B64URL.decode(segments[0]).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid JWT header")
        })?;
        let header: serde_json::Value = serde_json::from_slice(&header_raw).map_err(|_| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "invalid JWT header JSON",
            )
        })?;
        // Strictly require an explicit, allowlisted `alg` header (no silent HS256 fallback, no "none").
        let alg = header.get("alg").and_then(|v| v.as_str()).ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "JWT header missing alg",
            )
        })?;
        if !matches!(
            alg,
            "HS256" | "RS256" | "RS384" | "RS512" | "ES256" | "ES384" | "EdDSA"
        ) {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                format!("unsupported or disallowed JWT alg '{alg}'"),
            ));
        }
        let kid = header.get("kid").and_then(|v| v.as_str());

        let signing_input = format!("{}.{}", segments[0], segments[1]);
        let sig = B64URL.decode(segments[2]).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid JWT signature")
        })?;

        if alg == "HS256" {
            let secret = self.shared_secret.as_deref().ok_or_else(|| {
                RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    "HS256 OAUTHBEARER secret not configured",
                )
            })?;
            let mut mac =
                HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key");
            mac.update(signing_input.as_bytes());
            let expected = mac.finalize().into_bytes();
            if sig.len() != expected.len() || sig.ct_eq(expected.as_slice()).unwrap_u8() != 1 {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    "JWT HS256 signature mismatch",
                ));
            }
        } else {
            self.verify_asymmetric_with_rotation(alg, kid, signing_input.as_bytes(), &sig, now_ms)
                .await?;
        }

        // Parse & validate standard OIDC JWT claims (RFC 7519 NumericDate supports int & float)
        let claims_raw = B64URL.decode(segments[1]).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid JWT payload")
        })?;
        let claims: serde_json::Value = serde_json::from_slice(&claims_raw).map_err(|_| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "invalid JWT claims JSON",
            )
        })?;
        let now_secs = now_ms / 1000;
        let exp = claims
            .get("exp")
            .and_then(parse_numeric_date)
            .ok_or_else(|| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "JWT missing exp claim")
            })?;
        if now_secs >= exp {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "JWT token expired",
            ));
        }
        if let Some(nbf) = claims.get("nbf").and_then(parse_numeric_date)
            && now_secs < nbf
        {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "JWT token not yet valid (nbf)",
            ));
        }
        if let Some(expected_iss) = &self.expected_issuer {
            let actual_iss = claims.get("iss").and_then(|v| v.as_str()).unwrap_or("");
            if actual_iss != expected_iss {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    format!("JWT issuer mismatch: expected '{expected_iss}', got '{actual_iss}'"),
                ));
            }
        }
        if let Some(expected_aud) = &self.expected_audience {
            let aud_ok = match claims.get("aud") {
                Some(serde_json::Value::String(s)) => s == expected_aud,
                Some(serde_json::Value::Array(arr)) => arr
                    .iter()
                    .any(|v| v.as_str() == Some(expected_aud.as_str())),
                _ => false,
            };
            if !aud_ok {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    format!("JWT audience mismatch: expected '{expected_aud}'"),
                ));
            }
        }
        let sub = claims
            .get("sub")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "JWT missing sub claim")
            })?;
        Ok((format!("User:{sub}"), exp.saturating_mul(1000)))
    }

    async fn verify_asymmetric_with_rotation(
        &self,
        alg: &str,
        kid: Option<&str>,
        signing_input: &[u8],
        sig: &[u8],
        now_ms: TimestampMs,
    ) -> RkResult<()> {
        let (needs_initial_or_stale_refresh, last_refresh_ms) = {
            let cache = self.cache.read();
            let stale = cache.keys.is_empty()
                || (now_ms.saturating_sub(cache.last_refresh_ms) >= self.refresh_interval_ms);
            (stale, cache.last_refresh_ms)
        };

        let mut refreshed_this_call = false;
        let mut initial_refresh_err: Option<RkError> = None;
        if needs_initial_or_stale_refresh && self.endpoint_url.is_some() {
            refreshed_this_call = true;
            if let Err(err) = self.refresh_from_endpoint(now_ms).await {
                initial_refresh_err = Some(err);
            }
        }

        if self.try_verify_cached(alg, kid, signing_input, sig) {
            return Ok(());
        }

        // On unknown kid or key rotation, perform a rate-limited on-demand JWKS refresh only if
        // we did not already attempt a refresh in this call.
        if !refreshed_this_call
            && self.endpoint_url.is_some()
            && now_ms.saturating_sub(last_refresh_ms) >= self.min_force_refresh_gap_ms
        {
            self.refresh_from_endpoint(now_ms).await?;
            if self.try_verify_cached(alg, kid, signing_input, sig) {
                return Ok(());
            }
        }

        if let Some(err) = initial_refresh_err {
            return Err(err);
        }

        Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!("JWT {alg} verification failed (no matching valid JWKS key for kid={kid:?})"),
        ))
    }

    fn try_verify_cached(
        &self,
        alg: &str,
        kid: Option<&str>,
        signing_input: &[u8],
        sig: &[u8],
    ) -> bool {
        let candidates: Vec<JwkKey> = {
            let cache = self.cache.read();
            cache
                .keys
                .iter()
                .filter(|k| {
                    if let Some(use_val) = &k.key_use
                        && use_val != "sig"
                    {
                        return false;
                    }
                    if let Some(key_alg) = k.alg.as_deref()
                        && key_alg != alg
                    {
                        return false;
                    }
                    kid.is_none_or(|req_kid| k.kid.as_deref() == Some(req_kid))
                })
                .cloned()
                .collect()
        };

        candidates
            .iter()
            .any(|key| verify_jwk_signature(key, alg, signing_input, sig).is_ok())
    }
}

pub(crate) fn extract_bearer_token(payload: &[u8]) -> RkResult<&str> {
    let text = std::str::from_utf8(payload).map_err(|_| {
        RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid OAUTHBEARER UTF-8",
        )
    })?;
    text.split('\x01')
        .find_map(|part| part.strip_prefix("auth=Bearer "))
        .ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "missing OAUTHBEARER Bearer token",
            )
        })
}

pub(crate) fn parse_numeric_date(val: &serde_json::Value) -> Option<i64> {
    val.as_i64().or_else(|| {
        val.as_f64()
            .filter(|f| f.is_finite())
            .map(|f| f.floor() as i64)
    })
}
