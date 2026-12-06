use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::signature::{
    ECDSA_P256_SHA256_FIXED, ECDSA_P384_SHA384_FIXED, ED25519, RSA_PKCS1_2048_8192_SHA256,
    RSA_PKCS1_2048_8192_SHA384, RSA_PKCS1_2048_8192_SHA512, UnparsedPublicKey,
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use rk_common::{ErrorCode, RkError, RkResult, TimestampMs};
use rk_config::SecurityConfig;
use serde::Deserialize;
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::tls::resolve_tls_server_name;

type HmacSha256 = Hmac<Sha256>;
const MAX_JWKS_RESPONSE_BYTES: usize = 1024 * 1024; // 1 MiB cap for remote JWKS HTTP responses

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
#[derive(Debug)]
pub struct JwksValidator {
    shared_secret: Option<String>,
    endpoint_url: Option<String>,
    tls_config: Arc<rustls::ClientConfig>,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
    refresh_interval_ms: i64,
    min_force_refresh_gap_ms: i64,
    cache: RwLock<JwksCache>,
    refresh_lock: tokio::sync::Mutex<()>,
}

fn build_jwks_tls_config(ca_cert_path: Option<&std::path::Path>) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    // Always load standard system CA bundles (macOS, Debian/Ubuntu, RHEL/CentOS/Alpine)
    // AND append custom CA cert if provided (never replace system roots!).
    let mut paths = vec![
        PathBuf::from("/etc/ssl/cert.pem"),
        PathBuf::from("/etc/ssl/certs/ca-certificates.crt"),
        PathBuf::from("/etc/pki/tls/certs/ca-bundle.crt"),
    ];
    if let Some(custom) = ca_cert_path {
        paths.push(custom.to_path_buf());
    }
    for p in paths {
        if let Ok(file) = std::fs::File::open(&p) {
            let mut reader = std::io::BufReader::new(file);
            for cert in rustls_pemfile::certs(&mut reader).flatten() {
                let _ = roots.add(cert);
            }
        }
    }
    let tls_cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(tls_cfg)
}

impl JwksValidator {
    pub fn from_security_config(cfg: &SecurityConfig) -> Self {
        Self {
            shared_secret: cfg.oauth_shared_secret.clone(),
            endpoint_url: cfg.oauth_jwks_endpoint_url.clone(),
            tls_config: build_jwks_tls_config(cfg.ca_cert_path.as_deref()),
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
            tls_config: build_jwks_tls_config(None),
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
        let body = http_get_json(url, Arc::clone(&self.tls_config)).await?;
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
        let alg = header
            .get("alg")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "JWT header missing alg")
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

        if needs_initial_or_stale_refresh && self.endpoint_url.is_some() {
            let _ = self.refresh_from_endpoint(now_ms).await;
        }

        if self.try_verify_cached(alg, kid, signing_input, sig)? {
            return Ok(());
        }

        // On unknown kid or key rotation, perform a rate-limited on-demand JWKS refresh
        if self.endpoint_url.is_some()
            && now_ms.saturating_sub(last_refresh_ms) >= self.min_force_refresh_gap_ms
        {
            self.refresh_from_endpoint(now_ms).await?;
            if self.try_verify_cached(alg, kid, signing_input, sig)? {
                return Ok(());
            }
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
    ) -> RkResult<bool> {
        let keys = self.cache.read().keys.clone();
        let candidates: Vec<&JwkKey> = keys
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
                if let Some(req_kid) = kid {
                    k.kid.as_deref() == Some(req_kid)
                } else {
                    true
                }
            })
            .collect();

        for key in candidates {
            if verify_jwk_signature(key, alg, signing_input, sig).is_ok() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn extract_bearer_token(payload: &[u8]) -> RkResult<&str> {
    let text = std::str::from_utf8(payload).map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid OAUTHBEARER UTF-8")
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

/// Verifies an asymmetric JWS signature against a single RFC 7517 JWK using `aws-lc-rs`.
pub fn verify_jwk_signature(
    key: &JwkKey,
    alg: &str,
    signing_input: &[u8],
    sig: &[u8],
) -> RkResult<()> {
    match (key.kty.as_str(), alg) {
        ("RSA", "RS256" | "RS384" | "RS512") => {
            let n_b64 = key.n.as_deref().ok_or_else(|| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "RSA JWK missing 'n'")
            })?;
            let e_b64 = key.e.as_deref().ok_or_else(|| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "RSA JWK missing 'e'")
            })?;
            let n = B64URL.decode(n_b64).map_err(|_| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid RSA JWK 'n'")
            })?;
            let e = B64URL.decode(e_b64).map_err(|_| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid RSA JWK 'e'")
            })?;
            let der = encode_rsa_public_key_der(&n, &e);
            let verifier = match alg {
                "RS256" => &RSA_PKCS1_2048_8192_SHA256,
                "RS384" => &RSA_PKCS1_2048_8192_SHA384,
                "RS512" => &RSA_PKCS1_2048_8192_SHA512,
                _ => unreachable!(),
            };
            UnparsedPublicKey::new(verifier, &der)
                .verify(signing_input, sig)
                .map_err(|_| {
                    RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        format!("JWT {alg} signature verification failed"),
                    )
                })
        }
        ("EC", "ES256" | "ES384") => {
            let coord_len = if alg == "ES256" { 32 } else { 48 };
            let expected_crv = if alg == "ES256" { "P-256" } else { "P-384" };
            if let Some(crv) = key.crv.as_deref()
                && crv != expected_crv
            {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    format!("EC JWK curve mismatch: {crv} vs {expected_crv}"),
                ));
            }
            let x = B64URL
                .decode(key.x.as_deref().unwrap_or(""))
                .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid EC 'x'"))?;
            let y = B64URL
                .decode(key.y.as_deref().unwrap_or(""))
                .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid EC 'y'"))?;
            if x.len() > coord_len || y.len() > coord_len {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    "EC JWK coordinate exceeds curve length",
                ));
            }
            let mut sec1 = vec![0u8; 1 + coord_len * 2];
            sec1[0] = 0x04;
            sec1[1 + (coord_len - x.len())..1 + coord_len].copy_from_slice(&x);
            sec1[1 + coord_len + (coord_len - y.len())..].copy_from_slice(&y);
            let verifier = if alg == "ES256" {
                &ECDSA_P256_SHA256_FIXED
            } else {
                &ECDSA_P384_SHA384_FIXED
            };
            UnparsedPublicKey::new(verifier, &sec1)
                .verify(signing_input, sig)
                .map_err(|_| {
                    RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        format!("JWT {alg} signature verification failed"),
                    )
                })
        }
        ("OKP", "EdDSA") => {
            if key.crv.as_deref() != Some("Ed25519") {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    "only Ed25519 OKP curve is supported",
                ));
            }
            let x = B64URL
                .decode(key.x.as_deref().unwrap_or(""))
                .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid OKP 'x'"))?;
            UnparsedPublicKey::new(&ED25519, &x)
                .verify(signing_input, sig)
                .map_err(|_| {
                    RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "JWT EdDSA signature verification failed",
                    )
                })
        }
        _ => Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!("unsupported JWK/alg combination: kty={}, alg={alg}", key.kty),
        )),
    }
}

/// Encodes PKCS#1 `RSAPublicKey ::= SEQUENCE { modulus INTEGER, publicExponent INTEGER }` in DER.
pub fn encode_rsa_public_key_der(n: &[u8], e: &[u8]) -> Vec<u8> {
    let n_der = encode_der_positive_integer(n);
    let e_der = encode_der_positive_integer(e);
    let mut seq_body = Vec::with_capacity(n_der.len() + e_der.len());
    seq_body.extend_from_slice(&n_der);
    seq_body.extend_from_slice(&e_der);
    let mut out = Vec::with_capacity(seq_body.len() + 6);
    out.push(0x30);
    write_der_length(&mut out, seq_body.len());
    out.extend_from_slice(&seq_body);
    out
}

fn encode_der_positive_integer(unsigned_be: &[u8]) -> Vec<u8> {
    let trimmed = unsigned_be
        .iter()
        .position(|&b| b != 0)
        .map(|i| &unsigned_be[i..])
        .unwrap_or(&[0]);
    let needs_pad = (trimmed[0] & 0x80) != 0;
    let len = trimmed.len() + usize::from(needs_pad);
    let mut out = Vec::with_capacity(len + 6);
    out.push(0x02);
    write_der_length(&mut out, len);
    if needs_pad {
        out.push(0x00);
    }
    out.extend_from_slice(trimmed);
    out
}

fn write_der_length(out: &mut Vec<u8>, len: usize) {
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xff) as u8);
    } else {
        out.push(0x83);
        out.push((len >> 16) as u8);
        out.push(((len >> 8) & 0xff) as u8);
        out.push((len & 0xff) as u8);
    }
}

fn parse_numeric_date(val: &serde_json::Value) -> Option<i64> {
    val.as_i64().or_else(|| {
        val.as_f64()
            .filter(|f| f.is_finite())
            .map(|f| f.floor() as i64)
    })
}

fn parse_url_host_port(host_port: &str, default_port: u16, url: &str) -> RkResult<(String, u16)> {
    if let Some(rest) = host_port.strip_prefix('[') {
        let Some(end) = rest.find(']') else {
            return Err(RkError::Config(format!("invalid IPv6 host in JWKS URL: {url}")));
        };
        let host = &rest[..end];
        let after = &rest[end + 1..];
        let port = if after.is_empty() {
            default_port
        } else if let Some(p) = after.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| RkError::Config(format!("invalid port in JWKS URL: {url}")))?
        } else {
            return Err(RkError::Config(format!("invalid authority in JWKS URL: {url}")));
        };
        return Ok((host.to_string(), port));
    }
    if let Some((h, p)) = host_port.rsplit_once(':') {
        let port: u16 = p
            .parse()
            .map_err(|_| RkError::Config(format!("invalid port in JWKS URL: {url}")))?;
        Ok((h.to_string(), port))
    } else {
        Ok((host_port.to_string(), default_port))
    }
}

/// Minimal zero-heavy-dependency HTTP/1.1 + HTTPS GET client for fetching OIDC JWKS endpoints.
async fn http_get_json(url: &str, tls_cfg: Arc<rustls::ClientConfig>) -> RkResult<Vec<u8>> {
    let (is_https, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(RkError::Config(format!("unsupported JWKS URL scheme: {url}")));
    };

    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = parse_url_host_port(host_port, if is_https { 443 } else { 80 }, url)?;

    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host_port}\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
    );

    let io_fut = async {
        let tcp = TcpStream::connect((host.as_str(), port)).await?;
        let mut raw_resp = Vec::new();
        let cap = (MAX_JWKS_RESPONSE_BYTES + 1) as u64;
        if is_https {
            let connector = TlsConnector::from(tls_cfg);
            let server_name = resolve_tls_server_name(&host, None)?;
            let mut tls_stream = connector.connect(server_name, tcp).await?;
            tls_stream.write_all(req.as_bytes()).await?;
            tls_stream.flush().await?;
            (&mut tls_stream).take(cap).read_to_end(&mut raw_resp).await?;
        } else {
            let mut tcp = tcp;
            tcp.write_all(req.as_bytes()).await?;
            tcp.flush().await?;
            (&mut tcp).take(cap).read_to_end(&mut raw_resp).await?;
        }
        if raw_resp.len() > MAX_JWKS_RESPONSE_BYTES {
            return Err(RkError::Security(format!(
                "JWKS response exceeded {} bytes cap",
                MAX_JWKS_RESPONSE_BYTES
            )));
        }
        parse_http_response_body(&raw_resp)
    };

    tokio::time::timeout(Duration::from_secs(5), io_fut)
        .await
        .map_err(|_| RkError::Timeout(format!("JWKS fetch timed out: {url}")))?
}

fn parse_http_response_body(raw: &[u8]) -> RkResult<Vec<u8>> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| RkError::Security("malformed HTTP response from JWKS endpoint".into()))?;
    let headers_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| RkError::Security("non-UTF8 HTTP response headers".into()))?;
    let status_line = headers_str.lines().next().unwrap_or("");
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if !(200..300).contains(&status_code) {
        return Err(RkError::Security(format!(
            "JWKS endpoint returned HTTP {status_code}"
        )));
    }
    let is_chunked = headers_str.lines().any(|l| {
        let lower = l.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    let body = &raw[header_end + 4..];
    if is_chunked {
        decode_chunked_body(body)
    } else {
        Ok(body.to_vec())
    }
}

fn decode_chunked_body(mut data: &[u8]) -> RkResult<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = data
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| RkError::Security("truncated HTTP chunk header".into()))?;
        let size_str = std::str::from_utf8(&data[..crlf])
            .map_err(|_| RkError::Security("invalid HTTP chunk size".into()))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let chunk_len = usize::from_str_radix(size_str, 16)
            .map_err(|_| RkError::Security(format!("invalid hex chunk length '{size_str}'")))?;
        data = &data[crlf + 2..];
        if chunk_len == 0 {
            break;
        }
        let Some(needed) = chunk_len.checked_add(2) else {
            return Err(RkError::Security("HTTP chunk length overflow".into()));
        };
        if out.len().saturating_add(chunk_len) > MAX_JWKS_RESPONSE_BYTES {
            return Err(RkError::Security("chunked JWKS body exceeds 1 MiB limit".into()));
        }
        if data.len() < needed {
            return Err(RkError::Security("truncated HTTP chunk body".into()));
        }
        out.extend_from_slice(&data[..chunk_len]);
        data = &data[needed..];
    }
    Ok(out)
}
