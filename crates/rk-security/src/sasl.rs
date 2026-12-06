use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD as B64, URL_SAFE_NO_PAD as B64URL};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use rk_common::{ErrorCode, RkError, RkResult, TimestampMs};
use rk_metadata::ScramCredentialRecord;
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;
type HmacSha512 = Hmac<Sha512>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
    OAuthBearer,
    Gssapi,
}

impl SaslMechanism {
    pub fn parse(name: &str) -> RkResult<Self> {
        match name {
            "PLAIN" => Ok(Self::Plain),
            "SCRAM-SHA-256" => Ok(Self::ScramSha256),
            "SCRAM-SHA-512" => Ok(Self::ScramSha512),
            "OAUTHBEARER" => Ok(Self::OAuthBearer),
            "GSSAPI" => Ok(Self::Gssapi),
            other => Err(RkError::kafka(
                ErrorCode::UnsupportedSaslMechanism,
                format!("unsupported SASL mechanism '{other}'"),
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
            Self::OAuthBearer => "OAUTHBEARER",
            Self::Gssapi => "GSSAPI",
        }
    }
}

/// Authenticates RFC 4616 SASL/PLAIN payload (`[authzid]\0authcid\0passwd`).
pub fn authenticate_plain(payload: &[u8], users: &HashMap<String, String>) -> RkResult<String> {
    let parts: Vec<&[u8]> = payload.split(|&b| b == 0).collect();
    if parts.len() != 3 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "malformed SASL/PLAIN payload",
        ));
    }
    let user = std::str::from_utf8(parts[1])
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid username utf8"))?;
    let pass = std::str::from_utf8(parts[2])
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid password utf8"))?;
    let expected = users.get(user).ok_or_else(|| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid credentials")
    })?;
    if expected.as_bytes().ct_eq(pass.as_bytes()).unwrap_u8() != 1 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid credentials",
        ));
    }
    Ok(format!("User:{user}"))
}

/// Minimal RFC 5802 SCRAM-SHA-256 client exchange for inter-broker SASL authentication.
#[derive(Debug, Clone)]
pub struct ScramClientSession {
    password: String,
    client_nonce: String,
    client_first_bare: String,
}

impl ScramClientSession {
    pub fn start(username: &str, password: &str) -> (Self, Vec<u8>) {
        let mut nonce_bytes = [0u8; 18];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let client_nonce = B64.encode(nonce_bytes);
        let client_first_bare = format!("n={username},r={client_nonce}");
        let msg = format!("n,,{client_first_bare}");
        (
            Self {
                password: password.to_string(),
                client_nonce,
                client_first_bare,
            },
            msg.into_bytes(),
        )
    }

    pub fn respond_to_server_first(&self, server_first_bytes: &[u8]) -> RkResult<Vec<u8>> {
        let server_first = std::str::from_utf8(server_first_bytes).map_err(|_| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "invalid UTF-8 in SCRAM server-first",
            )
        })?;
        let mut combined_nonce = None;
        let mut salt_b64 = None;
        let mut iterations = None;
        for part in server_first.split(',') {
            if let Some(r) = part.strip_prefix("r=") {
                combined_nonce = Some(r);
            } else if let Some(s) = part.strip_prefix("s=") {
                salt_b64 = Some(s);
            } else if let Some(i) = part.strip_prefix("i=") {
                iterations = i.parse::<u32>().ok();
            }
        }
        let (combined_nonce, salt_b64, iterations) =
            match (combined_nonce, salt_b64, iterations) {
                (Some(r), Some(s), Some(i)) if r.starts_with(&self.client_nonce) && i > 0 => {
                    (r, s, i)
                }
                _ => {
                    return Err(RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "malformed SCRAM server-first challenge",
                    ));
                }
            };
        let salt = B64.decode(salt_b64).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid SCRAM salt")
        })?;
        let mut salted = [0u8; 32];
        pbkdf2_hmac::<Sha256>(self.password.as_bytes(), &salt, iterations, &mut salted);
        let client_key = hmac_sha256(&salted, b"Client Key");
        let stored_key = Sha256::digest(&client_key);
        let client_final_no_proof = format!("c=biws,r={combined_nonce}");
        let auth_msg = format!(
            "{},{server_first},{client_final_no_proof}",
            self.client_first_bare
        );
        let client_sig = hmac_sha256(&stored_key, auth_msg.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_sig.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        Ok(format!("{client_final_no_proof},p={}", B64.encode(proof)).into_bytes())
    }
}

/// Generates a RFC 5802/7677 SCRAM-SHA-256 or SCRAM-SHA-512 credential record from plaintext password.
pub fn build_scram_credential(
    password: &str,
    salt: Vec<u8>,
    iterations: i32,
    sha512: bool,
) -> ScramCredentialRecord {
    let iters = iterations.max(4096) as u32;
    if sha512 {
        let mut salted = [0u8; 64];
        pbkdf2_hmac::<Sha512>(password.as_bytes(), &salt, iters, &mut salted);
        build_scram_credential_from_salted(&salted, salt, iters as i32, true)
    } else {
        let mut salted = [0u8; 32];
        pbkdf2_hmac::<Sha256>(password.as_bytes(), &salt, iters, &mut salted);
        build_scram_credential_from_salted(&salted, salt, iters as i32, false)
    }
}

/// Derives RFC 5802 `StoredKey` and `ServerKey` from a client-supplied `SaltedPassword`
/// (used by Kafka's `AlterUserScramCredentials` API).
pub fn build_scram_credential_from_salted(
    salted_password: &[u8],
    salt: Vec<u8>,
    iterations: i32,
    sha512: bool,
) -> ScramCredentialRecord {
    let iters = iterations.max(4096);
    if sha512 {
        let client_key = hmac_sha512(salted_password, b"Client Key");
        let stored_key = Sha512::digest(&client_key).to_vec();
        let server_key = hmac_sha512(salted_password, b"Server Key");
        ScramCredentialRecord {
            mechanism: "SCRAM-SHA-512".into(),
            iterations: iters,
            salt,
            stored_key,
            server_key,
        }
    } else {
        let client_key = hmac_sha256(salted_password, b"Client Key");
        let stored_key = Sha256::digest(&client_key).to_vec();
        let server_key = hmac_sha256(salted_password, b"Server Key");
        ScramCredentialRecord {
            mechanism: "SCRAM-SHA-256".into(),
            iterations: iters,
            salt,
            stored_key,
            server_key,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ScramServerSession {
    mechanism: SaslMechanism,
    username: String,
    client_first_bare: String,
    server_first: String,
    combined_nonce: String,
    credential: ScramCredentialRecord,
}

impl ScramServerSession {
    pub fn start(
        mechanism: SaslMechanism,
        client_first_msg: &[u8],
        lookup_credential: impl FnOnce(&str, &str) -> Option<ScramCredentialRecord>,
    ) -> RkResult<(Self, Vec<u8>)> {
        let msg = std::str::from_utf8(client_first_msg).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid SCRAM UTF-8")
        })?;
        // Strip gs2-header ("n,," or "y,,")
        let bare = msg
            .strip_prefix("n,,")
            .or_else(|| msg.strip_prefix("y,,"))
            .ok_or_else(|| {
                RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid SCRAM GS2 header")
            })?;

        let mut username = None;
        let mut client_nonce = None;
        for part in bare.split(',') {
            if let Some(u) = part.strip_prefix("n=") {
                username = Some(u.to_string());
            } else if let Some(r) = part.strip_prefix("r=") {
                client_nonce = Some(r.to_string());
            }
        }
        let username = username.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "missing SCRAM username")
        })?;
        let client_nonce = client_nonce.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "missing SCRAM client nonce")
        })?;

        let cred = lookup_credential(&username, mechanism.as_str()).ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "unknown SCRAM user")
        })?;

        let mut rand_bytes = [0u8; 18];
        rand::thread_rng().fill_bytes(&mut rand_bytes);
        let combined_nonce = format!("{client_nonce}{}", B64.encode(rand_bytes));
        let server_first = format!(
            "r={combined_nonce},s={},i={}",
            B64.encode(&cred.salt),
            cred.iterations
        );
        let response_bytes = server_first.as_bytes().to_vec();

        Ok((
            Self {
                mechanism,
                username,
                client_first_bare: bare.to_string(),
                server_first,
                combined_nonce,
                credential: cred,
            },
            response_bytes,
        ))
    }

    pub fn finish(&self, client_final_msg: &[u8]) -> RkResult<(String, Vec<u8>)> {
        let msg = std::str::from_utf8(client_final_msg).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid SCRAM final UTF-8")
        })?;
        let (without_proof, proof_b64) = msg.rsplit_once(",p=").ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "missing SCRAM proof")
        })?;
        let mut nonce = None;
        for part in without_proof.split(',') {
            if let Some(r) = part.strip_prefix("r=") {
                nonce = Some(r);
            }
        }
        if nonce != Some(self.combined_nonce.as_str()) {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "SCRAM nonce mismatch",
            ));
        }
        let client_proof = B64.decode(proof_b64).map_err(|_| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid base64 SCRAM proof")
        })?;

        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );

        let sha512 = matches!(self.mechanism, SaslMechanism::ScramSha512);
        let client_sig = if sha512 {
            hmac_sha512(&self.credential.stored_key, auth_message.as_bytes())
        } else {
            hmac_sha256(&self.credential.stored_key, auth_message.as_bytes())
        };
        if client_proof.len() != client_sig.len() {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "SCRAM proof length mismatch",
            ));
        }
        let recovered_client_key: Vec<u8> = client_proof
            .iter()
            .zip(client_sig.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let computed_stored_key = if sha512 {
            Sha512::digest(&recovered_client_key).to_vec()
        } else {
            Sha256::digest(&recovered_client_key).to_vec()
        };

        if computed_stored_key
            .ct_eq(&self.credential.stored_key)
            .unwrap_u8()
            != 1
        {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "SCRAM proof verification failed",
            ));
        }

        let server_sig = if sha512 {
            hmac_sha512(&self.credential.server_key, auth_message.as_bytes())
        } else {
            hmac_sha256(&self.credential.server_key, auth_message.as_bytes())
        };
        let server_final = format!("v={}", B64.encode(server_sig));
        Ok((format!("User:{}", self.username), server_final.into_bytes()))
    }
}

/// Validates RFC 7628 SASL/OAUTHBEARER HS256 JWT tokens.
pub fn authenticate_oauthbearer(
    payload: &[u8],
    shared_secret: &str,
    now_ms: TimestampMs,
) -> RkResult<String> {
    let text = std::str::from_utf8(payload).map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid OAUTHBEARER UTF-8")
    })?;
    let token = text
        .split('\x01')
        .find_map(|part| part.strip_prefix("auth=Bearer "))
        .ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "missing OAUTHBEARER Bearer token",
            )
        })?;

    let segments: Vec<&str> = token.split('.').collect();
    if segments.len() != 3 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "malformed JWT token",
        ));
    }
    let signing_input = format!("{}.{}", segments[0], segments[1]);
    let sig = B64URL.decode(segments[2]).map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid JWT signature")
    })?;
    let expected = hmac_sha256(shared_secret.as_bytes(), signing_input.as_bytes());
    if sig.ct_eq(&expected).unwrap_u8() != 1 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "JWT signature mismatch",
        ));
    }

    let claims_raw = B64URL.decode(segments[1]).map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid JWT payload")
    })?;
    let claims: serde_json::Value = serde_json::from_slice(&claims_raw).map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid JWT claims JSON")
    })?;

    if let Some(exp) = claims.get("exp").and_then(|v| v.as_i64())
        && now_ms / 1000 >= exp
    {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "JWT token expired",
        ));
    }
    let sub = claims
        .get("sub")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "JWT missing sub claim")
        })?;
    Ok(format!("User:{sub}"))
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_sha512(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha512::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}
