use aws_lc_rs::signature::{
    ECDSA_P256_SHA256_FIXED, ECDSA_P384_SHA384_FIXED, ED25519, RSA_PKCS1_2048_8192_SHA256,
    RSA_PKCS1_2048_8192_SHA384, RSA_PKCS1_2048_8192_SHA512, UnparsedPublicKey,
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use rk_common::{ErrorCode, RkError, RkResult};

use super::JwkKey;
use crate::der::write_der_length;

fn decode_required_jwk_field(opt: Option<&str>, field_label: &str) -> RkResult<Vec<u8>> {
    let b64 = opt.filter(|s| !s.is_empty()).ok_or_else(|| {
        RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!("JWK missing '{field_label}'"),
        )
    })?;
    B64URL.decode(b64).map_err(|_| {
        RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!("invalid JWK '{field_label}'"),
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
            let n = decode_required_jwk_field(key.n.as_deref(), "n")?;
            let e = decode_required_jwk_field(key.e.as_deref(), "e")?;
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
            let x = decode_required_jwk_field(key.x.as_deref(), "x")?;
            let y = decode_required_jwk_field(key.y.as_deref(), "y")?;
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
            let x = decode_required_jwk_field(key.x.as_deref(), "x")?;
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
            format!(
                "unsupported JWK/alg combination: kty={}, alg={alg}",
                key.kty
            ),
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
