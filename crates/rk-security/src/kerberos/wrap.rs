//! RFC 4121 GSS-API per-message Wrap token (TOK_ID `0x0504`, auth-only QOP).

use rk_common::{ErrorCode, RkError, RkResult};
use subtle::ConstantTimeEq;

use super::crypto::{derive_usage_key, hmac_sha1_96, validate_etype_key};
use super::{KEY_USAGE_ACCEPTOR_SEAL, KEY_USAGE_INITIATOR_SEAL};

/// Builds an RFC 4121 GSS_Wrap token (auth-only integrity checksum, Sealed=0, EC=12, RRC=0).
pub fn build_gssapi_wrap_token(
    etype: i32,
    session_key: &[u8],
    from_acceptor: bool,
    seq_num: u64,
    payload: &[u8],
) -> RkResult<Vec<u8>> {
    validate_etype_key(etype, session_key)?;
    let usage = if from_acceptor {
        KEY_USAGE_ACCEPTOR_SEAL
    } else {
        KEY_USAGE_INITIATOR_SEAL
    };
    let kc = derive_usage_key(session_key, usage, 0x99)?;

    // RFC 4121 Section 4.2.4: checksum is calculated with EC=0 and RRC=0 in the header.
    let mut mac_header = [0u8; 16];
    mac_header[0] = 0x05;
    mac_header[1] = 0x04;
    mac_header[2] = if from_acceptor { 0x01 } else { 0x00 }; // SentByAcceptor flag
    mac_header[3] = 0xff; // Filler
    mac_header[8..16].copy_from_slice(&seq_num.to_be_bytes());

    let mut mac_input = Vec::with_capacity(payload.len() + 16);
    mac_input.extend_from_slice(payload);
    mac_input.extend_from_slice(&mac_header);
    let mac = hmac_sha1_96(&kc, &mac_input);

    // RFC 4121 Section 4.2.6.1: when Sealed=0, wire EC MUST equal the checksum length (12 bytes).
    let mut wire_header = mac_header;
    wire_header[4..6].copy_from_slice(&(mac.len() as u16).to_be_bytes());

    let mut token = Vec::with_capacity(16 + payload.len() + mac.len());
    token.extend_from_slice(&wire_header);
    token.extend_from_slice(payload);
    token.extend_from_slice(&mac);
    Ok(token)
}

/// Verifies an RFC 4121 GSS_Wrap token (Sealed=0) and returns the authenticated plaintext payload.
pub fn verify_gssapi_wrap_token(
    etype: i32,
    session_key: &[u8],
    expect_from_acceptor: bool,
    token: &[u8],
) -> RkResult<Vec<u8>> {
    validate_etype_key(etype, session_key)?;
    if token.len() < 16 + 12 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "GSS_Wrap token too short",
        ));
    }
    if token[0] != 0x05 || token[1] != 0x04 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid RFC 4121 GSS_Wrap TOK_ID",
        ));
    }
    if token[3] != 0xff {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid RFC 4121 GSS_Wrap Filler byte",
        ));
    }
    if (token[2] & 0x02) != 0 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "encrypted (Sealed=1) GSS_Wrap tokens are not supported",
        ));
    }
    let sent_by_acceptor = (token[2] & 0x01) != 0;
    if sent_by_acceptor != expect_from_acceptor {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "GSS_Wrap SentByAcceptor direction flag mismatch",
        ));
    }
    let ec = u16::from_be_bytes([token[4], token[5]]) as usize;
    let rrc = u16::from_be_bytes([token[6], token[7]]) as usize;
    if ec != 12 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!("unexpected RFC 4121 GSS_Wrap EC={ec} (expected 12)"),
        ));
    }

    // Undo optional right rotation (RRC) on the body following the 16-byte header
    let mut body = token[16..].to_vec();
    if !body.is_empty() && rrc > 0 {
        let shift = rrc % body.len();
        body.rotate_left(shift);
    }
    let payload = &body[..body.len() - 12];
    let mac = &body[body.len() - 12..];

    // RFC 4121 Section 4.2.4: EC and RRC are zeroed in the header during checksum verification
    let mut mac_header = [0u8; 16];
    mac_header.copy_from_slice(&token[0..16]);
    mac_header[4..8].fill(0);

    let usage = if expect_from_acceptor {
        KEY_USAGE_ACCEPTOR_SEAL
    } else {
        KEY_USAGE_INITIATOR_SEAL
    };
    let kc = derive_usage_key(session_key, usage, 0x99)?;

    let mut mac_input = Vec::with_capacity(payload.len() + 16);
    mac_input.extend_from_slice(payload);
    mac_input.extend_from_slice(&mac_header);
    let expected_mac = hmac_sha1_96(&kc, &mac_input);
    if mac.ct_eq(&expected_mac).unwrap_u8() != 1 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "GSS_Wrap checksum verification failed",
        ));
    }
    Ok(payload.to_vec())
}
