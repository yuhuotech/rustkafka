use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use aws_lc_rs::cipher::{AES_128, AES_256, DecryptingKey, DecryptionContext, EncryptingKey, UnboundCipherKey};
use aws_lc_rs::hmac as aws_hmac;
use parking_lot::Mutex;
use rand::RngCore;
use rk_common::{ErrorCode, RkError, RkResult, TimestampMs};
use subtle::ConstantTimeEq;

/// Kerberos encryption type constants (RFC 3962).
pub const ETYPE_AES128_CTS_HMAC_SHA1_96: i32 = 17;
pub const ETYPE_AES256_CTS_HMAC_SHA1_96: i32 = 18;

/// Kerberos key usage numbers (RFC 4120 & RFC 4121).
pub const KEY_USAGE_TICKET_ENC_PART: u32 = 2;
pub const KEY_USAGE_AP_REQ_AUTHENTICATOR: u32 = 11;
pub const KEY_USAGE_AP_REP_ENC_PART: u32 = 12;
pub const KEY_USAGE_ACCEPTOR_SEAL: u32 = 22;
pub const KEY_USAGE_ACCEPTOR_SIGN: u32 = 23;
pub const KEY_USAGE_INITIATOR_SEAL: u32 = 24;
pub const KEY_USAGE_INITIATOR_SIGN: u32 = 25;

/// DER-encoded Kerberos v5 GSS-API mechanism OID: 1.2.840.113554.1.2.2
const KRB5_MECH_OID: &[u8] = &[
    0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02,
];

/// AP-REQ ap-options flag: mutual-required (bit 2 in RFC 4120 32-bit KerberosFlags).
const AP_OPTION_MUTUAL_REQUIRED: u32 = 0x2000_0000;

/// Standard MIT `krb5.keytab` entry (file format v0x0502).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeytabEntry {
    pub realm: String,
    pub components: Vec<String>,
    pub name_type: u32,
    pub timestamp: u32,
    pub kvno: u32,
    pub etype: i32,
    pub key: Vec<u8>,
}

/// Parses a standard MIT Kerberos keytab file (format version 0x0502).
pub fn parse_keytab(raw: &[u8]) -> RkResult<Vec<KeytabEntry>> {
    if raw.len() < 2 {
        return Err(RkError::Security("keytab file too short".into()));
    }
    if raw[0] != 0x05 || raw[1] != 0x02 {
        return Err(RkError::Security(format!(
            "unsupported keytab version: 0x{:02x}{:02x} (expected 0x0502)",
            raw[0], raw[1]
        )));
    }
    let mut pos = 2usize;
    let mut entries = Vec::new();

    while pos + 4 <= raw.len() {
        let size = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if size == 0 {
            break;
        }
        if size < 0 {
            // Deleted keytab hole
            let skip = size.unsigned_abs() as usize;
            pos = pos.saturating_add(skip);
            continue;
        }
        let entry_len = size as usize;
        if pos + entry_len > raw.len() {
            return Err(RkError::Security("truncated keytab entry".into()));
        }
        let buf = &raw[pos..pos + entry_len];
        pos += entry_len;

        let mut i = 0usize;
        let read_u16 = |b: &[u8], idx: &mut usize| -> RkResult<u16> {
            if *idx + 2 > b.len() {
                return Err(RkError::Security("truncated keytab u16".into()));
            }
            let v = u16::from_be_bytes([b[*idx], b[*idx + 1]]);
            *idx += 2;
            Ok(v)
        };
        let read_u32 = |b: &[u8], idx: &mut usize| -> RkResult<u32> {
            if *idx + 4 > b.len() {
                return Err(RkError::Security("truncated keytab u32".into()));
            }
            let v = u32::from_be_bytes([b[*idx], b[*idx + 1], b[*idx + 2], b[*idx + 3]]);
            *idx += 4;
            Ok(v)
        };
        let read_str = |b: &[u8], idx: &mut usize| -> RkResult<String> {
            let l = read_u16(b, idx)? as usize;
            if *idx + l > b.len() {
                return Err(RkError::Security("truncated keytab string".into()));
            }
            let s = std::str::from_utf8(&b[*idx..*idx + l])
                .map_err(|_| RkError::Security("invalid UTF-8 in keytab".into()))?
                .to_string();
            *idx += l;
            Ok(s)
        };

        let num_components = read_u16(buf, &mut i)?;
        let realm = read_str(buf, &mut i)?;
        let mut components = Vec::with_capacity(num_components as usize);
        for _ in 0..num_components {
            components.push(read_str(buf, &mut i)?);
        }
        let name_type = read_u32(buf, &mut i)?;
        let timestamp = read_u32(buf, &mut i)?;
        if i >= buf.len() {
            return Err(RkError::Security("truncated keytab vno8".into()));
        }
        let vno8 = u32::from(buf[i]);
        i += 1;
        let etype = i32::from(read_u16(buf, &mut i)?);
        let key_len = read_u16(buf, &mut i)? as usize;
        if i + key_len > buf.len() {
            return Err(RkError::Security("truncated keytab key bytes".into()));
        }
        let key = buf[i..i + key_len].to_vec();
        i += key_len;
        let kvno = if i + 4 <= buf.len() {
            let vno32 = read_u32(buf, &mut i)?;
            if vno32 != 0 { vno32 } else { vno8 }
        } else {
            vno8
        };

        entries.push(KeytabEntry {
            realm,
            components,
            name_type,
            timestamp,
            kvno,
            etype,
            key,
        });
    }

    Ok(entries)
}

/// Encodes entries into standard MIT `krb5.keytab` v0x0502 binary format.
pub fn encode_keytab(entries: &[KeytabEntry]) -> Vec<u8> {
    let mut out = vec![0x05u8, 0x02u8];
    for e in entries {
        let mut body = Vec::new();
        body.extend_from_slice(&(e.components.len() as u16).to_be_bytes());
        body.extend_from_slice(&(e.realm.len() as u16).to_be_bytes());
        body.extend_from_slice(e.realm.as_bytes());
        for c in &e.components {
            body.extend_from_slice(&(c.len() as u16).to_be_bytes());
            body.extend_from_slice(c.as_bytes());
        }
        body.extend_from_slice(&e.name_type.to_be_bytes());
        body.extend_from_slice(&e.timestamp.to_be_bytes());
        body.push((e.kvno & 0xff) as u8);
        body.extend_from_slice(&(e.etype as u16).to_be_bytes());
        body.extend_from_slice(&(e.key.len() as u16).to_be_bytes());
        body.extend_from_slice(&e.key);
        body.extend_from_slice(&e.kvno.to_be_bytes());

        out.extend_from_slice(&(body.len() as i32).to_be_bytes());
        out.extend_from_slice(&body);
    }
    out
}

// ============================================================================
// RFC 3961 / RFC 3962 AES-CTS-HMAC-SHA1-96 Cryptography (Pure Safe Rust + aws-lc-rs)
// ============================================================================

fn gcd(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        let t = b;
        b = a % b;
        a = t;
    }
    a
}

/// RFC 3961 Section 5.1 n-fold bit folding algorithm.
fn n_fold(input: &[u8], out_bytes: usize) -> Vec<u8> {
    let in_len = input.len();
    let lcm = (in_len * out_bytes) / gcd(in_len, out_bytes);
    let mut folded = vec![0u8; out_bytes];
    let mut carry: u32 = 0;

    // Accumulate shifted copies using ones'-complement addition (from LSB to MSB)
    for i in (0..lcm).rev() {
        // Determine byte at position i in the rotated stream
        let num_rotations = i / in_len;
        let bit_shift = (13 * num_rotations) % (in_len * 8);
        let bit_pos = (i % in_len) * 8;
        let src_bit = (bit_pos + in_len * 8 - bit_shift) % (in_len * 8);
        let byte_idx = src_bit / 8;
        let bit_off = src_bit % 8;
        let b1 = input[byte_idx];
        let b2 = input[(byte_idx + 1) % in_len];
        let val = if bit_off == 0 {
            b1
        } else {
            (b1 << bit_off) | (b2 >> (8 - bit_off))
        };

        let target = i % out_bytes;
        let sum = u32::from(folded[target]) + u32::from(val) + carry;
        folded[target] = (sum & 0xff) as u8;
        carry = sum >> 8;
    }
    // End-around carry propagation
    while carry != 0 {
        for slot in folded.iter_mut().rev() {
            let sum = u32::from(*slot) + carry;
            *slot = (sum & 0xff) as u8;
            carry = sum >> 8;
            if carry == 0 {
                break;
            }
        }
    }
    folded
}

fn aes_ecb_encrypt_block(key: &[u8], block: &mut [u8; 16]) -> RkResult<()> {
    let alg = match key.len() {
        16 => &AES_128,
        32 => &AES_256,
        other => {
            return Err(RkError::Security(format!(
                "invalid AES key length {other} (expected 16 or 32)"
            )));
        }
    };
    let unbound = UnboundCipherKey::new(alg, key)
        .map_err(|_| RkError::Security("failed to construct AES key".into()))?;
    let enc = EncryptingKey::ecb(unbound)
        .map_err(|_| RkError::Security("failed to initialize AES-ECB encryptor".into()))?;
    enc.encrypt(block)
        .map_err(|_| RkError::Security("AES-ECB encryption failed".into()))?;
    Ok(())
}

fn aes_ecb_decrypt_block(key: &[u8], block: &mut [u8; 16]) -> RkResult<()> {
    let alg = match key.len() {
        16 => &AES_128,
        32 => &AES_256,
        other => {
            return Err(RkError::Security(format!(
                "invalid AES key length {other} (expected 16 or 32)"
            )));
        }
    };
    let unbound = UnboundCipherKey::new(alg, key)
        .map_err(|_| RkError::Security("failed to construct AES key".into()))?;
    let dec = DecryptingKey::ecb(unbound)
        .map_err(|_| RkError::Security("failed to initialize AES-ECB decryptor".into()))?;
    dec.decrypt(block, DecryptionContext::None)
        .map_err(|_| RkError::Security("AES-ECB decryption failed".into()))?;
    Ok(())
}

/// RFC 3961 DK(base_key, constant) key derivation for AES-128 / AES-256.
fn derive_krb_key(base_key: &[u8], constant: &[u8]) -> RkResult<Vec<u8>> {
    let key_len = base_key.len();
    let mut state: [u8; 16] = n_fold(constant, 16)
        .try_into()
        .expect("n_fold(16) returns 16 bytes");
    let mut out = Vec::with_capacity(key_len);
    while out.len() < key_len {
        aes_ecb_encrypt_block(base_key, &mut state)?;
        let take = (key_len - out.len()).min(16);
        out.extend_from_slice(&state[..take]);
    }
    Ok(out)
}

fn xor_block(dst: &mut [u8; 16], src: &[u8; 16]) {
    for (d, s) in dst.iter_mut().zip(src.iter()) {
        *d ^= *s;
    }
}

/// RFC 3962 AES-CBC-CS3 ciphertext stealing encryption (IV = 0).
fn aes_cbc_cs3_encrypt(key: &[u8], plaintext: &[u8]) -> RkResult<Vec<u8>> {
    if plaintext.len() < 16 {
        return Err(RkError::Security(
            "AES-CBC-CS3 requires at least 16 bytes".into(),
        ));
    }
    if plaintext.len() == 16 {
        let mut blk: [u8; 16] = plaintext.try_into().unwrap();
        aes_ecb_encrypt_block(key, &mut blk)?;
        return Ok(blk.to_vec());
    }
    let full_blocks = plaintext.len() / 16;
    let rem = plaintext.len() % 16;
    let mut iv = [0u8; 16];

    if rem == 0 {
        let mut blocks = Vec::with_capacity(full_blocks);
        for i in 0..full_blocks {
            let mut blk: [u8; 16] = plaintext[i * 16..(i + 1) * 16].try_into().unwrap();
            xor_block(&mut blk, &iv);
            aes_ecb_encrypt_block(key, &mut blk)?;
            iv = blk;
            blocks.push(blk);
        }
        // CS3 swaps the final two ciphertext blocks
        blocks.swap(full_blocks - 2, full_blocks - 1);
        let mut out = Vec::with_capacity(plaintext.len());
        for b in blocks {
            out.extend_from_slice(&b);
        }
        return Ok(out);
    }

    let mut out = Vec::with_capacity(plaintext.len());
    for i in 0..(full_blocks - 1) {
        let mut blk: [u8; 16] = plaintext[i * 16..(i + 1) * 16].try_into().unwrap();
        xor_block(&mut blk, &iv);
        aes_ecb_encrypt_block(key, &mut blk)?;
        iv = blk;
        out.extend_from_slice(&blk);
    }
    // Penultimate complete block -> E_{n-1}
    let mut e_prev: [u8; 16] = plaintext[(full_blocks - 1) * 16..full_blocks * 16]
        .try_into()
        .unwrap();
    xor_block(&mut e_prev, &iv);
    aes_ecb_encrypt_block(key, &mut e_prev)?;

    // Partial tail padded with zeroes XOR E_{n-1} -> C_{n-1}
    let mut last_padded = [0u8; 16];
    last_padded[..rem].copy_from_slice(&plaintext[full_blocks * 16..]);
    xor_block(&mut last_padded, &e_prev);
    aes_ecb_encrypt_block(key, &mut last_padded)?;

    out.extend_from_slice(&last_padded);
    out.extend_from_slice(&e_prev[..rem]);
    Ok(out)
}

/// RFC 3962 AES-CBC-CS3 ciphertext stealing decryption (IV = 0).
fn aes_cbc_cs3_decrypt(key: &[u8], ciphertext: &[u8]) -> RkResult<Vec<u8>> {
    if ciphertext.len() < 16 {
        return Err(RkError::Security(
            "AES-CBC-CS3 ciphertext shorter than 16 bytes".into(),
        ));
    }
    if ciphertext.len() == 16 {
        let mut blk: [u8; 16] = ciphertext.try_into().unwrap();
        aes_ecb_decrypt_block(key, &mut blk)?;
        return Ok(blk.to_vec());
    }
    let full_blocks = ciphertext.len() / 16;
    let rem = ciphertext.len() % 16;
    let mut iv = [0u8; 16];

    if rem == 0 {
        let mut blocks: Vec<[u8; 16]> = (0..full_blocks)
            .map(|i| ciphertext[i * 16..(i + 1) * 16].try_into().unwrap())
            .collect();
        blocks.swap(full_blocks - 2, full_blocks - 1);
        let mut out = Vec::with_capacity(ciphertext.len());
        for c in blocks {
            let mut blk = c;
            aes_ecb_decrypt_block(key, &mut blk)?;
            xor_block(&mut blk, &iv);
            iv = c;
            out.extend_from_slice(&blk);
        }
        return Ok(out);
    }

    let mut out = Vec::with_capacity(ciphertext.len());
    for i in 0..(full_blocks - 1) {
        let c: [u8; 16] = ciphertext[i * 16..(i + 1) * 16].try_into().unwrap();
        let mut blk = c;
        aes_ecb_decrypt_block(key, &mut blk)?;
        xor_block(&mut blk, &iv);
        iv = c;
        out.extend_from_slice(&blk);
    }

    let c_penult: [u8; 16] = ciphertext[(full_blocks - 1) * 16..full_blocks * 16]
        .try_into()
        .unwrap();
    let c_tail = &ciphertext[full_blocks * 16..];

    let mut d = c_penult;
    aes_ecb_decrypt_block(key, &mut d)?;

    let mut e_prev = [0u8; 16];
    e_prev[..rem].copy_from_slice(c_tail);
    e_prev[rem..].copy_from_slice(&d[rem..]);

    let mut p_tail = [0u8; 16];
    p_tail[..rem].copy_from_slice(c_tail);
    xor_block(&mut p_tail, &d);

    let mut p_penult = e_prev;
    aes_ecb_decrypt_block(key, &mut p_penult)?;
    xor_block(&mut p_penult, &iv);

    out.extend_from_slice(&p_penult);
    out.extend_from_slice(&p_tail[..rem]);
    Ok(out)
}

fn hmac_sha1_96(key: &[u8], data: &[u8]) -> [u8; 12] {
    let k = aws_hmac::Key::new(aws_hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, key);
    let tag = aws_hmac::sign(&k, data);
    let mut out = [0u8; 12];
    out.copy_from_slice(&tag.as_ref()[..12]);
    out
}

fn validate_etype_key(etype: i32, key: &[u8]) -> RkResult<()> {
    match (etype, key.len()) {
        (ETYPE_AES128_CTS_HMAC_SHA1_96, 16) | (ETYPE_AES256_CTS_HMAC_SHA1_96, 32) => Ok(()),
        _ => Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!("unsupported Kerberos etype={etype} with key_len={}", key.len()),
        )),
    }
}

/// Encrypts Kerberos data using RFC 3962 `aes128/256-cts-hmac-sha1-96`.
pub fn krb5_encrypt(etype: i32, base_key: &[u8], usage: u32, plaintext: &[u8]) -> RkResult<Vec<u8>> {
    validate_etype_key(etype, base_key)?;
    let mut ke_const = [0u8; 5];
    ke_const[..4].copy_from_slice(&usage.to_be_bytes());
    ke_const[4] = 0xAA;
    let mut ki_const = [0u8; 5];
    ki_const[..4].copy_from_slice(&usage.to_be_bytes());
    ki_const[4] = 0x55;

    let ke = derive_krb_key(base_key, &ke_const)?;
    let ki = derive_krb_key(base_key, &ki_const)?;

    let mut confounder = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut confounder);
    let mut combined = Vec::with_capacity(16 + plaintext.len());
    combined.extend_from_slice(&confounder);
    combined.extend_from_slice(plaintext);

    let mac = hmac_sha1_96(&ki, &combined);
    let mut ct = aes_cbc_cs3_encrypt(&ke, &combined)?;
    ct.extend_from_slice(&mac);
    Ok(ct)
}

/// Decrypts & authenticates RFC 3962 `aes128/256-cts-hmac-sha1-96` ciphertext.
pub fn krb5_decrypt(etype: i32, base_key: &[u8], usage: u32, ciphertext: &[u8]) -> RkResult<Vec<u8>> {
    validate_etype_key(etype, base_key)?;
    if ciphertext.len() < 28 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "Kerberos ciphertext too short",
        ));
    }
    let mut ke_const = [0u8; 5];
    ke_const[..4].copy_from_slice(&usage.to_be_bytes());
    ke_const[4] = 0xAA;
    let mut ki_const = [0u8; 5];
    ki_const[..4].copy_from_slice(&usage.to_be_bytes());
    ki_const[4] = 0x55;

    let ke = derive_krb_key(base_key, &ke_const)?;
    let ki = derive_krb_key(base_key, &ki_const)?;

    let split = ciphertext.len() - 12;
    let (ct, mac) = ciphertext.split_at(split);
    let combined = aes_cbc_cs3_decrypt(&ke, ct)?;
    let expected_mac = hmac_sha1_96(&ki, &combined);
    if mac.ct_eq(&expected_mac).unwrap_u8() != 1 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "Kerberos HMAC-SHA1-96 integrity check failed",
        ));
    }
    Ok(combined[16..].to_vec())
}

// ============================================================================
// Minimal ASN.1 DER Codec for RFC 4120 Kerberos Messages
// ============================================================================

#[derive(Debug, Clone)]
struct DerItem<'a> {
    tag: u8,
    content: &'a [u8],
}

fn read_der_tlv(input: &[u8]) -> RkResult<(DerItem<'_>, &[u8])> {
    if input.len() < 2 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "truncated ASN.1 DER element",
        ));
    }
    let tag = input[0];
    let first_len = input[1];
    let (len, hdr_len) = if first_len < 0x80 {
        (first_len as usize, 2usize)
    } else {
        let num_octets = (first_len & 0x7f) as usize;
        if num_octets == 0 || num_octets > 4 || input.len() < 2 + num_octets {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "invalid ASN.1 DER length encoding",
            ));
        }
        let mut l = 0usize;
        for &b in &input[2..2 + num_octets] {
            l = (l << 8) | (b as usize);
        }
        (l, 2 + num_octets)
    };
    if input.len() < hdr_len + len {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "ASN.1 DER element truncated past buffer",
        ));
    }
    Ok((
        DerItem {
            tag,
            content: &input[hdr_len..hdr_len + len],
        },
        &input[hdr_len + len..],
    ))
}

fn read_der_children(mut input: &[u8]) -> RkResult<Vec<DerItem<'_>>> {
    let mut items = Vec::new();
    while !input.is_empty() {
        let (item, rest) = read_der_tlv(input)?;
        items.push(item);
        input = rest;
    }
    Ok(items)
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(content.len() + 6);
    out.push(tag);
    let len = content.len();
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
    out.extend_from_slice(content);
    out
}

fn der_int(val: i64) -> Vec<u8> {
    let be = val.to_be_bytes();
    let mut start = 0;
    while start < 7 {
        let sign_ext = if val < 0 { 0xff } else { 0x00 };
        let next_sign = (be[start + 1] & 0x80) != 0;
        if be[start] == sign_ext && next_sign == (val < 0) {
            start += 1;
        } else {
            break;
        }
    }
    der_tlv(0x02, &be[start..])
}

fn parse_der_int(content: &[u8]) -> RkResult<i64> {
    if content.is_empty() || content.len() > 8 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid DER INTEGER length",
        ));
    }
    let mut val: i64 = if (content[0] & 0x80) != 0 { -1 } else { 0 };
    for &b in content {
        val = (val << 8) | i64::from(b);
    }
    Ok(val)
}

fn der_ctx(num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0xa0 | num, inner)
}

fn der_seq(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut body = Vec::new();
    for p in parts {
        body.extend_from_slice(p);
    }
    der_tlv(0x30, &body)
}

fn der_app(num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0x60 | num, inner)
}

fn der_general_string(s: &str) -> Vec<u8> {
    der_tlv(0x1b, s.as_bytes())
}

fn der_octet_string(b: &[u8]) -> Vec<u8> {
    der_tlv(0x04, b)
}

fn der_bit_string_u32(bits: u32) -> Vec<u8> {
    let mut buf = [0u8; 5];
    buf[0] = 0; // unused bits
    buf[1..5].copy_from_slice(&bits.to_be_bytes());
    der_tlv(0x03, &buf)
}

/// Formats UNIX timestamp (seconds) into Kerberos GeneralizedTime (`YYYYMMDDHHMMSSZ`).
fn format_generalized_time(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    // Civil from days (Howard Hinnant algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}{hour:02}{minute:02}{second:02}Z")
}

/// Parses Kerberos GeneralizedTime (`YYYYMMDDHHMMSSZ`) into UNIX seconds.
fn parse_generalized_time(raw: &[u8]) -> RkResult<i64> {
    // Strictly require 14 ASCII digits followed by 'Z' BEFORE slicing to eliminate UTF-8 boundary panics.
    if raw.len() != 15 || raw[14] != b'Z' || !raw[..14].iter().all(u8::is_ascii_digit) {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "malformed Kerberos GeneralizedTime",
        ));
    }
    let s = std::str::from_utf8(raw).map_err(|_| {
        RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid Kerberos GeneralizedTime UTF-8",
        )
    })?;
    let year: i64 = s[0..4].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid year in time")
    })?;
    let month: i64 = s[4..6].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid month in time")
    })?;
    let day: i64 = s[6..8].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid day in time")
    })?;
    let hour: i64 = s[8..10].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid hour in time")
    })?;
    let minute: i64 = s[10..12].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid min in time")
    })?;
    let second: i64 = s[12..14].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid sec in time")
    })?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "out-of-range Kerberos GeneralizedTime component",
        ));
    }
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Ok(days * 86_400 + hour * 3600 + minute * 60 + second)
}

fn encode_principal_name(name_type: i64, components: &[String]) -> Vec<u8> {
    let strs: Vec<Vec<u8>> = components.iter().map(|c| der_general_string(c)).collect();
    der_seq(&[der_ctx(0, &der_int(name_type)), der_ctx(1, &der_seq(&strs))])
}

fn parse_principal_name(content: &[u8]) -> RkResult<Vec<String>> {
    let (seq, _) = read_der_tlv(content)?;
    let children = read_der_children(seq.content)?;
    for ch in children {
        if ch.tag == 0xa1 {
            let (name_seq, _) = read_der_tlv(ch.content)?;
            let mut parts = Vec::new();
            for s in read_der_children(name_seq.content)? {
                let text = std::str::from_utf8(s.content).map_err(|_| {
                    RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid principal utf8")
                })?;
                parts.push(text.to_string());
            }
            return Ok(parts);
        }
    }
    Err(RkError::kafka(
        ErrorCode::SaslAuthenticationFailed,
        "PrincipalName missing name-string",
    ))
}

#[derive(Debug, Clone)]
struct EncryptedData {
    etype: i32,
    kvno: Option<u32>,
    cipher: Vec<u8>,
}

fn encode_encrypted_data(ed: &EncryptedData) -> Vec<u8> {
    let mut fields = vec![der_ctx(0, &der_int(i64::from(ed.etype)))];
    if let Some(kvno) = ed.kvno {
        fields.push(der_ctx(1, &der_int(i64::from(kvno))));
    }
    fields.push(der_ctx(2, &der_octet_string(&ed.cipher)));
    der_seq(&fields)
}

fn parse_encrypted_data(content: &[u8]) -> RkResult<EncryptedData> {
    let (seq, _) = read_der_tlv(content)?;
    let mut etype = None;
    let mut kvno = None;
    let mut cipher = None;
    for ch in read_der_children(seq.content)? {
        let (inner, _) = read_der_tlv(ch.content)?;
        match ch.tag {
            0xa0 => etype = Some(parse_der_int(inner.content)? as i32),
            0xa1 => kvno = Some(parse_der_int(inner.content)? as u32),
            0xa2 => cipher = Some(inner.content.to_vec()),
            _ => {}
        }
    }
    Ok(EncryptedData {
        etype: etype.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "EncryptedData missing etype")
        })?,
        kvno,
        cipher: cipher.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "EncryptedData missing cipher")
        })?,
    })
}

#[derive(Debug, Clone)]
struct EncryptionKey {
    etype: i32,
    keyvalue: Vec<u8>,
}

fn encode_encryption_key(k: &EncryptionKey) -> Vec<u8> {
    der_seq(&[
        der_ctx(0, &der_int(i64::from(k.etype))),
        der_ctx(1, &der_octet_string(&k.keyvalue)),
    ])
}

fn parse_encryption_key(content: &[u8]) -> RkResult<EncryptionKey> {
    let (seq, _) = read_der_tlv(content)?;
    let mut etype = None;
    let mut keyvalue = None;
    for ch in read_der_children(seq.content)? {
        let (inner, _) = read_der_tlv(ch.content)?;
        match ch.tag {
            0xa0 => etype = Some(parse_der_int(inner.content)? as i32),
            0xa1 => keyvalue = Some(inner.content.to_vec()),
            _ => {}
        }
    }
    Ok(EncryptionKey {
        etype: etype.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "EncryptionKey missing etype")
        })?,
        keyvalue: keyvalue.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "EncryptionKey missing value")
        })?,
    })
}

// ============================================================================
// RFC 4121 GSS-API Per-Message Wrap Token (TOK_ID 0x0504, Auth-Only QOP)
// ============================================================================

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
    let mut kc_const = [0u8; 5];
    kc_const[..4].copy_from_slice(&usage.to_be_bytes());
    kc_const[4] = 0x99; // RFC 3961 Kc checksum key constant
    let kc = derive_krb_key(session_key, &kc_const)?;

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
    let mut kc_const = [0u8; 5];
    kc_const[..4].copy_from_slice(&usage.to_be_bytes());
    kc_const[4] = 0x99;
    let kc = derive_krb_key(session_key, &kc_const)?;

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

// ============================================================================
// Pure-Rust Kerberos Server Authenticator & RFC 4752 SASL/GSSAPI Session
// ============================================================================

#[derive(Debug)]
pub struct KerberosAuthenticator {
    service_name: String,
    allowed_clock_skew_secs: i64,
    keytab: Vec<KeytabEntry>,
    replay_cache: Arc<Mutex<HashMap<String, i64>>>,
}

#[derive(Debug, Clone)]
enum GssapiStep {
    AwaitingMutualFinish,
    AwaitingClientSecurityLayer,
}

const MAX_GSSAPI_TOKEN_BYTES: usize = 64 * 1024;
const MAX_REPLAY_CACHE_ENTRIES: usize = 100_000;
/// RFC 4120 TicketFlags bit 6 (MSB-first): `invalid` ticket flag.
const TICKET_FLAG_INVALID: u32 = 0x0200_0000;

#[derive(Debug, Clone)]
pub struct GssapiServerSession {
    step: GssapiStep,
    client_principal: String,
    full_principal: String,
    session_key: EncryptionKey,
    seq_num: u64,
    ticket_endtime_ms: i64,
}

impl GssapiServerSession {
    /// Returns the authenticated Kerberos ticket expiration timestamp in Unix milliseconds.
    pub fn ticket_endtime_ms(&self) -> i64 {
        self.ticket_endtime_ms
    }
}

impl KerberosAuthenticator {
    pub fn from_keytab_file(
        path: &Path,
        service_name: String,
        allowed_clock_skew_secs: i64,
    ) -> RkResult<Self> {
        let raw = std::fs::read(path).map_err(|e| {
            RkError::Config(format!(
                "failed to read Kerberos keytab '{}': {e}",
                path.display()
            ))
        })?;
        let entries = parse_keytab(&raw)?;
        Ok(Self::from_entries(
            entries,
            service_name,
            allowed_clock_skew_secs,
        ))
    }

    pub fn from_entries(
        keytab: Vec<KeytabEntry>,
        service_name: String,
        allowed_clock_skew_secs: i64,
    ) -> Self {
        Self {
            service_name,
            allowed_clock_skew_secs: allowed_clock_skew_secs.max(1),
            keytab,
            replay_cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Processes the initial GSS-API `AP-REQ` token from a SASL/GSSAPI client.
    pub fn start_session(
        &self,
        initial_token: &[u8],
        now_ms: TimestampMs,
    ) -> RkResult<(GssapiServerSession, Vec<u8>)> {
        if initial_token.len() > MAX_GSSAPI_TOKEN_BYTES {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI initial token exceeds 64 KiB limit",
            ));
        }
        // 1. Unwrap GSS-API InitialContextToken (APPLICATION 0 + KRB5 OID + TOK_ID 0x0100)
        let (outer, _) = read_der_tlv(initial_token)?;
        if outer.tag != 0x60 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI token missing APPLICATION 0 header",
            ));
        }
        if !outer.content.starts_with(KRB5_MECH_OID) {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI token OID is not Kerberos v5 (1.2.840.113554.1.2.2)",
            ));
        }
        let after_oid = &outer.content[KRB5_MECH_OID.len()..];
        if after_oid.len() < 4 || after_oid[0] != 0x01 || after_oid[1] != 0x00 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI KRB5 token missing AP-REQ TOK_ID (0x0100)",
            ));
        }

        // 2. Parse AP-REQ (APPLICATION 14 -> SEQUENCE)
        let (ap_req_app, _) = read_der_tlv(&after_oid[2..])?;
        if ap_req_app.tag != 0x6e {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected Kerberos AP-REQ (APPLICATION 14)",
            ));
        }
        let (ap_req_seq, _) = read_der_tlv(ap_req_app.content)?;
        let mut ap_options: u32 = 0;
        let mut ticket_bytes: Option<&[u8]> = None;
        let mut auth_ed: Option<EncryptedData> = None;

        for ch in read_der_children(ap_req_seq.content)? {
            match ch.tag {
                0xa2 => {
                    let (bs, _) = read_der_tlv(ch.content)?;
                    if bs.content.len() >= 5 {
                        ap_options = u32::from_be_bytes([
                            bs.content[1],
                            bs.content[2],
                            bs.content[3],
                            bs.content[4],
                        ]);
                    }
                }
                0xa3 => ticket_bytes = Some(ch.content),
                0xa4 => auth_ed = Some(parse_encrypted_data(ch.content)?),
                _ => {}
            }
        }
        let ticket_raw = ticket_bytes.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "AP-REQ missing Ticket")
        })?;
        let auth_ed = auth_ed.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "AP-REQ missing Authenticator",
            )
        })?;

        // 3. Parse Ticket (APPLICATION 1 -> SEQUENCE)
        let (ticket_app, _) = read_der_tlv(ticket_raw)?;
        if ticket_app.tag != 0x61 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected Kerberos Ticket (APPLICATION 1)",
            ));
        }
        let (ticket_seq, _) = read_der_tlv(ticket_app.content)?;
        let mut ticket_realm = String::new();
        let mut ticket_sname: Vec<String> = Vec::new();
        let mut ticket_ed: Option<EncryptedData> = None;
        for ch in read_der_children(ticket_seq.content)? {
            match ch.tag {
                0xa1 => {
                    let (r, _) = read_der_tlv(ch.content)?;
                    ticket_realm = std::str::from_utf8(r.content)
                        .map_err(|_| {
                            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid realm")
                        })?
                        .to_string();
                }
                0xa2 => ticket_sname = parse_principal_name(ch.content)?,
                0xa3 => ticket_ed = Some(parse_encrypted_data(ch.content)?),
                _ => {}
            }
        }
        if ticket_sname.first().map(String::as_str) != Some(self.service_name.as_str()) {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                format!(
                    "Kerberos service principal mismatch: expected '{}', got '{:?}'",
                    self.service_name, ticket_sname
                ),
            ));
        }
        let ticket_ed = ticket_ed.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Ticket missing enc-part",
            )
        })?;

        // 4. Find matching service key in keytab & decrypt EncTicketPart (usage 2)
        let service_key = self
            .keytab
            .iter()
            .find(|e| {
                e.realm == ticket_realm
                    && e.components == ticket_sname
                    && e.etype == ticket_ed.etype
                    && ticket_ed.kvno.is_none_or(|v| v == e.kvno)
            })
            .ok_or_else(|| {
                RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    format!(
                        "no matching keytab entry for {}/{} (etype={}, kvno={:?})",
                        ticket_sname.join("/"),
                        ticket_realm,
                        ticket_ed.etype,
                        ticket_ed.kvno
                    ),
                )
            })?;

        let enc_ticket_plain = krb5_decrypt(
            ticket_ed.etype,
            &service_key.key,
            KEY_USAGE_TICKET_ENC_PART,
            &ticket_ed.cipher,
        )?;
        let (enc_tkt_app, _) = read_der_tlv(&enc_ticket_plain)?;
        if enc_tkt_app.tag != 0x63 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected EncTicketPart (APPLICATION 3)",
            ));
        }
        let (enc_tkt_seq, _) = read_der_tlv(enc_tkt_app.content)?;
        let mut tkt_flags: u32 = 0;
        let mut session_key: Option<EncryptionKey> = None;
        let mut tkt_crealm = String::new();
        let mut tkt_cname: Vec<String> = Vec::new();
        let mut tkt_starttime: Option<i64> = None;
        let mut tkt_endtime: Option<i64> = None;
        for ch in read_der_children(enc_tkt_seq.content)? {
            match ch.tag {
                0xa0 => {
                    let (bs, _) = read_der_tlv(ch.content)?;
                    if bs.content.len() >= 5 {
                        tkt_flags = u32::from_be_bytes([
                            bs.content[1],
                            bs.content[2],
                            bs.content[3],
                            bs.content[4],
                        ]);
                    }
                }
                0xa1 => session_key = Some(parse_encryption_key(ch.content)?),
                0xa2 => {
                    let (r, _) = read_der_tlv(ch.content)?;
                    tkt_crealm = std::str::from_utf8(r.content)
                        .map_err(|_| {
                            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid crealm")
                        })?
                        .to_string();
                }
                0xa3 => tkt_cname = parse_principal_name(ch.content)?,
                0xa6 => {
                    let (t, _) = read_der_tlv(ch.content)?;
                    tkt_starttime = Some(parse_generalized_time(t.content)?);
                }
                0xa7 => {
                    let (t, _) = read_der_tlv(ch.content)?;
                    tkt_endtime = Some(parse_generalized_time(t.content)?);
                }
                _ => {}
            }
        }
        if (tkt_flags & TICKET_FLAG_INVALID) != 0 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Kerberos ticket carries INVALID flag",
            ));
        }
        let session_key = session_key.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncTicketPart missing session key",
            )
        })?;
        let endtime = tkt_endtime.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncTicketPart missing mandatory endtime",
            )
        })?;
        let now_secs = now_ms / 1000;
        if let Some(starttime) = tkt_starttime
            && now_secs + self.allowed_clock_skew_secs < starttime
        {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Kerberos ticket not yet valid (starttime)",
            ));
        }
        if now_secs > endtime + self.allowed_clock_skew_secs {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Kerberos ticket expired",
            ));
        }
        let ticket_endtime_ms = endtime.saturating_mul(1000);

        // 5. Decrypt Authenticator using Ticket session key (usage 11)
        let auth_plain = krb5_decrypt(
            auth_ed.etype,
            &session_key.keyvalue,
            KEY_USAGE_AP_REQ_AUTHENTICATOR,
            &auth_ed.cipher,
        )?;
        let (auth_app, _) = read_der_tlv(&auth_plain)?;
        if auth_app.tag != 0x62 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected Authenticator (APPLICATION 2)",
            ));
        }
        let (auth_seq, _) = read_der_tlv(auth_app.content)?;
        let mut auth_crealm = String::new();
        let mut auth_cname: Vec<String> = Vec::new();
        let mut auth_cusec: i64 = 0;
        let mut auth_ctime: Option<i64> = None;
        let mut subkey: Option<EncryptionKey> = None;
        let mut seq_num: u64 = 0;
        for ch in read_der_children(auth_seq.content)? {
            match ch.tag {
                0xa1 => {
                    let (r, _) = read_der_tlv(ch.content)?;
                    auth_crealm = std::str::from_utf8(r.content)
                        .map_err(|_| {
                            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid crealm")
                        })?
                        .to_string();
                }
                0xa2 => auth_cname = parse_principal_name(ch.content)?,
                0xa4 => {
                    let (u, _) = read_der_tlv(ch.content)?;
                    auth_cusec = parse_der_int(u.content)?;
                }
                0xa5 => {
                    let (t, _) = read_der_tlv(ch.content)?;
                    auth_ctime = Some(parse_generalized_time(t.content)?);
                }
                0xa6 => subkey = Some(parse_encryption_key(ch.content)?),
                0xa7 => {
                    let (s, _) = read_der_tlv(ch.content)?;
                    seq_num = parse_der_int(s.content)? as u64;
                }
                _ => {}
            }
        }
        if auth_crealm != tkt_crealm || auth_cname != tkt_cname || tkt_cname.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Authenticator principal does not match Ticket principal",
            ));
        }
        let ctime = auth_ctime.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Authenticator missing ctime",
            )
        })?;
        if (now_secs - ctime).abs() > self.allowed_clock_skew_secs {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                format!(
                    "Kerberos clock skew too great: ctime={ctime}, server_now={now_secs}"
                ),
            ));
        }

        // 6. Bounded replay cache check
        let replay_key = format!(
            "{}@{}:{}:{}",
            tkt_cname.join("/"),
            tkt_crealm,
            ctime,
            auth_cusec
        );
        {
            let mut rc = self.replay_cache.lock();
            rc.retain(|_, ts| (now_secs - *ts).abs() <= self.allowed_clock_skew_secs * 2);
            if rc.contains_key(&replay_key) {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    "Kerberos AP-REQ replay detected",
                ));
            }
            if rc.len() >= MAX_REPLAY_CACHE_ENTRIES {
                // Evict oldest 10% so memory stays strictly bounded under flood
                let mut entries: Vec<(String, i64)> =
                    rc.iter().map(|(k, &v)| (k.clone(), v)).collect();
                entries.sort_by_key(|(_, ts)| *ts);
                let evict_count = (MAX_REPLAY_CACHE_ENTRIES / 10).max(1);
                for (k, _) in entries.into_iter().take(evict_count) {
                    rc.remove(&k);
                }
            }
            rc.insert(replay_key, now_secs);
        }

        let effective_key = subkey.unwrap_or_else(|| session_key.clone());
        let local_user = principal_to_local(&tkt_cname, &tkt_crealm, &service_key.realm);
        let full_principal = format!("{}@{}", tkt_cname.join("/"), tkt_crealm);

        // 7. If mutual auth requested, respond with GSS-API AP-REP; else jump straight to RFC 4752 GSS_Wrap
        if (ap_options & AP_OPTION_MUTUAL_REQUIRED) != 0 {
            let enc_ap_rep_part = der_app(
                27,
                &der_seq(&[
                    der_ctx(0, &der_tlv(0x18, format_generalized_time(ctime).as_bytes())),
                    der_ctx(1, &der_int(auth_cusec)),
                    der_ctx(3, &der_int(seq_num as i64)),
                ]),
            );
            let ap_rep_cipher = krb5_encrypt(
                session_key.etype,
                &session_key.keyvalue,
                KEY_USAGE_AP_REP_ENC_PART,
                &enc_ap_rep_part,
            )?;
            let ap_rep = der_app(
                15,
                &der_seq(&[
                    der_ctx(0, &der_int(5)),
                    der_ctx(1, &der_int(15)),
                    der_ctx(
                        2,
                        &encode_encrypted_data(&EncryptedData {
                            etype: session_key.etype,
                            kvno: None,
                            cipher: ap_rep_cipher,
                        }),
                    ),
                ]),
            );
            let mut gss_body = Vec::with_capacity(KRB5_MECH_OID.len() + 2 + ap_rep.len());
            gss_body.extend_from_slice(KRB5_MECH_OID);
            gss_body.extend_from_slice(&[0x02, 0x00]); // TOK_ID AP-REP
            gss_body.extend_from_slice(&ap_rep);
            let response = der_app(0, &gss_body);

            Ok((
                GssapiServerSession {
                    step: GssapiStep::AwaitingMutualFinish,
                    client_principal: local_user,
                    full_principal,
                    session_key: effective_key,
                    seq_num,
                    ticket_endtime_ms,
                },
                response,
            ))
        } else {
            let server_wrap = build_gssapi_wrap_token(
                effective_key.etype,
                &effective_key.keyvalue,
                true,
                seq_num,
                &[0x01, 0x00, 0xff, 0xff], // QOP=auth(1), max_buf=0x00FFFF
            )?;
            Ok((
                GssapiServerSession {
                    step: GssapiStep::AwaitingClientSecurityLayer,
                    client_principal: local_user,
                    full_principal,
                    session_key: effective_key,
                    seq_num,
                    ticket_endtime_ms,
                },
                server_wrap,
            ))
        }
    }

    /// Continues an established RFC 4752 SASL/GSSAPI handshake until authenticated.
    /// Returns `(Some(principal), response_bytes)` when authentication completes,
    /// or `(None, challenge_bytes)` when another round-trip is required.
    pub fn continue_session(
        &self,
        session: &mut GssapiServerSession,
        client_bytes: &[u8],
    ) -> RkResult<(Option<String>, Vec<u8>)> {
        if client_bytes.len() > MAX_GSSAPI_TOKEN_BYTES {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI continuation token exceeds 64 KiB limit",
            ));
        }
        match session.step {
            GssapiStep::AwaitingMutualFinish => {
                // Client sends empty token after validating AP-REP; server now sends RFC 4752 security layer offer
                let server_wrap = build_gssapi_wrap_token(
                    session.session_key.etype,
                    &session.session_key.keyvalue,
                    true,
                    session.seq_num,
                    &[0x01, 0x00, 0xff, 0xff],
                )?;
                session.step = GssapiStep::AwaitingClientSecurityLayer;
                Ok((None, server_wrap))
            }
            GssapiStep::AwaitingClientSecurityLayer => {
                let unwrapped = verify_gssapi_wrap_token(
                    session.session_key.etype,
                    &session.session_key.keyvalue,
                    false,
                    client_bytes,
                )?;
                if unwrapped.len() < 4 || unwrapped[0] != 0x01 {
                    return Err(RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "GSSAPI client security layer must negotiate exact QOP=auth (0x01)",
                    ));
                }
                let authzid = std::str::from_utf8(&unwrapped[4..]).map_err(|_| {
                    RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "GSSAPI authzid contains invalid UTF-8",
                    )
                })?;
                let local_short = session.client_principal.trim_start_matches("User:");
                if !authzid.is_empty()
                    && authzid != local_short
                    && authzid != session.full_principal
                    && authzid != session.client_principal
                {
                    return Err(RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        format!(
                            "GSSAPI authzid '{authzid}' does not match authenticated principal '{}' ({})",
                            session.client_principal, session.full_principal
                        ),
                    ));
                }
                Ok((Some(session.client_principal.clone()), Vec::new()))
            }
        }
    }
}

/// Maps Kerberos principal to Kafka `User:<...>` format safely:
/// - Single-component primary in the broker's own realm maps to `User:<primary>`.
/// - Multi-component (`primary/instance`) or cross-realm principals retain their full qualified
///   identity (`User:<components>@<REALM>`) so `admin/evil@UNTRUSTED.COM` can NEVER impersonate `User:admin`.
fn principal_to_local(cname: &[String], client_realm: &str, service_realm: &str) -> String {
    if cname.len() == 1 && client_realm == service_realm && !cname[0].contains('/') && !cname[0].contains('@') {
        format!("User:{}", cname[0])
    } else {
        format!("User:{}@{client_realm}", cname.join("/"))
    }
}

/// Constructs a genuine RFC 4120/4121 encrypted GSS-API `AP-REQ` token (for client tools & tests).
#[allow(clippy::too_many_arguments)]
pub fn build_krb5_ap_req(
    service_key: &KeytabEntry,
    client_principal: &str,
    client_realm: &str,
    session_key: &[u8],
    ctime_secs: i64,
    cusec: i64,
    endtime_secs: i64,
    mutual_auth: bool,
) -> RkResult<Vec<u8>> {
    let sk = EncryptionKey {
        etype: service_key.etype,
        keyvalue: session_key.to_vec(),
    };
    let cname = vec![client_principal.to_string()];

    // EncTicketPart (APPLICATION 3)
    let enc_tkt = der_app(
        3,
        &der_seq(&[
            der_ctx(0, &der_bit_string_u32(0)),
            der_ctx(1, &encode_encryption_key(&sk)),
            der_ctx(2, &der_general_string(client_realm)),
            der_ctx(3, &encode_principal_name(1, &cname)),
            der_ctx(4, &der_seq(&[der_ctx(0, &der_int(1)), der_ctx(1, &der_octet_string(&[]))])),
            der_ctx(5, &der_tlv(0x18, format_generalized_time(ctime_secs).as_bytes())),
            der_ctx(7, &der_tlv(0x18, format_generalized_time(endtime_secs).as_bytes())),
        ]),
    );
    let tkt_cipher = krb5_encrypt(
        service_key.etype,
        &service_key.key,
        KEY_USAGE_TICKET_ENC_PART,
        &enc_tkt,
    )?;

    // Ticket (APPLICATION 1)
    let ticket = der_app(
        1,
        &der_seq(&[
            der_ctx(0, &der_int(5)),
            der_ctx(1, &der_general_string(&service_key.realm)),
            der_ctx(2, &encode_principal_name(2, &service_key.components)),
            der_ctx(
                3,
                &encode_encrypted_data(&EncryptedData {
                    etype: service_key.etype,
                    kvno: Some(service_key.kvno),
                    cipher: tkt_cipher,
                }),
            ),
        ]),
    );

    // Authenticator (APPLICATION 2)
    let authenticator = der_app(
        2,
        &der_seq(&[
            der_ctx(0, &der_int(5)),
            der_ctx(1, &der_general_string(client_realm)),
            der_ctx(2, &encode_principal_name(1, &cname)),
            der_ctx(4, &der_int(cusec)),
            der_ctx(5, &der_tlv(0x18, format_generalized_time(ctime_secs).as_bytes())),
            der_ctx(7, &der_int(1)),
        ]),
    );
    let auth_cipher = krb5_encrypt(
        service_key.etype,
        session_key,
        KEY_USAGE_AP_REQ_AUTHENTICATOR,
        &authenticator,
    )?;

    let ap_opts = if mutual_auth {
        AP_OPTION_MUTUAL_REQUIRED
    } else {
        0
    };
    let ap_req = der_app(
        14,
        &der_seq(&[
            der_ctx(0, &der_int(5)),
            der_ctx(1, &der_int(14)),
            der_ctx(2, &der_bit_string_u32(ap_opts)),
            der_ctx(3, &ticket),
            der_ctx(
                4,
                &encode_encrypted_data(&EncryptedData {
                    etype: service_key.etype,
                    kvno: None,
                    cipher: auth_cipher,
                }),
            ),
        ]),
    );

    let mut gss = Vec::with_capacity(KRB5_MECH_OID.len() + 2 + ap_req.len());
    gss.extend_from_slice(KRB5_MECH_OID);
    gss.extend_from_slice(&[0x01, 0x00]); // TOK_ID AP-REQ
    gss.extend_from_slice(&ap_req);
    Ok(der_app(0, &gss))
}
