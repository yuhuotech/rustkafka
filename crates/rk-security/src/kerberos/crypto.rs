//! RFC 3961 / RFC 3962 AES-CTS-HMAC-SHA1-96 cryptography in 100% safe Rust using `aws-lc-rs`.

use aws_lc_rs::cipher::{
    AES_128, AES_256, Algorithm, DecryptingKey, DecryptionContext, EncryptingKey, UnboundCipherKey,
};
use aws_lc_rs::hmac as aws_hmac;
use rand::RngCore;
use rk_common::{ErrorCode, RkError, RkResult};
use subtle::ConstantTimeEq;

use super::{ETYPE_AES128_CTS_HMAC_SHA1_96, ETYPE_AES256_CTS_HMAC_SHA1_96};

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

fn aes_cipher_alg(key_len: usize) -> RkResult<&'static Algorithm> {
    match key_len {
        16 => Ok(&AES_128),
        32 => Ok(&AES_256),
        other => Err(RkError::Security(format!(
            "invalid AES key length {other} (expected 16 or 32)"
        ))),
    }
}

fn aes_ecb_encrypt_block(key: &[u8], block: &mut [u8; 16]) -> RkResult<()> {
    let alg = aes_cipher_alg(key.len())?;
    let unbound = UnboundCipherKey::new(alg, key)
        .map_err(|_| RkError::Security("failed to construct AES key".into()))?;
    let enc = EncryptingKey::ecb(unbound)
        .map_err(|_| RkError::Security("failed to initialize AES-ECB encryptor".into()))?;
    enc.encrypt(block)
        .map_err(|_| RkError::Security("AES-ECB encryption failed".into()))?;
    Ok(())
}

fn aes_ecb_decrypt_block(key: &[u8], block: &mut [u8; 16]) -> RkResult<()> {
    let alg = aes_cipher_alg(key.len())?;
    let unbound = UnboundCipherKey::new(alg, key)
        .map_err(|_| RkError::Security("failed to construct AES key".into()))?;
    let dec = DecryptingKey::ecb(unbound)
        .map_err(|_| RkError::Security("failed to initialize AES-ECB decryptor".into()))?;
    dec.decrypt(block, DecryptionContext::None)
        .map_err(|_| RkError::Security("AES-ECB decryption failed".into()))?;
    Ok(())
}

/// RFC 3961 DK(base_key, usage || suffix) key derivation (`0xAA`=Ke, `0x55`=Ki, `0x99`=Kc).
pub(super) fn derive_usage_key(base_key: &[u8], usage: u32, suffix: u8) -> RkResult<Vec<u8>> {
    let mut constant = [0u8; 5];
    constant[..4].copy_from_slice(&usage.to_be_bytes());
    constant[4] = suffix;
    derive_krb_key(base_key, &constant)
}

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
    let (chunks, tail) = plaintext.as_chunks::<16>();
    if chunks.is_empty() {
        return Err(RkError::Security(
            "AES-CBC-CS3 requires at least 16 bytes".into(),
        ));
    }
    if chunks.len() == 1 && tail.is_empty() {
        let mut blk = chunks[0];
        aes_ecb_encrypt_block(key, &mut blk)?;
        return Ok(blk.to_vec());
    }
    let mut iv = [0u8; 16];

    if tail.is_empty() {
        let mut blocks = Vec::with_capacity(chunks.len());
        for &chunk in chunks {
            let mut blk = chunk;
            xor_block(&mut blk, &iv);
            aes_ecb_encrypt_block(key, &mut blk)?;
            iv = blk;
            blocks.push(blk);
        }
        // CS3 swaps the final two ciphertext blocks
        let n = blocks.len();
        blocks.swap(n - 2, n - 1);
        let mut out = Vec::with_capacity(plaintext.len());
        for b in blocks {
            out.extend_from_slice(&b);
        }
        return Ok(out);
    }

    let (leading, last_full) = chunks.split_at(chunks.len() - 1);
    let mut out = Vec::with_capacity(plaintext.len());
    for &chunk in leading {
        let mut blk = chunk;
        xor_block(&mut blk, &iv);
        aes_ecb_encrypt_block(key, &mut blk)?;
        iv = blk;
        out.extend_from_slice(&blk);
    }
    // Penultimate complete block -> E_{n-1}
    let mut e_prev = last_full[0];
    xor_block(&mut e_prev, &iv);
    aes_ecb_encrypt_block(key, &mut e_prev)?;

    // Partial tail padded with zeroes XOR E_{n-1} -> C_{n-1}
    let mut last_padded = [0u8; 16];
    last_padded[..tail.len()].copy_from_slice(tail);
    xor_block(&mut last_padded, &e_prev);
    aes_ecb_encrypt_block(key, &mut last_padded)?;

    out.extend_from_slice(&last_padded);
    out.extend_from_slice(&e_prev[..tail.len()]);
    Ok(out)
}

/// RFC 3962 AES-CBC-CS3 ciphertext stealing decryption (IV = 0).
fn aes_cbc_cs3_decrypt(key: &[u8], ciphertext: &[u8]) -> RkResult<Vec<u8>> {
    let (chunks, tail) = ciphertext.as_chunks::<16>();
    if chunks.is_empty() {
        return Err(RkError::Security(
            "AES-CBC-CS3 ciphertext shorter than 16 bytes".into(),
        ));
    }
    if chunks.len() == 1 && tail.is_empty() {
        let mut blk = chunks[0];
        aes_ecb_decrypt_block(key, &mut blk)?;
        return Ok(blk.to_vec());
    }
    let mut iv = [0u8; 16];

    if tail.is_empty() {
        let mut blocks = chunks.to_vec();
        let n = blocks.len();
        blocks.swap(n - 2, n - 1);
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

    let (leading, last_full) = chunks.split_at(chunks.len() - 1);
    let mut out = Vec::with_capacity(ciphertext.len());
    for &c in leading {
        let mut blk = c;
        aes_ecb_decrypt_block(key, &mut blk)?;
        xor_block(&mut blk, &iv);
        iv = c;
        out.extend_from_slice(&blk);
    }

    let rem = tail.len();
    let mut d = last_full[0];
    aes_ecb_decrypt_block(key, &mut d)?;

    let mut e_prev = [0u8; 16];
    e_prev[..rem].copy_from_slice(tail);
    e_prev[rem..].copy_from_slice(&d[rem..]);

    let mut p_tail = [0u8; 16];
    p_tail[..rem].copy_from_slice(tail);
    xor_block(&mut p_tail, &d);

    let mut p_penult = e_prev;
    aes_ecb_decrypt_block(key, &mut p_penult)?;
    xor_block(&mut p_penult, &iv);

    out.extend_from_slice(&p_penult);
    out.extend_from_slice(&p_tail[..rem]);
    Ok(out)
}

pub(super) fn hmac_sha1_96(key: &[u8], data: &[u8]) -> [u8; 12] {
    let k = aws_hmac::Key::new(aws_hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, key);
    let tag = aws_hmac::sign(&k, data);
    let mut out = [0u8; 12];
    out.copy_from_slice(&tag.as_ref()[..12]);
    out
}

pub(super) fn validate_etype_key(etype: i32, key: &[u8]) -> RkResult<()> {
    match (etype, key.len()) {
        (ETYPE_AES128_CTS_HMAC_SHA1_96, 16) | (ETYPE_AES256_CTS_HMAC_SHA1_96, 32) => Ok(()),
        _ => Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            format!(
                "unsupported Kerberos etype={etype} with key_len={}",
                key.len()
            ),
        )),
    }
}

/// Encrypts Kerberos data using RFC 3962 `aes128/256-cts-hmac-sha1-96`.
pub fn krb5_encrypt(
    etype: i32,
    base_key: &[u8],
    usage: u32,
    plaintext: &[u8],
) -> RkResult<Vec<u8>> {
    validate_etype_key(etype, base_key)?;
    let ke = derive_usage_key(base_key, usage, 0xAA)?;
    let ki = derive_usage_key(base_key, usage, 0x55)?;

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
pub fn krb5_decrypt(
    etype: i32,
    base_key: &[u8],
    usage: u32,
    ciphertext: &[u8],
) -> RkResult<Vec<u8>> {
    validate_etype_key(etype, base_key)?;
    if ciphertext.len() < 28 {
        return Err(RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "Kerberos ciphertext too short",
        ));
    }
    let ke = derive_usage_key(base_key, usage, 0xAA)?;
    let ki = derive_usage_key(base_key, usage, 0x55)?;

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
