//! Minimal ASN.1 DER codec for RFC 4120 Kerberos messages backed by `crate::der`.

use std::fmt;

use rk_common::{ErrorCode, RkError, RkResult};

use crate::der::{read_der_tlv as read_checked_tlv, write_der_length};

#[derive(Debug, Clone)]
pub(super) struct DerItem<'a> {
    pub tag: u8,
    pub content: &'a [u8],
}

pub(super) fn read_der_tlv(input: &[u8]) -> RkResult<(DerItem<'_>, &[u8])> {
    let (tag, content, rest) = read_checked_tlv(input).ok_or_else(|| {
        RkError::kafka(
            ErrorCode::SaslAuthenticationFailed,
            "invalid or truncated ASN.1 DER element",
        )
    })?;
    Ok((DerItem { tag, content }, rest))
}

pub(super) fn read_der_children(mut input: &[u8]) -> RkResult<Vec<DerItem<'_>>> {
    let mut items = Vec::new();
    while !input.is_empty() {
        let (item, rest) = read_der_tlv(input)?;
        items.push(item);
        input = rest;
    }
    Ok(items)
}

pub(super) fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(content.len() + 6);
    out.push(tag);
    write_der_length(&mut out, content.len());
    out.extend_from_slice(content);
    out
}

pub(super) fn der_int(val: i64) -> Vec<u8> {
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

pub(super) fn parse_der_int(content: &[u8]) -> RkResult<i64> {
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

pub(super) fn der_ctx(num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0xa0 | num, inner)
}

pub(super) fn der_seq(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut body = Vec::new();
    for p in parts {
        body.extend_from_slice(p);
    }
    der_tlv(0x30, &body)
}

pub(super) fn der_app(num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0x60 | num, inner)
}

pub(super) fn der_general_string(s: &str) -> Vec<u8> {
    der_tlv(0x1b, s.as_bytes())
}

pub(super) fn der_octet_string(b: &[u8]) -> Vec<u8> {
    der_tlv(0x04, b)
}

pub(super) fn der_bit_string_u32(bits: u32) -> Vec<u8> {
    let mut buf = [0u8; 5];
    buf[0] = 0; // unused bits
    buf[1..5].copy_from_slice(&bits.to_be_bytes());
    der_tlv(0x03, &buf)
}

/// Formats UNIX timestamp (seconds) into Kerberos GeneralizedTime (`YYYYMMDDHHMMSSZ`).
pub(super) fn format_generalized_time(unix_secs: i64) -> String {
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
pub(super) fn parse_generalized_time(raw: &[u8]) -> RkResult<i64> {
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
    let year: i64 = s[0..4]
        .parse()
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid year in time"))?;
    let month: i64 = s[4..6].parse().map_err(|_| {
        RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid month in time")
    })?;
    let day: i64 = s[6..8]
        .parse()
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid day in time"))?;
    let hour: i64 = s[8..10]
        .parse()
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid hour in time"))?;
    let minute: i64 = s[10..12]
        .parse()
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid min in time"))?;
    let second: i64 = s[12..14]
        .parse()
        .map_err(|_| RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid sec in time"))?;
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

pub(super) fn encode_principal_name(name_type: i64, components: &[String]) -> Vec<u8> {
    let strs: Vec<Vec<u8>> = components.iter().map(|c| der_general_string(c)).collect();
    der_seq(&[der_ctx(0, &der_int(name_type)), der_ctx(1, &der_seq(&strs))])
}

pub(super) fn parse_principal_name(content: &[u8]) -> RkResult<Vec<String>> {
    let (seq, _) = read_der_tlv(content)?;
    let children = read_der_children(seq.content)?;
    for ch in children {
        if ch.tag == 0xa1 {
            let (name_seq, _) = read_der_tlv(ch.content)?;
            let mut parts = Vec::new();
            for s in read_der_children(name_seq.content)? {
                let text = std::str::from_utf8(s.content).map_err(|_| {
                    RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "invalid principal utf8",
                    )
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
pub(super) struct EncryptedData {
    pub etype: i32,
    pub kvno: Option<u32>,
    pub cipher: Vec<u8>,
}

pub(super) fn encode_encrypted_data(ed: &EncryptedData) -> Vec<u8> {
    let mut fields = vec![der_ctx(0, &der_int(i64::from(ed.etype)))];
    if let Some(kvno) = ed.kvno {
        fields.push(der_ctx(1, &der_int(i64::from(kvno))));
    }
    fields.push(der_ctx(2, &der_octet_string(&ed.cipher)));
    der_seq(&fields)
}

pub(super) fn parse_encrypted_data(content: &[u8]) -> RkResult<EncryptedData> {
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
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncryptedData missing etype",
            )
        })?,
        kvno,
        cipher: cipher.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncryptedData missing cipher",
            )
        })?,
    })
}

#[derive(Clone)]
pub(super) struct EncryptionKey {
    pub etype: i32,
    pub keyvalue: Vec<u8>,
}

impl fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptionKey")
            .field("etype", &self.etype)
            .field(
                "keyvalue",
                &format!("[REDACTED {} bytes]", self.keyvalue.len()),
            )
            .finish()
    }
}

pub(super) fn encode_encryption_key(k: &EncryptionKey) -> Vec<u8> {
    der_seq(&[
        der_ctx(0, &der_int(i64::from(k.etype))),
        der_ctx(1, &der_octet_string(&k.keyvalue)),
    ])
}

pub(super) fn parse_encryption_key(content: &[u8]) -> RkResult<EncryptionKey> {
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
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncryptionKey missing etype",
            )
        })?,
        keyvalue: keyvalue.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncryptionKey missing value",
            )
        })?,
    })
}
