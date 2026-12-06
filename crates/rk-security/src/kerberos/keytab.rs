use std::fmt;

use rk_common::{RkError, RkResult};

/// Standard MIT `krb5.keytab` entry (file format v0x0502).
#[derive(Clone, PartialEq, Eq)]
pub struct KeytabEntry {
    pub realm: String,
    pub components: Vec<String>,
    pub name_type: u32,
    pub timestamp: u32,
    pub kvno: u32,
    pub etype: i32,
    pub key: Vec<u8>,
}

impl fmt::Debug for KeytabEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeytabEntry")
            .field("realm", &self.realm)
            .field("components", &self.components)
            .field("name_type", &self.name_type)
            .field("timestamp", &self.timestamp)
            .field("kvno", &self.kvno)
            .field("etype", &self.etype)
            .field("key", &format!("[REDACTED {} bytes]", self.key.len()))
            .finish()
    }
}

fn read_u16(b: &[u8], idx: &mut usize) -> RkResult<u16> {
    let end = idx
        .checked_add(2)
        .filter(|&e| e <= b.len())
        .ok_or_else(|| RkError::Security("truncated keytab u16".into()))?;
    let v = u16::from_be_bytes([b[*idx], b[*idx + 1]]);
    *idx = end;
    Ok(v)
}

fn read_u32(b: &[u8], idx: &mut usize) -> RkResult<u32> {
    let end = idx
        .checked_add(4)
        .filter(|&e| e <= b.len())
        .ok_or_else(|| RkError::Security("truncated keytab u32".into()))?;
    let v = u32::from_be_bytes([b[*idx], b[*idx + 1], b[*idx + 2], b[*idx + 3]]);
    *idx = end;
    Ok(v)
}

fn read_str(b: &[u8], idx: &mut usize) -> RkResult<String> {
    let l = read_u16(b, idx)? as usize;
    let end = idx
        .checked_add(l)
        .filter(|&e| e <= b.len())
        .ok_or_else(|| RkError::Security("truncated keytab string".into()))?;
    let s = std::str::from_utf8(&b[*idx..end])
        .map_err(|_| RkError::Security("invalid UTF-8 in keytab".into()))?
        .to_string();
    *idx = end;
    Ok(s)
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
        let entry_end = pos
            .checked_add(entry_len)
            .filter(|&e| e <= raw.len())
            .ok_or_else(|| RkError::Security("truncated keytab entry".into()))?;
        let buf = &raw[pos..entry_end];
        pos = entry_end;

        let mut i = 0usize;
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
        let key_end = i
            .checked_add(key_len)
            .filter(|&e| e <= buf.len())
            .ok_or_else(|| RkError::Security("truncated keytab key bytes".into()))?;
        let key = buf[i..key_end].to_vec();
        i = key_end;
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
