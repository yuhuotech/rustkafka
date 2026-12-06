use std::ops::{Deref, DerefMut};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rk_common::{RkError, RkResult};
use uuid::Uuid;

/// Zero-copy vectored encoder buffer. Small protocol metadata writes directly into `cur`,
/// while large `Bytes` payloads (>= 4 KB, e.g. Fetch `records`) are appended by refcount
/// without copying so `handle_connection` can transmit them via `writev(2)`.
#[derive(Debug, Default)]
pub struct EncodeBuf {
    vectored: bool,
    chunks: Vec<Bytes>,
    cur: BytesMut,
}

impl EncodeBuf {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            vectored: false,
            chunks: Vec::new(),
            cur: BytesMut::with_capacity(cap),
        }
    }

    pub fn vectored(header_cap: usize) -> Self {
        let mut chunks = Vec::with_capacity(16);
        chunks.push(Bytes::new()); // Slot 0 reserved for 4-byte frame length prefix
        Self {
            vectored: true,
            chunks,
            cur: BytesMut::with_capacity(header_cap),
        }
    }

    #[inline]
    pub fn put_zero_copy_bytes(&mut self, data: &Bytes) {
        if self.vectored && data.len() >= 4096 {
            if !self.cur.is_empty() {
                self.chunks.push(self.cur.split().freeze());
            }
            self.chunks.push(data.clone());
        } else {
            self.cur.put_slice(data);
        }
    }

    pub fn finish_vectored_frame(mut self) -> RkResult<Vec<Bytes>> {
        if !self.vectored {
            let body = self.cur.freeze();
            let body_len = i32::try_from(body.len())
                .map_err(|_| RkError::Protocol(format!("frame exceeds i32::MAX: {}", body.len())))?;
            return Ok(vec![Bytes::copy_from_slice(&body_len.to_be_bytes()), body]);
        }
        if !self.cur.is_empty() {
            self.chunks.push(self.cur.freeze());
        }
        let body_len: usize = self.chunks[1..].iter().map(Bytes::len).sum();
        let body_len_i32 = i32::try_from(body_len)
            .map_err(|_| RkError::Protocol(format!("vectored frame exceeds i32::MAX: {body_len}")))?;
        self.chunks[0] = Bytes::copy_from_slice(&body_len_i32.to_be_bytes());
        Ok(self.chunks)
    }

    pub fn freeze(mut self) -> Bytes {
        if !self.vectored {
            return self.cur.freeze();
        }
        if !self.cur.is_empty() {
            self.chunks.push(self.cur.freeze());
        }
        let total: usize = self.chunks[1..].iter().map(Bytes::len).sum();
        let mut flat = BytesMut::with_capacity(total);
        for c in &self.chunks[1..] {
            flat.put_slice(c);
        }
        flat.freeze()
    }
}

impl Deref for EncodeBuf {
    type Target = BytesMut;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.cur
    }
}

impl DerefMut for EncodeBuf {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.cur
    }
}

pub trait VersionedCodec: Sized {
    fn encode(&self, buf: &mut EncodeBuf, version: i16) -> RkResult<()>;
    fn decode(buf: &mut Bytes, version: i16) -> RkResult<Self>;
}

#[inline]
fn ensure_remaining(buf: &Bytes, needed: usize) -> RkResult<()> {
    if buf.remaining() < needed {
        return Err(RkError::Protocol(format!(
            "unexpected EOF: need {needed} bytes, remaining {}",
            buf.remaining()
        )));
    }
    Ok(())
}

pub fn read_bool(buf: &mut Bytes) -> RkResult<bool> {
    ensure_remaining(buf, 1)?;
    Ok(buf.get_u8() != 0)
}

pub fn read_i8(buf: &mut Bytes) -> RkResult<i8> {
    ensure_remaining(buf, 1)?;
    Ok(buf.get_i8())
}

pub fn read_i16(buf: &mut Bytes) -> RkResult<i16> {
    ensure_remaining(buf, 2)?;
    Ok(buf.get_i16())
}

pub fn read_u16(buf: &mut Bytes) -> RkResult<u16> {
    ensure_remaining(buf, 2)?;
    Ok(buf.get_u16())
}

pub fn read_i32(buf: &mut Bytes) -> RkResult<i32> {
    ensure_remaining(buf, 4)?;
    Ok(buf.get_i32())
}

pub fn read_u32(buf: &mut Bytes) -> RkResult<u32> {
    ensure_remaining(buf, 4)?;
    Ok(buf.get_u32())
}

pub fn read_i64(buf: &mut Bytes) -> RkResult<i64> {
    ensure_remaining(buf, 8)?;
    Ok(buf.get_i64())
}

pub fn read_f64(buf: &mut Bytes) -> RkResult<f64> {
    ensure_remaining(buf, 8)?;
    Ok(buf.get_f64())
}

pub fn read_uuid(buf: &mut Bytes) -> RkResult<Uuid> {
    ensure_remaining(buf, 16)?;
    let mut raw = [0u8; 16];
    buf.copy_to_slice(&mut raw);
    Ok(Uuid::from_bytes(raw))
}

pub fn read_exact_bytes(buf: &mut Bytes, len: usize) -> RkResult<Bytes> {
    ensure_remaining(buf, len)?;
    Ok(buf.split_to(len))
}

/// Kafka unsigned varint (LEB128 up to 5 bytes, used by flexible versions).
pub fn write_uvarint(buf: &mut BytesMut, mut value: u32) {
    while (value & !0x7f) != 0 {
        buf.put_u8(((value & 0x7f) as u8) | 0x80);
        value >>= 7;
    }
    buf.put_u8(value as u8);
}

pub fn read_uvarint(buf: &mut Bytes) -> RkResult<u32> {
    let mut value: u32 = 0;
    let mut shift: u32 = 0;
    loop {
        ensure_remaining(buf, 1)?;
        let byte = buf.get_u8();
        if shift > 28 || (shift == 28 && (byte & 0xf0) != 0) {
            return Err(RkError::Protocol("unsigned varint overflow".into()));
        }
        value |= u32::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            return Ok(value);
        }
        shift += 7;
    }
}

/// Kafka signed ZigZag varint (i32, used in RecordBatch v2).
pub fn write_varint(buf: &mut BytesMut, value: i32) {
    let zz = ((value << 1) ^ (value >> 31)) as u32;
    write_uvarint(buf, zz);
}

pub fn read_varint(buf: &mut Bytes) -> RkResult<i32> {
    let zz = read_uvarint(buf)?;
    Ok(((zz >> 1) as i32) ^ -((zz & 1) as i32))
}

/// Kafka signed ZigZag varlong (i64, used in RecordBatch v2).
pub fn write_varlong(buf: &mut BytesMut, value: i64) {
    let mut zz = ((value << 1) ^ (value >> 63)) as u64;
    while (zz & !0x7f) != 0 {
        buf.put_u8(((zz & 0x7f) as u8) | 0x80);
        zz >>= 7;
    }
    buf.put_u8(zz as u8);
}

pub fn read_varlong(buf: &mut Bytes) -> RkResult<i64> {
    let mut value: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        ensure_remaining(buf, 1)?;
        let byte = buf.get_u8();
        if shift > 63 || (shift == 63 && byte > 1) {
            return Err(RkError::Protocol("varlong overflow".into()));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            let signed = ((value >> 1) as i64) ^ -((value & 1) as i64);
            return Ok(signed);
        }
        shift += 7;
    }
}

pub fn write_string(buf: &mut BytesMut, s: &str, compact: bool) -> RkResult<()> {
    let bytes = s.as_bytes();
    if compact {
        let len = u32::try_from(bytes.len())
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| RkError::Protocol("compact string length overflow".into()))?;
        write_uvarint(buf, len);
    } else {
        let len = i16::try_from(bytes.len()).map_err(|_| {
            RkError::Protocol(format!(
                "non-compact string length {} exceeds i16::MAX",
                bytes.len()
            ))
        })?;
        buf.put_i16(len);
    }
    buf.put_slice(bytes);
    Ok(())
}

pub fn write_opt_string(
    buf: &mut BytesMut,
    s: Option<&str>,
    compact: bool,
    nullable: bool,
) -> RkResult<()> {
    match s {
        None => {
            if !nullable {
                return Err(RkError::Protocol("null string for non-nullable field".into()));
            }
            if compact {
                write_uvarint(buf, 0);
            } else {
                buf.put_i16(-1);
            }
            Ok(())
        }
        Some(v) => write_string(buf, v, compact),
    }
}

pub fn read_string(buf: &mut Bytes, compact: bool) -> RkResult<String> {
    let len = if compact {
        let raw = read_uvarint(buf)?;
        if raw == 0 {
            return Err(RkError::Protocol("unexpected null compact string".into()));
        }
        (raw - 1) as usize
    } else {
        let raw = read_i16(buf)?;
        if raw < 0 {
            return Err(RkError::Protocol("unexpected null string".into()));
        }
        raw as usize
    };
    let slice = read_exact_bytes(buf, len)?;
    String::from_utf8(slice.to_vec())
        .map_err(|e| RkError::Protocol(format!("invalid UTF-8 string: {e}")))
}

pub fn read_opt_string(
    buf: &mut Bytes,
    compact: bool,
    nullable: bool,
) -> RkResult<Option<String>> {
    let len_opt = if compact {
        let raw = read_uvarint(buf)?;
        if raw == 0 { None } else { Some((raw - 1) as usize) }
    } else {
        let raw = read_i16(buf)?;
        if raw == -1 {
            None
        } else if raw < -1 {
            return Err(RkError::Protocol(format!("invalid negative string length: {raw}")));
        } else {
            Some(raw as usize)
        }
    };
    match len_opt {
        None => {
            if !nullable {
                return Err(RkError::Protocol("null string in non-nullable version".into()));
            }
            Ok(None)
        }
        Some(len) => {
            let slice = read_exact_bytes(buf, len)?;
            let s = String::from_utf8(slice.to_vec())
                .map_err(|e| RkError::Protocol(format!("invalid UTF-8 string: {e}")))?;
            Ok(Some(s))
        }
    }
}

pub fn write_bytes(buf: &mut EncodeBuf, data: &Bytes, compact: bool) -> RkResult<()> {
    if compact {
        let len = u32::try_from(data.len())
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| RkError::Protocol("compact bytes length overflow".into()))?;
        write_uvarint(buf, len);
    } else {
        let len = i32::try_from(data.len()).map_err(|_| {
            RkError::Protocol(format!("non-compact bytes length {} exceeds i32::MAX", data.len()))
        })?;
        buf.put_i32(len);
    }
    buf.put_zero_copy_bytes(data);
    Ok(())
}

pub fn write_opt_bytes(
    buf: &mut EncodeBuf,
    data: Option<&Bytes>,
    compact: bool,
    nullable: bool,
) -> RkResult<()> {
    match data {
        None => {
            if !nullable {
                return Err(RkError::Protocol("null bytes for non-nullable field".into()));
            }
            if compact {
                write_uvarint(buf, 0);
            } else {
                buf.put_i32(-1);
            }
            Ok(())
        }
        Some(v) => write_bytes(buf, v, compact),
    }
}

pub fn read_bytes(buf: &mut Bytes, compact: bool) -> RkResult<Bytes> {
    let len = if compact {
        let raw = read_uvarint(buf)?;
        if raw == 0 {
            return Err(RkError::Protocol("unexpected null compact bytes".into()));
        }
        (raw - 1) as usize
    } else {
        let raw = read_i32(buf)?;
        if raw < 0 {
            return Err(RkError::Protocol("unexpected null bytes".into()));
        }
        raw as usize
    };
    read_exact_bytes(buf, len)
}

pub fn read_opt_bytes(buf: &mut Bytes, compact: bool, nullable: bool) -> RkResult<Option<Bytes>> {
    let len_opt = if compact {
        let raw = read_uvarint(buf)?;
        if raw == 0 { None } else { Some((raw - 1) as usize) }
    } else {
        let raw = read_i32(buf)?;
        if raw == -1 {
            None
        } else if raw < -1 {
            return Err(RkError::Protocol(format!("invalid negative bytes length: {raw}")));
        } else {
            Some(raw as usize)
        }
    };
    match len_opt {
        None => {
            if !nullable {
                return Err(RkError::Protocol("null bytes in non-nullable version".into()));
            }
            Ok(None)
        }
        Some(len) => Ok(Some(read_exact_bytes(buf, len)?)),
    }
}

pub fn write_array_len(buf: &mut BytesMut, len: usize, compact: bool) -> RkResult<()> {
    if compact {
        let v = u32::try_from(len)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| RkError::Protocol("compact array length overflow".into()))?;
        write_uvarint(buf, v);
    } else {
        let v = i32::try_from(len)
            .map_err(|_| RkError::Protocol(format!("array length {len} exceeds i32::MAX")))?;
        buf.put_i32(v);
    }
    Ok(())
}

pub fn write_array_null(buf: &mut BytesMut, compact: bool) {
    if compact {
        write_uvarint(buf, 0);
    } else {
        buf.put_i32(-1);
    }
}

pub fn read_array_len(buf: &mut Bytes, compact: bool) -> RkResult<usize> {
    if compact {
        let raw = read_uvarint(buf)?;
        if raw == 0 {
            return Err(RkError::Protocol("unexpected null compact array".into()));
        }
        Ok((raw - 1) as usize)
    } else {
        let raw = read_i32(buf)?;
        if raw < 0 {
            return Err(RkError::Protocol("unexpected null array".into()));
        }
        Ok(raw as usize)
    }
}

pub fn read_opt_array_len(
    buf: &mut Bytes,
    compact: bool,
    nullable: bool,
) -> RkResult<Option<usize>> {
    let res = if compact {
        let raw = read_uvarint(buf)?;
        if raw == 0 { None } else { Some((raw - 1) as usize) }
    } else {
        let raw = read_i32(buf)?;
        if raw == -1 {
            None
        } else if raw < -1 {
            return Err(RkError::Protocol(format!("invalid negative array length: {raw}")));
        } else {
            Some(raw as usize)
        }
    };
    if res.is_none() && !nullable {
        return Err(RkError::Protocol("null array in non-nullable version".into()));
    }
    Ok(res)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn uvarint_roundtrip(v in any::<u32>()) {
            let mut b = BytesMut::new();
            write_uvarint(&mut b, v);
            let mut frozen = b.freeze();
            prop_assert_eq!(read_uvarint(&mut frozen).unwrap(), v);
            prop_assert!(frozen.is_empty());
        }

        #[test]
        fn varint_roundtrip(v in any::<i32>()) {
            let mut b = BytesMut::new();
            write_varint(&mut b, v);
            let mut frozen = b.freeze();
            prop_assert_eq!(read_varint(&mut frozen).unwrap(), v);
            prop_assert!(frozen.is_empty());
        }

        #[test]
        fn varlong_roundtrip(v in any::<i64>()) {
            let mut b = BytesMut::new();
            write_varlong(&mut b, v);
            let mut frozen = b.freeze();
            prop_assert_eq!(read_varlong(&mut frozen).unwrap(), v);
            prop_assert!(frozen.is_empty());
        }
    }

    #[test]
    fn strings_bytes_and_arrays_both_modes() {
        for compact in [false, true] {
            let mut b = EncodeBuf::new();
            write_string(&mut b, "hello-kafka", compact).unwrap();
            write_opt_string(&mut b, None, compact, true).unwrap();
            write_opt_string(&mut b, Some("opt"), compact, true).unwrap();
            write_bytes(&mut b, &Bytes::from_static(b"abc"), compact).unwrap();
            write_opt_bytes(&mut b, None, compact, true).unwrap();
            write_array_len(&mut b, 3, compact).unwrap();
            write_array_null(&mut b, compact);

            let mut f = b.freeze();
            assert_eq!(read_string(&mut f, compact).unwrap(), "hello-kafka");
            assert_eq!(read_opt_string(&mut f, compact, true).unwrap(), None);
            assert_eq!(read_opt_string(&mut f, compact, true).unwrap().as_deref(), Some("opt"));
            assert_eq!(read_bytes(&mut f, compact).unwrap(), Bytes::from_static(b"abc"));
            assert_eq!(read_opt_bytes(&mut f, compact, true).unwrap(), None);
            assert_eq!(read_array_len(&mut f, compact).unwrap(), 3);
            assert_eq!(read_opt_array_len(&mut f, compact, true).unwrap(), None);
            assert!(f.is_empty());
        }

        // Error paths
        let mut b = EncodeBuf::new();
        assert!(write_opt_string(&mut b, None, false, false).is_err());
        assert!(write_opt_bytes(&mut b, None, true, false).is_err());
        let mut empty = Bytes::new();
        assert!(read_i32(&mut empty).is_err());
        assert!(read_uvarint(&mut empty).is_err());
        let mut overflow = Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0xff]);
        assert!(read_uvarint(&mut overflow).is_err());
    }
}
