use std::io::{Read, Write};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::Compression as GzipLevel;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rk_common::{ErrorCode, RkError, RkResult};

/// Xerial Snappy framing magic header used by official Java Kafka clients.
const XERIAL_SNAPPY_MAGIC: &[u8; 8] = b"\x82SNAPPY\x00";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompressionType {
    None = 0,
    Gzip = 1,
    Snappy = 2,
    Lz4 = 3,
    Zstd = 4,
}

impl CompressionType {
    pub fn from_attributes(attributes: i16) -> RkResult<Self> {
        match (attributes & 0x07) as u8 {
            0 => Ok(Self::None),
            1 => Ok(Self::Gzip),
            2 => Ok(Self::Snappy),
            3 => Ok(Self::Lz4),
            4 => Ok(Self::Zstd),
            other => Err(RkError::kafka(
                ErrorCode::UnsupportedCompressionType,
                format!("unsupported compression codec: {other}"),
            )),
        }
    }

    pub fn from_name(name: &str) -> RkResult<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "none" | "uncompressed" | "producer" => Ok(Self::None),
            "gzip" => Ok(Self::Gzip),
            "snappy" => Ok(Self::Snappy),
            "lz4" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd),
            other => Err(RkError::kafka(
                ErrorCode::UnsupportedCompressionType,
                format!("unknown compression name: {other}"),
            )),
        }
    }
}

pub fn compress(codec: CompressionType, input: &[u8]) -> RkResult<Bytes> {
    match codec {
        CompressionType::None => Ok(Bytes::copy_from_slice(input)),
        CompressionType::Gzip => {
            let mut enc = GzEncoder::new(Vec::new(), GzipLevel::default());
            enc.write_all(input)?;
            Ok(Bytes::from(enc.finish()?))
        }
        CompressionType::Snappy => {
            // Emit Kafka-compatible xerial Snappy framed format
            let mut out = BytesMut::new();
            out.put_slice(XERIAL_SNAPPY_MAGIC);
            out.put_u32(1); // version
            out.put_u32(1); // min compatible version
            let mut enc = snap::raw::Encoder::new();
            for chunk in input.chunks(32 * 1024) {
                let compressed = enc
                    .compress_vec(chunk)
                    .map_err(|e| RkError::CorruptData(format!("snappy compress error: {e}")))?;
                out.put_u32(compressed.len() as u32);
                out.put_slice(&compressed);
            }
            Ok(out.freeze())
        }
        CompressionType::Lz4 => {
            let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
            enc.write_all(input)?;
            let out = enc
                .finish()
                .map_err(|e| RkError::CorruptData(format!("lz4 compress error: {e}")))?;
            Ok(Bytes::from(out))
        }
        CompressionType::Zstd => {
            let out = zstd::stream::encode_all(input, 3)
                .map_err(|e| RkError::CorruptData(format!("zstd compress error: {e}")))?;
            Ok(Bytes::from(out))
        }
    }
}

pub fn decompress(codec: CompressionType, input: &[u8]) -> RkResult<Bytes> {
    match codec {
        CompressionType::None => Ok(Bytes::copy_from_slice(input)),
        CompressionType::Gzip => {
            let mut dec = GzDecoder::new(input);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .map_err(|e| RkError::CorruptData(format!("gzip decompress error: {e}")))?;
            Ok(Bytes::from(out))
        }
        CompressionType::Snappy => {
            let mut dec = snap::raw::Decoder::new();
            if input.len() >= 16 && &input[..8] == XERIAL_SNAPPY_MAGIC {
                let mut cursor = &input[16..];
                let mut out = Vec::new();
                while cursor.remaining() >= 4 {
                    let chunk_len = cursor.get_u32() as usize;
                    if cursor.remaining() < chunk_len {
                        return Err(RkError::CorruptData("truncated xerial snappy chunk".into()));
                    }
                    let chunk = &cursor[..chunk_len];
                    cursor.advance(chunk_len);
                    let plain = dec
                        .decompress_vec(chunk)
                        .map_err(|e| RkError::CorruptData(format!("snappy chunk error: {e}")))?;
                    out.extend_from_slice(&plain);
                }
                Ok(Bytes::from(out))
            } else {
                let plain = dec
                    .decompress_vec(input)
                    .map_err(|e| RkError::CorruptData(format!("raw snappy error: {e}")))?;
                Ok(Bytes::from(plain))
            }
        }
        CompressionType::Lz4 => {
            let mut dec = lz4_flex::frame::FrameDecoder::new(input);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .map_err(|e| RkError::CorruptData(format!("lz4 decompress error: {e}")))?;
            Ok(Bytes::from(out))
        }
        CompressionType::Zstd => {
            let out = zstd::stream::decode_all(input)
                .map_err(|e| RkError::CorruptData(format!("zstd decompress error: {e}")))?;
            Ok(Bytes::from(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_five_codecs_roundtrip() {
        let payload = b"rustkafka-compression-payload-".repeat(64);
        for codec in [
            CompressionType::None,
            CompressionType::Gzip,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let compressed = compress(codec, &payload).unwrap();
            let plain = decompress(codec, &compressed).unwrap();
            assert_eq!(plain.as_ref(), payload.as_slice(), "failed for {codec:?}");
        }
    }

    #[test]
    fn raw_snappy_fallback_and_codec_parsing() {
        let payload = b"raw-snappy-message-body";
        let raw = snap::raw::Encoder::new().compress_vec(payload).unwrap();
        let plain = decompress(CompressionType::Snappy, &raw).unwrap();
        assert_eq!(plain.as_ref(), payload);

        assert_eq!(CompressionType::from_name("gzip").unwrap(), CompressionType::Gzip);
        assert_eq!(CompressionType::from_name("snappy").unwrap(), CompressionType::Snappy);
        assert_eq!(CompressionType::from_name("lz4").unwrap(), CompressionType::Lz4);
        assert_eq!(CompressionType::from_name("zstd").unwrap(), CompressionType::Zstd);
        assert_eq!(CompressionType::from_name("none").unwrap(), CompressionType::None);
        assert!(CompressionType::from_name("brotli").is_err());
        assert!(CompressionType::from_attributes(7).is_err());
    }
}
