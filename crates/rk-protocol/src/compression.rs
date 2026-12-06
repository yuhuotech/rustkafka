//! Kafka record-batch compression codecs (None, Gzip, Xerial/raw Snappy, LZ4, Zstd)
//! with bounded decompression to defend against decompression bombs.

use std::io::{Read, Write};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::Compression as GzipLevel;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rk_common::{ErrorCode, RkError, RkResult};

/// Xerial Snappy framing magic header used by official Java Kafka clients.
const XERIAL_SNAPPY_MAGIC: &[u8; 8] = b"\x82SNAPPY\x00";

/// Default maximum decompressed batch payload size (64 MiB) to defend against decompression bombs.
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// Supported Kafka RecordBatch compression algorithms.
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

    /// Parses a Kafka topic/client compression codec name (`"producer"` maps to `None`,
    /// meaning retain whatever codec the producer supplied).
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

fn payload_too_large(codec_name: &str, max_bytes: usize) -> RkError {
    RkError::kafka(
        ErrorCode::MessageTooLarge,
        format!("{codec_name} decompressed payload exceeds limit of {max_bytes} bytes"),
    )
}

pub fn compress(codec: CompressionType, input: &[u8]) -> RkResult<Bytes> {
    match codec {
        CompressionType::None => Ok(Bytes::copy_from_slice(input)),
        CompressionType::Gzip => {
            let mut enc = GzEncoder::new(Vec::new(), GzipLevel::default());
            enc.write_all(input)
                .map_err(|e| RkError::CorruptData(format!("gzip compress error: {e}")))?;
            let out = enc
                .finish()
                .map_err(|e| RkError::CorruptData(format!("gzip finish error: {e}")))?;
            Ok(Bytes::from(out))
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
                let chunk_len = u32::try_from(compressed.len())
                    .map_err(|_| RkError::CorruptData("snappy chunk length exceeds u32".into()))?;
                out.put_u32(chunk_len);
                out.put_slice(&compressed);
            }
            Ok(out.freeze())
        }
        CompressionType::Lz4 => {
            let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
            enc.write_all(input)
                .map_err(|e| RkError::CorruptData(format!("lz4 compress error: {e}")))?;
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

fn read_bounded<R: Read>(reader: R, max_bytes: usize, codec_name: &str) -> RkResult<Bytes> {
    let cap = (max_bytes as u64).saturating_add(1);
    let mut out = Vec::new();
    reader
        .take(cap)
        .read_to_end(&mut out)
        .map_err(|e| RkError::CorruptData(format!("{codec_name} decompress error: {e}")))?;
    if out.len() > max_bytes {
        return Err(payload_too_large(codec_name, max_bytes));
    }
    Ok(Bytes::from(out))
}

fn decompress_snappy_bounded(input: &[u8], max_bytes: usize) -> RkResult<Bytes> {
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
            let expected_len = snap::raw::decompress_len(chunk)
                .map_err(|e| RkError::CorruptData(format!("snappy chunk header error: {e}")))?;
            if out.len().saturating_add(expected_len) > max_bytes {
                return Err(payload_too_large("snappy", max_bytes));
            }
            let plain = dec
                .decompress_vec(chunk)
                .map_err(|e| RkError::CorruptData(format!("snappy chunk error: {e}")))?;
            out.extend_from_slice(&plain);
        }
        if !cursor.is_empty() {
            return Err(RkError::CorruptData(
                "trailing garbage bytes in xerial snappy stream".into(),
            ));
        }
        return Ok(Bytes::from(out));
    }

    let expected_len = snap::raw::decompress_len(input)
        .map_err(|e| RkError::CorruptData(format!("raw snappy header error: {e}")))?;
    if expected_len > max_bytes {
        return Err(payload_too_large("snappy", max_bytes));
    }
    let plain = dec
        .decompress_vec(input)
        .map_err(|e| RkError::CorruptData(format!("raw snappy error: {e}")))?;
    Ok(Bytes::from(plain))
}

pub fn decompress(codec: CompressionType, input: &[u8]) -> RkResult<Bytes> {
    decompress_bounded(codec, input, DEFAULT_MAX_DECOMPRESSED_BYTES)
}

pub fn decompress_bounded(
    codec: CompressionType,
    input: &[u8],
    max_bytes: usize,
) -> RkResult<Bytes> {
    match codec {
        CompressionType::None => {
            if input.len() > max_bytes {
                return Err(payload_too_large("uncompressed", max_bytes));
            }
            Ok(Bytes::copy_from_slice(input))
        }
        CompressionType::Gzip => read_bounded(GzDecoder::new(input), max_bytes, "gzip"),
        CompressionType::Snappy => decompress_snappy_bounded(input, max_bytes),
        CompressionType::Lz4 => {
            read_bounded(lz4_flex::frame::FrameDecoder::new(input), max_bytes, "lz4")
        }
        CompressionType::Zstd => {
            let dec = zstd::stream::read::Decoder::new(input)
                .map_err(|e| RkError::CorruptData(format!("zstd decoder init error: {e}")))?;
            read_bounded(dec, max_bytes, "zstd")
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

        assert_eq!(
            CompressionType::from_name("gzip").unwrap(),
            CompressionType::Gzip
        );
        assert_eq!(
            CompressionType::from_name("snappy").unwrap(),
            CompressionType::Snappy
        );
        assert_eq!(
            CompressionType::from_name("lz4").unwrap(),
            CompressionType::Lz4
        );
        assert_eq!(
            CompressionType::from_name("zstd").unwrap(),
            CompressionType::Zstd
        );
        assert_eq!(
            CompressionType::from_name("none").unwrap(),
            CompressionType::None
        );
        assert!(CompressionType::from_name("brotli").is_err());
        assert!(CompressionType::from_attributes(7).is_err());
    }

    #[test]
    fn decompression_bombs_rejected_by_limit() {
        let large = vec![b'A'; 64 * 1024];
        for codec in [
            CompressionType::Gzip,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let compressed = compress(codec, &large).unwrap();
            let err =
                decompress_bounded(codec, &compressed, 4096).expect_err("expected bomb rejection");
            assert_eq!(
                err.to_error_code(),
                ErrorCode::MessageTooLarge,
                "codec={codec:?}"
            );
        }
    }
}
