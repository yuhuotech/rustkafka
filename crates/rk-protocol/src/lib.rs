//! Schema-generated Apache Kafka 3.9–4.4 wire protocol bindings, TCP framing,
//! RecordBatch v0/v1/v2 codecs, and bounded compression.

pub mod compression;
pub mod frame;
pub mod record_batch;
pub mod wire;

#[allow(
    clippy::all,
    warnings,
    dead_code,
    unused_variables,
    unused_mut,
    unused_imports
)]
pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/generated.rs"));
}

pub use compression::{
    CompressionType, DEFAULT_MAX_DECOMPRESSED_BYTES, compress, decompress, decompress_bounded,
};
pub use frame::{
    DecodedRequest, FrameDecodeResult, decode_request_frame, decode_response_frame,
    encode_request_frame, encode_response_frame, encode_response_frame_vectored,
    encode_unsupported_api_versions_response,
};
pub use generated::{ApiKey, RequestBody, ResponseBody, messages};
pub use record_batch::{
    LegacyMessage, RECORD_BATCH_HEADER_LEN, RECORD_BATCH_MAGIC_V0, RECORD_BATCH_MAGIC_V1,
    RECORD_BATCH_MAGIC_V2, Record, RecordBatchBuilder, RecordBatchHeader, RecordHeader,
    build_legacy_message_set, build_txn_control_batch, decode_batch_records,
    decode_legacy_message_set, downconvert_v2_to_legacy, inspect_records_magic,
    normalize_produce_records, parse_batch_header, parse_batch_header_unchecked,
    parse_control_batch_is_commit, patch_validated_batch, split_raw_batches,
    validate_and_patch_batch,
};
pub use wire::{EncodeBuf, VersionedCodec};

#[cfg(test)]
mod tests {
    use super::generated;

    #[test]
    fn all_200_kafka_3_9_to_4_4_schemas_roundtrip_every_version() {
        let count = generated::verify_all_generated_schemas_roundtrip();
        assert!(
            count >= 750,
            "expected >= 750 schema-version roundtrips across 200 Kafka 3.9-4.4 specs, got {count}"
        );
    }
}
