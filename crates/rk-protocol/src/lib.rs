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
pub use wire::VersionedCodec;

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Buf, Bytes, BytesMut};
    use messages::api_versions_request::ApiVersionsRequest;
    use messages::api_versions_response::{ApiVersion, ApiVersionsResponse};
    use messages::metadata_request::{MetadataRequest, MetadataRequestTopic};

    #[test]
    fn all_200_kafka_3_9_to_4_4_schemas_roundtrip_every_version() {
        let count = generated::verify_all_generated_schemas_roundtrip();
        assert!(
            count >= 750,
            "expected >= 750 schema-version roundtrips across 200 Kafka 3.9-4.4 specs, got {count}"
        );
    }

    #[test]
    fn golden_api_versions_v3_flexible_wire_bytes() {
        // Real Kafka ApiVersionsRequest v3 wire frame (RequestHeader v2 has non-compact ClientId!)
        // api_key=18 (0x0012), api_ver=3 (0x0003), corr_id=1 (0x00000001),
        // client_id="kcat" (int16=4 + "kcat"), header TAG_BUFFER=0x00,
        // client_software_name="librdkafka" (compact len=11=0x0b),
        // client_software_version="2.6.0" (compact len=6=0x06),
        // body TAG_BUFFER=0x00
        let golden: &[u8] = &[
            0x00, 0x12, // api_key = 18
            0x00, 0x03, // api_version = 3
            0x00, 0x00, 0x00, 0x01, // correlation_id = 1
            0x00, 0x04, b'k', b'c', b'a', b't', // non-compact nullable string "kcat"
            0x00, // header tagged fields = 0
            0x0b, b'l', b'i', b'b', b'r', b'd', b'k', b'a', b'f', b'k', b'a', // compact string
            0x06, b'2', b'.', b'6', b'.', b'0', // compact string
            0x00, // body tagged fields = 0
        ];

        let decoded = decode_request_frame(Bytes::copy_from_slice(golden)).unwrap();
        match decoded {
            FrameDecodeResult::Request(req) => {
                assert_eq!(req.api_key, ApiKey::ApiVersions);
                assert_eq!(req.api_version, 3);
                assert_eq!(req.correlation_id, 1);
                assert_eq!(req.client_id.as_deref(), Some("kcat"));
                match req.body {
                    RequestBody::ApiVersions(body) => {
                        assert_eq!(body.client_software_name, "librdkafka");
                        assert_eq!(body.client_software_version, "2.6.0");
                    }
                    other => panic!("unexpected body: {other:?}"),
                }
            }
            other => panic!("unexpected result: {other:?}"),
        }

        // Re-encode and verify byte-for-byte identity with Kafka golden frame
        let req_body = RequestBody::ApiVersions(ApiVersionsRequest {
            client_software_name: "librdkafka".into(),
            client_software_version: "2.6.0".into(),
            ..Default::default()
        });
        let encoded = encode_request_frame(3, 1, Some("kcat"), &req_body).unwrap();
        assert_eq!(&encoded[4..], golden);
    }

    #[test]
    fn api_versions_response_always_uses_header_v0_per_kip482() {
        assert_eq!(ApiKey::ApiVersions.response_header_version(0), 0);
        assert_eq!(ApiKey::ApiVersions.response_header_version(3), 0);
        assert_eq!(ApiKey::ApiVersions.response_header_version(4), 0);
        assert_eq!(ApiKey::Metadata.response_header_version(8), 0);
        assert_eq!(ApiKey::Metadata.response_header_version(9), 1);

        let resp = ApiVersionsResponse {
            error_code: 0,
            api_keys: vec![ApiVersion {
                api_key: 18,
                min_version: 0,
                max_version: 4,
                ..Default::default()
            }],
            throttle_time_ms: 0,
            ..Default::default()
        };
        let frame = encode_response_frame(
            ApiKey::ApiVersions,
            3,
            42,
            &ResponseBody::ApiVersions(resp.clone()),
        )
        .unwrap();
        let mut payload = frame.slice(4..);
        let (corr, body) = decode_response_frame(ApiKey::ApiVersions, 3, payload.split_off(0)).unwrap();
        assert_eq!(corr, 42);
        assert_eq!(body, ResponseBody::ApiVersions(resp));
    }

    #[test]
    fn unsupported_api_versions_fallback_and_metadata_roundtrip() {
        let mut raw = BytesMut::new();
        raw.extend_from_slice(&[0x00, 0x12, 0x00, 0x63, 0x00, 0x00, 0x00, 0x07]); // ApiVersions v99
        let res = decode_request_frame(raw.freeze()).unwrap();
        assert!(matches!(
            res,
            FrameDecodeResult::UnsupportedApiVersions { correlation_id: 7 }
        ));

        let fallback = encode_unsupported_api_versions_response(7, ApiVersionsResponse::default()).unwrap();
        assert_eq!(fallback.slice(4..8).get_i32(), 7);

        let meta = RequestBody::Metadata(MetadataRequest {
            topics: Some(vec![MetadataRequestTopic {
                name: Some("orders".into()),
                ..Default::default()
            }]),
            allow_auto_topic_creation: true,
            ..Default::default()
        });
        let wire = encode_request_frame(12, 99, Some("java-client"), &meta).unwrap();
        let decoded = decode_request_frame(wire.slice(4..)).unwrap();
        match decoded {
            FrameDecodeResult::Request(r) => {
                assert_eq!(r.correlation_id, 99);
                assert_eq!(r.body, meta);
            }
            _ => panic!("expected request"),
        }
    }

    #[test]
    fn librdkafka_metadata_v13_all_topics_trailing_bytes_compat() {
        // Real wire bytes captured from librdkafka 2.16.0 (confluent-kafka / rdkafka)
        // for MetadataRequest v13 with topics=null (all topics). librdkafka writes
        // 00 00 00 00 instead of 00 for the compact null array, leaving 3 trailing
        // bytes (01 00 00) that Apache Kafka accepts without closing the socket.
        let wire: &[u8] = &[
            0x00, 0x03, // api_key = Metadata (3)
            0x00, 0x0d, // api_version = 13
            0x00, 0x00, 0x00, 0x03, // correlation_id = 3
            0x00, 0x07, b'r', b'd', b'k', b'a', b'f', b'k', b'a', // client_id = "rdkafka"
            0x00, // header tagged fields = 0
            0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, // body + 3 librdkafka trailing bytes
        ];
        let decoded = decode_request_frame(Bytes::copy_from_slice(wire)).unwrap();
        match decoded {
            FrameDecodeResult::Request(r) => {
                assert_eq!(r.api_key, ApiKey::Metadata);
                assert_eq!(r.api_version, 13);
                assert_eq!(r.correlation_id, 3);
                match r.body {
                    RequestBody::Metadata(m) => assert!(m.topics.is_none()),
                    other => panic!("unexpected body: {other:?}"),
                }
            }
            other => panic!("unexpected frame result: {other:?}"),
        }
    }
}
