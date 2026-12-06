//! Golden-byte wire framing and client-compatibility integration tests for `rk-protocol`.

use bytes::{Buf, Bytes, BytesMut};
use rk_protocol::messages::api_versions_request::ApiVersionsRequest;
use rk_protocol::messages::api_versions_response::{ApiVersion, ApiVersionsResponse};
use rk_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use rk_protocol::{
    ApiKey, FrameDecodeResult, RequestBody, ResponseBody, decode_request_frame,
    decode_response_frame, encode_request_frame, encode_response_frame,
    encode_unsupported_api_versions_response,
};

#[test]
fn golden_api_versions_v3_flexible_wire_bytes() {
    // Real Kafka ApiVersionsRequest v3 wire frame (RequestHeader v2 has non-compact ClientId!)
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

    let fallback =
        encode_unsupported_api_versions_response(7, ApiVersionsResponse::default()).unwrap();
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
    // for MetadataRequest v13 with topics=null (all topics).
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
