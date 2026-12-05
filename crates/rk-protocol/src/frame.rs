use bytes::{BufMut, Bytes, BytesMut};
use rk_common::{ErrorCode, RkError, RkResult};

use crate::generated::messages::api_versions_response::ApiVersionsResponse;
use crate::generated::messages::request_header::RequestHeader;
use crate::generated::messages::response_header::ResponseHeader;
use crate::generated::{ApiKey, RequestBody, ResponseBody};
use crate::wire::VersionedCodec;

#[derive(Debug, Clone)]
pub struct DecodedRequest {
    pub api_key: ApiKey,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
    pub body: RequestBody,
}

#[derive(Debug, Clone)]
pub enum FrameDecodeResult {
    Request(Box<DecodedRequest>),
    /// Per KIP-482, an unsupported `ApiVersions` version still returns ResponseHeader v0 with ErrorCode::UnsupportedVersion.
    UnsupportedApiVersions { correlation_id: i32 },
}

/// Decodes a single Kafka TCP request payload (after the 4-byte length prefix has been stripped).
pub fn decode_request_frame(mut payload: Bytes) -> RkResult<FrameDecodeResult> {
    if payload.len() < 8 {
        return Err(RkError::Protocol(format!(
            "request frame too short: {} bytes",
            payload.len()
        )));
    }
    let raw_api_key = i16::from_be_bytes([payload[0], payload[1]]);
    let api_version = i16::from_be_bytes([payload[2], payload[3]]);
    let correlation_id = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);

    let api_key = ApiKey::from_code(raw_api_key).ok_or_else(|| {
        RkError::kafka(
            ErrorCode::InvalidRequest,
            format!("unknown Kafka api_key {raw_api_key}"),
        )
    })?;

    let (min_v, max_v) = api_key.valid_versions();
    if api_version < min_v || api_version > max_v {
        if api_key == ApiKey::ApiVersions {
            return Ok(FrameDecodeResult::UnsupportedApiVersions { correlation_id });
        }
        return Err(RkError::kafka(
            ErrorCode::UnsupportedVersion,
            format!(
                "unsupported version {api_version} for {api_key:?} (supported {min_v}..={max_v})"
            ),
        ));
    }

    let hdr_version = api_key.request_header_version(api_version);
    let header = RequestHeader::decode(&mut payload, hdr_version)?;
    let body = RequestBody::decode(api_key, api_version, &mut payload)?;

    Ok(FrameDecodeResult::Request(Box::new(DecodedRequest {
        api_key,
        api_version,
        correlation_id: header.correlation_id,
        client_id: header.client_id,
        body,
    })))
}

/// Encodes a Kafka TCP response frame INCLUDING its 4-byte big-endian length prefix.
pub fn encode_response_frame(
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    body: &ResponseBody,
) -> RkResult<Bytes> {
    let mut payload = BytesMut::with_capacity(256);
    payload.put_i32(0); // length prefix placeholder
    let hdr_version = api_key.response_header_version(api_version);
    let header = ResponseHeader {
        correlation_id,
        ..Default::default()
    };
    header.encode(&mut payload, hdr_version)?;
    body.encode(api_version, &mut payload)?;

    let body_len = (payload.len() - 4) as i32;
    payload[0..4].copy_from_slice(&body_len.to_be_bytes());
    Ok(payload.freeze())
}

/// Encodes a KIP-482 fallback `ApiVersionsResponse` (v0) for unsupported client versions.
pub fn encode_unsupported_api_versions_response(
    correlation_id: i32,
    mut resp: ApiVersionsResponse,
) -> RkResult<Bytes> {
    resp.error_code = ErrorCode::UnsupportedVersion.code();
    encode_response_frame(
        ApiKey::ApiVersions,
        0,
        correlation_id,
        &ResponseBody::ApiVersions(resp),
    )
}

/// Client-side helper: encodes a Kafka TCP request frame INCLUDING its 4-byte length prefix.
pub fn encode_request_frame(
    api_version: i16,
    correlation_id: i32,
    client_id: Option<&str>,
    body: &RequestBody,
) -> RkResult<Bytes> {
    let api_key = body.api_key();
    let hdr_version = api_key.request_header_version(api_version);
    let header = RequestHeader {
        request_api_key: api_key.code(),
        request_api_version: api_version,
        correlation_id,
        client_id: client_id.map(ToString::to_string),
        ..Default::default()
    };
    let mut payload = BytesMut::with_capacity(256);
    payload.put_i32(0);
    header.encode(&mut payload, hdr_version)?;
    body.encode(api_version, &mut payload)?;

    let body_len = (payload.len() - 4) as i32;
    payload[0..4].copy_from_slice(&body_len.to_be_bytes());
    Ok(payload.freeze())
}

/// Client-side helper: decodes a Kafka TCP response payload (without the 4-byte length prefix).
pub fn decode_response_frame(
    api_key: ApiKey,
    api_version: i16,
    mut payload: Bytes,
) -> RkResult<(i32, ResponseBody)> {
    let hdr_version = api_key.response_header_version(api_version);
    let header = ResponseHeader::decode(&mut payload, hdr_version)?;
    let body = ResponseBody::decode(api_key, api_version, &mut payload)?;
    Ok((header.correlation_id, body))
}
