use hmac::{Hmac, Mac};
use rk_common::clock::system_now_secs;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

pub(super) struct SigV4Params<'a> {
    pub method: &'a str,
    pub canonical_uri: &'a str,
    pub host: &'a str,
    pub payload_hash: &'a str,
    pub amz_date: &'a str,
    pub date_stamp: &'a str,
    pub region: &'a str,
    pub access_key: &'a str,
    pub secret_key: &'a str,
    pub session_token: Option<&'a str>,
}

/// Computes an AWS Signature Version 4 `Authorization` header value for S3 requests.
#[allow(clippy::too_many_arguments)]
pub fn compute_sigv4_authorization(
    method: &str,
    canonical_uri: &str,
    host: &str,
    payload_hash: &str,
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
) -> String {
    compute_sigv4(&SigV4Params {
        method,
        canonical_uri,
        host,
        payload_hash,
        amz_date,
        date_stamp,
        region,
        access_key,
        secret_key,
        session_token: None,
    })
}

pub(super) fn compute_sigv4(p: &SigV4Params<'_>) -> String {
    let host_lower = p.host.trim().to_ascii_lowercase();
    let (canonical_headers, signed_headers) = if let Some(tok) = p.session_token {
        (
            format!(
                "host:{host_lower}\nx-amz-content-sha256:{}\nx-amz-date:{}\nx-amz-security-token:{tok}\n",
                p.payload_hash, p.amz_date
            ),
            "host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
        )
    } else {
        (
            format!(
                "host:{host_lower}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
                p.payload_hash, p.amz_date
            ),
            "host;x-amz-content-sha256;x-amz-date",
        )
    };
    let canonical_request = format!(
        "{}\n{}\n\n{canonical_headers}\n{signed_headers}\n{}",
        p.method, p.canonical_uri, p.payload_hash
    );
    let credential_scope = format!("{}/{}/s3/aws4_request", p.date_stamp, p.region);
    let canonical_req_hash = hex_lower(&Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{credential_scope}\n{canonical_req_hash}",
        p.amz_date
    );

    let k_secret = format!("AWS4{}", p.secret_key);
    let k_date = hmac256(k_secret.as_bytes(), p.date_stamp.as_bytes());
    let k_region = hmac256(&k_date, p.region.as_bytes());
    let k_service = hmac256(&k_region, b"s3");
    let k_signing = hmac256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        p.access_key
    )
}

fn hmac256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

pub(super) fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(super) fn current_amz_timestamps() -> (String, String) {
    let secs = system_now_secs();
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let hour = sod / 3600;
    let minute = (sod % 3600) / 60;
    let second = sod % 60;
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
    let date_stamp = format!("{year:04}{month:02}{day:02}");
    let amz_date = format!("{date_stamp}T{hour:02}{minute:02}{second:02}Z");
    (amz_date, date_stamp)
}
