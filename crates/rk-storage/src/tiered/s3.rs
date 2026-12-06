use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rk_common::{ErrorCode, RkError, RkResult};
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::sigv4::{SigV4Params, compute_sigv4, current_amz_timestamps, hex_lower};
use super::{BoxFuture, RemoteStorageManager};

const MAX_S3_RESPONSE_BYTES: usize = 256 * 1024 * 1024;
const S3_REQUEST_TIMEOUT_SECS: u64 = 60;
const S3_MAX_ATTEMPTS: u32 = 3;

/// Zero-heavy-dependency native AWS S3 / MinIO / OSS HTTP+TLS client using AWS Signature Version 4.
#[derive(Clone)]
pub struct S3RemoteStorage {
    is_https: bool,
    host: String,
    port: u16,
    host_header: String,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    tls_connector: Option<TlsConnector>,
}

impl std::fmt::Debug for S3RemoteStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3RemoteStorage")
            .field("is_https", &self.is_https)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .finish()
    }
}

fn parse_endpoint_host_port(
    host_port: &str,
    default_port: u16,
    endpoint: &str,
) -> RkResult<(String, u16)> {
    if let Some(after_bracket) = host_port.strip_prefix('[') {
        let Some((ipv6, rest)) = after_bracket.split_once(']') else {
            return Err(RkError::Config(format!(
                "malformed IPv6 S3 endpoint '{endpoint}'"
            )));
        };
        if rest.is_empty() {
            return Ok((ipv6.to_string(), default_port));
        }
        if let Some(port_str) = rest.strip_prefix(':') {
            let port: u16 = port_str
                .parse()
                .map_err(|_| RkError::Config(format!("invalid S3 port in '{endpoint}'")))?;
            return Ok((ipv6.to_string(), port));
        }
        return Err(RkError::Config(format!(
            "invalid IPv6 S3 endpoint '{endpoint}'"
        )));
    }
    if let Some((h, p)) = host_port.rsplit_once(':')
        && !h.contains(':')
    {
        let port: u16 = p
            .parse()
            .map_err(|_| RkError::Config(format!("invalid S3 port in '{endpoint}'")))?;
        return Ok((h.to_string(), port));
    }
    Ok((host_port.to_string(), default_port))
}

fn build_s3_tls_connector(ca_cert_path: Option<&Path>) -> RkResult<TlsConnector> {
    let mut roots = rustls::RootCertStore::empty();
    let system_candidates = [
        Path::new("/etc/ssl/cert.pem"),
        Path::new("/etc/ssl/certs/ca-certificates.crt"),
        Path::new("/etc/pki/tls/certs/ca-bundle.crt"),
        Path::new("/etc/ssl/ca-bundle.pem"),
    ];
    for p in system_candidates {
        if let Ok(file) = std::fs::File::open(p) {
            let mut reader = std::io::BufReader::new(file);
            for cert in rustls_pemfile::certs(&mut reader).flatten() {
                let _ = roots.add(cert);
            }
        }
    }
    if let Some(custom) = ca_cert_path {
        let file = std::fs::File::open(custom).map_err(|e| {
            RkError::Config(format!(
                "failed to open S3 CA certificate '{}': {e}",
                custom.display()
            ))
        })?;
        let mut reader = std::io::BufReader::new(file);
        let mut loaded = 0usize;
        for cert in rustls_pemfile::certs(&mut reader) {
            let cert = cert.map_err(|e| {
                RkError::Config(format!(
                    "invalid PEM certificate in S3 CA '{}': {e}",
                    custom.display()
                ))
            })?;
            roots.add(cert).map_err(|e| {
                RkError::Config(format!(
                    "rejected S3 CA certificate in '{}': {e}",
                    custom.display()
                ))
            })?;
            loaded += 1;
        }
        if loaded == 0 {
            return Err(RkError::Config(format!(
                "S3 CA certificate file '{}' contained no PEM certificates",
                custom.display()
            )));
        }
    }
    let tls_cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(tls_cfg)))
}

async fn send_http_request<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    req_head: &[u8],
    body: &[u8],
) -> RkResult<Vec<u8>> {
    stream.write_all(req_head).await?;
    if !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await?;
    let mut raw = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if raw.len().saturating_add(n) > MAX_S3_RESPONSE_BYTES {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!("S3 HTTP response exceeded limit of {MAX_S3_RESPONSE_BYTES} bytes"),
            ));
        }
        raw.extend_from_slice(&buf[..n]);
    }
    Ok(raw)
}

impl S3RemoteStorage {
    pub fn new(
        endpoint: String,
        bucket: String,
        region: String,
        access_key: String,
        secret_key: String,
        ca_cert_path: Option<PathBuf>,
    ) -> RkResult<Self> {
        let (is_https, rest) = if let Some(r) = endpoint.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = endpoint.strip_prefix("http://") {
            (false, r)
        } else {
            return Err(RkError::Config(format!(
                "invalid s3_endpoint scheme '{endpoint}' (expected http:// or https://)"
            )));
        };
        let host_port = rest.split('/').next().unwrap_or(rest);
        let default_port = if is_https { 443 } else { 80 };
        let (host, port) = parse_endpoint_host_port(host_port, default_port, &endpoint)?;
        let tls_connector = if is_https {
            Some(build_s3_tls_connector(ca_cert_path.as_deref())?)
        } else {
            None
        };
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|s| !s.is_empty());
        Ok(Self {
            is_https,
            host,
            port,
            host_header: host_port.to_ascii_lowercase(),
            bucket,
            region,
            access_key,
            secret_key,
            session_token,
            tls_connector,
        })
    }

    fn canonical_uri(&self, object_key: &str) -> String {
        let clean = object_key.trim_start_matches('/');
        format!("/{}/{}", self.bucket, clean)
    }

    async fn signed_request_once(
        &self,
        method: &str,
        object_key: &str,
        body: &[u8],
    ) -> RkResult<(u16, Bytes)> {
        let uri = self.canonical_uri(object_key);
        let payload_hash = hex_lower(&Sha256::digest(body));
        let (amz_date, date_stamp) = current_amz_timestamps();
        let auth_header = compute_sigv4(&SigV4Params {
            method,
            canonical_uri: &uri,
            host: &self.host_header,
            payload_hash: &payload_hash,
            amz_date: &amz_date,
            date_stamp: &date_stamp,
            region: &self.region,
            access_key: &self.access_key,
            secret_key: &self.secret_key,
            session_token: self.session_token.as_deref(),
        });

        let token_hdr = self
            .session_token
            .as_deref()
            .map(|t| format!("x-amz-security-token: {t}\r\n"))
            .unwrap_or_default();
        let req_head = format!(
            "{method} {uri} HTTP/1.1\r\n\
             Host: {}\r\n\
             Content-Length: {}\r\n\
             x-amz-content-sha256: {payload_hash}\r\n\
             x-amz-date: {amz_date}\r\n\
             {token_hdr}\
             Authorization: {auth_header}\r\n\
             Connection: close\r\n\r\n",
            self.host_header,
            body.len()
        );

        let io_fut = async {
            let mut tcp = TcpStream::connect((self.host.as_str(), self.port)).await?;
            let raw = if let Some(connector) = &self.tls_connector {
                let sni = ServerName::try_from(self.host.clone()).map_err(|e| {
                    RkError::kafka(
                        ErrorCode::KafkaStorageError,
                        format!("invalid S3 TLS host: {e}"),
                    )
                })?;
                let mut tls = connector.connect(sni, tcp).await?;
                send_http_request(&mut tls, req_head.as_bytes(), body).await?
            } else {
                send_http_request(&mut tcp, req_head.as_bytes(), body).await?
            };
            parse_s3_http_response(&raw)
        };

        tokio::time::timeout(Duration::from_secs(S3_REQUEST_TIMEOUT_SECS), io_fut)
            .await
            .map_err(|_| RkError::Timeout(format!("S3 {method} {uri} timed out")))?
    }

    async fn signed_request(
        &self,
        method: &str,
        object_key: &str,
        body: &[u8],
    ) -> RkResult<(u16, Bytes)> {
        let mut last_err = None;
        for attempt in 0..S3_MAX_ATTEMPTS {
            match self.signed_request_once(method, object_key, body).await {
                Ok((status, _resp_body))
                    if (status == 429 || status >= 500) && attempt + 1 < S3_MAX_ATTEMPTS =>
                {
                    let backoff = Duration::from_millis(100u64 << attempt);
                    tokio::time::sleep(backoff).await;
                    last_err = Some(RkError::kafka(
                        ErrorCode::KafkaStorageError,
                        format!("S3 {method} {object_key} transient HTTP {status}"),
                    ));
                }
                Ok(res) => return Ok(res),
                Err(err) if attempt + 1 < S3_MAX_ATTEMPTS => {
                    let backoff = Duration::from_millis(100u64 << attempt);
                    tokio::time::sleep(backoff).await;
                    last_err = Some(err);
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            RkError::kafka(ErrorCode::KafkaStorageError, "S3 request retries exhausted")
        }))
    }
}

impl RemoteStorageManager for S3RemoteStorage {
    fn upload_segment<'a>(
        &'a self,
        object_key: &'a str,
        data: Bytes,
    ) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let (status, _) = self.signed_request("PUT", object_key, &data).await?;
            if !(200..300).contains(&status) {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    format!("S3 PUT {object_key} failed with HTTP {status}"),
                ));
            }
            Ok(())
        })
    }

    fn fetch_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<Bytes>> {
        Box::pin(async move {
            let (status, body) = self.signed_request("GET", object_key, &[]).await?;
            if !(200..300).contains(&status) {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    format!("S3 GET {object_key} failed with HTTP {status}"),
                ));
            }
            Ok(body)
        })
    }

    fn delete_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let (status, _) = self.signed_request("DELETE", object_key, &[]).await?;
            if !(200..300).contains(&status) && status != 404 {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    format!("S3 DELETE {object_key} failed with HTTP {status}"),
                ));
            }
            Ok(())
        })
    }

    fn backend_name(&self) -> &'static str {
        "s3-sigv4"
    }
}

fn parse_s3_http_response(raw: &[u8]) -> RkResult<(u16, Bytes)> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| {
            RkError::kafka(
                ErrorCode::KafkaStorageError,
                "malformed HTTP response from S3 endpoint",
            )
        })?;
    let headers_str = std::str::from_utf8(&raw[..header_end]).map_err(|_| {
        RkError::kafka(
            ErrorCode::KafkaStorageError,
            "non-UTF8 S3 HTTP response headers",
        )
    })?;
    let status: u16 = headers_str
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .filter(|&code| (100..=599).contains(&code))
        .ok_or_else(|| {
            RkError::kafka(
                ErrorCode::KafkaStorageError,
                "malformed HTTP status line from S3 endpoint",
            )
        })?;
    let is_chunked = headers_str.lines().any(|l| {
        let low = l.to_ascii_lowercase();
        low.starts_with("transfer-encoding:") && low.contains("chunked")
    });
    let expected_content_len: Option<usize> = headers_str.lines().skip(1).find_map(|l| {
        let (name, val) = l.split_once(':')?;
        if name.trim().eq_ignore_ascii_case("content-length") {
            val.trim().parse::<usize>().ok()
        } else {
            None
        }
    });
    let body_slice = &raw[header_end + 4..];
    if is_chunked {
        let mut data = body_slice;
        let mut out = Vec::new();
        loop {
            let crlf = data.windows(2).position(|w| w == b"\r\n").ok_or_else(|| {
                RkError::kafka(ErrorCode::KafkaStorageError, "truncated S3 chunk header")
            })?;
            let hex_len = std::str::from_utf8(&data[..crlf])
                .unwrap_or("")
                .split(';')
                .next()
                .unwrap_or("")
                .trim();
            let len = usize::from_str_radix(hex_len, 16).map_err(|_| {
                RkError::kafka(ErrorCode::KafkaStorageError, "invalid S3 chunk length")
            })?;
            data = &data[crlf + 2..];
            if len == 0 {
                if !data.starts_with(b"\r\n") {
                    return Err(RkError::kafka(
                        ErrorCode::KafkaStorageError,
                        "truncated S3 chunked terminator",
                    ));
                }
                break;
            }
            let needed = len.checked_add(2).ok_or_else(|| {
                RkError::kafka(ErrorCode::KafkaStorageError, "S3 chunk length overflow")
            })?;
            if data.len() < needed || &data[len..needed] != b"\r\n" {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    "truncated S3 chunk body",
                ));
            }
            if out.len().saturating_add(len) > MAX_S3_RESPONSE_BYTES {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    "S3 chunked response exceeded size limit",
                ));
            }
            out.extend_from_slice(&data[..len]);
            data = &data[needed..];
        }
        Ok((status, Bytes::from(out)))
    } else {
        if let Some(expected) = expected_content_len
            && body_slice.len() != expected
        {
            return Err(RkError::kafka(
                ErrorCode::KafkaStorageError,
                format!(
                    "truncated or mismatched S3 HTTP body: expected Content-Length {expected}, got {}",
                    body_slice.len()
                ),
            ));
        }
        Ok((status, Bytes::copy_from_slice(body_slice)))
    }
}
