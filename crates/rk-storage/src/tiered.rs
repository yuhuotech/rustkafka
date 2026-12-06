use std::future::Future;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use hmac::{Hmac, Mac};
use rk_common::{ErrorCode, RkError, RkResult};
use rk_config::{TieredBackendKind, TieredStorageConfig};
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const MAX_S3_RESPONSE_BYTES: usize = 256 * 1024 * 1024;
const S3_REQUEST_TIMEOUT_SECS: u64 = 60;
const S3_MAX_ATTEMPTS: u32 = 3;

type HmacSha256 = Hmac<Sha256>;
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// KIP-405 pluggable Remote Storage Manager for offloading and retrieving sealed Kafka log segments.
pub trait RemoteStorageManager: Send + Sync + std::fmt::Debug {
    fn upload_segment<'a>(&'a self, object_key: &'a str, data: Bytes) -> BoxFuture<'a, RkResult<()>>;
    fn fetch_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<Bytes>>;
    fn delete_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<()>>;
    fn backend_name(&self) -> &'static str;
}

/// Builds a configured RemoteStorageManager backend (LocalDir or native S3 SigV4).
pub fn build_remote_storage(
    cfg: &TieredStorageConfig,
    ca_cert_path: Option<&Path>,
) -> RkResult<Option<Arc<dyn RemoteStorageManager>>> {
    if !cfg.enabled {
        return Ok(None);
    }
    match cfg.backend {
        TieredBackendKind::LocalDir => {
            let root = cfg
                .local_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from("./tiered-storage"));
            Ok(Some(Arc::new(LocalDirRemoteStorage::new(root)?)))
        }
        TieredBackendKind::S3 => {
            let endpoint = cfg.s3_endpoint.clone().ok_or_else(|| {
                RkError::Config("tiered_storage.s3_endpoint required for S3 backend".into())
            })?;
            let access_key = cfg.s3_access_key.clone().unwrap_or_default();
            let secret_key = cfg.s3_secret_key.clone().unwrap_or_default();
            Ok(Some(Arc::new(S3RemoteStorage::new(
                endpoint,
                cfg.s3_bucket.clone(),
                cfg.s3_region.clone(),
                access_key,
                secret_key,
                ca_cert_path.map(Path::to_path_buf),
            )?)))
        }
    }
}

/// Local/shared-filesystem KIP-405 Remote Storage backend with atomic write-and-rename.
#[derive(Debug, Clone)]
pub struct LocalDirRemoteStorage {
    root: PathBuf,
}

impl LocalDirRemoteStorage {
    pub fn new(root: PathBuf) -> RkResult<Self> {
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn object_path(&self, key: &str) -> RkResult<PathBuf> {
        let rel = Path::new(key.trim_start_matches('/'));
        let mut clean = PathBuf::new();
        for comp in rel.components() {
            match comp {
                Component::Normal(part) => clean.push(part),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(RkError::kafka(
                        ErrorCode::InvalidRequest,
                        format!("invalid tiered storage object key (path traversal): '{key}'"),
                    ));
                }
            }
        }
        if clean.as_os_str().is_empty() {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "empty tiered storage object key",
            ));
        }
        Ok(self.root.join(clean))
    }
}

impl RemoteStorageManager for LocalDirRemoteStorage {
    fn upload_segment<'a>(&'a self, object_key: &'a str, data: Bytes) -> BoxFuture<'a, RkResult<()>> {
        static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(0);
        Box::pin(async move {
            let path = self.object_path(object_key)?;
            let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            tokio::task::spawn_blocking(move || -> RkResult<()> {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut tmp_name = path
                    .file_name()
                    .map(|n| n.to_os_string())
                    .unwrap_or_default();
                tmp_name.push(format!(".tmp.{}.{seq}", std::process::id()));
                let tmp = path.with_file_name(tmp_name);
                let write_res: std::io::Result<()> = (|| {
                    let mut f = std::fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(&tmp)?;
                    f.write_all(&data)?;
                    f.sync_all()?;
                    drop(f);
                    std::fs::rename(&tmp, &path)?;
                    #[cfg(unix)]
                    if let Some(parent) = path.parent() {
                        std::fs::File::open(parent)?.sync_all()?;
                    }
                    Ok(())
                })();
                if let Err(err) = write_res {
                    let _ = std::fs::remove_file(&tmp);
                    return Err(err.into());
                }
                Ok(())
            })
            .await
            .map_err(|e| RkError::Internal(format!("local tiered upload task failed: {e}")))?
        })
    }

    fn fetch_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<Bytes>> {
        Box::pin(async move {
            let path = self.object_path(object_key)?;
            tokio::task::spawn_blocking(move || -> RkResult<Bytes> {
                let bytes = std::fs::read(&path)?;
                Ok(Bytes::from(bytes))
            })
            .await
            .map_err(|e| RkError::Internal(format!("local tiered fetch task failed: {e}")))?
        })
    }

    fn delete_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let path = self.object_path(object_key)?;
            tokio::task::spawn_blocking(move || -> RkResult<()> {
                if path.exists() {
                    std::fs::remove_file(&path)?;
                }
                Ok(())
            })
            .await
            .map_err(|e| RkError::Internal(format!("local tiered delete task failed: {e}")))?
        })
    }

    fn backend_name(&self) -> &'static str {
        "local-dir"
    }
}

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

fn parse_endpoint_host_port(host_port: &str, default_port: u16, endpoint: &str) -> RkResult<(String, u16)> {
    if let Some(after_bracket) = host_port.strip_prefix('[') {
        let Some((ipv6, rest)) = after_bracket.split_once(']') else {
            return Err(RkError::Config(format!("malformed IPv6 S3 endpoint '{endpoint}'")));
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
        return Err(RkError::Config(format!("invalid IPv6 S3 endpoint '{endpoint}'")));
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
    let mut candidates = vec![
        PathBuf::from("/etc/ssl/cert.pem"),
        PathBuf::from("/etc/ssl/certs/ca-certificates.crt"),
        PathBuf::from("/etc/pki/tls/certs/ca-bundle.crt"),
        PathBuf::from("/etc/ssl/ca-bundle.pem"),
    ];
    if let Some(custom) = ca_cert_path {
        candidates.push(custom.to_path_buf());
    }
    for p in candidates {
        if let Ok(file) = std::fs::File::open(&p) {
            let mut reader = std::io::BufReader::new(file);
            for cert in rustls_pemfile::certs(&mut reader).flatten() {
                let _ = roots.add(cert);
            }
        }
    }
    let tls_cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(tls_cfg)))
}

async fn read_bounded_http_response<R: AsyncRead + Unpin>(reader: &mut R) -> RkResult<Vec<u8>> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = reader.read(&mut buf).await?;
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
        let auth_header = compute_sigv4_authorization_with_token(
            method,
            &uri,
            &self.host_header,
            &payload_hash,
            &amz_date,
            &date_stamp,
            &self.region,
            &self.access_key,
            &self.secret_key,
            self.session_token.as_deref(),
        );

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
            let tcp = TcpStream::connect((self.host.as_str(), self.port)).await?;
            let raw = if let Some(connector) = &self.tls_connector {
                let sni = ServerName::try_from(self.host.clone()).map_err(|e| {
                    RkError::kafka(ErrorCode::KafkaStorageError, format!("invalid S3 TLS host: {e}"))
                })?;
                let mut tls = connector.connect(sni, tcp).await?;
                tls.write_all(req_head.as_bytes()).await?;
                if !body.is_empty() {
                    tls.write_all(body).await?;
                }
                tls.flush().await?;
                read_bounded_http_response(&mut tls).await?
            } else {
                let mut tcp = tcp;
                tcp.write_all(req_head.as_bytes()).await?;
                if !body.is_empty() {
                    tcp.write_all(body).await?;
                }
                tcp.flush().await?;
                read_bounded_http_response(&mut tcp).await?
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
    fn upload_segment<'a>(&'a self, object_key: &'a str, data: Bytes) -> BoxFuture<'a, RkResult<()>> {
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
    compute_sigv4_authorization_with_token(
        method,
        canonical_uri,
        host,
        payload_hash,
        amz_date,
        date_stamp,
        region,
        access_key,
        secret_key,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn compute_sigv4_authorization_with_token(
    method: &str,
    canonical_uri: &str,
    host: &str,
    payload_hash: &str,
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
) -> String {
    let host_lower = host.trim().to_ascii_lowercase();
    let (canonical_headers, signed_headers) = if let Some(tok) = session_token {
        (
            format!(
                "host:{host_lower}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\nx-amz-security-token:{tok}\n"
            ),
            "host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
        )
    } else {
        (
            format!(
                "host:{host_lower}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
            ),
            "host;x-amz-content-sha256;x-amz-date",
        )
    };
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let canonical_req_hash = hex_lower(&Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_req_hash}");

    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac256(&k_date, region.as_bytes());
    let k_service = hmac256(&k_region, b"s3");
    let k_signing = hmac256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

fn hmac256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn current_amz_timestamps() -> (String, String) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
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
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let is_chunked = headers_str.lines().any(|l| {
        let low = l.to_ascii_lowercase();
        low.starts_with("transfer-encoding:") && low.contains("chunked")
    });
    let expected_content_len: Option<usize> = headers_str
        .lines()
        .skip(1)
        .find_map(|l| {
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
