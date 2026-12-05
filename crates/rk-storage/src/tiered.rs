use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use hmac::{Hmac, Mac};
use rk_common::{ErrorCode, RkError, RkResult};
use rk_config::{TieredBackendKind, TieredStorageConfig};
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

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

    fn object_path(&self, key: &str) -> PathBuf {
        self.root.join(key.trim_start_matches('/'))
    }
}

impl RemoteStorageManager for LocalDirRemoteStorage {
    fn upload_segment<'a>(&'a self, object_key: &'a str, data: Bytes) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let path = self.object_path(object_key);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, &data)?;
            std::fs::rename(&tmp, &path)?;
            Ok(())
        })
    }

    fn fetch_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<Bytes>> {
        Box::pin(async move {
            let path = self.object_path(object_key);
            let bytes = std::fs::read(&path)?;
            Ok(Bytes::from(bytes))
        })
    }

    fn delete_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let path = self.object_path(object_key);
            if path.exists() {
                std::fs::remove_file(&path)?;
            }
            Ok(())
        })
    }

    fn backend_name(&self) -> &'static str {
        "local-dir"
    }
}

/// Zero-heavy-dependency native AWS S3 / MinIO / OSS HTTP+TLS client using AWS Signature Version 4.
#[derive(Debug, Clone)]
pub struct S3RemoteStorage {
    is_https: bool,
    host: String,
    port: u16,
    host_header: String,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    ca_cert_path: Option<PathBuf>,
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
        let (host, port) = if let Some((h, p)) = host_port.rsplit_once(':') {
            let port: u16 = p
                .parse()
                .map_err(|_| RkError::Config(format!("invalid S3 port in '{endpoint}'")))?;
            (h.to_string(), port)
        } else {
            (host_port.to_string(), if is_https { 443 } else { 80 })
        };
        Ok(Self {
            is_https,
            host,
            port,
            host_header: host_port.to_string(),
            bucket,
            region,
            access_key,
            secret_key,
            ca_cert_path,
        })
    }

    fn canonical_uri(&self, object_key: &str) -> String {
        let clean = object_key.trim_start_matches('/');
        format!("/{}/{}", self.bucket, clean)
    }

    async fn signed_request(
        &self,
        method: &str,
        object_key: &str,
        body: &[u8],
    ) -> RkResult<(u16, Bytes)> {
        let uri = self.canonical_uri(object_key);
        let payload_hash = hex_lower(&Sha256::digest(body));
        let (amz_date, date_stamp) = current_amz_timestamps();
        let auth_header = compute_sigv4_authorization(
            method,
            &uri,
            &self.host_header,
            &payload_hash,
            &amz_date,
            &date_stamp,
            &self.region,
            &self.access_key,
            &self.secret_key,
        );

        let mut req_head = format!(
            "{method} {uri} HTTP/1.1\r\n\
             Host: {}\r\n\
             Content-Length: {}\r\n\
             x-amz-content-sha256: {payload_hash}\r\n\
             x-amz-date: {amz_date}\r\n\
             Authorization: {auth_header}\r\n\
             Connection: close\r\n\r\n",
            self.host_header,
            body.len()
        );
        let mut req_bytes = req_head.into_bytes();
        req_bytes.extend_from_slice(body);
        req_head = String::new();
        let _ = req_head;

        let io_fut = async {
            let tcp = TcpStream::connect((self.host.as_str(), self.port)).await?;
            let mut raw = Vec::new();
            if self.is_https {
                let mut roots = rustls::RootCertStore::empty();
                let candidates: Vec<PathBuf> = self
                    .ca_cert_path
                    .clone()
                    .map(|p| vec![p])
                    .unwrap_or_else(|| {
                        vec![
                            PathBuf::from("/etc/ssl/cert.pem"),
                            PathBuf::from("/etc/ssl/certs/ca-certificates.crt"),
                        ]
                    });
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
                let connector = TlsConnector::from(Arc::new(tls_cfg));
                let sni = ServerName::try_from(self.host.clone()).map_err(|e| {
                    RkError::kafka(ErrorCode::KafkaStorageError, format!("invalid S3 TLS host: {e}"))
                })?;
                let mut tls = connector.connect(sni, tcp).await?;
                tls.write_all(&req_bytes).await?;
                tls.flush().await?;
                tls.read_to_end(&mut raw).await?;
            } else {
                let mut tcp = tcp;
                tcp.write_all(&req_bytes).await?;
                tcp.flush().await?;
                tcp.read_to_end(&mut raw).await?;
            }
            parse_s3_http_response(&raw)
        };

        tokio::time::timeout(Duration::from_secs(15), io_fut)
            .await
            .map_err(|_| RkError::Timeout(format!("S3 {method} {uri} timed out")))?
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
    let canonical_headers = format!(
        "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    );
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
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
                break;
            }
            if data.len() < len + 2 {
                return Err(RkError::kafka(
                    ErrorCode::KafkaStorageError,
                    "truncated S3 chunk body",
                ));
            }
            out.extend_from_slice(&data[..len]);
            data = &data[len + 2..];
        }
        Ok((status, Bytes::from(out)))
    } else {
        Ok((status, Bytes::copy_from_slice(body_slice)))
    }
}
