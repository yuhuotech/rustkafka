use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rk_common::{RkError, RkResult};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::tls::resolve_tls_server_name;

const MAX_JWKS_RESPONSE_BYTES: usize = 1024 * 1024; // 1 MiB cap for remote JWKS HTTP responses

pub(super) fn build_jwks_tls_config(ca_cert_path: Option<&Path>) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    // Always load standard system CA bundles (macOS, Debian/Ubuntu, RHEL/CentOS/Alpine)
    // AND append custom CA cert if provided (never replace system roots!).
    let mut paths = vec![
        PathBuf::from("/etc/ssl/cert.pem"),
        PathBuf::from("/etc/ssl/certs/ca-certificates.crt"),
        PathBuf::from("/etc/pki/tls/certs/ca-bundle.crt"),
    ];
    if let Some(custom) = ca_cert_path {
        paths.push(custom.to_path_buf());
    }
    for p in paths {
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
    Arc::new(tls_cfg)
}

fn parse_url_host_port(host_port: &str, default_port: u16, url: &str) -> RkResult<(String, u16)> {
    if let Some(rest) = host_port.strip_prefix('[') {
        let Some(end) = rest.find(']') else {
            return Err(RkError::Config(format!(
                "invalid IPv6 host in JWKS URL: {url}"
            )));
        };
        let host = &rest[..end];
        let after = &rest[end + 1..];
        let port = if after.is_empty() {
            default_port
        } else if let Some(p) = after.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| RkError::Config(format!("invalid port in JWKS URL: {url}")))?
        } else {
            return Err(RkError::Config(format!(
                "invalid authority in JWKS URL: {url}"
            )));
        };
        return Ok((host.to_string(), port));
    }
    if let Some((h, p)) = host_port.rsplit_once(':') {
        let port: u16 = p
            .parse()
            .map_err(|_| RkError::Config(format!("invalid port in JWKS URL: {url}")))?;
        Ok((h.to_string(), port))
    } else {
        Ok((host_port.to_string(), default_port))
    }
}

async fn send_http_get<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    req: &[u8],
) -> RkResult<Vec<u8>> {
    stream.write_all(req).await?;
    stream.flush().await?;
    let mut raw_resp = Vec::new();
    let cap = (MAX_JWKS_RESPONSE_BYTES + 1) as u64;
    stream.take(cap).read_to_end(&mut raw_resp).await?;
    if raw_resp.len() > MAX_JWKS_RESPONSE_BYTES {
        return Err(RkError::Security(format!(
            "JWKS response exceeded {MAX_JWKS_RESPONSE_BYTES} bytes cap"
        )));
    }
    Ok(raw_resp)
}

/// Minimal zero-heavy-dependency HTTP/1.1 + HTTPS GET client for fetching OIDC JWKS endpoints.
pub(super) async fn http_get_json(
    url: &str,
    tls_cfg: Option<Arc<rustls::ClientConfig>>,
) -> RkResult<Vec<u8>> {
    let (is_https, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(RkError::Config(format!(
            "unsupported JWKS URL scheme: {url}"
        )));
    };

    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = parse_url_host_port(host_port, if is_https { 443 } else { 80 }, url)?;

    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host_port}\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
    );

    let io_fut = async {
        let mut tcp = TcpStream::connect((host.as_str(), port)).await?;
        let raw_resp = if is_https {
            let cfg = tls_cfg.unwrap_or_else(|| build_jwks_tls_config(None));
            let connector = TlsConnector::from(cfg);
            let server_name = resolve_tls_server_name(&host, None)?;
            let mut tls_stream = connector.connect(server_name, tcp).await?;
            send_http_get(&mut tls_stream, req.as_bytes()).await?
        } else {
            send_http_get(&mut tcp, req.as_bytes()).await?
        };
        parse_http_response_body(&raw_resp)
    };

    tokio::time::timeout(Duration::from_secs(5), io_fut)
        .await
        .map_err(|_| RkError::Timeout(format!("JWKS fetch timed out: {url}")))?
}

fn parse_http_response_body(raw: &[u8]) -> RkResult<Vec<u8>> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| RkError::Security("malformed HTTP response from JWKS endpoint".into()))?;
    let headers_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| RkError::Security("non-UTF8 HTTP response headers".into()))?;
    let status_line = headers_str.lines().next().unwrap_or("");
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if !(200..300).contains(&status_code) {
        return Err(RkError::Security(format!(
            "JWKS endpoint returned HTTP {status_code}"
        )));
    }
    let is_chunked = headers_str.lines().any(|l| {
        let lower = l.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    let body = &raw[header_end + 4..];
    if is_chunked {
        decode_chunked_body(body)
    } else {
        Ok(body.to_vec())
    }
}

fn decode_chunked_body(mut data: &[u8]) -> RkResult<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = data
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| RkError::Security("truncated HTTP chunk header".into()))?;
        let size_str = std::str::from_utf8(&data[..crlf])
            .map_err(|_| RkError::Security("invalid HTTP chunk size".into()))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let chunk_len = usize::from_str_radix(size_str, 16)
            .map_err(|_| RkError::Security(format!("invalid hex chunk length '{size_str}'")))?;
        data = &data[crlf + 2..];
        if chunk_len == 0 {
            break;
        }
        let Some(needed) = chunk_len.checked_add(2) else {
            return Err(RkError::Security("HTTP chunk length overflow".into()));
        };
        if out.len().saturating_add(chunk_len) > MAX_JWKS_RESPONSE_BYTES {
            return Err(RkError::Security(
                "chunked JWKS body exceeds 1 MiB limit".into(),
            ));
        }
        if data.len() < needed {
            return Err(RkError::Security("truncated HTTP chunk body".into()));
        }
        out.extend_from_slice(&data[..chunk_len]);
        data = &data[needed..];
    }
    Ok(out)
}
