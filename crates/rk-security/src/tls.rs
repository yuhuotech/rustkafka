use std::fs::File;
use std::io::BufReader;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use rk_common::{RkError, RkResult};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Builds a pure-Rust `rustls` TLS/mTLS acceptor from PEM files (no OpenSSL dependency).
pub fn build_tls_acceptor(
    cert_path: &Path,
    key_path: &Path,
    ca_cert_path: Option<&Path>,
    require_client_cert: bool,
) -> RkResult<TlsAcceptor> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| RkError::Security(format!("tls protocol config failed: {e}")))?;

    let server_cfg = if require_client_cert {
        let ca_path = ca_cert_path.ok_or_else(|| {
            RkError::Security("require_client_cert=true requires ca_cert_path".into())
        })?;
        let mut roots = rustls::RootCertStore::empty();
        for cert in load_certs(ca_path)? {
            roots
                .add(cert)
                .map_err(|e| RkError::Security(format!("invalid CA cert: {e}")))?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .map_err(|e| RkError::Security(format!("build mTLS verifier: {e}")))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| RkError::Security(format!("mTLS server config failed: {e}")))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| RkError::Security(format!("TLS server config failed: {e}")))?
    };

    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Builds a pure-Rust `rustls` TLS/mTLS client connector for inter-broker replication,
/// cross-node transaction markers, and Control Plane Raft RPCs.
pub fn build_tls_connector(
    ca_cert_path: Option<&Path>,
    client_cert_path: Option<&Path>,
    client_key_path: Option<&Path>,
) -> RkResult<TlsConnector> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    let root_source = ca_cert_path.or(client_cert_path).ok_or_else(|| {
        RkError::Security("inter-broker TLS connector requires ca_cert_path or cert_path".into())
    })?;
    for cert in load_certs(root_source)? {
        roots
            .add(cert)
            .map_err(|e| RkError::Security(format!("invalid root CA cert: {e}")))?;
    }

    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| RkError::Security(format!("tls client protocol config failed: {e}")))?
        .with_root_certificates(roots);

    let client_cfg = match (client_cert_path, client_key_path) {
        (Some(cert_p), Some(key_p)) => {
            let certs = load_certs(cert_p)?;
            let key = load_private_key(key_p)?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| RkError::Security(format!("mTLS client config failed: {e}")))?
        }
        _ => builder.with_no_client_auth(),
    };

    Ok(TlsConnector::from(Arc::new(client_cfg)))
}

/// Resolves a rustls `ServerName` from a peer `host:port` address or explicit SNI override.
pub fn resolve_tls_server_name(
    addr: &str,
    override_name: Option<&str>,
) -> RkResult<ServerName<'static>> {
    let raw_host = if let Some(over) = override_name.filter(|s| !s.trim().is_empty()) {
        over.trim().to_string()
    } else if let Some(bracketed) = addr.strip_prefix('[') {
        bracketed
            .split_once("]:")
            .map(|(h, _)| h)
            .unwrap_or(addr)
            .to_string()
    } else {
        addr.rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(addr)
            .to_string()
    };
    if let Ok(ip) = raw_host.parse::<IpAddr>() {
        return Ok(ServerName::from(ip));
    }
    ServerName::try_from(raw_host.clone())
        .map_err(|e| RkError::Security(format!("invalid TLS server name '{raw_host}': {e}")))
}

fn load_certs(path: &Path) -> RkResult<Vec<CertificateDer<'static>>> {
    let file = File::open(path)
        .map_err(|e| RkError::Security(format!("open cert {}: {e}", path.display())))?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| RkError::Security(format!("parse PEM certs: {e}")))?;
    if certs.is_empty() {
        return Err(RkError::Security(format!(
            "no certificates found in {}",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> RkResult<PrivateKeyDer<'static>> {
    let file = File::open(path)
        .map_err(|e| RkError::Security(format!("open key {}: {e}", path.display())))?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| RkError::Security(format!("parse PEM private key: {e}")))?
        .ok_or_else(|| RkError::Security(format!("no private key found in {}", path.display())))
}
