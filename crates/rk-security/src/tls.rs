use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use rk_common::{RkError, RkResult};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use tokio_rustls::TlsAcceptor;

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
