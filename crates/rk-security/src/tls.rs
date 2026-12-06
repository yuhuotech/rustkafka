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
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(RkError::Security(
                "client_cert_path and client_key_path must either both be set or both be omitted"
                    .into(),
            ));
        }
    };

    Ok(TlsConnector::from(Arc::new(client_cfg)))
}

/// Resolves a rustls `ServerName` from a peer `host:port` address, bracketed IPv6 `[::1]:9092`,
/// bare IPv6 `::1`, or explicit SNI override.
pub fn resolve_tls_server_name(
    addr: &str,
    override_name: Option<&str>,
) -> RkResult<ServerName<'static>> {
    let raw_host = if let Some(over) = override_name.filter(|s| !s.trim().is_empty()) {
        over.trim().to_string()
    } else if let Some(bracketed) = addr.strip_prefix('[') {
        bracketed
            .split_once(']')
            .map(|(h, _)| h)
            .unwrap_or(addr)
            .to_string()
    } else if addr.parse::<IpAddr>().is_ok() {
        addr.to_string()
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

/// Extracts a Kafka principal (`User:<CN>`) from the leaf peer X.509 DER certificate presented
/// during mTLS handshake. Parses ASN.1 DER safely without `unsafe` or external crates.
pub fn extract_peer_principal(certs: &[CertificateDer<'_>]) -> Option<String> {
    let leaf = certs.first()?.as_ref();
    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }
    let (cert_tag, cert_body, _) = read_der_tlv(leaf)?;
    if cert_tag != 0x30 {
        return None;
    }
    // TBSCertificate ::= SEQUENCE { [0] version OPTIONAL, serialNumber, signature, issuer, validity, subject, ... }
    let (tbs_tag, mut tbs, _) = read_der_tlv(cert_body)?;
    if tbs_tag != 0x30 {
        return None;
    }
    // Optional explicit [0] version tag (0xA0)
    if tbs.first() == Some(&0xA0) {
        let (_, _, rest) = read_der_tlv(tbs)?;
        tbs = rest;
    }
    // Skip serialNumber, signature, issuer, validity (4 DER elements)
    for _ in 0..4 {
        let (_, _, rest) = read_der_tlv(tbs)?;
        tbs = rest;
    }
    // Subject ::= Name ::= SEQUENCE OF RelativeDistinguishedName (SET OF AttributeTypeAndValue)
    let (subj_tag, mut subj, _) = read_der_tlv(tbs)?;
    if subj_tag != 0x30 {
        return None;
    }
    const OID_CN: &[u8] = &[0x55, 0x04, 0x03]; // 2.5.4.3 CommonName
    const OID_O: &[u8] = &[0x55, 0x04, 0x0A]; // 2.5.4.10 Organization
    const OID_OU: &[u8] = &[0x55, 0x04, 0x0B]; // 2.5.4.11 OrganizationalUnit
    let mut cn: Option<String> = None;
    let mut dn_parts: Vec<String> = Vec::new();
    while !subj.is_empty() {
        let (rdn_tag, mut rdn, rest_subj) = read_der_tlv(subj)?;
        subj = rest_subj;
        if rdn_tag != 0x31 {
            continue;
        }
        while !rdn.is_empty() {
            let (atv_tag, atv, rest_rdn) = read_der_tlv(rdn)?;
            rdn = rest_rdn;
            if atv_tag != 0x30 {
                continue;
            }
            let (oid_tag, oid, rest_atv) = read_der_tlv(atv)?;
            if oid_tag != 0x06 {
                continue;
            }
            let (val_tag, val_bytes, _) = read_der_tlv(rest_atv)?;
            // PrintableString(0x13), UTF8String(0x0C), IA5String(0x16), TeletexString(0x14), BMPString(0x1E)
            let val_str = match val_tag {
                0x0C | 0x13 | 0x14 | 0x16 => std::str::from_utf8(val_bytes).ok().map(str::to_string),
                0x1E if val_bytes.len().is_multiple_of(2) => {
                    let units: Vec<u16> = val_bytes
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| u16::from_be_bytes(*c))
                        .collect();
                    String::from_utf16(&units).ok()
                }
                _ => None,
            };
            if let Some(s) = val_str.filter(|s| !s.trim().is_empty()) {
                if oid == OID_CN {
                    cn = Some(s.clone());
                    dn_parts.push(format!("CN={s}"));
                } else if oid == OID_OU {
                    dn_parts.push(format!("OU={s}"));
                } else if oid == OID_O {
                    dn_parts.push(format!("O={s}"));
                }
            }
        }
    }
    if let Some(common_name) = cn {
        Some(format!("User:{common_name}"))
    } else if !dn_parts.is_empty() {
        Some(format!("User:{}", dn_parts.join(",")))
    } else {
        None
    }
}

fn read_der_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let &tag = input.first()?;
    let &len_byte = input.get(1)?;
    let (len, hdr_len) = if len_byte & 0x80 == 0 {
        (len_byte as usize, 2usize)
    } else {
        let num_octets = (len_byte & 0x7F) as usize;
        if num_octets == 0 || num_octets > 4 || input.len() < 2 + num_octets {
            return None;
        }
        let mut l = 0usize;
        for &b in &input[2..2 + num_octets] {
            l = (l << 8) | (b as usize);
        }
        (l, 2 + num_octets)
    };
    let end = hdr_len.checked_add(len)?;
    if end > input.len() {
        return None;
    }
    Some((tag, &input[hdr_len..end], &input[end..]))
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
