pub mod acl;
pub mod quota;
pub mod sasl;
pub mod tls;

pub use acl::{
    Authorizer, OP_ALL, OP_ALTER, OP_ALTER_CONFIGS, OP_CLUSTER_ACTION, OP_CREATE, OP_DELETE,
    OP_DESCRIBE, OP_DESCRIBE_CONFIGS, OP_IDEMPOTENT_WRITE, OP_READ, OP_WRITE, PATTERN_LITERAL,
    PATTERN_PREFIXED, PERM_ALLOW, PERM_DENY, RESOURCE_CLUSTER, RESOURCE_GROUP, RESOURCE_TOPIC,
    RESOURCE_TRANSACTIONAL_ID,
};
pub use quota::QuotaEnforcer;
pub use sasl::{
    SaslMechanism, ScramServerSession, authenticate_oauthbearer, authenticate_plain,
    build_scram_credential, build_scram_credential_from_salted,
};
pub use tls::build_tls_acceptor;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use base64::Engine;
    use base64::engine::general_purpose::{STANDARD as B64, URL_SAFE_NO_PAD as B64URL};
    use hmac::{Hmac, Mac};
    use pbkdf2::pbkdf2_hmac;
    use rk_metadata::{AclBinding, ClientQuotaEntry};
    use sha2::Sha256;

    use super::*;

    #[test]
    fn sasl_plain_scram256_and_oauthbearer() {
        // SASL/PLAIN
        let users = HashMap::from([("alice".into(), "s3cr3t".into())]);
        assert_eq!(
            authenticate_plain(b"\0alice\0s3cr3t", &users).unwrap(),
            "User:alice"
        );
        assert!(authenticate_plain(b"\0alice\0wrong", &users).is_err());

        // Full RFC 5802 SCRAM-SHA-256 handshake
        let cred = build_scram_credential("my-pass", b"salt123456789012".to_vec(), 4096, false);
        let client_first = b"n,,n=alice,r=clientnonce123";
        let (session, server_first_bytes) =
            ScramServerSession::start(SaslMechanism::ScramSha256, client_first, |u, m| {
                if u == "alice" && m == "SCRAM-SHA-256" {
                    Some(cred.clone())
                } else {
                    None
                }
            })
            .unwrap();
        let server_first = String::from_utf8(server_first_bytes).unwrap();
        let combined_nonce = server_first
            .split(',')
            .find_map(|p| p.strip_prefix("r="))
            .unwrap();

        // Compute genuine client proof
        let client_final_without_proof = format!("c=biws,r={combined_nonce}");
        let auth_msg = format!("n=alice,r=clientnonce123,{server_first},{client_final_without_proof}");
        let mut salted = [0u8; 32];
        pbkdf2_hmac::<Sha256>(b"my-pass", &cred.salt, 4096, &mut salted);
        let mut m1 = Hmac::<Sha256>::new_from_slice(&salted).unwrap();
        m1.update(b"Client Key");
        let client_key = m1.finalize().into_bytes();
        let mut m2 = Hmac::<Sha256>::new_from_slice(&cred.stored_key).unwrap();
        m2.update(auth_msg.as_bytes());
        let client_sig = m2.finalize().into_bytes();
        let proof: Vec<u8> = client_key.iter().zip(client_sig.iter()).map(|(a, b)| a ^ b).collect();
        let client_final = format!("{client_final_without_proof},p={}", B64.encode(proof));

        let (principal, server_final) = session.finish(client_final.as_bytes()).unwrap();
        assert_eq!(principal, "User:alice");
        assert!(String::from_utf8(server_final).unwrap().starts_with("v="));

        // Full RFC 7677 SCRAM-SHA-512 handshake & error branches
        let cred512 = build_scram_credential("pass512", b"salt512-12345678".to_vec(), 4096, true);
        let (s512, sf512_bytes) =
            ScramServerSession::start(SaslMechanism::ScramSha512, b"n,,n=bob,r=cn512", |u, m| {
                if u == "bob" && m == "SCRAM-SHA-512" {
                    Some(cred512.clone())
                } else {
                    None
                }
            })
            .unwrap();
        let sf512 = String::from_utf8(sf512_bytes).unwrap();
        let nonce512 = sf512.split(',').find_map(|p| p.strip_prefix("r=")).unwrap();
        let cfinal_no_proof = format!("c=biws,r={nonce512}");
        let auth512 = format!("n=bob,r=cn512,{sf512},{cfinal_no_proof}");
        let mut salted512 = [0u8; 64];
        pbkdf2_hmac::<sha2::Sha512>(b"pass512", &cred512.salt, 4096, &mut salted512);
        let mut h1 = Hmac::<sha2::Sha512>::new_from_slice(&salted512).unwrap();
        h1.update(b"Client Key");
        let ck512 = h1.finalize().into_bytes();
        let mut h2 = Hmac::<sha2::Sha512>::new_from_slice(&cred512.stored_key).unwrap();
        h2.update(auth512.as_bytes());
        let cs512 = h2.finalize().into_bytes();
        let p512: Vec<u8> = ck512.iter().zip(cs512.iter()).map(|(a, b)| a ^ b).collect();
        let cfinal512 = format!("{cfinal_no_proof},p={}", B64.encode(p512));
        let (p_bob, sf_bob) = s512.finish(cfinal512.as_bytes()).unwrap();
        assert_eq!(p_bob, "User:bob");
        assert!(String::from_utf8(sf_bob).unwrap().starts_with("v="));
        assert!(s512.finish(b"c=biws,r=wrong,p=AAAA").is_err());
        assert!(SaslMechanism::parse("GSSAPI").is_err());
        assert_eq!(SaslMechanism::OAuthBearer.as_str(), "OAUTHBEARER");

        // OAUTHBEARER HS256 JWT
        let hdr = B64URL.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
        let pay = B64URL.encode(br#"{"sub":"svc-bot","exp":2000000000}"#);
        let signing = format!("{hdr}.{pay}");
        let mut mac = Hmac::<Sha256>::new_from_slice(b"jwt-secret").unwrap();
        mac.update(signing.as_bytes());
        let sig = B64URL.encode(mac.finalize().into_bytes());
        let oauth_frame = format!("n,,\x01auth=Bearer {signing}.{sig}\x01\x01");
        assert_eq!(
            authenticate_oauthbearer(oauth_frame.as_bytes(), "jwt-secret", 1_700_000_000_000).unwrap(),
            "User:svc-bot"
        );
        assert!(authenticate_oauthbearer(oauth_frame.as_bytes(), "wrong", 1_700_000_000_000).is_err());
    }

    #[test]
    fn acl_deny_precedence_quotas_and_tls_acceptor() {
        let authz = Authorizer::new(true, vec!["User:admin".into()]);
        let acls = vec![
            AclBinding {
                resource_type: RESOURCE_TOPIC,
                resource_name: "orders-".into(),
                pattern_type: PATTERN_PREFIXED,
                principal: "User:alice".into(),
                host: "*".into(),
                operation: OP_READ,
                permission_type: PERM_ALLOW,
            },
            AclBinding {
                resource_type: RESOURCE_TOPIC,
                resource_name: "orders-secret".into(),
                pattern_type: PATTERN_LITERAL,
                principal: "User:alice".into(),
                host: "*".into(),
                operation: OP_READ,
                permission_type: PERM_DENY,
            },
        ];
        assert!(authz.is_allowed("User:admin", "1.2.3.4", RESOURCE_TOPIC, "orders-secret", OP_WRITE, &acls));
        assert!(authz.is_allowed("User:alice", "1.2.3.4", RESOURCE_TOPIC, "orders-public", OP_READ, &acls));
        assert!(!authz.is_allowed("User:alice", "1.2.3.4", RESOURCE_TOPIC, "orders-secret", OP_READ, &acls));
        assert!(!authz.is_allowed("User:bob", "1.2.3.4", RESOURCE_TOPIC, "orders-public", OP_READ, &acls));

        // Client quota throttling
        let q = QuotaEnforcer::new();
        let rules = vec![ClientQuotaEntry {
            entity_type: "client-id".into(),
            entity_name: Some("fast-prod".into()),
            key: "producer_byte_rate".into(),
            value_bits: 1000.0_f64.to_bits(),
        }];
        assert_eq!(q.record_and_throttle(None, Some("fast-prod"), "producer_byte_rate", 800, 1000, &rules), 0);
        assert!(q.record_and_throttle(None, Some("fast-prod"), "producer_byte_rate", 700, 1200, &rules) > 0);
        assert_eq!(q.record_and_throttle(None, Some("fast-prod"), "producer_byte_rate", 500, 2500, &rules), 0);

        // Pure-Rust TLS & mTLS acceptor from rcgen PEM certificates
        let dir = tempfile::tempdir().unwrap();
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_p = dir.path().join("server.crt");
        let key_p = dir.path().join("server.key");
        std::fs::write(&cert_p, ck.cert.pem()).unwrap();
        std::fs::write(&key_p, ck.key_pair.serialize_pem()).unwrap();
        build_tls_acceptor(&cert_p, &key_p, None, false).unwrap();
        build_tls_acceptor(&cert_p, &key_p, Some(&cert_p), true).unwrap();
    }
}
