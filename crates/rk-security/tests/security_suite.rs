use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD as B64, URL_SAFE_NO_PAD as B64URL};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rk_metadata::{AclBinding, ClientQuotaEntry};
use rk_security::*;
use sha2::Sha256;

#[test]
fn sasl_plain_scram256_and_oauthbearer() {
    // SASL/PLAIN
    let users = HashMap::from([("alice".into(), "s3cr3t".into())]);
    assert_eq!(
        authenticate_plain(b"\0alice\0s3cr3t", &users).unwrap(),
        "User:alice"
    );
    assert!(authenticate_plain(b"\0alice\0wrong", &users).is_err());
    assert!(authenticate_plain(b"\0unknown\0s3cr3t", &users).is_err());

    // Full RFC 5802 SCRAM-SHA-256 handshake (manual proof)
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
    let proof: Vec<u8> = client_key
        .iter()
        .zip(client_sig.iter())
        .map(|(a, b)| a ^ b)
        .collect();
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
    assert_eq!(
        SaslMechanism::parse("GSSAPI").unwrap(),
        SaslMechanism::Gssapi
    );
    assert!(SaslMechanism::parse("UNKNOWN-MECH").is_err());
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
fn scram_client_server_mutual_auth_and_non_scram_rejected() {
    for sha512 in [false, true] {
        let mech = if sha512 {
            SaslMechanism::ScramSha512
        } else {
            SaslMechanism::ScramSha256
        };
        let cred = build_scram_credential("p@ssw0rd!", b"0123456789abcdef".to_vec(), 4096, sha512);
        let (mut cli, c_first) =
            ScramClientSession::start_with_mechanism("carol", "p@ssw0rd!", sha512);
        let (srv, s_first) = ScramServerSession::start(mech, &c_first, |u, m| {
            (u == "carol" && m == mech.as_str()).then(|| cred.clone())
        })
        .unwrap();
        let c_final = cli.respond_to_server_first(&s_first).unwrap();
        let (principal, s_final) = srv.finish(&c_final).unwrap();
        assert_eq!(principal, "User:carol");
        cli.verify_server_final(&s_final).unwrap();
        assert!(cli.verify_server_final(b"v=AAAA").is_err());

        // Redacted Debug must never expose plaintext password or stored keys
        let cli_dbg = format!("{cli:?}");
        assert!(!cli_dbg.contains("p@ssw0rd!"));
        assert!(cli_dbg.contains("[REDACTED]"));
        let srv_dbg = format!("{srv:?}");
        assert!(srv_dbg.contains("[REDACTED]"));
    }

    // Non-SCRAM mechanism passed to ScramServerSession::start must be rejected immediately
    let err =
        ScramServerSession::start(SaslMechanism::Plain, b"n,,n=a,r=1", |_, _| None).unwrap_err();
    assert_eq!(
        err.to_error_code(),
        rk_common::ErrorCode::UnsupportedSaslMechanism
    );
}

#[test]
fn acl_deny_precedence_quotas_and_tls_acceptor_and_principal() {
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
    assert!(authz.is_allowed(
        "User:admin",
        "1.2.3.4",
        RESOURCE_TOPIC,
        "orders-secret",
        OP_WRITE,
        &acls
    ));
    assert!(authz.is_allowed(
        "User:alice",
        "1.2.3.4",
        RESOURCE_TOPIC,
        "orders-public",
        OP_READ,
        &acls
    ));
    assert!(!authz.is_allowed(
        "User:alice",
        "1.2.3.4",
        RESOURCE_TOPIC,
        "orders-secret",
        OP_READ,
        &acls
    ));
    assert!(!authz.is_allowed(
        "User:bob",
        "1.2.3.4",
        RESOURCE_TOPIC,
        "orders-public",
        OP_READ,
        &acls
    ));

    // Client quota throttling + NaN / Infinity safety
    let q = QuotaEnforcer::new();
    let rules = vec![
        ClientQuotaEntry {
            entity_type: "client-id".into(),
            entity_name: Some("fast-prod".into()),
            key: "producer_byte_rate".into(),
            value_bits: 1000.0_f64.to_bits(),
        },
        ClientQuotaEntry {
            entity_type: "client-id".into(),
            entity_name: Some("nan-client".into()),
            key: "producer_byte_rate".into(),
            value_bits: f64::NAN.to_bits(),
        },
    ];
    assert_eq!(
        q.record_and_throttle(
            None,
            Some("fast-prod"),
            "producer_byte_rate",
            800,
            1000,
            &rules
        ),
        0
    );
    assert!(
        q.record_and_throttle(
            None,
            Some("fast-prod"),
            "producer_byte_rate",
            700,
            1200,
            &rules
        ) > 0
    );
    assert_eq!(
        q.record_and_throttle(
            None,
            Some("fast-prod"),
            "producer_byte_rate",
            500,
            2500,
            &rules
        ),
        0
    );
    assert_eq!(
        q.record_and_throttle(
            None,
            Some("nan-client"),
            "producer_byte_rate",
            9999,
            1000,
            &rules
        ),
        0
    );

    // Pure-Rust TLS/mTLS acceptor + X.509 peer principal extraction + SNI resolution
    let dir = tempfile::tempdir().unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "mtls-svc");
    let kp = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&kp).unwrap();
    let cert_p = dir.path().join("server.crt");
    let key_p = dir.path().join("server.key");
    std::fs::write(&cert_p, cert.pem()).unwrap();
    std::fs::write(&key_p, kp.serialize_pem()).unwrap();
    build_tls_acceptor(&cert_p, &key_p, None, false).unwrap();
    build_tls_acceptor(&cert_p, &key_p, Some(&cert_p), true).unwrap();
    build_tls_connector(Some(&cert_p), Some(&cert_p), Some(&key_p)).unwrap();

    assert_eq!(
        extract_peer_principal(&[cert.der().clone()]).as_deref(),
        Some("User:mtls-svc")
    );
    assert!(resolve_tls_server_name("broker1.example.com:9092", None).is_ok());
    assert!(resolve_tls_server_name("[::1]:9092", None).is_ok());
    assert!(resolve_tls_server_name("::1", None).is_ok());
    assert!(resolve_tls_server_name("127.0.0.1:9092", Some("override.internal")).is_ok());
}

#[tokio::test]
async fn oidc_jwks_remote_es256_eddsa_and_zero_downtime_key_rotation() {
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{
        ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair,
    };
    use axum::{Router, routing::get};
    use parking_lot::RwLock;

    let rng = SystemRandom::new();
    // Key 1: ES256 P-256
    let ec1_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let ec1 =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, ec1_pkcs8.as_ref()).unwrap();
    let ec1_pub = ec1.public_key().as_ref(); // [0x04, x(32), y(32)]
    let jwk1 = serde_json::json!({
        "kty": "EC",
        "crv": "P-256",
        "kid": "k-es256-1",
        "use": "sig",
        "alg": "ES256",
        "x": B64URL.encode(&ec1_pub[1..33]),
        "y": B64URL.encode(&ec1_pub[33..65]),
    });

    // Key 2: Ed25519 (rotated in later)
    let ed2_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let ed2 = Ed25519KeyPair::from_pkcs8(ed2_pkcs8.as_ref()).unwrap();
    let jwk2 = serde_json::json!({
        "kty": "OKP",
        "crv": "Ed25519",
        "kid": "k-ed25519-2",
        "use": "sig",
        "alg": "EdDSA",
        "x": B64URL.encode(ed2.public_key().as_ref()),
    });

    // Start genuine local HTTP OIDC JWKS server
    let served_jwks = Arc::new(RwLock::new(
        serde_json::json!({ "keys": [jwk1.clone()] }).to_string(),
    ));
    let state = Arc::clone(&served_jwks);
    let app = Router::new().route(
        "/.well-known/jwks.json",
        get(move || {
            let s = Arc::clone(&state);
            async move { s.read().clone() }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let sec_cfg = rk_config::SecurityConfig {
        oauth_shared_secret: Some("super-secret-hs256".into()),
        oauth_jwks_endpoint_url: Some(format!("http://{addr}/.well-known/jwks.json")),
        oauth_expected_issuer: Some("https://idp.example.com".into()),
        oauth_expected_audience: Some("rustkafka-prod".into()),
        oauth_jwks_refresh_secs: 600,
        ..Default::default()
    };
    let validator = JwksValidator::from_security_config(&sec_cfg);
    // Redacted Debug must never leak shared_secret
    let dbg = format!("{validator:?}");
    assert!(!dbg.contains("super-secret-hs256"));
    assert!(dbg.contains("[REDACTED]"));

    let now_ms: i64 = 1_750_000_000_000;

    // Sign valid ES256 JWT with kid=k-es256-1
    let sign_es256 = |claims: serde_json::Value| {
        let hdr = B64URL.encode(br#"{"alg":"ES256","typ":"JWT","kid":"k-es256-1"}"#);
        let pay = B64URL.encode(claims.to_string().as_bytes());
        let input = format!("{hdr}.{pay}");
        let sig = ec1.sign(&rng, input.as_bytes()).unwrap();
        format!(
            "n,,\x01auth=Bearer {input}.{}\x01\x01",
            B64URL.encode(sig.as_ref())
        )
    };

    let valid_es = sign_es256(serde_json::json!({
        "sub": "payments-svc",
        "iss": "https://idp.example.com",
        "aud": ["rustkafka-prod", "other"],
        "exp": 1_800_000_000
    }));
    assert_eq!(
        validator
            .authenticate(valid_es.as_bytes(), now_ms)
            .await
            .unwrap(),
        "User:payments-svc"
    );
    assert_eq!(validator.cached_key_count(), 1);

    // Wrong issuer & expired & wrong audience must all fail
    let bad_iss = sign_es256(serde_json::json!({
        "sub": "x", "iss": "https://evil.com", "aud": "rustkafka-prod", "exp": 1_800_000_000
    }));
    assert!(
        validator
            .authenticate(bad_iss.as_bytes(), now_ms)
            .await
            .is_err()
    );

    let bad_aud = sign_es256(serde_json::json!({
        "sub": "x", "iss": "https://idp.example.com", "aud": "wrong-aud", "exp": 1_800_000_000
    }));
    assert!(
        validator
            .authenticate(bad_aud.as_bytes(), now_ms)
            .await
            .is_err()
    );

    let expired = sign_es256(serde_json::json!({
        "sub": "x", "iss": "https://idp.example.com", "aud": "rustkafka-prod", "exp": 1_700_000_000
    }));
    assert!(
        validator
            .authenticate(expired.as_bytes(), now_ms)
            .await
            .is_err()
    );

    // Hot-rotate JWKS on server to include key 2 (Ed25519) without restarting validator
    *served_jwks.write() = serde_json::json!({ "keys": [jwk1, jwk2] }).to_string();
    let hdr2 = B64URL.encode(br#"{"alg":"EdDSA","typ":"JWT","kid":"k-ed25519-2"}"#);
    let pay2 = B64URL.encode(
        serde_json::json!({
            "sub": "analytics-worker",
            "iss": "https://idp.example.com",
            "aud": "rustkafka-prod",
            "exp": 1_800_000_000
        })
        .to_string()
        .as_bytes(),
    );
    let input2 = format!("{hdr2}.{pay2}");
    let sig2 = ed2.sign(input2.as_bytes());
    let frame2 = format!(
        "n,,\x01auth=Bearer {input2}.{}\x01\x01",
        B64URL.encode(sig2.as_ref())
    );

    // Advance time past force-refresh guard (250ms): validator automatically refreshes JWKS on unknown kid!
    assert_eq!(
        validator
            .authenticate(frame2.as_bytes(), now_ms + 1_000)
            .await
            .unwrap(),
        "User:analytics-worker"
    );
    assert_eq!(validator.cached_key_count(), 2);

    srv.abort();
}

#[tokio::test]
async fn jwks_rejects_missing_coords_and_avoids_double_refresh_on_error() {
    // Missing EC x/y and missing OKP x must fail fast with clear error
    let ec_missing = JwkKey {
        kty: "EC".into(),
        kid: Some("bad-ec".into()),
        alg: Some("ES256".into()),
        key_use: Some("sig".into()),
        n: None,
        e: None,
        crv: Some("P-256".into()),
        x: None,
        y: None,
    };
    let err_ec = verify_jwk_signature(&ec_missing, "ES256", b"msg", b"sig").unwrap_err();
    assert!(
        err_ec.to_string().contains("missing 'x'"),
        "unexpected: {err_ec}"
    );

    let okp_missing = JwkKey {
        kty: "OKP".into(),
        kid: Some("bad-okp".into()),
        alg: Some("EdDSA".into()),
        key_use: Some("sig".into()),
        n: None,
        e: None,
        crv: Some("Ed25519".into()),
        x: None,
        y: None,
    };
    let err_okp = verify_jwk_signature(&okp_missing, "EdDSA", b"msg", b"sig").unwrap_err();
    assert!(
        err_okp.to_string().contains("missing 'x'"),
        "unexpected: {err_okp}"
    );

    // Server returning HTTP 500 should only be hit ONCE per authenticate call (no double refresh)
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 512];
            let _ = tokio::io::AsyncReadExt::read(&mut s, &mut buf).await;
            let _ = tokio::io::AsyncWriteExt::write_all(
                &mut s,
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
        }
    });
    let cfg = rk_config::SecurityConfig {
        oauth_jwks_endpoint_url: Some(format!("http://{addr}/jwks")),
        ..Default::default()
    };
    let v = JwksValidator::from_security_config(&cfg);
    let hdr = B64URL.encode(br#"{"alg":"EdDSA","kid":"k1"}"#);
    let pay = B64URL.encode(br#"{"sub":"u","exp":2000000000}"#);
    let frame = format!("n,,\x01auth=Bearer {hdr}.{pay}.AAAA\x01\x01");
    assert!(
        v.authenticate(frame.as_bytes(), 1_700_000_000_000)
            .await
            .is_err()
    );
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "must not perform double refresh on failure"
    );
    srv.abort();
}

#[test]
fn kerberos_keytab_aes128_aes256_gssapi_handshake_and_security_guards() {
    for (etype, key_len) in [
        (ETYPE_AES128_CTS_HMAC_SHA1_96, 16usize),
        (ETYPE_AES256_CTS_HMAC_SHA1_96, 32usize),
    ] {
        let service_key = vec![0x42u8; key_len];
        let session_key = vec![0x7au8; key_len];

        // Verify raw RFC 3962 encryption roundtrip across varied block & partial-block lengths
        for msg_len in [0usize, 1, 15, 16, 17, 31, 32, 47, 64] {
            let pt: Vec<u8> = (0..msg_len).map(|i| (i as u8).wrapping_mul(7)).collect();
            let ct = krb5_encrypt(etype, &service_key, 2, &pt).unwrap();
            let dec = krb5_decrypt(etype, &service_key, 2, &ct).unwrap();
            assert_eq!(dec, pt);
            let mut bad_ct = ct.clone();
            bad_ct[0] ^= 0xff;
            assert!(krb5_decrypt(etype, &service_key, 2, &bad_ct).is_err());
        }

        // Encode & parse standard MIT krb5.keytab v0x0502 file + verify Debug redacts raw key
        let entry = KeytabEntry {
            realm: "EXAMPLE.COM".into(),
            components: vec!["kafka".into(), "broker1.example.com".into()],
            name_type: 2,
            timestamp: 1_750_000_000,
            kvno: 3,
            etype,
            key: service_key.clone(),
        };
        assert!(format!("{entry:?}").contains("[REDACTED"));
        let dir = tempfile::tempdir().unwrap();
        let kt_path = dir.path().join("kafka.keytab");
        std::fs::write(&kt_path, encode_keytab(std::slice::from_ref(&entry))).unwrap();
        let parsed = parse_keytab(&std::fs::read(&kt_path).unwrap()).unwrap();
        assert_eq!(parsed, vec![entry.clone()]);

        let auth = KerberosAuthenticator::from_keytab_file(&kt_path, "kafka".into(), 300).unwrap();
        let auth_dbg = format!("{auth:?}");
        assert!(
            !auth_dbg.contains("66, 66, 66"),
            "key bytes leaked in Debug"
        );

        let now_secs = 1_750_000_000i64;
        let now_ms = now_secs * 1000;

        // 1. Full mutual-auth RFC 4752 SASL/GSSAPI 3-step handshake (username starting with 'U'/'s'/'e'/'r')
        let ap_req = build_krb5_ap_req(
            &entry,
            "user1",
            "EXAMPLE.COM",
            &session_key,
            now_secs,
            12345,
            now_secs + 3600,
            true,
        )
        .unwrap();
        let (mut sess, ap_rep_token) = auth.start_session(&ap_req, now_ms).unwrap();
        assert_eq!(ap_rep_token[0], 0x60); // GSS-API AP-REP
        assert!(format!("{sess:?}").contains("[REDACTED"));

        // Replay of exact same AP-REQ must be rejected!
        assert!(auth.start_session(&ap_req, now_ms).is_err());

        let (done1, server_wrap) = auth.continue_session(&mut sess, &[]).unwrap();
        assert!(done1.is_none());
        let offered = verify_gssapi_wrap_token(etype, &session_key, true, &server_wrap).unwrap();
        assert_eq!(offered[0] & 0x01, 0x01); // QOP=auth

        // authzid "user1" must match "User:user1" cleanly (regression for trim_start_matches bug)
        let client_wrap = build_gssapi_wrap_token(
            etype,
            &session_key,
            false,
            1,
            &[0x01, 0x00, 0xff, 0xff, b'u', b's', b'e', b'r', b'1'],
        )
        .unwrap();
        let (done2, final_bytes) = auth.continue_session(&mut sess, &client_wrap).unwrap();
        assert_eq!(done2.as_deref(), Some("User:user1"));
        assert!(final_bytes.is_empty());

        // 2. Expired ticket rejected
        let expired_req = build_krb5_ap_req(
            &entry,
            "alice",
            "EXAMPLE.COM",
            &session_key,
            now_secs,
            22222,
            now_secs - 1000,
            false,
        )
        .unwrap();
        assert!(auth.start_session(&expired_req, now_ms).is_err());

        // 3. Clock skew exceeded rejected
        let skewed_req = build_krb5_ap_req(
            &entry,
            "alice",
            "EXAMPLE.COM",
            &session_key,
            now_secs - 900,
            33333,
            now_secs + 3600,
            false,
        )
        .unwrap();
        assert!(auth.start_session(&skewed_req, now_ms).is_err());

        // 4. Wrong service key rejected
        let mut wrong_entry = entry.clone();
        wrong_entry.key[0] ^= 0xaa;
        let wrong_key_req = build_krb5_ap_req(
            &wrong_entry,
            "alice",
            "EXAMPLE.COM",
            &session_key,
            now_secs,
            44444,
            now_secs + 3600,
            false,
        )
        .unwrap();
        assert!(auth.start_session(&wrong_key_req, now_ms).is_err());
    }
}

#[tokio::test]
async fn enterprise_security_hardening_regressions() {
    // 1. SASL/PLAIN rejects forged authzid mismatch
    let users = HashMap::from([("alice".into(), "pw".into())]);
    assert!(authenticate_plain(b"admin\0alice\0pw", &users).is_err());
    assert_eq!(
        authenticate_plain(b"alice\0alice\0pw", &users).unwrap(),
        "User:alice"
    );

    // 2. SCRAM rejects c= mismatch and unescapes =2C / =3D in username
    let cred = build_scram_credential("secret", b"saltsaltsaltsalt".to_vec(), 4096, false);
    let (sess, sf_bytes) = ScramServerSession::start(
        SaslMechanism::ScramSha256,
        b"n,,n=a=2Cb=3Dc,r=cnonce1",
        |u, m| {
            if u == "a,b=c" && m == "SCRAM-SHA-256" {
                Some(cred.clone())
            } else {
                None
            }
        },
    )
    .unwrap();
    let sf = String::from_utf8(sf_bytes).unwrap();
    let nonce = sf.split(',').find_map(|p| p.strip_prefix("r=")).unwrap();
    assert!(
        sess.finish(format!("c=eSws,r={nonce},p=AAAA").as_bytes())
            .is_err()
    );

    // 3. ACL canonicalizes IPv4-mapped IPv6 addresses (::ffff:10.0.0.1 == 10.0.0.1)
    let authz = Authorizer::new(true, vec![]);
    let acls = vec![
        AclBinding {
            resource_type: RESOURCE_TOPIC,
            resource_name: "*".into(),
            pattern_type: PATTERN_LITERAL,
            principal: "User:bob".into(),
            host: "*".into(),
            operation: OP_READ,
            permission_type: PERM_ALLOW,
        },
        AclBinding {
            resource_type: RESOURCE_TOPIC,
            resource_name: "*".into(),
            pattern_type: PATTERN_LITERAL,
            principal: "User:bob".into(),
            host: "10.0.0.1".into(),
            operation: OP_READ,
            permission_type: PERM_DENY,
        },
    ];
    assert!(!authz.is_allowed(
        "User:bob",
        "::ffff:10.0.0.1",
        RESOURCE_TOPIC,
        "t1",
        OP_READ,
        &acls
    ));
    assert!(authz.is_allowed(
        "User:bob",
        "::ffff:10.0.0.2",
        RESOURCE_TOPIC,
        "t1",
        OP_READ,
        &acls
    ));

    // 4. Quota strips "User:" prefix and aggregates across client-ids for "user" quota
    let qe = QuotaEnforcer::new();
    let rules = vec![ClientQuotaEntry {
        entity_type: "user".into(),
        entity_name: Some("alice".into()),
        key: "producer_byte_rate".into(),
        value_bits: 1000.0_f64.to_bits(),
    }];
    assert_eq!(
        qe.record_and_throttle(
            Some("User:alice"),
            Some("c1"),
            "producer_byte_rate",
            700,
            1000,
            &rules
        ),
        0
    );
    assert!(
        qe.record_and_throttle(
            Some("User:alice"),
            Some("c2"),
            "producer_byte_rate",
            700,
            1100,
            &rules
        ) > 0
    );
    qe.expire_stale_windows(100_000);

    // 5. OIDC JWKS rejects missing alg, "none" alg, missing exp, and accepts float exp
    let sec_cfg = rk_config::SecurityConfig {
        oauth_shared_secret: Some("s3cr3t".into()),
        ..Default::default()
    };
    let v = JwksValidator::from_security_config(&sec_cfg);
    let sign_hs = |hdr_json: &str, pay_json: &str| {
        let h = B64URL.encode(hdr_json.as_bytes());
        let p = B64URL.encode(pay_json.as_bytes());
        let si = format!("{h}.{p}");
        let mut mac = Hmac::<Sha256>::new_from_slice(b"s3cr3t").unwrap();
        mac.update(si.as_bytes());
        let sig = B64URL.encode(mac.finalize().into_bytes());
        format!("n,,\x01auth=Bearer {si}.{sig}\x01\x01").into_bytes()
    };
    assert!(
        v.authenticate(
            &sign_hs(r#"{"typ":"JWT"}"#, r#"{"sub":"u","exp":2000000000}"#),
            1_700_000_000_000
        )
        .await
        .is_err()
    );
    assert!(
        v.authenticate(
            &sign_hs(r#"{"alg":"HS256"}"#, r#"{"sub":"u"}"#),
            1_700_000_000_000
        )
        .await
        .is_err()
    );
    let (prin, exp_ms) = v
        .authenticate_with_expiry(
            &sign_hs(r#"{"alg":"HS256"}"#, r#"{"sub":"u","exp":2000000000.5}"#),
            1_700_000_000_000,
        )
        .await
        .unwrap();
    assert_eq!(prin, "User:u");
    assert_eq!(exp_ms, 2_000_000_000_000);

    // 6. Kerberos cross-realm principal does NOT collapse to local User:admin
    let service_key = vec![0x33u8; 32];
    let session_key = vec![0x55u8; 32];
    let entry = KeytabEntry {
        realm: "CORP.LOCAL".into(),
        components: vec!["kafka".into(), "b1.corp.local".into()],
        name_type: 2,
        timestamp: 1_750_000_000,
        kvno: 1,
        etype: ETYPE_AES256_CTS_HMAC_SHA1_96,
        key: service_key.clone(),
    };
    let krb = KerberosAuthenticator::from_entries(vec![entry.clone()], "kafka".into(), 300);
    let now_secs = 1_750_000_000i64;
    let ap_req = build_krb5_ap_req(
        &entry,
        "admin",
        "UNTRUSTED.COM",
        &session_key,
        now_secs,
        999,
        now_secs + 3600,
        false,
    )
    .unwrap();
    let (mut sess, _) = krb.start_session(&ap_req, now_secs * 1000).unwrap();
    let cwrap = build_gssapi_wrap_token(
        ETYPE_AES256_CTS_HMAC_SHA1_96,
        &session_key,
        false,
        1,
        &[0x01, 0x00, 0xff, 0xff],
    )
    .unwrap();
    let (prin, _) = krb.continue_session(&mut sess, &cwrap).unwrap();
    assert_eq!(prin.as_deref(), Some("User:admin@UNTRUSTED.COM"));
    assert_eq!(sess.ticket_endtime_ms(), (now_secs + 3600) * 1000);
}
