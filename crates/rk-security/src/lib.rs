//! Security primitives for RustKafka: TLS/mTLS, SASL (PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 /
//! OAUTHBEARER / Kerberos GSSAPI), OIDC JWKS validation, Kafka StandardAuthorizer ACLs, and
//! client byte-rate quota enforcement.

mod der;

pub mod acl;
pub mod jwks;
pub mod kerberos;
pub mod quota;
pub mod sasl;
pub mod tls;

pub use acl::{
    Authorizer, OP_ALL, OP_ALTER, OP_ALTER_CONFIGS, OP_CLUSTER_ACTION, OP_CREATE, OP_DELETE,
    OP_DESCRIBE, OP_DESCRIBE_CONFIGS, OP_IDEMPOTENT_WRITE, OP_READ, OP_WRITE, PATTERN_LITERAL,
    PATTERN_PREFIXED, PERM_ALLOW, PERM_DENY, RESOURCE_CLUSTER, RESOURCE_GROUP, RESOURCE_TOPIC,
    RESOURCE_TRANSACTIONAL_ID,
};
pub use jwks::{JwkKey, JwkSet, JwksValidator, verify_jwk_signature};
pub use kerberos::{
    ETYPE_AES128_CTS_HMAC_SHA1_96, ETYPE_AES256_CTS_HMAC_SHA1_96, GssapiServerSession,
    KerberosAuthenticator, KeytabEntry, build_gssapi_wrap_token, build_krb5_ap_req, encode_keytab,
    krb5_decrypt, krb5_encrypt, parse_keytab, verify_gssapi_wrap_token,
};
pub use quota::QuotaEnforcer;
pub use sasl::{
    SaslMechanism, ScramClientSession, ScramServerSession, authenticate_oauthbearer,
    authenticate_plain, build_scram_credential, build_scram_credential_from_salted,
    constant_time_token_eq,
};
pub use tls::{
    build_tls_acceptor, build_tls_connector, extract_peer_principal, resolve_tls_server_name,
};
