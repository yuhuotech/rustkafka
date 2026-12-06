mod codec;
mod crypto;
mod gssapi;
mod keytab;
mod wrap;

/// Kerberos encryption type constants (RFC 3962).
pub const ETYPE_AES128_CTS_HMAC_SHA1_96: i32 = 17;
pub const ETYPE_AES256_CTS_HMAC_SHA1_96: i32 = 18;

/// Kerberos key usage numbers (RFC 4120 & RFC 4121).
pub const KEY_USAGE_TICKET_ENC_PART: u32 = 2;
pub const KEY_USAGE_AP_REQ_AUTHENTICATOR: u32 = 11;
pub const KEY_USAGE_AP_REP_ENC_PART: u32 = 12;
pub const KEY_USAGE_ACCEPTOR_SEAL: u32 = 22;
pub const KEY_USAGE_ACCEPTOR_SIGN: u32 = 23;
pub const KEY_USAGE_INITIATOR_SEAL: u32 = 24;
pub const KEY_USAGE_INITIATOR_SIGN: u32 = 25;

/// DER-encoded Kerberos v5 GSS-API mechanism OID: 1.2.840.113554.1.2.2
pub(super) const KRB5_MECH_OID: &[u8] = &[
    0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02,
];

/// AP-REQ ap-options flag: mutual-required (bit 2 in RFC 4120 32-bit KerberosFlags).
pub(super) const AP_OPTION_MUTUAL_REQUIRED: u32 = 0x2000_0000;

pub use crypto::{krb5_decrypt, krb5_encrypt};
pub use gssapi::{GssapiServerSession, KerberosAuthenticator, build_krb5_ap_req};
pub use keytab::{KeytabEntry, encode_keytab, parse_keytab};
pub use wrap::{build_gssapi_wrap_token, verify_gssapi_wrap_token};
