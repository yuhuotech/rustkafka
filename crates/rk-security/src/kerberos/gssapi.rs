//! Pure-Rust Kerberos server authenticator and RFC 4752 SASL/GSSAPI session state machine.

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use parking_lot::Mutex;
use rk_common::{ErrorCode, RkError, RkResult, TimestampMs};

use super::codec::{
    EncryptedData, EncryptionKey, der_app, der_bit_string_u32, der_ctx, der_general_string,
    der_int, der_octet_string, der_seq, der_tlv, encode_encrypted_data, encode_encryption_key,
    encode_principal_name, format_generalized_time, parse_der_int, parse_encrypted_data,
    parse_encryption_key, parse_generalized_time, parse_principal_name, read_der_children,
    read_der_tlv,
};
use super::crypto::{krb5_decrypt, krb5_encrypt};
use super::keytab::{KeytabEntry, parse_keytab};
use super::wrap::{build_gssapi_wrap_token, verify_gssapi_wrap_token};
use super::{
    AP_OPTION_MUTUAL_REQUIRED, KEY_USAGE_AP_REP_ENC_PART, KEY_USAGE_AP_REQ_AUTHENTICATOR,
    KEY_USAGE_TICKET_ENC_PART, KRB5_MECH_OID,
};

const MAX_GSSAPI_TOKEN_BYTES: usize = 64 * 1024;
const MAX_REPLAY_CACHE_ENTRIES: usize = 100_000;
/// RFC 4120 TicketFlags bit 6 (MSB-first): `invalid` ticket flag.
const TICKET_FLAG_INVALID: u32 = 0x0200_0000;

pub struct KerberosAuthenticator {
    service_name: String,
    allowed_clock_skew_secs: i64,
    keytab: Vec<KeytabEntry>,
    replay_cache: Arc<Mutex<HashMap<String, i64>>>,
}

impl fmt::Debug for KerberosAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KerberosAuthenticator")
            .field("service_name", &self.service_name)
            .field("allowed_clock_skew_secs", &self.allowed_clock_skew_secs)
            .field("keytab_entries", &self.keytab.len())
            .finish()
    }
}

#[derive(Debug, Clone)]
enum GssapiStep {
    AwaitingMutualFinish,
    AwaitingClientSecurityLayer,
}

#[derive(Clone)]
pub struct GssapiServerSession {
    step: GssapiStep,
    client_principal: String,
    full_principal: String,
    session_key: EncryptionKey,
    seq_num: u64,
    ticket_endtime_ms: i64,
}

impl fmt::Debug for GssapiServerSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GssapiServerSession")
            .field("step", &self.step)
            .field("client_principal", &self.client_principal)
            .field("full_principal", &self.full_principal)
            .field("session_key", &self.session_key)
            .field("seq_num", &self.seq_num)
            .field("ticket_endtime_ms", &self.ticket_endtime_ms)
            .finish()
    }
}

impl GssapiServerSession {
    /// Returns the authenticated Kerberos ticket expiration timestamp in Unix milliseconds.
    pub fn ticket_endtime_ms(&self) -> i64 {
        self.ticket_endtime_ms
    }
}

impl KerberosAuthenticator {
    pub fn from_keytab_file(
        path: &Path,
        service_name: String,
        allowed_clock_skew_secs: i64,
    ) -> RkResult<Self> {
        let raw = std::fs::read(path).map_err(|e| {
            RkError::Config(format!(
                "failed to read Kerberos keytab '{}': {e}",
                path.display()
            ))
        })?;
        let entries = parse_keytab(&raw)?;
        Ok(Self::from_entries(
            entries,
            service_name,
            allowed_clock_skew_secs,
        ))
    }

    pub fn from_entries(
        keytab: Vec<KeytabEntry>,
        service_name: String,
        allowed_clock_skew_secs: i64,
    ) -> Self {
        Self {
            service_name,
            allowed_clock_skew_secs: allowed_clock_skew_secs.max(1),
            keytab,
            replay_cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Processes the initial GSS-API `AP-REQ` token from a SASL/GSSAPI client.
    pub fn start_session(
        &self,
        initial_token: &[u8],
        now_ms: TimestampMs,
    ) -> RkResult<(GssapiServerSession, Vec<u8>)> {
        if initial_token.len() > MAX_GSSAPI_TOKEN_BYTES {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI initial token exceeds 64 KiB limit",
            ));
        }
        // 1. Unwrap GSS-API InitialContextToken (APPLICATION 0 + KRB5 OID + TOK_ID 0x0100)
        let (outer, _) = read_der_tlv(initial_token)?;
        if outer.tag != 0x60 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI token missing APPLICATION 0 header",
            ));
        }
        if !outer.content.starts_with(KRB5_MECH_OID) {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI token OID is not Kerberos v5 (1.2.840.113554.1.2.2)",
            ));
        }
        let after_oid = &outer.content[KRB5_MECH_OID.len()..];
        if after_oid.len() < 4 || after_oid[0] != 0x01 || after_oid[1] != 0x00 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI KRB5 token missing AP-REQ TOK_ID (0x0100)",
            ));
        }

        // 2. Parse AP-REQ (APPLICATION 14 -> SEQUENCE)
        let (ap_req_app, _) = read_der_tlv(&after_oid[2..])?;
        if ap_req_app.tag != 0x6e {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected Kerberos AP-REQ (APPLICATION 14)",
            ));
        }
        let (ap_req_seq, _) = read_der_tlv(ap_req_app.content)?;
        let mut ap_options: u32 = 0;
        let mut ticket_bytes: Option<&[u8]> = None;
        let mut auth_ed: Option<EncryptedData> = None;

        for ch in read_der_children(ap_req_seq.content)? {
            match ch.tag {
                0xa2 => {
                    let (bs, _) = read_der_tlv(ch.content)?;
                    if bs.content.len() >= 5 {
                        ap_options = u32::from_be_bytes([
                            bs.content[1],
                            bs.content[2],
                            bs.content[3],
                            bs.content[4],
                        ]);
                    }
                }
                0xa3 => ticket_bytes = Some(ch.content),
                0xa4 => auth_ed = Some(parse_encrypted_data(ch.content)?),
                _ => {}
            }
        }
        let ticket_raw = ticket_bytes.ok_or_else(|| {
            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "AP-REQ missing Ticket")
        })?;
        let auth_ed = auth_ed.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "AP-REQ missing Authenticator",
            )
        })?;

        // 3. Parse Ticket (APPLICATION 1 -> SEQUENCE)
        let (ticket_app, _) = read_der_tlv(ticket_raw)?;
        if ticket_app.tag != 0x61 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected Kerberos Ticket (APPLICATION 1)",
            ));
        }
        let (ticket_seq, _) = read_der_tlv(ticket_app.content)?;
        let mut ticket_realm = String::new();
        let mut ticket_sname: Vec<String> = Vec::new();
        let mut ticket_ed: Option<EncryptedData> = None;
        for ch in read_der_children(ticket_seq.content)? {
            match ch.tag {
                0xa1 => {
                    let (r, _) = read_der_tlv(ch.content)?;
                    ticket_realm = std::str::from_utf8(r.content)
                        .map_err(|_| {
                            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid realm")
                        })?
                        .to_string();
                }
                0xa2 => ticket_sname = parse_principal_name(ch.content)?,
                0xa3 => ticket_ed = Some(parse_encrypted_data(ch.content)?),
                _ => {}
            }
        }
        if ticket_sname.first().map(String::as_str) != Some(self.service_name.as_str()) {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                format!(
                    "Kerberos service principal mismatch: expected '{}', got '{:?}'",
                    self.service_name, ticket_sname
                ),
            ));
        }
        let ticket_ed = ticket_ed.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Ticket missing enc-part",
            )
        })?;

        // 4. Find matching service key in keytab & decrypt EncTicketPart (usage 2)
        let service_key = self
            .keytab
            .iter()
            .find(|e| {
                e.realm == ticket_realm
                    && e.components == ticket_sname
                    && e.etype == ticket_ed.etype
                    && ticket_ed.kvno.is_none_or(|v| v == e.kvno)
            })
            .ok_or_else(|| {
                RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    format!(
                        "no matching keytab entry for {}/{} (etype={}, kvno={:?})",
                        ticket_sname.join("/"),
                        ticket_realm,
                        ticket_ed.etype,
                        ticket_ed.kvno
                    ),
                )
            })?;

        let enc_ticket_plain = krb5_decrypt(
            ticket_ed.etype,
            &service_key.key,
            KEY_USAGE_TICKET_ENC_PART,
            &ticket_ed.cipher,
        )?;
        let (enc_tkt_app, _) = read_der_tlv(&enc_ticket_plain)?;
        if enc_tkt_app.tag != 0x63 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected EncTicketPart (APPLICATION 3)",
            ));
        }
        let (enc_tkt_seq, _) = read_der_tlv(enc_tkt_app.content)?;
        let mut tkt_flags: u32 = 0;
        let mut session_key: Option<EncryptionKey> = None;
        let mut tkt_crealm = String::new();
        let mut tkt_cname: Vec<String> = Vec::new();
        let mut tkt_starttime: Option<i64> = None;
        let mut tkt_endtime: Option<i64> = None;
        for ch in read_der_children(enc_tkt_seq.content)? {
            match ch.tag {
                0xa0 => {
                    let (bs, _) = read_der_tlv(ch.content)?;
                    if bs.content.len() >= 5 {
                        tkt_flags = u32::from_be_bytes([
                            bs.content[1],
                            bs.content[2],
                            bs.content[3],
                            bs.content[4],
                        ]);
                    }
                }
                0xa1 => session_key = Some(parse_encryption_key(ch.content)?),
                0xa2 => {
                    let (r, _) = read_der_tlv(ch.content)?;
                    tkt_crealm = std::str::from_utf8(r.content)
                        .map_err(|_| {
                            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid crealm")
                        })?
                        .to_string();
                }
                0xa3 => tkt_cname = parse_principal_name(ch.content)?,
                0xa6 => {
                    let (t, _) = read_der_tlv(ch.content)?;
                    tkt_starttime = Some(parse_generalized_time(t.content)?);
                }
                0xa7 => {
                    let (t, _) = read_der_tlv(ch.content)?;
                    tkt_endtime = Some(parse_generalized_time(t.content)?);
                }
                _ => {}
            }
        }
        if (tkt_flags & TICKET_FLAG_INVALID) != 0 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Kerberos ticket carries INVALID flag",
            ));
        }
        let session_key = session_key.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncTicketPart missing session key",
            )
        })?;
        let endtime = tkt_endtime.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "EncTicketPart missing mandatory endtime",
            )
        })?;
        let now_secs = now_ms / 1000;
        if let Some(starttime) = tkt_starttime
            && now_secs + self.allowed_clock_skew_secs < starttime
        {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Kerberos ticket not yet valid (starttime)",
            ));
        }
        if now_secs > endtime + self.allowed_clock_skew_secs {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Kerberos ticket expired",
            ));
        }
        let ticket_endtime_ms = endtime.saturating_mul(1000);

        // 5. Decrypt Authenticator using Ticket session key (usage 11)
        let auth_plain = krb5_decrypt(
            auth_ed.etype,
            &session_key.keyvalue,
            KEY_USAGE_AP_REQ_AUTHENTICATOR,
            &auth_ed.cipher,
        )?;
        let (auth_app, _) = read_der_tlv(&auth_plain)?;
        if auth_app.tag != 0x62 {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "expected Authenticator (APPLICATION 2)",
            ));
        }
        let (auth_seq, _) = read_der_tlv(auth_app.content)?;
        let mut auth_crealm = String::new();
        let mut auth_cname: Vec<String> = Vec::new();
        let mut auth_cusec: i64 = 0;
        let mut auth_ctime: Option<i64> = None;
        let mut subkey: Option<EncryptionKey> = None;
        let mut seq_num: u64 = 0;
        for ch in read_der_children(auth_seq.content)? {
            match ch.tag {
                0xa1 => {
                    let (r, _) = read_der_tlv(ch.content)?;
                    auth_crealm = std::str::from_utf8(r.content)
                        .map_err(|_| {
                            RkError::kafka(ErrorCode::SaslAuthenticationFailed, "invalid crealm")
                        })?
                        .to_string();
                }
                0xa2 => auth_cname = parse_principal_name(ch.content)?,
                0xa4 => {
                    let (u, _) = read_der_tlv(ch.content)?;
                    auth_cusec = parse_der_int(u.content)?;
                }
                0xa5 => {
                    let (t, _) = read_der_tlv(ch.content)?;
                    auth_ctime = Some(parse_generalized_time(t.content)?);
                }
                0xa6 => subkey = Some(parse_encryption_key(ch.content)?),
                0xa7 => {
                    let (s, _) = read_der_tlv(ch.content)?;
                    seq_num = parse_der_int(s.content)? as u64;
                }
                _ => {}
            }
        }
        if auth_crealm != tkt_crealm || auth_cname != tkt_cname || tkt_cname.is_empty() {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Authenticator principal does not match Ticket principal",
            ));
        }
        let ctime = auth_ctime.ok_or_else(|| {
            RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "Authenticator missing ctime",
            )
        })?;
        if (now_secs - ctime).abs() > self.allowed_clock_skew_secs {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                format!("Kerberos clock skew too great: ctime={ctime}, server_now={now_secs}"),
            ));
        }

        // 6. Bounded replay cache check
        let replay_key = format!(
            "{}@{}:{}:{}",
            tkt_cname.join("/"),
            tkt_crealm,
            ctime,
            auth_cusec
        );
        {
            let mut rc = self.replay_cache.lock();
            rc.retain(|_, ts| (now_secs - *ts).abs() <= self.allowed_clock_skew_secs * 2);
            if rc.contains_key(&replay_key) {
                return Err(RkError::kafka(
                    ErrorCode::SaslAuthenticationFailed,
                    "Kerberos AP-REQ replay detected",
                ));
            }
            if rc.len() >= MAX_REPLAY_CACHE_ENTRIES {
                // Evict oldest 10% so memory stays strictly bounded under flood
                let mut entries: Vec<(String, i64)> =
                    rc.iter().map(|(k, &v)| (k.clone(), v)).collect();
                entries.sort_by_key(|(_, ts)| *ts);
                let evict_count = (MAX_REPLAY_CACHE_ENTRIES / 10).max(1);
                for (k, _) in entries.into_iter().take(evict_count) {
                    rc.remove(&k);
                }
            }
            rc.insert(replay_key, now_secs);
        }

        let effective_key = subkey.unwrap_or_else(|| session_key.clone());
        let local_user = principal_to_local(&tkt_cname, &tkt_crealm, &service_key.realm);
        let full_principal = format!("{}@{}", tkt_cname.join("/"), tkt_crealm);

        // 7. If mutual auth requested, respond with GSS-API AP-REP; else jump straight to RFC 4752 GSS_Wrap
        if (ap_options & AP_OPTION_MUTUAL_REQUIRED) != 0 {
            let enc_ap_rep_part = der_app(
                27,
                &der_seq(&[
                    der_ctx(0, &der_tlv(0x18, format_generalized_time(ctime).as_bytes())),
                    der_ctx(1, &der_int(auth_cusec)),
                    der_ctx(3, &der_int(seq_num as i64)),
                ]),
            );
            let ap_rep_cipher = krb5_encrypt(
                session_key.etype,
                &session_key.keyvalue,
                KEY_USAGE_AP_REP_ENC_PART,
                &enc_ap_rep_part,
            )?;
            let ap_rep = der_app(
                15,
                &der_seq(&[
                    der_ctx(0, &der_int(5)),
                    der_ctx(1, &der_int(15)),
                    der_ctx(
                        2,
                        &encode_encrypted_data(&EncryptedData {
                            etype: session_key.etype,
                            kvno: None,
                            cipher: ap_rep_cipher,
                        }),
                    ),
                ]),
            );
            let mut gss_body = Vec::with_capacity(KRB5_MECH_OID.len() + 2 + ap_rep.len());
            gss_body.extend_from_slice(KRB5_MECH_OID);
            gss_body.extend_from_slice(&[0x02, 0x00]); // TOK_ID AP-REP
            gss_body.extend_from_slice(&ap_rep);
            let response = der_app(0, &gss_body);

            Ok((
                GssapiServerSession {
                    step: GssapiStep::AwaitingMutualFinish,
                    client_principal: local_user,
                    full_principal,
                    session_key: effective_key,
                    seq_num,
                    ticket_endtime_ms,
                },
                response,
            ))
        } else {
            let server_wrap = build_gssapi_wrap_token(
                effective_key.etype,
                &effective_key.keyvalue,
                true,
                seq_num,
                &[0x01, 0x00, 0xff, 0xff], // QOP=auth(1), max_buf=0x00FFFF
            )?;
            Ok((
                GssapiServerSession {
                    step: GssapiStep::AwaitingClientSecurityLayer,
                    client_principal: local_user,
                    full_principal,
                    session_key: effective_key,
                    seq_num,
                    ticket_endtime_ms,
                },
                server_wrap,
            ))
        }
    }

    /// Continues an established RFC 4752 SASL/GSSAPI handshake until authenticated.
    /// Returns `(Some(principal), response_bytes)` when authentication completes,
    /// or `(None, challenge_bytes)` when another round-trip is required.
    pub fn continue_session(
        &self,
        session: &mut GssapiServerSession,
        client_bytes: &[u8],
    ) -> RkResult<(Option<String>, Vec<u8>)> {
        if client_bytes.len() > MAX_GSSAPI_TOKEN_BYTES {
            return Err(RkError::kafka(
                ErrorCode::SaslAuthenticationFailed,
                "GSSAPI continuation token exceeds 64 KiB limit",
            ));
        }
        match session.step {
            GssapiStep::AwaitingMutualFinish => {
                // Client sends empty token after validating AP-REP; server now sends RFC 4752 security layer offer
                let server_wrap = build_gssapi_wrap_token(
                    session.session_key.etype,
                    &session.session_key.keyvalue,
                    true,
                    session.seq_num,
                    &[0x01, 0x00, 0xff, 0xff],
                )?;
                session.step = GssapiStep::AwaitingClientSecurityLayer;
                Ok((None, server_wrap))
            }
            GssapiStep::AwaitingClientSecurityLayer => {
                let unwrapped = verify_gssapi_wrap_token(
                    session.session_key.etype,
                    &session.session_key.keyvalue,
                    false,
                    client_bytes,
                )?;
                if unwrapped.len() < 4 || unwrapped[0] != 0x01 {
                    return Err(RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "GSSAPI client security layer must negotiate exact QOP=auth (0x01)",
                    ));
                }
                let authzid = std::str::from_utf8(&unwrapped[4..]).map_err(|_| {
                    RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        "GSSAPI authzid contains invalid UTF-8",
                    )
                })?;
                let local_short = session
                    .client_principal
                    .strip_prefix("User:")
                    .unwrap_or(&session.client_principal);
                if !authzid.is_empty()
                    && authzid != local_short
                    && authzid != session.full_principal
                    && authzid != session.client_principal
                {
                    return Err(RkError::kafka(
                        ErrorCode::SaslAuthenticationFailed,
                        format!(
                            "GSSAPI authzid '{authzid}' does not match authenticated principal '{}' ({})",
                            session.client_principal, session.full_principal
                        ),
                    ));
                }
                Ok((Some(session.client_principal.clone()), Vec::new()))
            }
        }
    }
}

/// Maps Kerberos principal to Kafka `User:<...>` format safely:
/// - Single-component primary in the broker's own realm maps to `User:<primary>`.
/// - Multi-component (`primary/instance`) or cross-realm principals retain their full qualified
///   identity (`User:<components>@<REALM>`) so `admin/evil@UNTRUSTED.COM` can NEVER impersonate `User:admin`.
fn principal_to_local(cname: &[String], client_realm: &str, service_realm: &str) -> String {
    if cname.len() == 1
        && client_realm == service_realm
        && !cname[0].contains('/')
        && !cname[0].contains('@')
    {
        format!("User:{}", cname[0])
    } else {
        format!("User:{}@{client_realm}", cname.join("/"))
    }
}

/// Constructs a genuine RFC 4120/4121 encrypted GSS-API `AP-REQ` token (for client tools & tests).
#[allow(clippy::too_many_arguments)]
pub fn build_krb5_ap_req(
    service_key: &KeytabEntry,
    client_principal: &str,
    client_realm: &str,
    session_key: &[u8],
    ctime_secs: i64,
    cusec: i64,
    endtime_secs: i64,
    mutual_auth: bool,
) -> RkResult<Vec<u8>> {
    let sk = EncryptionKey {
        etype: service_key.etype,
        keyvalue: session_key.to_vec(),
    };
    let cname = vec![client_principal.to_string()];

    // EncTicketPart (APPLICATION 3)
    let enc_tkt = der_app(
        3,
        &der_seq(&[
            der_ctx(0, &der_bit_string_u32(0)),
            der_ctx(1, &encode_encryption_key(&sk)),
            der_ctx(2, &der_general_string(client_realm)),
            der_ctx(3, &encode_principal_name(1, &cname)),
            der_ctx(
                4,
                &der_seq(&[der_ctx(0, &der_int(1)), der_ctx(1, &der_octet_string(&[]))]),
            ),
            der_ctx(
                5,
                &der_tlv(0x18, format_generalized_time(ctime_secs).as_bytes()),
            ),
            der_ctx(
                7,
                &der_tlv(0x18, format_generalized_time(endtime_secs).as_bytes()),
            ),
        ]),
    );
    let tkt_cipher = krb5_encrypt(
        service_key.etype,
        &service_key.key,
        KEY_USAGE_TICKET_ENC_PART,
        &enc_tkt,
    )?;

    // Ticket (APPLICATION 1)
    let ticket = der_app(
        1,
        &der_seq(&[
            der_ctx(0, &der_int(5)),
            der_ctx(1, &der_general_string(&service_key.realm)),
            der_ctx(2, &encode_principal_name(2, &service_key.components)),
            der_ctx(
                3,
                &encode_encrypted_data(&EncryptedData {
                    etype: service_key.etype,
                    kvno: Some(service_key.kvno),
                    cipher: tkt_cipher,
                }),
            ),
        ]),
    );

    // Authenticator (APPLICATION 2)
    let authenticator = der_app(
        2,
        &der_seq(&[
            der_ctx(0, &der_int(5)),
            der_ctx(1, &der_general_string(client_realm)),
            der_ctx(2, &encode_principal_name(1, &cname)),
            der_ctx(4, &der_int(cusec)),
            der_ctx(
                5,
                &der_tlv(0x18, format_generalized_time(ctime_secs).as_bytes()),
            ),
            der_ctx(7, &der_int(1)),
        ]),
    );
    let auth_cipher = krb5_encrypt(
        service_key.etype,
        session_key,
        KEY_USAGE_AP_REQ_AUTHENTICATOR,
        &authenticator,
    )?;

    let ap_opts = if mutual_auth {
        AP_OPTION_MUTUAL_REQUIRED
    } else {
        0
    };
    let ap_req = der_app(
        14,
        &der_seq(&[
            der_ctx(0, &der_int(5)),
            der_ctx(1, &der_int(14)),
            der_ctx(2, &der_bit_string_u32(ap_opts)),
            der_ctx(3, &ticket),
            der_ctx(
                4,
                &encode_encrypted_data(&EncryptedData {
                    etype: service_key.etype,
                    kvno: None,
                    cipher: auth_cipher,
                }),
            ),
        ]),
    );

    let mut gss = Vec::with_capacity(KRB5_MECH_OID.len() + 2 + ap_req.len());
    gss.extend_from_slice(KRB5_MECH_OID);
    gss.extend_from_slice(&[0x01, 0x00]); // TOK_ID AP-REQ
    gss.extend_from_slice(&ap_req);
    Ok(der_app(0, &gss))
}
