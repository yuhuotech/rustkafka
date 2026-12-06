use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use rk_common::{ErrorCode, NodeId, RkError, RkResult};
use rk_config::AuthMode;
use rk_protocol::messages::api_versions_request::ApiVersionsRequest;
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::{RequestBody, ResponseBody, decode_response_frame, encode_request_frame};
use rk_security::{ScramClientSession, resolve_tls_server_name};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::broker::BrokerInner;

const MAX_INTER_BROKER_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const INTER_BROKER_IO_TIMEOUT: Duration = Duration::from_secs(3);

async fn exchange_kafka_frame<S>(
    stream: &mut S,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame = encode_request_frame(
        api_version,
        correlation_id,
        Some("rk-replica-fetcher"),
        body,
    )?;
    stream.write_all(&frame).await?;
    stream.flush().await?;

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    if resp_len == 0 || resp_len > MAX_INTER_BROKER_RESPONSE_BYTES {
        return Err(RkError::Protocol(format!(
            "inter-broker response frame size out of bounds: {resp_len}"
        )));
    }
    let mut payload = Vec::with_capacity(resp_len.min(64 * 1024));
    let mut remaining = resp_len;
    let mut chunk = [0u8; 16 * 1024];
    while remaining > 0 {
        let to_read = remaining.min(chunk.len());
        let n = stream.read(&mut chunk[..to_read]).await?;
        if n == 0 {
            return Err(RkError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated inter-broker response frame",
            )));
        }
        payload.extend_from_slice(&chunk[..n]);
        remaining -= n;
    }
    let (_, resp) = decode_response_frame(body.api_key(), api_version, Bytes::from(payload))?;
    Ok(resp)
}

fn resolve_inter_broker_credentials(inner: &BrokerInner) -> Option<(String, String)> {
    let sec = &inner.config.security;
    if let (Some(u), Some(p)) = (&sec.inter_broker_username, &sec.inter_broker_password) {
        return Some((u.clone(), p.clone()));
    }
    // Auto-select a configured super-user present in static_users when explicit inter-broker
    // credentials are not set.
    for su in &sec.super_users {
        let user = su.strip_prefix("User:").unwrap_or(su.as_str());
        if let Some(pass) = sec.static_users.get(user) {
            return Some((user.to_string(), pass.clone()));
        }
    }
    None
}

async fn send_sasl_handshake<S>(stream: &mut S, mechanism: &str) -> RkResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let hs = RequestBody::SaslHandshake(SaslHandshakeRequest {
        mechanism: mechanism.to_string(),
    });
    match exchange_kafka_frame(stream, 1, -100, &hs).await? {
        ResponseBody::SaslHandshake(r) if r.error_code == ErrorCode::None.code() => Ok(()),
        ResponseBody::SaslHandshake(r) => Err(RkError::Security(format!(
            "inter-broker SaslHandshake {mechanism} failed: {}",
            r.error_code
        ))),
        _ => Err(RkError::Security(
            "unexpected response to inter-broker SaslHandshake".into(),
        )),
    }
}

async fn send_sasl_auth_step<S>(
    stream: &mut S,
    correlation_id: i32,
    auth_bytes: Bytes,
    label: &str,
) -> RkResult<Bytes>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let req = RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
        auth_bytes,
        ..Default::default()
    });
    match exchange_kafka_frame(stream, 2, correlation_id, &req).await? {
        ResponseBody::SaslAuthenticate(r) if r.error_code == ErrorCode::None.code() => {
            Ok(r.auth_bytes)
        }
        ResponseBody::SaslAuthenticate(r) => Err(RkError::Security(format!(
            "inter-broker {label} failed: {}",
            r.error_code
        ))),
        _ => Err(RkError::Security(format!(
            "unexpected response to inter-broker {label}"
        ))),
    }
}

async fn authenticate_inter_broker_stream<S>(inner: &BrokerInner, stream: &mut S) -> RkResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match inner.config.security.auth {
        AuthMode::None => Ok(()),
        AuthMode::Plain => {
            let (user, pass) = resolve_inter_broker_credentials(inner).ok_or_else(|| {
                RkError::Security(
                    "inter-broker SASL/PLAIN requires inter_broker_username/password or super_user in static_users"
                        .into(),
                )
            })?;
            send_sasl_handshake(stream, "PLAIN").await?;
            let auth_payload = format!("\0{user}\0{pass}");
            let _ = send_sasl_auth_step(
                stream,
                -101,
                Bytes::from(auth_payload),
                "SaslAuthenticate PLAIN",
            )
            .await?;
            Ok(())
        }
        AuthMode::Scram => {
            let (user, pass) = resolve_inter_broker_credentials(inner).ok_or_else(|| {
                RkError::Security(
                    "inter-broker SASL/SCRAM requires inter_broker_username/password or super_user in static_users"
                        .into(),
                )
            })?;
            send_sasl_handshake(stream, "SCRAM-SHA-256").await?;
            let (mut client_sess, first_msg) = ScramClientSession::start(&user, &pass);
            let server_first =
                send_sasl_auth_step(stream, -101, Bytes::from(first_msg), "SCRAM step1").await?;
            let final_msg = client_sess.respond_to_server_first(&server_first)?;
            let server_final =
                send_sasl_auth_step(stream, -102, Bytes::from(final_msg), "SCRAM step2").await?;
            client_sess.verify_server_final(&server_final)?;
            Ok(())
        }
        other => Err(RkError::Security(format!(
            "inter-broker authentication mode {other:?} requires inter-broker listener or Plain/Scram credentials"
        ))),
    }
}

/// Persistent or one-shot Kafka TCP/TLS stream for inter-broker RPCs.
pub(crate) enum InterBrokerStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl InterBrokerStream {
    pub(crate) async fn connect(
        inner: &BrokerInner,
        addr: &str,
        authenticate: bool,
    ) -> RkResult<Self> {
        let tcp = tokio::time::timeout(INTER_BROKER_IO_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| RkError::Timeout(format!("connect timeout to {addr}")))??;
        let _ = tcp.set_nodelay(true);
        tokio::time::timeout(INTER_BROKER_IO_TIMEOUT, async {
            if let Some(connector) = &inner.tls_connector {
                let server_name = resolve_tls_server_name(
                    addr,
                    inner
                        .config
                        .security
                        .inter_broker_tls_server_name
                        .as_deref(),
                )?;
                let mut tls = connector.connect(server_name, tcp).await.map_err(|e| {
                    RkError::Security(format!("inter-broker TLS handshake to {addr}: {e}"))
                })?;
                if authenticate {
                    authenticate_inter_broker_stream(inner, &mut tls).await?;
                }
                Ok(Self::Tls(Box::new(tls)))
            } else {
                let mut tcp = tcp;
                if authenticate {
                    authenticate_inter_broker_stream(inner, &mut tcp).await?;
                }
                Ok(Self::Plain(tcp))
            }
        })
        .await
        .map_err(|_| RkError::Timeout(format!("handshake/auth timeout to {addr}")))?
    }

    pub(crate) async fn exchange(
        &mut self,
        api_version: i16,
        correlation_id: i32,
        body: &RequestBody,
    ) -> RkResult<ResponseBody> {
        tokio::time::timeout(INTER_BROKER_IO_TIMEOUT, async {
            match self {
                Self::Plain(s) => exchange_kafka_frame(s, api_version, correlation_id, body).await,
                Self::Tls(s) => {
                    exchange_kafka_frame(s.as_mut(), api_version, correlation_id, body).await
                }
            }
        })
        .await
        .map_err(|_| RkError::Timeout("inter-broker rpc timed out".into()))?
    }
}

/// Sends a single authenticated inter-broker Kafka RPC to `addr`.
pub(crate) async fn send_kafka_rpc(
    inner: &BrokerInner,
    addr: &str,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody> {
    let mut conn = InterBrokerStream::connect(inner, addr, true).await?;
    conn.exchange(api_version, correlation_id, body).await
}

/// Probes peer Kafka broker userspace liveness via `ApiVersions v0` (allowed pre-SASL over
/// both plain TCP and TLS), avoiding false unfencing of deadlocked brokers whose kernel socket
/// backlog still accepts SYN.
pub(crate) async fn probe_peer_liveness(inner: &BrokerInner, addr: &str) -> bool {
    let probe_fut = async {
        let mut conn = InterBrokerStream::connect(inner, addr, false).await?;
        let req = RequestBody::ApiVersions(ApiVersionsRequest::default());
        matches!(
            conn.exchange(0, -999, &req).await,
            Ok(ResponseBody::ApiVersions(_))
        )
        .then_some(())
        .ok_or_else(|| RkError::Protocol("unexpected liveness probe response".into()))
    };
    tokio::time::timeout(Duration::from_millis(1000), probe_fut)
        .await
        .is_ok_and(|r| r.is_ok())
}

/// Persistent per-leader connection pool helper for `run_replication_loop`.
pub(crate) async fn send_on_peer_pool(
    pool: &mut HashMap<NodeId, (String, InterBrokerStream)>,
    inner: &BrokerInner,
    leader_id: NodeId,
    addr: &str,
    api_version: i16,
    correlation_id: i32,
    body: &RequestBody,
) -> RkResult<ResponseBody> {
    if let Some((cached_addr, conn)) = pool.get_mut(&leader_id) {
        if cached_addr == addr
            && let Ok(resp) = conn.exchange(api_version, correlation_id, body).await
        {
            return Ok(resp);
        }
        pool.remove(&leader_id);
    }
    let mut fresh = InterBrokerStream::connect(inner, addr, true).await?;
    let resp = fresh.exchange(api_version, correlation_id, body).await?;
    pool.insert(leader_id, (addr.to_string(), fresh));
    Ok(resp)
}
