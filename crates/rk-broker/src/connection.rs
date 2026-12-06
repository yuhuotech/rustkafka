use std::io::IoSlice;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use rk_common::RkResult;
use rk_config::AuthMode;
use rk_protocol::{
    FrameDecodeResult, decode_request_frame, encode_response_frame_vectored,
    encode_unsupported_api_versions_response,
};
use rk_security::{GssapiServerSession, SaslMechanism, ScramServerSession};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;

use crate::broker::BrokerInner;
use crate::dispatcher::{build_api_versions_response, dispatch_request};

pub(crate) const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const FRAME_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);
const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Per-TCP-connection authentication, identity, session lifetime, and KIP-219 throttle state.
#[derive(Debug)]
pub struct ConnectionContext {
    pub peer_host: String,
    pub principal: String,
    pub authenticated: bool,
    pub negotiated_mechanism: Option<SaslMechanism>,
    pub scram_session: Option<ScramServerSession>,
    pub gssapi_session: Option<GssapiServerSession>,
    /// Optional absolute UTC epoch millis when the SASL session (OIDC JWT `exp` / Kerberos `endtime`) expires.
    pub session_expiry_ms: Option<i64>,
    /// Set to `true` after `SaslAuthenticationFailed` so the connection loop closes the socket immediately.
    pub close_after_response: bool,
    /// KIP-219 channel mute duration (ms) applied after writing the current response.
    pub pending_throttle_ms: i32,
}

impl ConnectionContext {
    pub fn new(peer_host: String, require_auth: bool) -> Self {
        Self::with_tls_principal(peer_host, require_auth, None)
    }

    pub fn with_tls_principal(
        peer_host: String,
        require_auth: bool,
        tls_principal: Option<String>,
    ) -> Self {
        let principal = tls_principal.unwrap_or_else(|| "User:ANONYMOUS".to_string());
        Self {
            peer_host,
            principal,
            authenticated: !require_auth,
            negotiated_mechanism: None,
            scram_session: None,
            gssapi_session: None,
            session_expiry_ms: None,
            close_after_response: false,
            pending_throttle_ms: 0,
        }
    }

    /// Returns `true` if this connection had an authenticated session with an expiration time that has elapsed.
    pub fn is_session_expired(&self, now_ms: i64) -> bool {
        self.session_expiry_ms
            .is_some_and(|exp| exp > 0 && now_ms >= exp)
    }
}

/// Runs the Kafka wire-protocol request/response loop for a single TCP or TLS connection.
pub(crate) async fn handle_connection<S>(
    inner: Arc<BrokerInner>,
    mut stream: S,
    peer_host: String,
    tls_principal: Option<String>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> RkResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let require_auth = inner.config.security.auth != AuthMode::None;
    let mut conn = ConnectionContext::with_tls_principal(peer_host, require_auth, tls_principal);
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let idle_timeout =
        Duration::from_millis(inner.config.advanced.connections_max_idle_ms.max(1_000));

    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }

        // Read 4-byte Kafka frame length with idle timeout & graceful shutdown interruption
        while read_buf.len() < 4 {
            tokio::select! {
                _ = shutdown_rx.changed() => return Ok(()),
                res = tokio::time::timeout(idle_timeout, stream.read_buf(&mut read_buf)) => {
                    match res {
                        Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return Ok(()),
                        Ok(Ok(_)) => {}
                    }
                }
            }
        }
        let frame_len =
            u32::from_be_bytes([read_buf[0], read_buf[1], read_buf[2], read_buf[3]]) as usize;
        if frame_len == 0 || frame_len > inner.socket_request_max_bytes {
            tracing::debug!(
                frame_len,
                max = inner.socket_request_max_bytes,
                "closing connection due to invalid frame length"
            );
            break;
        }

        // Backpressure: acquire memory permit and read full payload under a strict body timeout
        // (prevents 4-byte Slowloris from pinning MemoryBudget indefinitely), then release the
        // permit right after decoding so Purgatory waits never starve global memory!
        let decode_result = {
            let _permit = match tokio::time::timeout(
                FRAME_BODY_READ_TIMEOUT,
                inner.memory_budget.acquire(frame_len),
            )
            .await
            {
                Ok(Ok(p)) => p,
                _ => break,
            };
            let total_needed = 4 + frame_len;
            if read_buf.len() < total_needed {
                let body_deadline = Instant::now() + FRAME_BODY_READ_TIMEOUT;
                // Reserve incrementally instead of blindly allocating 100MB before receiving bytes
                let initial_reserve = (total_needed - read_buf.len()).min(256 * 1024);
                read_buf.reserve(initial_reserve);
                while read_buf.len() < total_needed {
                    let rem = body_deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Ok(());
                    }
                    tokio::select! {
                        _ = shutdown_rx.changed() => return Ok(()),
                        res = tokio::time::timeout(rem, stream.read_buf(&mut read_buf)) => {
                            match res {
                                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return Ok(()),
                                Ok(Ok(_)) => {}
                            }
                        }
                    }
                }
            }
            read_buf.advance(4);
            let payload = read_buf.split_to(frame_len).freeze();
            decode_request_frame(payload)
        };

        // Enforce SASL session expiration (OIDC JWT `exp` / Kerberos ticket `endtime`)
        if conn.authenticated && conn.is_session_expired(inner.clock.now_ms()) {
            tracing::info!(principal = %conn.principal, "closing connection: SASL session expired");
            break;
        }

        conn.pending_throttle_ms = 0;

        match decode_result {
            Ok(FrameDecodeResult::UnsupportedApiVersions { correlation_id }) => {
                let frame = encode_unsupported_api_versions_response(
                    correlation_id,
                    build_api_versions_response(),
                )?;
                if tokio::time::timeout(RESPONSE_WRITE_TIMEOUT, stream.write_all(&frame))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Ok(FrameDecodeResult::Request(req)) => {
                let api_key = req.api_key;
                let api_version = req.api_version;
                let correlation_id = req.correlation_id;
                match Box::pin(dispatch_request(&inner, &mut conn, *req)).await {
                    Ok(Some(resp_body)) => {
                        let chunks = encode_response_frame_vectored(
                            api_key,
                            api_version,
                            correlation_id,
                            resp_body.as_ref(),
                        )?;
                        match tokio::time::timeout(
                            RESPONSE_WRITE_TIMEOUT,
                            write_all_vectored(&mut stream, &chunks),
                        )
                        .await
                        {
                            Ok(Ok(())) => {}
                            _ => break,
                        }
                    }
                    Ok(None) => {
                        // Produce with acks=0 sends no response
                    }
                    Err(e) => {
                        tracing::debug!(?api_key, err = %e, "request failed");
                        break;
                    }
                }
                if conn.close_after_response {
                    break;
                }
                // KIP-219: mute channel for throttle_time_ms after writing response (or acks=0)
                if conn.pending_throttle_ms > 0 {
                    let delay = Duration::from_millis(conn.pending_throttle_ms as u64);
                    tokio::select! {
                        _ = shutdown_rx.changed() => return Ok(()),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
            Err(e) => {
                tracing::debug!(err = %e, "protocol decode failed");
                break;
            }
        }
    }
    Ok(())
}

async fn write_all_vectored<S>(stream: &mut S, chunks: &[Bytes]) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut idx = 0usize;
    let mut offset = 0usize;
    while idx < chunks.len() {
        while idx < chunks.len() && offset >= chunks[idx].len() {
            idx += 1;
            offset = 0;
        }
        if idx >= chunks.len() {
            break;
        }
        let remaining = (chunks.len() - idx).min(64);
        let mut slices = [IoSlice::new(&[]); 64];
        slices[0] = IoSlice::new(&chunks[idx][offset..]);
        for k in 1..remaining {
            slices[k] = IoSlice::new(&chunks[idx + k]);
        }
        let written = stream.write_vectored(&slices[..remaining]).await?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write_vectored returned 0 bytes",
            ));
        }
        let mut rem = written;
        while rem > 0 && idx < chunks.len() {
            let avail = chunks[idx].len() - offset;
            if rem >= avail {
                rem -= avail;
                idx += 1;
                offset = 0;
            } else {
                offset += rem;
                rem = 0;
            }
        }
    }
    Ok(())
}
