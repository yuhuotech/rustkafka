use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use clap::Args;
use rk_common::{ErrorCode, RkError, RkResult};
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::{RequestBody, ResponseBody, decode_response_frame, encode_request_frame};
use rk_security::{ScramClientSession, build_tls_connector, resolve_tls_server_name};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

const CLI_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CLI_IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CLI_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Optional TLS / mTLS and SASL authentication flags shared across CLI client subcommands.
#[derive(Debug, Clone, Default, Args)]
pub struct ClientConnConfig {
    /// Connect over TLS/SSL
    #[arg(long, global = true)]
    pub tls: bool,
    /// Custom CA certificate PEM file for verifying the broker TLS certificate
    #[arg(long, global = true)]
    pub ca_cert: Option<PathBuf>,
    /// Client certificate PEM file for mutual TLS (mTLS)
    #[arg(long, global = true)]
    pub client_cert: Option<PathBuf>,
    /// Client private key PEM file for mutual TLS (mTLS)
    #[arg(long, global = true)]
    pub client_key: Option<PathBuf>,
    /// Override TLS SNI server name when connecting via IP
    #[arg(long, global = true)]
    pub tls_server_name: Option<String>,
    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER)
    #[arg(long, global = true)]
    pub sasl_mechanism: Option<String>,
    /// SASL username (for PLAIN / SCRAM)
    #[arg(long, global = true, env = "RUSTKAFKA_SASL_USERNAME")]
    pub sasl_username: Option<String>,
    /// SASL password (or Bearer JWT token for OAUTHBEARER)
    #[arg(long, global = true, env = "RUSTKAFKA_SASL_PASSWORD")]
    pub sasl_password: Option<String>,
}

enum WireStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for WireStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WireStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Zero-JVM native async Kafka wire client powering `rustkafka topic/group/cluster/perf`.
pub struct KafkaWireClient {
    stream: WireStream,
    next_corr_id: i32,
}

impl KafkaWireClient {
    pub async fn connect(bootstrap: &str) -> RkResult<Self> {
        Self::connect_with_config(bootstrap, &ClientConnConfig::default()).await
    }

    pub async fn connect_with_config(bootstrap: &str, cfg: &ClientConnConfig) -> RkResult<Self> {
        let tcp = tokio::time::timeout(CLI_CONNECT_TIMEOUT, TcpStream::connect(bootstrap))
            .await
            .map_err(|_| RkError::Timeout(format!("timed out connecting to {bootstrap}")))??;
        let _ = tcp.set_nodelay(true);

        let use_tls = cfg.tls
            || cfg.ca_cert.is_some()
            || cfg.client_cert.is_some()
            || cfg.client_key.is_some();
        let stream = if use_tls {
            let connector = build_tls_connector(
                cfg.ca_cert.as_deref(),
                cfg.client_cert.as_deref(),
                cfg.client_key.as_deref(),
            )?;
            let server_name = resolve_tls_server_name(bootstrap, cfg.tls_server_name.as_deref())?;
            let tls =
                tokio::time::timeout(CLI_CONNECT_TIMEOUT, connector.connect(server_name, tcp))
                    .await
                    .map_err(|_| {
                        RkError::Timeout(format!("TLS handshake timed out: {bootstrap}"))
                    })??;
            WireStream::Tls(Box::new(tls))
        } else {
            WireStream::Plain(tcp)
        };

        let mut client = Self {
            stream,
            next_corr_id: 1,
        };

        if let Some(mech_raw) = cfg.sasl_mechanism.as_deref() {
            client.authenticate_sasl(mech_raw, cfg).await?;
        }

        Ok(client)
    }

    async fn authenticate_sasl(&mut self, mech_raw: &str, cfg: &ClientConnConfig) -> RkResult<()> {
        let mech = mech_raw.trim().to_ascii_uppercase();
        let ResponseBody::SaslHandshake(hs) = self
            .send(
                1,
                &RequestBody::SaslHandshake(SaslHandshakeRequest {
                    mechanism: mech.clone(),
                }),
            )
            .await?
        else {
            return Err(RkError::Protocol(
                "unexpected SaslHandshake response".into(),
            ));
        };
        if hs.error_code != ErrorCode::None.code() {
            return Err(RkError::kafka(
                ErrorCode::from_code(hs.error_code),
                format!(
                    "SASL handshake failed for mechanism '{mech}' (supported: {:?})",
                    hs.mechanisms
                ),
            ));
        }

        match mech.as_str() {
            "PLAIN" => {
                let user = cfg.sasl_username.as_deref().ok_or_else(|| {
                    RkError::Config("--sasl-username is required for SASL/PLAIN".into())
                })?;
                let pass = cfg.sasl_password.as_deref().ok_or_else(|| {
                    RkError::Config("--sasl-password is required for SASL/PLAIN".into())
                })?;
                let mut payload = Vec::with_capacity(user.len() + pass.len() + 2);
                payload.push(0);
                payload.extend_from_slice(user.as_bytes());
                payload.push(0);
                payload.extend_from_slice(pass.as_bytes());
                self.sasl_auth_step(Bytes::from(payload)).await?;
            }
            "SCRAM-SHA-256" | "SCRAM-SHA-512" => {
                let sha512 = mech == "SCRAM-SHA-512";
                let user = cfg.sasl_username.as_deref().ok_or_else(|| {
                    RkError::Config(format!("--sasl-username is required for {mech}"))
                })?;
                let pass = cfg.sasl_password.as_deref().ok_or_else(|| {
                    RkError::Config(format!("--sasl-password is required for {mech}"))
                })?;
                let (mut scram, client_first) =
                    ScramClientSession::start_with_mechanism(user, pass, sha512);
                let server_first = self.sasl_auth_step(Bytes::from(client_first)).await?;
                let client_final = scram.respond_to_server_first(&server_first)?;
                let server_final = self.sasl_auth_step(Bytes::from(client_final)).await?;
                scram.verify_server_final(&server_final)?;
            }
            "OAUTHBEARER" => {
                let token = cfg.sasl_password.as_deref().ok_or_else(|| {
                    RkError::Config(
                        "--sasl-password (Bearer JWT token) is required for OAUTHBEARER".into(),
                    )
                })?;
                let frame = format!("n,,\x01auth=Bearer {token}\x01\x01");
                self.sasl_auth_step(Bytes::from(frame)).await?;
            }
            other => {
                return Err(RkError::Config(format!(
                    "CLI does not support SASL mechanism '{other}'"
                )));
            }
        }
        Ok(())
    }

    async fn sasl_auth_step(&mut self, auth_bytes: Bytes) -> RkResult<Bytes> {
        let ResponseBody::SaslAuthenticate(resp) = self
            .send(
                2,
                &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
                    auth_bytes,
                    ..Default::default()
                }),
            )
            .await?
        else {
            return Err(RkError::Protocol(
                "unexpected SaslAuthenticate response".into(),
            ));
        };
        if resp.error_code != ErrorCode::None.code() {
            return Err(RkError::kafka(
                ErrorCode::from_code(resp.error_code),
                resp.error_message
                    .unwrap_or_else(|| "SASL authentication failed".into()),
            ));
        }
        Ok(resp.auth_bytes)
    }

    pub async fn send(&mut self, api_version: i16, body: &RequestBody) -> RkResult<ResponseBody> {
        let corr = self.next_corr_id;
        self.next_corr_id = self.next_corr_id.wrapping_add(1);
        let frame = encode_request_frame(api_version, corr, Some("rustkafka-cli"), body)?;

        tokio::time::timeout(CLI_IO_TIMEOUT, async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await?;
            Ok::<(), std::io::Error>(())
        })
        .await
        .map_err(|_| RkError::Timeout("CLI request write timed out".into()))??;

        let payload = tokio::time::timeout(CLI_IO_TIMEOUT, async {
            let mut len_buf = [0u8; 4];
            self.stream.read_exact(&mut len_buf).await?;
            let resp_len = u32::from_be_bytes(len_buf) as usize;
            if resp_len == 0 || resp_len > MAX_CLI_FRAME_BYTES {
                return Err(RkError::Protocol(format!(
                    "broker response frame length {resp_len} exceeds CLI limit ({MAX_CLI_FRAME_BYTES} bytes)"
                )));
            }
            let mut buf = vec![0u8; resp_len];
            self.stream.read_exact(&mut buf).await?;
            Ok::<Vec<u8>, RkError>(buf)
        })
        .await
        .map_err(|_| RkError::Timeout("CLI response read timed out".into()))??;

        let (rcorr, resp) =
            decode_response_frame(body.api_key(), api_version, Bytes::from(payload))?;
        if rcorr != corr {
            return Err(RkError::Protocol(format!(
                "correlation id mismatch: expected {corr}, got {rcorr}"
            )));
        }
        Ok(resp)
    }
}
