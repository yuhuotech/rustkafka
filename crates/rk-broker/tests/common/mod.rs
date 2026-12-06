#![allow(dead_code)]

use std::net::SocketAddr;

use bytes::Bytes;
use rk_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use rk_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use rk_protocol::{RequestBody, ResponseBody, decode_response_frame, encode_request_frame};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

pub async fn connect(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.unwrap()
}

pub async fn rpc(
    stream: &mut TcpStream,
    version: i16,
    corr: i32,
    body: &RequestBody,
) -> ResponseBody {
    rpc_generic(stream, version, corr, body).await
}

pub async fn rpc_generic<S>(
    stream: &mut S,
    version: i16,
    corr: i32,
    body: &RequestBody,
) -> ResponseBody
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame = encode_request_frame(version, corr, Some("rk-e2e-test"), body).unwrap();
    stream.write_all(&frame).await.unwrap();
    stream.flush().await.unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await.unwrap();
    let (rcorr, resp) = decode_response_frame(body.api_key(), version, Bytes::from(buf)).unwrap();
    assert_eq!(rcorr, corr);
    resp
}

pub async fn sasl_plain_login<S>(stream: &mut S, user: &str, pass: &str)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let ResponseBody::SaslHandshake(hs) = rpc_generic(
        stream,
        1,
        1,
        &RequestBody::SaslHandshake(SaslHandshakeRequest {
            mechanism: "PLAIN".into(),
        }),
    )
    .await
    else {
        panic!("expected SaslHandshake");
    };
    assert_eq!(hs.error_code, 0);
    let ResponseBody::SaslAuthenticate(auth) = rpc_generic(
        stream,
        2,
        2,
        &RequestBody::SaslAuthenticate(SaslAuthenticateRequest {
            auth_bytes: Bytes::from(format!("\0{user}\0{pass}")),
            ..Default::default()
        }),
    )
    .await
    else {
        panic!("expected SaslAuthenticate");
    };
    assert_eq!(auth.error_code, 0, "SASL/PLAIN login failed for {user}");
}
