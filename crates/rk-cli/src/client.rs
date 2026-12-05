use bytes::Bytes;
use rk_common::{RkError, RkResult};
use rk_protocol::{RequestBody, ResponseBody, decode_response_frame, encode_request_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Zero-JVM native async Kafka wire client powering `rustkafka topic/group/cluster/perf`.
pub struct KafkaWireClient {
    stream: TcpStream,
    next_corr_id: i32,
}

impl KafkaWireClient {
    pub async fn connect(bootstrap: &str) -> RkResult<Self> {
        let stream = TcpStream::connect(bootstrap).await?;
        let _ = stream.set_nodelay(true);
        Ok(Self {
            stream,
            next_corr_id: 1,
        })
    }

    pub async fn send(&mut self, api_version: i16, body: &RequestBody) -> RkResult<ResponseBody> {
        let corr = self.next_corr_id;
        self.next_corr_id = self.next_corr_id.wrapping_add(1);
        let frame = encode_request_frame(api_version, corr, Some("rustkafka-cli"), body)?;
        self.stream.write_all(&frame).await?;
        self.stream.flush().await?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).await?;
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        let mut payload = vec![0u8; resp_len];
        self.stream.read_exact(&mut payload).await?;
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
