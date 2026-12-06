use std::time::Instant;

use bytes::Bytes;
use rk_common::clock::system_now_ms;
use rk_common::{ErrorCode, RkError, RkResult};
use rk_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use rk_protocol::{CompressionType, RecordBatchBuilder, RequestBody, ResponseBody};

use crate::args::PerfArgs;
use crate::client::KafkaWireClient;

use super::create_single_topic;

pub async fn run_perf_benchmark(args: PerfArgs) -> RkResult<String> {
    if args.records == 0 {
        return Err(RkError::Config("--records must be > 0".into()));
    }
    let codec = CompressionType::from_name(&args.compression)?;
    let mut cli = KafkaWireClient::connect_with_config(&args.bootstrap, &args.conn).await?;

    // Ensure topic exists (ignore TopicAlreadyExists; surface auth or broker errors)
    let _ = create_single_topic(&mut cli, &args.topic, 1, 1, true).await?;

    let payload = Bytes::from(vec![b'x'; args.record_size]);
    let batch_size = args.batch_size.max(1);
    let mut sent = 0usize;
    let mut latencies_us = Vec::with_capacity(args.records.div_ceil(batch_size));
    let total_start = Instant::now();

    while sent < args.records {
        let count = (args.records - sent).min(batch_size);
        let mut builder = RecordBatchBuilder::new(0, system_now_ms());
        builder.compression = codec;
        for _ in 0..count {
            builder.push_record(None, Some(payload.clone()));
        }
        let raw = builder.build()?;
        let t0 = Instant::now();
        let ResponseBody::Produce(resp) = cli
            .send(
                9,
                &RequestBody::Produce(ProduceRequest {
                    acks: -1,
                    timeout_ms: 10_000,
                    topic_data: vec![TopicProduceData {
                        name: args.topic.clone(),
                        partition_data: vec![PartitionProduceData {
                            index: 0,
                            records: Some(raw),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await?
        else {
            return Err(RkError::Protocol("unexpected Produce response".into()));
        };
        let pres = resp
            .responses
            .first()
            .and_then(|t| t.partition_responses.first())
            .ok_or_else(|| RkError::Protocol("broker returned empty Produce response".into()))?;
        if pres.error_code != 0 {
            return Err(RkError::kafka(
                ErrorCode::from_code(pres.error_code),
                pres.error_message
                    .clone()
                    .unwrap_or_else(|| "perf produce failed".into()),
            ));
        }
        latencies_us.push(t0.elapsed().as_micros() as u64);
        sent += count;
    }

    let elapsed = total_start.elapsed().as_secs_f64().max(0.0001);
    latencies_us.sort_unstable();
    let p50 = latencies_us[latencies_us.len() / 2] as f64 / 1000.0;
    let p99 = latencies_us[((latencies_us.len() - 1) * 99) / 100] as f64 / 1000.0;
    let msgs_sec = args.records as f64 / elapsed;
    let mb_sec = ((args.records * args.record_size) as f64 / (1024.0 * 1024.0)) / elapsed;

    Ok(format!(
        "Produced {} records ({}B each, batch={}, codec={:?}) in {:.3}s: {:.0} msg/s, {:.2} MB/s, P50={:.2}ms, P99={:.2}ms",
        args.records, args.record_size, batch_size, codec, elapsed, msgs_sec, mb_sec, p50, p99
    ))
}
