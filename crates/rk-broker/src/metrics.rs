use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

/// Lock-free real-time Broker metrics exported to Prometheus `/metrics` and the Web UI.
#[derive(Debug, Default)]
pub struct BrokerMetrics {
    pub requests_total: AtomicU64,
    pub request_errors_total: AtomicU64,
    pub active_connections: AtomicU64,
    pub produce_requests_total: AtomicU64,
    pub fetch_requests_total: AtomicU64,
    pub messages_in_total: AtomicU64,
    pub bytes_in_total: AtomicU64,
    pub bytes_out_total: AtomicU64,
    pub hot_tail_hits_total: AtomicU64,
    pub cold_disk_reads_total: AtomicU64,
    pub throttled_requests_total: AtomicU64,
    pub latency_le_1ms: AtomicU64,
    pub latency_le_5ms: AtomicU64,
    pub latency_le_20ms: AtomicU64,
    pub latency_le_100ms: AtomicU64,
    pub latency_gt_100ms: AtomicU64,
    pub latency_sum_us: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    pub requests_total: u64,
    pub request_errors_total: u64,
    pub active_connections: u64,
    pub produce_requests_total: u64,
    pub fetch_requests_total: u64,
    pub messages_in_total: u64,
    pub bytes_in_total: u64,
    pub bytes_out_total: u64,
    pub hot_tail_hits_total: u64,
    pub cold_disk_reads_total: u64,
    pub throttled_requests_total: u64,
    pub memory_allocated_bytes: usize,
    pub memory_budget_bytes: usize,
    pub latency_le_1ms: u64,
    pub latency_le_5ms: u64,
    pub latency_le_20ms: u64,
    pub latency_le_100ms: u64,
    pub latency_gt_100ms: u64,
}

impl BrokerMetrics {
    pub fn record_latency_us(&self, us: u64) {
        self.latency_sum_us.fetch_add(us, Ordering::Relaxed);
        if us <= 1_000 {
            self.latency_le_1ms.fetch_add(1, Ordering::Relaxed);
        } else if us <= 5_000 {
            self.latency_le_5ms.fetch_add(1, Ordering::Relaxed);
        } else if us <= 20_000 {
            self.latency_le_20ms.fetch_add(1, Ordering::Relaxed);
        } else if us <= 100_000 {
            self.latency_le_100ms.fetch_add(1, Ordering::Relaxed);
        } else {
            self.latency_gt_100ms.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn snapshot(
        &self,
        memory_allocated_bytes: usize,
        memory_budget_bytes: usize,
    ) -> MetricsSnapshot {
        MetricsSnapshot {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            request_errors_total: self.request_errors_total.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            produce_requests_total: self.produce_requests_total.load(Ordering::Relaxed),
            fetch_requests_total: self.fetch_requests_total.load(Ordering::Relaxed),
            messages_in_total: self.messages_in_total.load(Ordering::Relaxed),
            bytes_in_total: self.bytes_in_total.load(Ordering::Relaxed),
            bytes_out_total: self.bytes_out_total.load(Ordering::Relaxed),
            hot_tail_hits_total: self.hot_tail_hits_total.load(Ordering::Relaxed),
            cold_disk_reads_total: self.cold_disk_reads_total.load(Ordering::Relaxed),
            throttled_requests_total: self.throttled_requests_total.load(Ordering::Relaxed),
            memory_allocated_bytes,
            memory_budget_bytes,
            latency_le_1ms: self.latency_le_1ms.load(Ordering::Relaxed),
            latency_le_5ms: self.latency_le_5ms.load(Ordering::Relaxed),
            latency_le_20ms: self.latency_le_20ms.load(Ordering::Relaxed),
            latency_le_100ms: self.latency_le_100ms.load(Ordering::Relaxed),
            latency_gt_100ms: self.latency_gt_100ms.load(Ordering::Relaxed),
        }
    }

    pub fn render_prometheus(
        &self,
        memory_allocated_bytes: usize,
        memory_budget_bytes: usize,
        topic_count: usize,
        partition_count: usize,
        under_replicated_partitions: usize,
    ) -> String {
        let s = self.snapshot(memory_allocated_bytes, memory_budget_bytes);
        let b1 = self.latency_le_1ms.load(Ordering::Relaxed);
        let b5 = b1 + self.latency_le_5ms.load(Ordering::Relaxed);
        let b20 = b5 + self.latency_le_20ms.load(Ordering::Relaxed);
        let b100 = b20 + self.latency_le_100ms.load(Ordering::Relaxed);
        let b_inf = b100 + self.latency_gt_100ms.load(Ordering::Relaxed);
        let sum_ms = self.latency_sum_us.load(Ordering::Relaxed) as f64 / 1_000.0;

        let mut out = String::with_capacity(2048);
        let _ = writeln!(
            out,
            "# HELP rustkafka_requests_total Total Kafka protocol requests handled."
        );
        let _ = writeln!(out, "# TYPE rustkafka_requests_total counter");
        let _ = writeln!(out, "rustkafka_requests_total {}", s.requests_total);
        let _ = writeln!(
            out,
            "# HELP rustkafka_request_errors_total Total failed Kafka protocol requests."
        );
        let _ = writeln!(out, "# TYPE rustkafka_request_errors_total counter");
        let _ = writeln!(
            out,
            "rustkafka_request_errors_total {}",
            s.request_errors_total
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_active_connections Current number of active client connections."
        );
        let _ = writeln!(out, "# TYPE rustkafka_active_connections gauge");
        let _ = writeln!(out, "rustkafka_active_connections {}", s.active_connections);
        let _ = writeln!(
            out,
            "# HELP rustkafka_produce_requests_total Total Produce requests handled."
        );
        let _ = writeln!(out, "# TYPE rustkafka_produce_requests_total counter");
        let _ = writeln!(
            out,
            "rustkafka_produce_requests_total {}",
            s.produce_requests_total
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_fetch_requests_total Total Fetch requests handled."
        );
        let _ = writeln!(out, "# TYPE rustkafka_fetch_requests_total counter");
        let _ = writeln!(
            out,
            "rustkafka_fetch_requests_total {}",
            s.fetch_requests_total
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_messages_in_total Total messages appended to partition logs."
        );
        let _ = writeln!(out, "# TYPE rustkafka_messages_in_total counter");
        let _ = writeln!(out, "rustkafka_messages_in_total {}", s.messages_in_total);
        let _ = writeln!(
            out,
            "# HELP rustkafka_bytes_in_total Total record bytes ingested."
        );
        let _ = writeln!(out, "# TYPE rustkafka_bytes_in_total counter");
        let _ = writeln!(out, "rustkafka_bytes_in_total {}", s.bytes_in_total);
        let _ = writeln!(
            out,
            "# HELP rustkafka_bytes_out_total Total record bytes served to consumers and followers."
        );
        let _ = writeln!(out, "# TYPE rustkafka_bytes_out_total counter");
        let _ = writeln!(out, "rustkafka_bytes_out_total {}", s.bytes_out_total);
        let _ = writeln!(
            out,
            "# HELP rustkafka_hot_tail_hits_total Total Fetch reads served from in-memory hot tail cache."
        );
        let _ = writeln!(out, "# TYPE rustkafka_hot_tail_hits_total counter");
        let _ = writeln!(
            out,
            "rustkafka_hot_tail_hits_total {}",
            s.hot_tail_hits_total
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_cold_disk_reads_total Total Fetch reads served from disk or tiered storage."
        );
        let _ = writeln!(out, "# TYPE rustkafka_cold_disk_reads_total counter");
        let _ = writeln!(
            out,
            "rustkafka_cold_disk_reads_total {}",
            s.cold_disk_reads_total
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_throttled_requests_total Total quota-throttled requests."
        );
        let _ = writeln!(out, "# TYPE rustkafka_throttled_requests_total counter");
        let _ = writeln!(
            out,
            "rustkafka_throttled_requests_total {}",
            s.throttled_requests_total
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_memory_allocated_bytes Current memory allocated across request permits and caches."
        );
        let _ = writeln!(out, "# TYPE rustkafka_memory_allocated_bytes gauge");
        let _ = writeln!(
            out,
            "rustkafka_memory_allocated_bytes {}",
            s.memory_allocated_bytes
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_memory_budget_bytes Configured broker memory budget in bytes."
        );
        let _ = writeln!(out, "# TYPE rustkafka_memory_budget_bytes gauge");
        let _ = writeln!(
            out,
            "rustkafka_memory_budget_bytes {}",
            s.memory_budget_bytes
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_topics Number of active topics in cluster metadata."
        );
        let _ = writeln!(out, "# TYPE rustkafka_topics gauge");
        let _ = writeln!(out, "rustkafka_topics {topic_count}");
        let _ = writeln!(
            out,
            "# HELP rustkafka_partitions Number of active partitions in cluster metadata."
        );
        let _ = writeln!(out, "# TYPE rustkafka_partitions gauge");
        let _ = writeln!(out, "rustkafka_partitions {partition_count}");
        let _ = writeln!(
            out,
            "# HELP rustkafka_under_replicated_partitions Number of partitions with ISR < replica count."
        );
        let _ = writeln!(out, "# TYPE rustkafka_under_replicated_partitions gauge");
        let _ = writeln!(
            out,
            "rustkafka_under_replicated_partitions {under_replicated_partitions}"
        );
        let _ = writeln!(
            out,
            "# HELP rustkafka_request_latency_ms Kafka request processing latency distribution in milliseconds."
        );
        let _ = writeln!(out, "# TYPE rustkafka_request_latency_ms histogram");
        let _ = writeln!(out, "rustkafka_request_latency_ms_bucket{{le=\"1\"}} {b1}");
        let _ = writeln!(out, "rustkafka_request_latency_ms_bucket{{le=\"5\"}} {b5}");
        let _ = writeln!(
            out,
            "rustkafka_request_latency_ms_bucket{{le=\"20\"}} {b20}"
        );
        let _ = writeln!(
            out,
            "rustkafka_request_latency_ms_bucket{{le=\"100\"}} {b100}"
        );
        let _ = writeln!(
            out,
            "rustkafka_request_latency_ms_bucket{{le=\"+Inf\"}} {b_inf}"
        );
        let _ = writeln!(out, "rustkafka_request_latency_ms_sum {sum_ms:.3}");
        let _ = writeln!(out, "rustkafka_request_latency_ms_count {b_inf}");
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_accumulate_and_render_prometheus() {
        let m = BrokerMetrics::default();
        m.record_latency_us(500); // <= 1ms
        m.record_latency_us(3_000); // <= 5ms
        m.record_latency_us(15_000); // <= 20ms
        m.record_latency_us(80_000); // <= 100ms
        m.record_latency_us(250_000); // > 100ms

        let snap = m.snapshot(1024, 4096);
        assert_eq!(snap.latency_le_1ms, 1);
        assert_eq!(snap.latency_le_5ms, 1);
        assert_eq!(snap.latency_le_20ms, 1);
        assert_eq!(snap.latency_le_100ms, 1);
        assert_eq!(snap.latency_gt_100ms, 1);

        let prom = m.render_prometheus(1024, 4096, 3, 12, 1);
        assert!(prom.contains("rustkafka_request_latency_ms_bucket{le=\"1\"} 1"));
        assert!(prom.contains("rustkafka_request_latency_ms_bucket{le=\"5\"} 2"));
        assert!(prom.contains("rustkafka_request_latency_ms_bucket{le=\"20\"} 3"));
        assert!(prom.contains("rustkafka_request_latency_ms_bucket{le=\"100\"} 4"));
        assert!(prom.contains("rustkafka_request_latency_ms_bucket{le=\"+Inf\"} 5"));
        assert!(prom.contains("rustkafka_request_latency_ms_count 5"));
        assert!(prom.contains("rustkafka_under_replicated_partitions 1"));
    }
}
