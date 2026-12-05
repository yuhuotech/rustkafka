use std::collections::HashMap;

use parking_lot::Mutex;
use rk_common::TimestampMs;
use rk_metadata::ClientQuotaEntry;

#[derive(Debug, Clone)]
struct RateWindow {
    window_start_ms: TimestampMs,
    bytes_in_window: f64,
}

/// Sliding-window Kafka client quota throttler (`producer_byte_rate`, `consumer_byte_rate`).
#[derive(Debug, Default)]
pub struct QuotaEnforcer {
    windows: Mutex<HashMap<(String, String), RateWindow>>,
}

impl QuotaEnforcer {
    const WINDOW_MS: i64 = 1000;

    pub fn new() -> Self {
        Self::default()
    }

    /// Records `bytes` for `(user, client_id)` under `quota_key` and returns Kafka `throttle_time_ms`.
    pub fn record_and_throttle(
        &self,
        user: Option<&str>,
        client_id: Option<&str>,
        quota_key: &str,
        bytes: usize,
        now_ms: TimestampMs,
        quotas: &[ClientQuotaEntry],
    ) -> i32 {
        let Some(limit_bytes_per_sec) = resolve_quota_limit(user, client_id, quota_key, quotas)
        else {
            return 0;
        };
        if limit_bytes_per_sec <= 0.0 {
            return 0;
        }

        let bucket_key = (
            format!("{}:{}", user.unwrap_or(""), client_id.unwrap_or("")),
            quota_key.to_string(),
        );
        let mut map = self.windows.lock();
        let entry = map.entry(bucket_key).or_insert(RateWindow {
            window_start_ms: now_ms,
            bytes_in_window: 0.0,
        });
        if now_ms.saturating_sub(entry.window_start_ms) >= Self::WINDOW_MS {
            entry.window_start_ms = now_ms;
            entry.bytes_in_window = 0.0;
        }
        entry.bytes_in_window += bytes as f64;
        if entry.bytes_in_window <= limit_bytes_per_sec {
            return 0;
        }
        let excess = entry.bytes_in_window - limit_bytes_per_sec;
        ((excess / limit_bytes_per_sec) * 1000.0).ceil() as i32
    }
}

fn resolve_quota_limit(
    user: Option<&str>,
    client_id: Option<&str>,
    quota_key: &str,
    quotas: &[ClientQuotaEntry],
) -> Option<f64> {
    // Specificity order: exact client-id -> exact user -> default client-id -> default user
    if let Some(cid) = client_id
        && let Some(q) = quotas
            .iter()
            .find(|q| q.entity_type == "client-id" && q.entity_name.as_deref() == Some(cid) && q.key == quota_key)
    {
        return Some(q.value());
    }
    if let Some(u) = user
        && let Some(q) = quotas
            .iter()
            .find(|q| q.entity_type == "user" && q.entity_name.as_deref() == Some(u) && q.key == quota_key)
    {
        return Some(q.value());
    }
    quotas
        .iter()
        .find(|q| q.entity_name.is_none() && q.key == quota_key)
        .map(ClientQuotaEntry::value)
}
