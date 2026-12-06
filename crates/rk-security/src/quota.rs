use std::collections::HashMap;

use parking_lot::Mutex;
use rk_common::TimestampMs;
use rk_metadata::ClientQuotaEntry;

#[derive(Debug, Clone)]
struct RateWindow {
    window_start_ms: TimestampMs,
    bytes_in_window: f64,
}

/// Fixed 1-second window Kafka client quota throttler (`producer_byte_rate`, `consumer_byte_rate`).
#[derive(Debug, Default)]
pub struct QuotaEnforcer {
    windows: Mutex<HashMap<(String, String), RateWindow>>,
}

impl QuotaEnforcer {
    const WINDOW_MS: i64 = 1000;
    const MAX_WINDOWS: usize = 100_000;

    pub fn new() -> Self {
        Self::default()
    }

    /// Evicts stale rate-window buckets older than `WINDOW_MS * 10` (called by broker 60s GC).
    pub fn expire_stale_windows(&self, now_ms: TimestampMs) {
        let mut map = self.windows.lock();
        map.retain(|_, w| now_ms.saturating_sub(w.window_start_ms) < Self::WINDOW_MS * 10);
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
        let user_short = user.map(|u| u.strip_prefix("User:").unwrap_or(u));
        let Some((scope_key, limit_bytes_per_sec)) =
            resolve_quota_limit(user_short, client_id, quota_key, quotas)
        else {
            return 0;
        };
        if !limit_bytes_per_sec.is_finite() || limit_bytes_per_sec <= 0.0 {
            return 0;
        }

        let bucket_key = (scope_key, quota_key.to_string());
        let mut map = self.windows.lock();
        if !map.contains_key(&bucket_key) && map.len() >= Self::MAX_WINDOWS {
            map.retain(|_, w| now_ms.saturating_sub(w.window_start_ms) < Self::WINDOW_MS * 2);
            if map.len() >= Self::MAX_WINDOWS
                && let Some(oldest_key) = map
                    .iter()
                    .min_by_key(|(_, w)| w.window_start_ms)
                    .map(|(k, _)| k.clone())
            {
                map.remove(&oldest_key);
            }
        }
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
    user_short: Option<&str>,
    client_id: Option<&str>,
    quota_key: &str,
    quotas: &[ClientQuotaEntry],
) -> Option<(String, f64)> {
    // Specificity order: exact client-id -> exact user -> default client-id -> default user.
    // The bucket key tracks the matched quota scope so a user cannot bypass a "user" quota
    // by rotating client_ids.
    if let Some(cid) = client_id
        && let Some(q) = quotas.iter().find(|q| {
            q.entity_type == "client-id"
                && q.entity_name.as_deref() == Some(cid)
                && q.key == quota_key
        })
    {
        return Some((format!("client-id:{cid}"), q.value()));
    }
    if let Some(u) = user_short
        && let Some(q) = quotas.iter().find(|q| {
            q.entity_type == "user"
                && q.entity_name
                    .as_deref()
                    .map(|n| n.strip_prefix("User:").unwrap_or(n))
                    == Some(u)
                && q.key == quota_key
        })
    {
        return Some((format!("user:{u}"), q.value()));
    }
    if let Some(q) = quotas
        .iter()
        .find(|q| q.entity_type == "client-id" && q.entity_name.is_none() && q.key == quota_key)
    {
        return Some((
            format!("default-client-id:{}", client_id.unwrap_or("")),
            q.value(),
        ));
    }
    quotas
        .iter()
        .find(|q| q.entity_type == "user" && q.entity_name.is_none() && q.key == quota_key)
        .map(|q| {
            (
                format!(
                    "default-user:{}:{}",
                    user_short.unwrap_or(""),
                    client_id.unwrap_or("")
                ),
                q.value(),
            )
        })
}
