use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use rk_common::TopicPartition;
use tokio::sync::Notify;

/// Event-driven Purgatory replacing busy-polling for delayed Fetch (`max_wait_ms`)
/// and delayed Produce (`acks=all` waiting for High Watermark advancement).
#[derive(Debug, Default)]
pub struct Purgatory {
    fetch_waiters: DashMap<TopicPartition, Arc<Notify>>,
    hw_waiters: DashMap<TopicPartition, Arc<Notify>>,
    group_join_waiters: DashMap<String, Arc<Notify>>,
    group_sync_waiters: DashMap<String, Arc<Notify>>,
}

impl Purgatory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn notify_new_data(&self, tp: &TopicPartition) {
        if let Some(n) = self.fetch_waiters.get(tp) {
            n.notify_waiters();
        }
    }

    pub fn notify_hw_advanced(&self, tp: &TopicPartition) {
        if let Some(n) = self.hw_waiters.get(tp) {
            n.notify_waiters();
        }
        self.notify_new_data(tp);
    }

    pub fn fetch_notifier(&self, tp: &TopicPartition) -> Arc<Notify> {
        self.fetch_waiters
            .entry(tp.clone())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    pub fn hw_notifier(&self, tp: &TopicPartition) -> Arc<Notify> {
        self.hw_waiters
            .entry(tp.clone())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    pub fn group_join_notifier(&self, group_id: &str) -> Arc<Notify> {
        self.group_join_waiters
            .entry(group_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    pub fn notify_group_join(&self, group_id: &str) {
        if let Some(n) = self.group_join_waiters.get(group_id) {
            n.notify_waiters();
        }
    }

    pub fn group_sync_notifier(&self, group_id: &str) -> Arc<Notify> {
        self.group_sync_waiters
            .entry(group_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    pub fn notify_group_sync(&self, group_id: &str) {
        if let Some(n) = self.group_sync_waiters.get(group_id) {
            n.notify_waiters();
        }
    }

    /// Waits for `notifier` up to `timeout`, returning `true` if woken before deadline.
    pub async fn wait_with_timeout(notifier: Arc<Notify>, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, notifier.notified())
            .await
            .is_ok()
    }
}
