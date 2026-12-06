use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use dashmap::DashMap;
use rk_common::TopicPartition;
use tokio::sync::watch;

/// Event-driven Purgatory using monotonic `watch::Sender<u64>` generation counters to guarantee
/// zero lost wakeups for delayed Fetch (`max_wait_ms`), delayed Produce (`acks=all`),
/// delayed ShareFetch, and multi-consumer Classic JoinGroup / SyncGroup barriers.
#[derive(Debug, Default)]
pub struct Purgatory {
    fetch_waiters: DashMap<TopicPartition, watch::Sender<u64>>,
    hw_waiters: DashMap<TopicPartition, watch::Sender<u64>>,
    group_join_waiters: DashMap<String, watch::Sender<u64>>,
    group_sync_waiters: DashMap<String, watch::Sender<u64>>,
}

impl Purgatory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn notify_new_data(&self, tp: &TopicPartition) {
        if let Some(tx) = self.fetch_waiters.get(tp) {
            tx.send_modify(|g| *g = g.wrapping_add(1));
        }
    }

    pub fn notify_hw_advanced(&self, tp: &TopicPartition) {
        if let Some(tx) = self.hw_waiters.get(tp) {
            tx.send_modify(|g| *g = g.wrapping_add(1));
        }
        self.notify_new_data(tp);
    }

    /// Subscribes BEFORE checking partition data so any concurrent append cannot lose a wakeup.
    pub fn subscribe_fetch(&self, tp: &TopicPartition) -> watch::Receiver<u64> {
        self.fetch_waiters
            .entry(tp.clone())
            .or_insert_with(|| watch::channel(0u64).0)
            .subscribe()
    }

    /// Subscribes BEFORE checking high watermark so any concurrent HW advance cannot lose a wakeup.
    pub fn subscribe_hw(&self, tp: &TopicPartition) -> watch::Receiver<u64> {
        self.hw_waiters
            .entry(tp.clone())
            .or_insert_with(|| watch::channel(0u64).0)
            .subscribe()
    }

    pub fn subscribe_group_join(&self, group_id: &str) -> watch::Receiver<u64> {
        self.group_join_waiters
            .entry(group_id.to_string())
            .or_insert_with(|| watch::channel(0u64).0)
            .subscribe()
    }

    pub fn notify_group_join(&self, group_id: &str) {
        if let Some(tx) = self.group_join_waiters.get(group_id) {
            tx.send_modify(|g| *g = g.wrapping_add(1));
        }
    }

    pub fn subscribe_group_sync(&self, group_id: &str) -> watch::Receiver<u64> {
        self.group_sync_waiters
            .entry(group_id.to_string())
            .or_insert_with(|| watch::channel(0u64).0)
            .subscribe()
    }

    pub fn notify_group_sync(&self, group_id: &str) {
        if let Some(tx) = self.group_sync_waiters.get(group_id) {
            tx.send_modify(|g| *g = g.wrapping_add(1));
        }
    }

    /// Removes partition notification channels when a topic/partition is deleted (prevents leaks).
    pub fn remove_partition(&self, tp: &TopicPartition) {
        self.fetch_waiters.remove(tp);
        self.hw_waiters.remove(tp);
    }

    /// Removes group notification channels when a group is deleted (prevents leaks).
    pub fn remove_group(&self, group_id: &str) {
        self.group_join_waiters.remove(group_id);
        self.group_sync_waiters.remove(group_id);
    }

    /// Waits for `rx`'s generation to advance up to `timeout`. Never loses a notification fired
    /// between `subscribe_*` and calling this function.
    pub async fn wait_changed_with_timeout(
        rx: &mut watch::Receiver<u64>,
        timeout: Duration,
    ) -> bool {
        if timeout.is_zero() {
            return false;
        }
        if rx.has_changed().unwrap_or(true) {
            let _ = rx.borrow_and_update();
            return true;
        }
        match tokio::time::timeout(timeout, rx.changed()).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => true, // sender removed (topic/group deleted) -> wake caller to re-check
            Err(_) => false,
        }
    }

    /// Waits for ANY receiver in `rxs` to advance its generation up to `timeout` (multi-partition
    /// Fetch and ShareFetch wake on the first partition that receives data).
    pub async fn wait_any_changed_with_timeout(
        rxs: &mut [watch::Receiver<u64>],
        timeout: Duration,
    ) -> bool {
        if rxs.is_empty() || timeout.is_zero() {
            return false;
        }
        if rxs.iter().any(|rx| rx.has_changed().unwrap_or(true)) {
            for rx in rxs.iter_mut() {
                let _ = rx.borrow_and_update();
            }
            return true;
        }
        let fut = async {
            let mut futs: Vec<_> = rxs.iter_mut().map(|rx| Box::pin(rx.changed())).collect();
            std::future::poll_fn(|cx| {
                for f in &mut futs {
                    if f.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                }
                Poll::Pending
            })
            .await;
        };
        tokio::time::timeout(timeout, fut).await.is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn subscribe_before_notify_has_zero_lost_wakeups_and_remove_wakes() {
        let p = Purgatory::new();
        let tp1 = TopicPartition::new("t", 0);
        let tp2 = TopicPartition::new("t", 1);

        // Notify fired after subscribe but BEFORE wait must wake immediately
        let mut rx = p.subscribe_fetch(&tp1);
        p.notify_new_data(&tp1);
        assert!(Purgatory::wait_changed_with_timeout(&mut rx, Duration::from_millis(50)).await);

        // Multi-partition wait wakes when second partition advances HW
        let mut rxs = vec![p.subscribe_fetch(&tp1), p.subscribe_fetch(&tp2)];
        p.notify_hw_advanced(&tp2);
        assert!(
            Purgatory::wait_any_changed_with_timeout(&mut rxs, Duration::from_millis(50)).await
        );

        // Timeout returns false when no event arrives
        assert!(!Purgatory::wait_changed_with_timeout(&mut rx, Duration::from_millis(10)).await);

        // Removing partition drops sender and wakes waiter to re-check
        let mut rx_del = p.subscribe_hw(&tp1);
        p.remove_partition(&tp1);
        assert!(Purgatory::wait_changed_with_timeout(&mut rx_del, Duration::from_millis(50)).await);

        // Removing group drops join/sync senders
        let mut rx_grp = p.subscribe_group_join("g1");
        p.remove_group("g1");
        assert!(Purgatory::wait_changed_with_timeout(&mut rx_grp, Duration::from_millis(50)).await);
    }
}
