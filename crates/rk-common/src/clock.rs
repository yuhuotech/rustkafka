use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Returns current Unix wall-clock timestamp in milliseconds (0 if system clock predates epoch).
#[inline]
pub fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Returns current Unix wall-clock timestamp in whole seconds (0 if system clock predates epoch).
#[inline]
pub fn system_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Pluggable clock interface enabling deterministic unit and simulation testing.
pub trait Clock: Send + Sync + std::fmt::Debug {
    fn now_ms(&self) -> i64;
}

/// Production wall-clock implementation backed by [`SystemTime::now`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        system_now_ms()
    }
}

#[derive(Debug)]
pub struct MockClock {
    now_ms: AtomicI64,
}

impl MockClock {
    pub fn new(initial_ms: i64) -> Self {
        Self {
            now_ms: AtomicI64::new(initial_ms),
        }
    }

    pub fn advance_ms(&self, delta_ms: i64) -> i64 {
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }

    pub fn set_ms(&self, value_ms: i64) {
        self.now_ms.store(value_ms, Ordering::SeqCst);
    }
}

impl Clock for MockClock {
    fn now_ms(&self) -> i64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_and_mock_clock() {
        let sys = SystemClock;
        assert!(sys.now_ms() > 1_700_000_000_000);
        assert!(system_now_ms() > 1_700_000_000_000);
        assert!(system_now_secs() > 1_700_000_000);
        assert!((system_now_ms() / 1000 - system_now_secs()).abs() <= 1);

        let mock = MockClock::new(1000);
        assert_eq!(mock.now_ms(), 1000);
        assert_eq!(mock.advance_ms(250), 1250);
        assert_eq!(mock.now_ms(), 1250);
        mock.set_ms(5000);
        assert_eq!(mock.now_ms(), 5000);
    }
}
