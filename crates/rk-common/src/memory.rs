use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{RkError, RkResult};

/// Granularity unit for semaphore permits (1 KiB) so large multi-GB budgets never overflow u32.
const UNIT_BYTES: usize = 1024;

/// Deterministic global memory budget providing RAII backpressure permits.
#[derive(Debug)]
pub struct MemoryBudget {
    limit_bytes: usize,
    semaphore: Arc<Semaphore>,
    allocated_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}

#[derive(Debug)]
pub struct MemoryPermit {
    budget: Arc<MemoryBudget>,
    bytes: usize,
    _permit: OwnedSemaphorePermit,
}

impl MemoryPermit {
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for MemoryPermit {
    fn drop(&mut self) {
        self.budget
            .allocated_bytes
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl MemoryBudget {
    pub fn new(limit_bytes: usize) -> Arc<Self> {
        let units = limit_bytes.div_ceil(UNIT_BYTES).max(1);
        Arc::new(Self {
            limit_bytes: units * UNIT_BYTES,
            semaphore: Arc::new(Semaphore::new(units)),
            allocated_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
        })
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub fn allocated_bytes(&self) -> usize {
        self.allocated_bytes.load(Ordering::Relaxed)
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    fn units_for(bytes: usize) -> u32 {
        if bytes == 0 {
            return 0;
        }
        let units = bytes.div_ceil(UNIT_BYTES);
        u32::try_from(units).unwrap_or(u32::MAX)
    }

    fn record_allocation(&self, bytes: usize) {
        let current = self.allocated_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let mut peak = self.peak_bytes.load(Ordering::Relaxed);
        while current > peak {
            match self.peak_bytes.compare_exchange_weak(
                peak,
                current,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }

    /// Asynchronously waits until `bytes` fit within the global budget.
    pub async fn acquire(self: &Arc<Self>, bytes: usize) -> RkResult<MemoryPermit> {
        let units = Self::units_for(bytes);
        if (units as usize) * UNIT_BYTES > self.limit_bytes {
            return Err(RkError::ResourceExhausted(format!(
                "requested {bytes} bytes exceeds global memory budget of {} bytes",
                self.limit_bytes
            )));
        }
        let permit = Arc::clone(&self.semaphore)
            .acquire_many_owned(units)
            .await
            .map_err(|_| RkError::ResourceExhausted("memory budget closed".into()))?;
        self.record_allocation(bytes);
        Ok(MemoryPermit {
            budget: Arc::clone(self),
            bytes,
            _permit: permit,
        })
    }

    /// Attempts to acquire `bytes` immediately without awaiting.
    pub fn try_acquire(self: &Arc<Self>, bytes: usize) -> Option<MemoryPermit> {
        let units = Self::units_for(bytes);
        let permit = Arc::clone(&self.semaphore)
            .try_acquire_many_owned(units)
            .ok()?;
        self.record_allocation(bytes);
        Some(MemoryPermit {
            budget: Arc::clone(self),
            bytes,
            _permit: permit,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn budget_enforces_limit_and_releases_on_drop() {
        let budget = MemoryBudget::new(4096);
        assert_eq!(budget.limit_bytes(), 4096);

        let p1 = budget.acquire(2048).await.unwrap();
        assert_eq!(p1.bytes(), 2048);
        assert_eq!(budget.allocated_bytes(), 2048);
        assert_eq!(budget.peak_bytes(), 2048);

        let p2 = budget.try_acquire(2048).expect("fits remaining budget");
        assert_eq!(budget.allocated_bytes(), 4096);
        assert_eq!(budget.peak_bytes(), 4096);
        assert!(budget.try_acquire(1024).is_none());

        drop(p1);
        assert_eq!(budget.allocated_bytes(), 2048);
        let p3 = budget.try_acquire(1024).expect("freed space available");
        assert_eq!(budget.allocated_bytes(), 3072);
        drop(p2);
        drop(p3);
        assert_eq!(budget.allocated_bytes(), 0);
        assert_eq!(budget.peak_bytes(), 4096);
    }

    #[tokio::test]
    async fn oversized_request_rejected_immediately() {
        let budget = MemoryBudget::new(2048);
        let err = budget.acquire(8192).await.unwrap_err();
        assert!(matches!(err, RkError::ResourceExhausted(_)));
    }

    #[tokio::test]
    async fn zero_byte_permits_do_not_exhaust_budget() {
        let budget = MemoryBudget::new(1024);
        let mut zero_permits = Vec::new();
        for _ in 0..16 {
            zero_permits.push(budget.try_acquire(0).expect("zero-byte permit succeeds"));
        }
        assert_eq!(budget.allocated_bytes(), 0);
        // Full capacity must still remain available
        let full = budget.acquire(1024).await.unwrap();
        assert_eq!(budget.allocated_bytes(), 1024);
        drop(full);
        drop(zero_permits);
        assert_eq!(budget.allocated_bytes(), 0);
    }
}
