use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Nanoseconds in a single monotonic domain. Sensor clocks belong in payloads
/// until an explicit clock mapping places them in this domain.
pub trait Clock: Send + Sync + 'static {
    fn now_ns(&self) -> u64;
}

pub struct MonotonicClock {
    origin: Instant,
}
impl Default for MonotonicClock {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}
impl Clock for MonotonicClock {
    fn now_ns(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
}

#[derive(Default)]
pub struct ManualClock(AtomicU64);
impl ManualClock {
    pub fn new(now_ns: u64) -> Self {
        Self(AtomicU64::new(now_ns))
    }
    /// Allows backwards steps so fault handling can be tested deliberately.
    pub fn set(&self, now_ns: u64) {
        self.0.store(now_ns, Ordering::SeqCst);
    }
    pub fn advance(&self, duration_ns: u64) -> Result<u64, &'static str> {
        self.0
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                v.checked_add(duration_ns)
            })
            .map(|v| v + duration_ns)
            .map_err(|_| "manual clock overflow")
    }
}
impl Clock for ManualClock {
    fn now_ns(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
