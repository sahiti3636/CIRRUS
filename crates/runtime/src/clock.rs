use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::BoxFuture;

/// A point in time on some clock, in nanoseconds since that clock's epoch.
///
/// For process clocks the epoch is the Unix epoch *as that process sees it*:
/// in simulation each process clock may be skewed (CLAUDE.md §6.2). Never
/// compare timestamps from two different clocks for a safety decision
/// (see the GC clock rule, CLAUDE.md §4.9).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(u64);

impl Timestamp {
    pub const ZERO: Timestamp = Timestamp(0);

    pub const fn from_nanos(nanos: u64) -> Self {
        Timestamp(nanos)
    }

    pub const fn from_millis(millis: u64) -> Self {
        Timestamp(millis.saturating_mul(1_000_000))
    }

    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    pub const fn as_millis(self) -> u64 {
        self.0 / 1_000_000
    }

    /// `self + d`, or `None` on overflow.
    pub fn checked_add(self, d: Duration) -> Option<Self> {
        let d = u64::try_from(d.as_nanos()).ok()?;
        self.0.checked_add(d).map(Timestamp)
    }

    /// `self + d`, saturating at the maximum representable time.
    pub fn saturating_add(self, d: Duration) -> Self {
        self.checked_add(d).unwrap_or(Timestamp(u64::MAX))
    }

    /// `self - earlier`, or zero if `earlier` is later than `self`.
    pub fn saturating_duration_since(self, earlier: Timestamp) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

/// A source of the current time.
///
/// Implementations used for a single process must be non-decreasing. Use this
/// for timeouts and pacing only; never branch on it for safety (CLAUDE.md §5).
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}

/// A source of timers.
pub trait Sleep: Send + Sync {
    /// Returns a future that completes once `duration` has elapsed on the
    /// implementation's clock (virtual time in simulation).
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;
}

impl<T: Clock + ?Sized> Clock for Arc<T> {
    fn now(&self) -> Timestamp {
        (**self).now()
    }
}

impl<T: Sleep + ?Sized> Sleep for Arc<T> {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        (**self).sleep(duration)
    }
}

/// A clock that only moves when told to. Deterministic; for tests.
#[derive(Debug, Default)]
pub struct ManualClock {
    nanos: AtomicU64,
}

impl ManualClock {
    pub fn new(start: Timestamp) -> Self {
        ManualClock {
            nanos: AtomicU64::new(start.as_nanos()),
        }
    }

    /// Moves the clock forward by `d` (saturating).
    pub fn advance(&self, d: Duration) {
        let d = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        // fetch_update never fails here because the closure always returns Some.
        let _ = self
            .nanos
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                Some(n.saturating_add(d))
            });
    }

    /// Sets the clock to `t` if `t` is not earlier than the current time, so
    /// the clock stays non-decreasing.
    pub fn advance_to(&self, t: Timestamp) {
        self.nanos.fetch_max(t.as_nanos(), Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.nanos.load(Ordering::SeqCst))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_is_non_decreasing() {
        let c = ManualClock::new(Timestamp::from_millis(10));
        c.advance(Duration::from_millis(5));
        assert_eq!(c.now(), Timestamp::from_millis(15));
        c.advance_to(Timestamp::from_millis(12));
        assert_eq!(c.now(), Timestamp::from_millis(15));
        c.advance_to(Timestamp::from_millis(20));
        assert_eq!(c.now(), Timestamp::from_millis(20));
        c.advance(Duration::MAX);
        assert_eq!(c.now(), Timestamp::from_nanos(u64::MAX));
    }

    #[test]
    fn timestamp_arithmetic_saturates() {
        let t = Timestamp::from_nanos(u64::MAX - 1);
        assert_eq!(t.checked_add(Duration::from_nanos(2)), None);
        assert_eq!(
            t.saturating_add(Duration::from_secs(1)),
            Timestamp::from_nanos(u64::MAX)
        );
        assert_eq!(Timestamp::ZERO.saturating_duration_since(t), Duration::ZERO);
    }
}
