//! Simulated clocks (CLAUDE.md §6.2). True time is the executor's; every
//! process clock is true time plus an offset that the schedule can jump,
//! and the object store has its own clock, which sets `LastModified`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use cirrus_runtime::{Clock, Timestamp};

use crate::executor::Core;

/// Wall-clock time at simulation start (2026-01-01, in ms), so offsets of
/// days in either direction stay positive.
pub const EPOCH_MS: u64 = 1_767_225_600_000;

/// A process clock: true time + `offset` (ns, may be negative). Jumps move
/// the offset. Never below zero.
pub struct SkewedClock {
    core: Core,
    offset_ns: AtomicI64,
}

impl SkewedClock {
    pub fn new(core: Core, offset_ns: i64) -> Arc<Self> {
        Arc::new(SkewedClock {
            core,
            offset_ns: AtomicI64::new(offset_ns),
        })
    }

    pub fn jump(&self, delta_ns: i64) {
        self.offset_ns.fetch_add(delta_ns, Ordering::SeqCst);
    }

    pub fn offset_ns(&self) -> i64 {
        self.offset_ns.load(Ordering::SeqCst)
    }
}

impl Clock for SkewedClock {
    fn now(&self) -> Timestamp {
        let base = EPOCH_MS * 1_000_000 + self.core.now();
        Timestamp::from_nanos(base.saturating_add_signed(self.offset_ns()))
    }
}

/// The store's clock: true time + a fixed offset. Non-decreasing, as
/// docs/design.md §5.2 assumes of a real store.
pub struct StoreClock {
    core: Core,
    offset_ns: u64,
}

impl StoreClock {
    pub fn new(core: Core, offset_ns: u64) -> Arc<Self> {
        Arc::new(StoreClock { core, offset_ns })
    }
}

impl Clock for StoreClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_nanos(EPOCH_MS * 1_000_000 + self.offset_ns + self.core.now())
    }
}
