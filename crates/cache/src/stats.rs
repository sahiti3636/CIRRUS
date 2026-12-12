use std::sync::atomic::{AtomicU64, Ordering};

/// A snapshot of the cache counters, for the M6 "latency vs. cache hit rate"
/// benchmark (CLAUDE.md §9) and for tests.
///
/// **Determinism:** the cache only ever *increments* these; no cache decision
/// reads them. So they can't change behavior, and two runs of one seed produce
/// identical counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
    /// Reads answered from memory.
    pub memory_hits: u64,
    /// Reads not answered from memory (including single-flight joins).
    pub memory_misses: u64,
    /// Memory misses answered by an intact disk entry.
    pub disk_hits: u64,
    /// Memory misses with no usable disk entry (absent, or dropped as bad).
    pub disk_misses: u64,
    /// Disk entries dropped for a bad checksum, wrong key, wrong length, or a
    /// torn file.
    pub disk_corrupt: u64,
    /// Disk reads that failed with an I/O error (entry dropped).
    pub disk_read_errors: u64,
    /// Indexed entries whose file had vanished (e.g. lost to a crash).
    pub disk_lost: u64,
    /// Disk writes that failed, ENOSPC included (entry not cached).
    pub disk_write_errors: u64,
    /// Reads sent to the object store.
    pub store_fetches: u64,
    /// Bytes those reads returned.
    pub store_bytes: u64,
    pub memory_evictions: u64,
    pub disk_evictions: u64,
    /// Reads that waited on another reader's in-flight fetch of the same block.
    pub singleflight_joins: u64,
}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub memory_hits: AtomicU64,
    pub memory_misses: AtomicU64,
    pub disk_hits: AtomicU64,
    pub disk_misses: AtomicU64,
    pub disk_corrupt: AtomicU64,
    pub disk_read_errors: AtomicU64,
    pub disk_lost: AtomicU64,
    pub disk_write_errors: AtomicU64,
    pub store_fetches: AtomicU64,
    pub store_bytes: AtomicU64,
    pub memory_evictions: AtomicU64,
    pub disk_evictions: AtomicU64,
    pub singleflight_joins: AtomicU64,
}

pub(crate) fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

impl Counters {
    pub(crate) fn snapshot(&self) -> CacheStats {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        CacheStats {
            memory_hits: g(&self.memory_hits),
            memory_misses: g(&self.memory_misses),
            disk_hits: g(&self.disk_hits),
            disk_misses: g(&self.disk_misses),
            disk_corrupt: g(&self.disk_corrupt),
            disk_read_errors: g(&self.disk_read_errors),
            disk_lost: g(&self.disk_lost),
            disk_write_errors: g(&self.disk_write_errors),
            store_fetches: g(&self.store_fetches),
            store_bytes: g(&self.store_bytes),
            memory_evictions: g(&self.memory_evictions),
            disk_evictions: g(&self.disk_evictions),
            singleflight_joins: g(&self.singleflight_joins),
        }
    }
}
