//! Tiered block cache for SST data blocks: memory → local disk → object store
//! (CLAUDE.md §4.7, §4.10).
//!
//! - [`BlockCache`]: byte-bounded LRU tiers, single-flight misses, counters
//!   ([`CacheStats`]). Keyed by [`BlockKey`] `(sst_id, block_offset)`; SSTs
//!   are immutable, so entries never need invalidation.
//! - [`CachedReader`]: wraps an SST's [`ReadAt`](cirrus_runtime::ReadAt) so
//!   `SstReader` block reads go through the cache unchanged.
//! - [`DiskStore`](cirrus_runtime::DiskStore) (trait in `cirrus-runtime`):
//!   the only way the disk tier touches a disk. Every read is
//!   checksum-verified, and any disk failure is a cache miss, never an error.
//!   The real-filesystem implementation is `cirrus_storage::LocalDisk`.
//! - [`SimDisk`]: deterministic in-memory `DiskStore` that injects torn
//!   writes, bit flips, no-op fsync and ENOSPC (CLAUDE.md §6.3).
//!
//! Fully restricted by the determinism lint (CLAUDE.md §5): no filesystem,
//! clock, threads or randomness except through injected traits.

mod block_cache;
mod entry;
mod lru;
mod sim_disk;
mod stats;

pub use block_cache::{BlockCache, BlockCacheOptions, BlockKey, CachedReader};
pub use entry::ENTRY_OVERHEAD;
pub use sim_disk::{CrashMode, DiskFault, DiskFaultConfig, SimDisk};
pub use stats::CacheStats;
