use crate::BoxFuture;
use bytes::Bytes;

/// Errors from a [`DiskStore`]. To the cache, every one of them is a miss.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DiskError {
    #[error("not found")]
    NotFound,
    /// ENOSPC. A failed write may still leave a partial file behind.
    #[error("no space left on device")]
    NoSpace,
    #[error("disk I/O error: {0}")]
    Io(String),
}

/// The local disk under the disk cache: a flat namespace of whole files.
///
/// **Names** are flat: 1–255 bytes of `[A-Za-z0-9._-]`, not starting with `.`.
/// An implementation may reject any other name with [`DiskError::Io`].
///
/// Implementations: `cirrus_cache::SimDisk` (simulation, fault injection) and
/// `cirrus_storage::LocalDisk` (a real directory). Both run the shared
/// contract suite, `disk_contract` (feature `test-util`).
///
/// This is the only way the cache touches a disk, so restricted crates never
/// call the filesystem directly (CLAUDE.md §5) and the simulator can swap in
/// `cirrus_cache::SimDisk`. The cache assumes nothing a real disk doesn't
/// guarantee: writes may be torn, fsync may silently do nothing, and reads may
/// return flipped bits. It verifies a checksum on every read instead.
pub trait DiskStore: Send + Sync {
    /// Every file and its size, in any order.
    fn list(&self) -> BoxFuture<'_, Result<Vec<(String, u64)>, DiskError>>;

    /// The whole content of `name`.
    fn read<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Bytes, DiskError>>;

    /// Replaces the content of `name` with `data`, then fsyncs. `Ok` claims
    /// durability; a lying disk is a fault the cache must survive.
    fn write<'a>(&'a self, name: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), DiskError>>;

    /// Deletes `name`. Deleting a missing file is `Ok`.
    fn remove<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), DiskError>>;
}
