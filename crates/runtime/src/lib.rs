//! Every source of nondeterminism in Cirrus goes through the traits in this
//! crate, and implementations are passed in from outside (CLAUDE.md §5).
//!
//! This crate contains no real-I/O implementations. The pure, deterministic
//! helpers it does provide ([`SeededRng`], [`ManualClock`], [`ReadAt`] for
//! in-memory [`bytes::Bytes`]) are safe to use in tests and in the simulator.
//! `block_on` exists only under `cfg(test)` or the `test-util` feature, which
//! only `[dev-dependencies]` enable.

#[cfg(any(test, feature = "test-util"))]
mod block_on;
mod clock;
mod disk;
#[cfg(any(test, feature = "test-util"))]
pub mod disk_contract;
mod read_at;
mod rng;
mod spawn;

use std::future::Future;
use std::pin::Pin;

#[cfg(any(test, feature = "test-util"))]
pub use block_on::block_on;
pub use clock::{Clock, ManualClock, Sleep, Timestamp};
pub use disk::{DiskError, DiskStore};
pub use read_at::{ReadAt, ReadError, Tail};
pub use rng::{Rng, SeededRng};
pub use spawn::Spawner;

/// A heap-allocated, `Send` future. Used by the dyn-compatible traits in this
/// crate so they can be held as `Arc<dyn Trait>`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
