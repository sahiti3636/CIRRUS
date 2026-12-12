//! In-memory LSM building blocks: the memtable and the iterator stack used by
//! reads, scans, flushes and compactions.
//!
//! Block, bloom and SST encoding live in `cirrus-format`; this crate builds on
//! them. (CLAUDE.md §3 lists "bloom filter, block builder/reader" under core,
//! but they are part of the SST byte format, so they live in `cirrus-format`
//! where the round-trip proptests are.)

mod error;
pub mod iter;
pub mod memtable;

pub use error::Error;
pub use iter::{KvIterator, MergingIterator, SourceIter, VisibleIter};
pub use memtable::{Lookup, Memtable, MemtableIter};
