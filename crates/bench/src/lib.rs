//! YCSB-style benchmarks and cost model.
//!
//! **Not implemented yet: lands in M6 (CLAUDE.md §9).**

// Benchmarks measure real time and do real I/O, so the determinism lint does
// not apply to this crate (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]
