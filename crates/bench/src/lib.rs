//! YCSB-style benchmarks and the cost model (CLAUDE.md §9 M6;
//! docs/benchmarks.md).
//!
//! - [`env`]: the real-world `Env` (system clock, tokio timers, OS seed) and
//!   store selection.
//! - [`counting`]: an `ObjectStore` wrapper that counts requests and bytes
//!   per operation, and can add a fixed latency per request.
//! - [`workload`]: YCSB core workloads A, B, C and E over a scrambled
//!   Zipfian key distribution.
//! - [`runner`]: load, then a timed run with `clients` concurrent clients;
//!   latency percentiles, throughput, cache and request counters.
//! - [`cost`]: request counts → dollars per million operations.

// Benchmarks measure real time and do real I/O, so the determinism lint does
// not apply to this crate (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

pub mod cost;
pub mod counting;
pub mod env;
pub mod runner;
pub mod workload;
