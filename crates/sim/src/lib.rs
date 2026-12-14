//! Deterministic simulator (CLAUDE.md §6; docs/design.md §11): a
//! single-threaded executor with a virtual clock ([`executor`]), skewed
//! process clocks and a separate store clock ([`clock`]), a fault-injecting
//! network in front of the simulated object store ([`net`]), a reference
//! model with "maybe" writes ([`model`]), and one simulation run with its
//! processes, workload and checkers ([`sim`]). [`sweep`] runs many seeds in
//! parallel child processes (the only module allowed real threads/time).

pub mod clock;
pub mod executor;
pub mod model;
pub mod net;
pub mod sim;
pub mod sweep;

pub use sim::{Config, Outcome, Workload, report, run, shrink};
