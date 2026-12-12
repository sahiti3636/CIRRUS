//! Shared code for the Cirrus binaries (`src/bin/*`).

// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]
