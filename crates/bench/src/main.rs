// Benchmarks measure real time and do real I/O (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::process::ExitCode;

fn main() -> ExitCode {
    eprintln!("cirrus-bench: not implemented yet (lands in M6, CLAUDE.md §9)");
    ExitCode::from(2)
}
