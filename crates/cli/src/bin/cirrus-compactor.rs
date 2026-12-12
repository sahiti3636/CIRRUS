// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::process::ExitCode;

fn main() -> ExitCode {
    // Fail loudly rather than pretend to pass: scripts such as the §7.8
    // check must not treat this stub as a green run.
    eprintln!("cirrus-compactor: not implemented yet (lands in M3, CLAUDE.md §9)");
    ExitCode::from(2)
}
