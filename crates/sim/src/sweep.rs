//! The multi-process seed-sweep driver (CLAUDE.md §6.5).
//!
//! Exempt from the determinism lint (CLAUDE.md §5 table: "module-level allow
//! in `sweep.rs` only"): it starts child processes, uses threads to wait for
//! them, and measures wall-clock time for the progress line. None of that
//! reaches a simulation: every seed still runs single-threaded on the
//! virtual clock inside one child, and its result depends on the seed only.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::sim::{Config, Outcome, Workload, run};

/// Runs one seed, turning a panic into a failure (a panic is a bug too: the
/// engine's `expect`s are invariants).
pub fn run_seed(seed: u64) -> Result<Outcome, String> {
    let cfg = Config::from_seed(seed);
    let wl = Workload::from_seed(&cfg);
    catch_unwind(AssertUnwindSafe(|| run(&cfg, &wl, false))).map_err(|p| {
        p.downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "panic".to_owned())
    })
}

/// The child side: runs `count` seeds from `start`, printing one
/// `fail <seed>` line per failure and `done <count>` at the end.
pub fn worker(start: u64, count: u64, out: &mut impl Write) -> std::io::Result<()> {
    // Panics are reported per seed; keep the default hook from spamming.
    std::panic::set_hook(Box::new(|_| {}));
    for seed in start..start.saturating_add(count) {
        let failed = match run_seed(seed) {
            Ok(o) => !o.passed(),
            Err(_) => true,
        };
        if failed {
            writeln!(out, "fail {seed}")?;
            out.flush()?;
        }
    }
    writeln!(out, "done {count}")?;
    out.flush()
}

#[derive(Debug, Default)]
pub struct SweepResult {
    pub ran: u64,
    pub failures: Vec<u64>,
    /// Chunks whose child process died without finishing (counted as failed
    /// seeds: the first seed of the chunk is reported).
    pub crashed_chunks: Vec<(u64, u64)>,
    pub elapsed: Duration,
}

/// The parent side: `jobs` child processes of `exe` (`exe --worker START
/// COUNT`), chunks of `chunk` seeds handed out in order.
pub fn sweep(exe: &Path, start: u64, count: u64, jobs: usize, chunk: u64) -> SweepResult {
    let began = Instant::now();
    let next = Arc::new(AtomicU64::new(0));
    let result = Arc::new(Mutex::new(SweepResult::default()));
    let threads: Vec<_> = (0..jobs.max(1))
        .map(|_| {
            let (next, result, exe) = (next.clone(), result.clone(), exe.to_path_buf());
            std::thread::spawn(move || {
                loop {
                    let off = next.fetch_add(chunk, Ordering::SeqCst);
                    if off >= count {
                        return;
                    }
                    let n = chunk.min(count - off);
                    let first = start + off;
                    let out = Command::new(&exe)
                        .args(["--worker", &first.to_string(), &n.to_string()])
                        .stdin(Stdio::null())
                        .stderr(Stdio::inherit())
                        .output();
                    let mut r = result.lock().unwrap_or_else(PoisonError::into_inner);
                    let text = out
                        .as_ref()
                        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                        .unwrap_or_default();
                    let mut done = false;
                    for line in text.lines() {
                        if let Some(s) = line.strip_prefix("fail ") {
                            if let Ok(s) = s.parse() {
                                r.failures.push(s);
                            }
                        } else if line.starts_with("done ") {
                            done = true;
                        }
                    }
                    if done {
                        r.ran += n;
                    } else {
                        r.crashed_chunks.push((first, n));
                    }
                    let finished = r.ran;
                    drop(r);
                    if finished % (chunk * 10) == 0 || finished == count {
                        eprintln!(
                            "  {finished}/{count} seeds, {:.0}s",
                            began.elapsed().as_secs_f64()
                        );
                    }
                }
            })
        })
        .collect();
    for t in threads {
        let _ = t.join();
    }
    let mut r = std::mem::take(&mut *result.lock().unwrap_or_else(PoisonError::into_inner));
    r.failures.sort_unstable();
    r.crashed_chunks.sort_unstable();
    r.elapsed = began.elapsed();
    r
}
