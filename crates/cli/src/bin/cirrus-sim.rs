// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

//! The deterministic simulator (CLAUDE.md §6.5).
//!
//! ```text
//! cirrus-sim --seed 0xDEADBEEF [--trace] [--shrink]   one seed; report + shrink on failure
//! cirrus-sim --seed S --check-determinism             run S twice (trace on, then off); traces must match
//! cirrus-sim --seeds N [--start S] [--jobs J]         sweep seeds S..S+N in J child processes
//! cirrus-sim --regression [--file PATH]               every seed in tests/regression_seeds.txt
//! ```
//! Exit codes: 0 all passed, 1 a seed failed, 64 usage error.

use std::path::PathBuf;
use std::process::ExitCode;

use cirrus_sim::sweep;
use cirrus_sim::{Config, Workload, report, run, shrink};

const USAGE: &str = "usage: cirrus-sim (--seed S [--trace] [--shrink] [--check-determinism] \
                     | --seeds N [--start S] [--jobs J] [--chunk C] | --regression [--file PATH])";

fn parse_u64(s: &str) -> Option<u64> {
    match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        Some(h) => u64::from_str_radix(&h.replace('_', ""), 16).ok(),
        None => s.replace('_', "").parse().ok(),
    }
}

#[derive(Default)]
struct Args {
    seed: Option<u64>,
    seeds: Option<u64>,
    start: u64,
    jobs: Option<usize>,
    chunk: u64,
    trace: bool,
    shrink: bool,
    determinism: bool,
    regression: bool,
    file: Option<PathBuf>,
    worker: Option<(u64, u64)>,
}

fn parse(argv: &[String]) -> Result<Args, String> {
    let mut a = Args {
        chunk: 50,
        ..Args::default()
    };
    let mut it = argv.iter();
    let num = |v: Option<&String>, f: &str| {
        v.and_then(|s| parse_u64(s))
            .ok_or_else(|| format!("{f} needs a number"))
    };
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--seed" => a.seed = Some(num(it.next(), "--seed")?),
            "--seeds" => a.seeds = Some(num(it.next(), "--seeds")?),
            "--start" => a.start = num(it.next(), "--start")?,
            "--jobs" => a.jobs = Some(num(it.next(), "--jobs")? as usize),
            "--chunk" => a.chunk = num(it.next(), "--chunk")?.max(1),
            "--trace" => a.trace = true,
            "--shrink" => a.shrink = true,
            "--check-determinism" => a.determinism = true,
            "--regression" => a.regression = true,
            "--file" => a.file = Some(it.next().ok_or("--file needs a path")?.into()),
            "--worker" => {
                let s = num(it.next(), "--worker")?;
                let n = num(it.next(), "--worker")?;
                a.worker = Some((s, n));
            }
            "-h" | "--help" => return Err(String::new()),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    let modes = [
        a.seed.is_some(),
        a.seeds.is_some(),
        a.regression,
        a.worker.is_some(),
    ]
    .iter()
    .filter(|m| **m)
    .count();
    if modes != 1 {
        return Err("pick exactly one of --seed, --seeds, --regression".to_owned());
    }
    if a.determinism && a.seed.is_none() {
        return Err("--check-determinism needs --seed".to_owned());
    }
    Ok(a)
}

/// One seed: run, report a failure, shrink it if asked.
fn one(seed: u64, trace: bool, do_shrink: bool) -> bool {
    let cfg = Config::from_seed(seed);
    let wl = Workload::from_seed(&cfg);
    let o = match std::panic::catch_unwind(|| run(&cfg, &wl, trace)) {
        Ok(o) => o,
        Err(_) => {
            eprintln!("seed {seed:#x} FAILED: panicked (see the message above)");
            return false;
        }
    };
    if o.passed() {
        println!(
            "seed {seed:#x} passed: {} ops, {} acked writes, {} reads checked, {} crashes, {} takeovers, {} manifest commits, {} deletes, trace {} events (hash {:016x})",
            o.stats.ops,
            o.stats.acked_writes,
            o.stats.reads_checked,
            o.stats.crashes,
            o.stats.takeovers,
            o.stats.manifest_commits,
            o.stats.gc_deletes,
            o.trace_len,
            o.trace_hash
        );
        return true;
    }
    eprint!("{}", report(&cfg, &wl, &o));
    if do_shrink {
        eprintln!("shrinking (workload size {}) ...", wl.size());
        let (small, so) = shrink(&cfg, &wl, 400);
        eprintln!("shrunk to size {}:", small.size());
        eprintln!("clients: {:#?}", small.clients);
        eprint!("{}", report(&cfg, &small, &so));
    } else {
        eprintln!("(rerun with --shrink to minimise the workload, --trace for the full trace)");
    }
    false
}

/// Runs `seed` twice, logging on then off, and compares the traces. With
/// `print`, the logging run prints its trace to stderr; otherwise it keeps
/// it in memory (`--regression`, so CI logs stay readable).
fn determinism(seed: u64, print: bool) -> bool {
    let cfg = Config::from_seed(seed);
    let wl = Workload::from_seed(&cfg);
    // Logging on, then off: the trace must not depend on it (CLAUDE.md §5).
    let logged = Config {
        keep_trace: !print,
        ..cfg.clone()
    };
    let a = run(&logged, &wl, print);
    let b = run(&cfg, &wl, false);
    let same =
        (a.trace_hash, a.trace_len, &a.violations) == (b.trace_hash, b.trace_len, &b.violations);
    if same {
        println!(
            "seed {seed:#x} deterministic: {} trace events, hash {:016x} both runs",
            a.trace_len, a.trace_hash
        );
    } else {
        eprintln!(
            "seed {seed:#x} NOT deterministic: run 1 {} events hash {:016x}, run 2 {} events hash {:016x}",
            a.trace_len, a.trace_hash, b.trace_len, b.trace_hash
        );
        for (x, y) in a.trace_tail.iter().zip(&b.trace_tail) {
            if x != y {
                eprintln!("  first differing tail line:\n    {x}\n    {y}");
                break;
            }
        }
    }
    same && a.passed()
}

fn regression_seeds(path: &PathBuf) -> Result<Vec<u64>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let body = line.split('#').next().unwrap_or("").trim();
        if body.is_empty() {
            continue;
        }
        out.push(
            parse_u64(body)
                .ok_or_else(|| format!("{}:{}: bad seed {body:?}", path.display(), n + 1))?,
        );
    }
    Ok(out)
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let a = match parse(&argv) {
        Ok(a) => a,
        Err(e) => {
            if !e.is_empty() {
                eprintln!("cirrus-sim: {e}");
            }
            eprintln!("{USAGE}");
            return ExitCode::from(64);
        }
    };
    if let Some((s, n)) = a.worker {
        let stdout = std::io::stdout();
        return match sweep::worker(s, n, &mut stdout.lock()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::from(1),
        };
    }
    if let Some(seed) = a.seed {
        let ok = if a.determinism {
            determinism(seed, true)
        } else {
            one(seed, a.trace, a.shrink)
        };
        return if ok {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(1)
        };
    }
    if a.regression {
        let path = a.file.unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/regression_seeds.txt")
        });
        let seeds = match regression_seeds(&path) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("cirrus-sim: {e}");
                return ExitCode::from(64);
            }
        };
        let mut failed = 0;
        for &s in &seeds {
            if !one(s, false, false) || !determinism(s, false) {
                failed += 1;
            }
        }
        println!("regression: {} seeds, {failed} failed", seeds.len());
        return if failed == 0 {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(1)
        };
    }
    let n = a.seeds.unwrap_or(0);
    let jobs = a
        .jobs
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |p| p.get()));
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => {
            eprintln!("cirrus-sim: can't find own executable: {e}");
            return ExitCode::from(1);
        }
    };
    eprintln!(
        "sweeping seeds {}..{} with {jobs} jobs",
        a.start,
        a.start + n
    );
    let r = sweep::sweep(&exe, a.start, n, jobs, a.chunk);
    println!(
        "sweep: {} seeds ran in {:.1}s, {} failed, {} chunks crashed",
        r.ran,
        r.elapsed.as_secs_f64(),
        r.failures.len(),
        r.crashed_chunks.len()
    );
    for s in &r.failures {
        println!("  failed seed {s:#x} (cargo sim --seed {s:#x} --shrink)");
    }
    for (s, c) in &r.crashed_chunks {
        println!("  worker died in seeds {s}..{}", s + c);
    }
    if r.failures.is_empty() && r.crashed_chunks.is_empty() && r.ran == n {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}
