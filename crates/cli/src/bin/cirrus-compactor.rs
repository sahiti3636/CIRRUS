//! `cirrus-compactor`: the compaction process (CLAUDE.md §4.8,
//! docs/design.md §8). Opening it bumps `compactor_epoch`, which fences any
//! older compactor. All compaction logic lives in `cirrus_engine::compactor`
//! and is deterministic; this binary only supplies the real store, clock,
//! timers and randomness, and the loop.
//!
//! ```text
//! cirrus-compactor --store local:PATH | s3:BUCKET [--root PREFIX]
//!                  [--once] [--interval-ms N]
//!                  [--l0-trigger N] [--size-ratio N] [--max-sorted-runs N]
//!                  [--target-sst-mib N]
//! ```
//! `--once`: compact until the policy picks nothing, then exit 0. Otherwise
//! run forever, polling every `--interval-ms` (default 1000). Exits 1 on an
//! error that needs an operator, including being fenced by a newer
//! compactor; 64 on bad usage.

// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use cirrus_cli::{open_store, parse_flags, real_env};
use cirrus_engine::{Compaction, CompactionPolicy, Compactor, CompactorOptions, Error};

const USAGE: &str = "usage: cirrus-compactor --store local:PATH|s3:BUCKET [--root PREFIX] \
[--once] [--interval-ms N] [--l0-trigger N] [--size-ratio N] [--max-sorted-runs N] \
[--target-sst-mib N]";

struct Config {
    store: String,
    opts: CompactorOptions,
    once: bool,
    interval: Duration,
}

fn num(flags: &BTreeMap<String, String>, name: &str, default: u64) -> Result<u64, String> {
    flags.get(name).map_or(Ok(default), |v| {
        v.parse()
            .map_err(|_| format!("--{name}: not a number: {v:?}"))
    })
}

fn config(args: impl IntoIterator<Item = String>) -> Result<Config, String> {
    let flags = parse_flags(args, &["once"])?;
    let known = [
        "store",
        "root",
        "once",
        "interval-ms",
        "l0-trigger",
        "size-ratio",
        "max-sorted-runs",
        "target-sst-mib",
    ];
    if let Some(bad) = flags.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(format!("unknown flag --{bad}"));
    }
    let store = flags.get("store").ok_or("--store is required")?.clone();
    let d = CompactionPolicy::default();
    let policy = CompactionPolicy {
        l0_trigger: usize::try_from(num(&flags, "l0-trigger", d.l0_trigger as u64)?)
            .map_err(|e| e.to_string())?,
        size_ratio: num(&flags, "size-ratio", d.size_ratio)?,
        max_sorted_runs: usize::try_from(num(&flags, "max-sorted-runs", d.max_sorted_runs as u64)?)
            .map_err(|e| e.to_string())?,
        target_sst_bytes: num(&flags, "target-sst-mib", d.target_sst_bytes >> 20)?
            .saturating_mul(1 << 20),
    };
    Ok(Config {
        store,
        opts: CompactorOptions {
            root: flags.get("root").cloned().unwrap_or_default(),
            policy,
            ..Default::default()
        },
        once: flags.contains_key("once"),
        interval: Duration::from_millis(num(&flags, "interval-ms", 1000)?),
    })
}

async fn run(cfg: Config) -> Result<(), String> {
    let store = open_store(&cfg.store)?;
    let env = real_env(store).map_err(|e| format!("randomness: {e}"))?;
    let c = Compactor::open(env, cfg.opts)
        .await
        .map_err(|e| format!("open: {e}"))?;
    eprintln!("cirrus-compactor: compactor epoch {}", c.epoch());
    loop {
        match c.compact().await {
            Ok(Compaction::Committed {
                job_id,
                manifest_version,
                inputs,
                outputs,
            }) => eprintln!(
                "cirrus-compactor: job {job_id}: {inputs} SSTs -> {outputs} in manifest {manifest_version}"
            ),
            Ok(Compaction::AlreadyApplied { job_id }) => {
                eprintln!("cirrus-compactor: job {job_id} had already landed")
            }
            Ok(Compaction::Nothing) if cfg.once => return Ok(()),
            Ok(Compaction::Nothing) => tokio::time::sleep(cfg.interval).await,
            // Permanent: a newer compactor owns the database.
            Err(e @ Error::EpochFenced { .. }) => return Err(format!("stopping: {e}")),
            Err(e) if cfg.once => return Err(e.to_string()),
            Err(e) => {
                // Transient or unknown outcome: the job is retried next round.
                eprintln!("cirrus-compactor: {e}; retrying");
                tokio::time::sleep(cfg.interval).await;
            }
        }
    }
}

fn main() -> ExitCode {
    let cfg = match config(std::env::args().skip(1)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("cirrus-compactor: {e}\n{USAGE}");
            return ExitCode::from(64);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cirrus-compactor: tokio runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(run(cfg)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cirrus-compactor: {e}");
            ExitCode::from(1)
        }
    }
}
