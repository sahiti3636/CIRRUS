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
//!                  [--target-sst-mib N] [--commit-deadline-secs N]
//!                  [--gc [--gc-grace-secs N] [--gc-retention N] [--gc-interval-ms N]]
//! ```
//! `--once`: compact until the policy picks nothing (then, with `--gc`, run
//! one GC pass), and exit 0. Otherwise run forever, polling every
//! `--interval-ms` (default 1000). Exits 1 on an error that needs an
//! operator, including being fenced by a newer compactor; 64 on bad usage.
//!
//! `--gc` runs garbage collection in this process (docs/design.md §10.6)
//! every `--gc-interval-ms` (default 60000), with grace period
//! `--gc-grace-secs` (default 600) and `--gc-retention` manifest versions
//! (default 10). The grace period must exceed `--commit-deadline-secs`
//! (default 300) of every writer and compactor.

// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use cirrus_cli::{open_store, parse_flags, real_env};
use cirrus_engine::{
    Compaction, CompactionPolicy, Compactor, CompactorOptions, Error, Gc, GcOptions, GcReport,
};

const USAGE: &str = "usage: cirrus-compactor --store local:PATH|s3:BUCKET [--root PREFIX] \
[--once] [--interval-ms N] [--l0-trigger N] [--size-ratio N] [--max-sorted-runs N] \
[--target-sst-mib N] [--commit-deadline-secs N] \
[--gc [--gc-grace-secs N] [--gc-retention N] [--gc-interval-ms N]]";

struct Config {
    store: String,
    opts: CompactorOptions,
    once: bool,
    interval: Duration,
    /// `Some` with `--gc`: options and run interval.
    gc: Option<(GcOptions, Duration)>,
}

fn num(flags: &BTreeMap<String, String>, name: &str, default: u64) -> Result<u64, String> {
    flags.get(name).map_or(Ok(default), |v| {
        v.parse()
            .map_err(|_| format!("--{name}: not a number: {v:?}"))
    })
}

fn config(args: impl IntoIterator<Item = String>) -> Result<Config, String> {
    let flags = parse_flags(args, &["once", "gc"])?;
    let known = [
        "store",
        "root",
        "once",
        "interval-ms",
        "l0-trigger",
        "size-ratio",
        "max-sorted-runs",
        "target-sst-mib",
        "commit-deadline-secs",
        "gc",
        "gc-grace-secs",
        "gc-retention",
        "gc-interval-ms",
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
    let root = flags.get("root").cloned().unwrap_or_default();
    let deadline = Duration::from_secs(num(
        &flags,
        "commit-deadline-secs",
        cirrus_engine::DEFAULT_COMMIT_DEADLINE.as_secs(),
    )?);
    let gc = if flags.contains_key("gc") {
        let d = GcOptions::default();
        let grace = Duration::from_secs(num(&flags, "gc-grace-secs", d.grace_period.as_secs())?);
        if grace <= deadline {
            return Err(format!(
                "--gc-grace-secs ({}) must exceed --commit-deadline-secs ({}) (docs/design.md §10.4)",
                grace.as_secs(),
                deadline.as_secs()
            ));
        }
        let retention = num(&flags, "gc-retention", d.manifest_retention)?;
        if retention == 0 {
            return Err("--gc-retention must be at least 1".to_owned());
        }
        let opts = GcOptions {
            root: root.clone(),
            grace_period: grace,
            manifest_retention: retention,
            ..d
        };
        Some((
            opts,
            Duration::from_millis(num(&flags, "gc-interval-ms", 60_000)?),
        ))
    } else if let Some(k) = ["gc-grace-secs", "gc-retention", "gc-interval-ms"]
        .iter()
        .find(|k| flags.contains_key(**k))
    {
        return Err(format!("--{k} needs --gc"));
    } else {
        None
    };
    Ok(Config {
        store,
        opts: CompactorOptions {
            root,
            policy,
            commit_deadline: deadline,
            ..Default::default()
        },
        once: flags.contains_key("once"),
        interval: Duration::from_millis(num(&flags, "interval-ms", 1000)?),
        gc,
    })
}

fn log_gc(r: &GcReport) {
    eprintln!(
        "cirrus-compactor: gc: manifest {} (protected from {}): deleted {} SSTs, {} WAL objects, {} manifests{}",
        r.latest_manifest,
        r.protected_from,
        r.deleted_ssts.len(),
        r.deleted_wals.len(),
        r.deleted_manifests.len(),
        if r.raced {
            "; SSTs skipped (manifest moved)"
        } else {
            ""
        }
    );
}

async fn run(cfg: Config) -> Result<(), String> {
    let store = open_store(&cfg.store)?;
    let env = real_env(store.clone()).map_err(|e| format!("randomness: {e}"))?;
    let c = Compactor::open(env, cfg.opts)
        .await
        .map_err(|e| format!("open: {e}"))?;
    eprintln!("cirrus-compactor: compactor epoch {}", c.epoch());
    let gc = match cfg.gc {
        Some((opts, every)) => {
            let env = real_env(store).map_err(|e| format!("randomness: {e}"))?;
            Some((Gc::new(env, opts), every))
        }
        None => None,
    };
    // Process clock, for pacing only (never for a GC safety decision).
    let mut next_gc = std::time::Instant::now();
    loop {
        if let Some((g, every)) = &gc {
            if std::time::Instant::now() >= next_gc && !cfg.once {
                match g.run().await {
                    Ok(r) => log_gc(&r),
                    Err(e) => eprintln!("cirrus-compactor: gc: {e}; retrying next round"),
                }
                next_gc = std::time::Instant::now() + *every;
            }
        }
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
            Ok(Compaction::Nothing) if cfg.once => {
                if let Some((g, _)) = &gc {
                    log_gc(&g.run().await.map_err(|e| format!("gc: {e}"))?);
                }
                return Ok(());
            }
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
