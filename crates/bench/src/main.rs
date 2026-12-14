// Benchmarks measure real time and do real I/O (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

//! `cargo ycsb` (docs/benchmarks.md):
//!
//! ```text
//! cargo ycsb --workload a|b|c|e [--records N] [--ops N] [--warmup N]
//!            [--clients K] [--value-bytes B] [--cache memory|disk|cold]
//!            [--store mem|local:PATH|minio|s3:BUCKET] [--latency-ms R,W]
//!            [--group-commit-ms N]
//! ```
//! `minio` and `s3:` need `cargo ycsb --features s3` (the alias runs
//! `cargo run --release -p cirrus-bench --`, so pass `--features s3` before
//! `--`: `cargo run --release -p cirrus-bench --features s3 -- …`).
//! Exit codes: 0 done, 1 failed, 64 usage error.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use cirrus_bench::cost;
use cirrus_bench::counting::{AddedLatency, CountingStore};
use cirrus_bench::env::open_store;
use cirrus_bench::runner::{self, CacheMode, Config};
use cirrus_bench::workload::Workload;

struct Args {
    cfg: Config,
    store: String,
    latency: AddedLatency,
}

fn parse(argv: &[String]) -> Result<Args, String> {
    let mut cfg = Config {
        workload: Workload::A,
        records: 100_000,
        ops: 100_000,
        warmup_ops: 20_000,
        clients: 64,
        value_bytes: 1000,
        cache: CacheMode::Memory,
        root: String::new(),
        group_commit: Duration::from_millis(100),
    };
    let mut store = "mem".to_owned();
    let mut latency = AddedLatency::default();
    let mut workload = None;
    let mut it = argv.iter();
    let num = |v: Option<&String>, f: &str| -> Result<u64, String> {
        v.and_then(|s| s.replace('_', "").parse().ok())
            .ok_or(format!("{f} needs a number"))
    };
    while let Some(a) = it.next() {
        match a.as_str() {
            "--workload" => {
                let w = it.next().ok_or("--workload needs a, b, c or e")?;
                workload = Some(Workload::parse(w).ok_or(format!("unknown workload {w:?}"))?);
            }
            "--records" => cfg.records = num(it.next(), a)?,
            "--ops" => cfg.ops = num(it.next(), a)?,
            "--warmup" => cfg.warmup_ops = num(it.next(), a)?,
            "--clients" => cfg.clients = num(it.next(), a)?.max(1) as usize,
            "--value-bytes" => cfg.value_bytes = num(it.next(), a)? as usize,
            "--cache" => {
                cfg.cache = match it.next().map(String::as_str) {
                    Some("memory") => CacheMode::Memory,
                    Some("cold") => CacheMode::Cold,
                    Some("disk") => CacheMode::Disk("target/bench-cache".into()),
                    other => return Err(format!("--cache memory|disk|cold, not {other:?}")),
                }
            }
            "--group-commit-ms" => cfg.group_commit = Duration::from_millis(num(it.next(), a)?),
            "--store" => store = it.next().ok_or("--store needs a value")?.clone(),
            "--latency-ms" => {
                let v = it.next().ok_or("--latency-ms needs R,W")?;
                let (r, w) = v.split_once(',').ok_or("--latency-ms needs R,W")?;
                let ms = |s: &str| s.parse::<f64>().map_err(|_| format!("bad latency {s:?}"));
                latency = AddedLatency {
                    read: Duration::from_secs_f64(ms(r)? / 1000.0),
                    write: Duration::from_secs_f64(ms(w)? / 1000.0),
                };
            }
            "-h" | "--help" => return Err(String::new()),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    cfg.workload = workload.ok_or("--workload is required")?;
    // A fresh database per run, so runs don't see each other's data.
    cfg.root = format!("ycsb-{}/", cirrus_bench::env::seed() % 1_000_000_007);
    Ok(Args {
        cfg,
        store,
        latency,
    })
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let a = match parse(&argv) {
        Ok(a) => a,
        Err(m) => {
            if !m.is_empty() {
                eprintln!("cirrus-bench: {m}");
            }
            eprintln!(
                "usage: cargo ycsb --workload a|b|c|e [--records N] [--ops N] [--warmup N] [--clients K] \
                 [--value-bytes B] [--cache memory|disk|cold] [--store mem|local:PATH|minio|s3:BUCKET] [--latency-ms R,W] [--group-commit-ms N]"
            );
            return ExitCode::from(64);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("cirrus-bench: tokio: {err}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(bench(a)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("cirrus-bench: {err}");
            ExitCode::from(1)
        }
    }
}

async fn bench(a: Args) -> Result<(), String> {
    let inner = open_store(&a.store).await?;
    let store = Arc::new(CountingStore::new(inner, a.latency));
    let c = &a.cfg;
    eprintln!(
        "workload {:?}: {} records of {} B, {} ops ({} warm-up), {} clients, cache {}, store {}, added latency {:?}, group commit {:?}",
        c.workload,
        c.records,
        c.value_bytes,
        c.ops,
        c.warmup_ops,
        c.clients,
        c.cache.name(),
        a.store,
        a.latency,
        c.group_commit
    );
    let load = runner::load(store.clone(), c).await?;
    eprintln!("loaded in {load:.1} s");
    let r = runner::run(store.clone(), c).await?;
    let (mem, disk, s3) = r.hit_rates();
    println!(
        "throughput {:.0} ops/s over {:.1} s ({} ops)",
        r.throughput(),
        r.secs,
        r.ops
    );
    println!("| op | count | errors | p50 µs | p99 µs | p99.9 µs | mean µs |");
    println!("|---|---|---|---|---|---|---|");
    for s in &r.per_op {
        println!(
            "| {:?} | {} | {} | {:.0} | {:.0} | {:.0} | {:.0} |",
            s.kind, s.count, s.errors, s.p50_us, s.p99_us, s.p999_us, s.mean_us
        );
    }
    println!(
        "block reads: {:.1}% memory, {:.1}% disk, {:.1}% store ({} store fetches, {} B)",
        mem * 100.0,
        disk * 100.0,
        s3 * 100.0,
        r.cache.store_fetches,
        r.cache.store_bytes
    );
    let q = &r.requests;
    println!(
        "requests: {} PUT, {} GET, {} ranged GET, {} suffix GET, {} HEAD, {} LIST, {} DELETE; {} B up, {} B down",
        q.put, q.get, q.get_range, q.get_suffix, q.head, q.list, q.delete, q.bytes_up, q.bytes_down
    );
    let per_m = |n: u64| n as f64 * 1e6 / r.ops.max(1) as f64;
    println!(
        "per million ops: {:.0} class-A requests, {:.0} class-B requests -> S3 request cost ${:.2}",
        per_m(q.class_a()),
        per_m(q.class_b()),
        cost::per_million(q, r.ops)
    );
    println!("stored: {} B", r.stored_bytes);
    Ok(())
}
