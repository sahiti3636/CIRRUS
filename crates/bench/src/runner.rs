//! Load, then a timed run (docs/benchmarks.md §Method).
//!
//! **Load:** `records` keys inserted by 1 024 concurrent writers. Each put
//! waits for its WAL batch, as every put does (CLAUDE.md §4.3). Then
//! everything is flushed to SSTs and compacted, so the run reads SSTs
//! through the block cache rather than the memtable.
//!
//! **Run:** a fresh `Db` opens the loaded database with the chosen cache,
//! warms it up with `warmup_ops`, then runs `ops` operations from `clients`
//! concurrent clients, timing each. The writer runs its group commit,
//! memtable flushes and (for write workloads) a compactor alongside, all in
//! one process, as `cirrus-writer` and `cirrus-compactor` would on two.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use cirrus_cache::{BlockCache, BlockCacheOptions, CacheStats};
use cirrus_engine::{Compaction, Compactor, CompactorOptions, Db, DbOptions, MemtableFlush};
use cirrus_storage::{LocalDisk, ObjectStore};
use tokio::task::JoinHandle;

use crate::counting::{CountingStore, Counts};
use crate::env::{real_env, seed};
use crate::workload::{Generator, Op, OpKind, Rand, Workload, key};

#[derive(Clone, Debug)]
pub enum CacheMode {
    /// Block cache large enough for the whole data set, in memory.
    Memory,
    /// 8 MiB of memory in front of a large `LocalDisk` cache in this
    /// directory (emptied first): most reads come from the disk tier.
    Disk(PathBuf),
    /// No block cache: every data block read is a ranged GET. (SST index
    /// and filter blocks stay in memory with the open SST reader, as they
    /// always do.)
    Cold,
}

impl CacheMode {
    pub fn name(&self) -> &'static str {
        match self {
            CacheMode::Memory => "memory",
            CacheMode::Disk(_) => "memory+disk",
            CacheMode::Cold => "cold",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub workload: Workload,
    pub records: u64,
    pub ops: u64,
    pub warmup_ops: u64,
    pub clients: usize,
    pub value_bytes: usize,
    pub cache: CacheMode,
    pub root: String,
    /// The WAL group-commit interval of the timed run (CLAUDE.md §4.3;
    /// default 100 ms). It bounds write latency and sets the WAL PUT rate.
    pub group_commit: Duration,
}

#[derive(Clone, Debug)]
pub struct OpStats {
    pub kind: OpKind,
    pub count: u64,
    pub errors: u64,
    pub p50_us: f64,
    pub p99_us: f64,
    pub p999_us: f64,
    pub mean_us: f64,
}

#[derive(Clone, Debug)]
pub struct Report {
    pub ops: u64,
    pub secs: f64,
    pub per_op: Vec<OpStats>,
    pub cache: CacheStats,
    pub requests: Counts,
    pub stored_bytes: u64,
}

impl Report {
    pub fn throughput(&self) -> f64 {
        self.ops as f64 / self.secs.max(1e-9)
    }

    /// Fraction of block reads served by memory, by disk, and by the store.
    pub fn hit_rates(&self) -> (f64, f64, f64) {
        let c = &self.cache;
        let total = (c.memory_hits + c.memory_misses).max(1) as f64;
        (
            c.memory_hits as f64 / total,
            c.disk_hits as f64 / total,
            (c.memory_misses - c.disk_hits) as f64 / total,
        )
    }
}

type Err = String;

fn e(x: impl std::fmt::Display) -> Err {
    x.to_string()
}

fn db_opts(root: &str, cache: Option<Arc<BlockCache>>, group_commit: Duration) -> DbOptions {
    let mut o = DbOptions {
        root: root.to_owned(),
        block_cache: cache,
        ..DbOptions::default()
    };
    o.wal.flush_interval = group_commit;
    o
}

/// The writer's background work: group commit and memtable flushes.
fn background(db: &Arc<Db>) -> Vec<JoinHandle<()>> {
    let g = db.clone();
    let f = db.clone();
    vec![
        tokio::spawn(async move {
            let _ = g.wal().run_group_commit().await;
        }),
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                if f.needs_memtable_flush() {
                    let _ = f.flush_memtable().await;
                }
            }
        }),
    ]
}

fn compactor_loop(store: Arc<dyn ObjectStore>, root: String) -> JoinHandle<()> {
    tokio::spawn(async move {
        let opts = CompactorOptions {
            root,
            ..CompactorOptions::default()
        };
        let Ok(c) = Compactor::open(real_env(store), opts).await else {
            return;
        };
        loop {
            match c.compact().await {
                Ok(Compaction::Nothing) | Err(_) => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Ok(_) => {}
            }
        }
    })
}

/// A buffer values are sliced from (random, so compression or dedup can't
/// flatter anything later).
fn value_pool(seed: u64) -> Bytes {
    let mut r = Rand::new(seed);
    let mut v = vec![0u8; 1 << 20];
    for c in v.chunks_mut(8) {
        let b = r.next_u64().to_le_bytes();
        c.copy_from_slice(&b[..c.len()]);
    }
    Bytes::from(v)
}

fn value(pool: &Bytes, r: &mut Rand, len: usize) -> Bytes {
    let len = len.min(pool.len());
    let at = r.below((pool.len() - len) as u64 + 1) as usize;
    pool.slice(at..at + len)
}

/// Inserts `records` keys, flushes them to SSTs and compacts. Returns the
/// load time in seconds.
pub async fn load(store: Arc<CountingStore>, cfg: &Config) -> Result<f64, Err> {
    let started = Instant::now();
    let dyn_store: Arc<dyn ObjectStore> = store.clone();
    let (db, _) = Db::open(
        real_env(dyn_store.clone()),
        db_opts(&cfg.root, None, cfg.group_commit),
    )
    .await
    .map_err(e)?;
    let db = Arc::new(db);
    let bg = background(&db);
    let writers = 1024.min(cfg.records.max(1));
    let mut tasks = Vec::new();
    for w in 0..writers {
        let db = db.clone();
        let (records, value_bytes) = (cfg.records, cfg.value_bytes);
        tasks.push(tokio::spawn(async move {
            let pool = value_pool(w);
            let mut r = Rand::new(w ^ 0x5EED);
            let mut i = w;
            while i < records {
                db.put(key(i), value(&pool, &mut r, value_bytes))
                    .await
                    .map_err(e)?;
                i += writers;
            }
            Ok::<(), Err>(())
        }));
    }
    for t in tasks {
        t.await.map_err(e)??;
    }
    for t in bg {
        t.abort();
    }
    db.flush_wal().await.map_err(e)?;
    loop {
        match db.flush_memtable().await.map_err(e)? {
            MemtableFlush::Nothing => break,
            MemtableFlush::AlreadyRunning => tokio::time::sleep(Duration::from_millis(20)).await,
            MemtableFlush::Committed { .. } => {}
        }
    }
    let c = Compactor::open(
        real_env(dyn_store),
        CompactorOptions {
            root: cfg.root.clone(),
            ..CompactorOptions::default()
        },
    )
    .await
    .map_err(e)?;
    while !matches!(c.compact().await.map_err(e)?, Compaction::Nothing) {}
    Ok(started.elapsed().as_secs_f64())
}

async fn cache_for(mode: &CacheMode) -> Result<Arc<BlockCache>, Err> {
    Ok(Arc::new(match mode {
        CacheMode::Memory => BlockCache::memory_only(8 << 30),
        CacheMode::Cold => BlockCache::memory_only(0),
        CacheMode::Disk(dir) => {
            let _ = std::fs::remove_dir_all(dir);
            std::fs::create_dir_all(dir).map_err(e)?;
            let disk = LocalDisk::open(dir).map_err(e)?;
            BlockCache::with_disk(
                &BlockCacheOptions {
                    memory_bytes: 8 << 20,
                    disk_bytes: 64 << 30,
                },
                Arc::new(disk),
            )
            .await
        }
    }))
}

type Samples = BTreeMap<OpKind, (Vec<u64>, u64)>;

async fn clients(
    db: &Arc<Db>,
    generator: &Arc<Generator>,
    cfg: &Config,
    ops: u64,
    salt: u64,
) -> Result<Samples, Err> {
    let per = ops / cfg.clients.max(1) as u64;
    let mut tasks = Vec::new();
    for c in 0..cfg.clients as u64 {
        let (db, generator, value_bytes) = (db.clone(), generator.clone(), cfg.value_bytes);
        tasks.push(tokio::spawn(async move {
            let pool = value_pool(c ^ salt);
            let mut r = Rand::new(seed() ^ c ^ salt);
            let mut out: Samples = BTreeMap::new();
            for _ in 0..per {
                let op = generator.next(&mut r);
                let t = Instant::now();
                let ok = match &op {
                    Op::Read(k) => db.get(key(*k).as_bytes()).await.is_ok(),
                    Op::Update(k) | Op::Insert(k) => db
                        .put(key(*k), value(&pool, &mut r, value_bytes))
                        .await
                        .is_ok(),
                    Op::Scan(k, n) => db
                        .scan(key(*k).as_bytes(), Some(key(k + n).as_bytes()))
                        .await
                        .is_ok(),
                };
                let ns = t.elapsed().as_nanos() as u64;
                let s = out.entry(op.kind()).or_default();
                if ok {
                    s.0.push(ns);
                } else {
                    s.1 += 1;
                }
            }
            out
        }));
    }
    let mut all: Samples = BTreeMap::new();
    for t in tasks {
        for (k, (v, errs)) in t.await.map_err(e)? {
            let s = all.entry(k).or_default();
            s.0.extend(v);
            s.1 += errs;
        }
    }
    Ok(all)
}

fn pct(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[i] as f64 / 1000.0
}

fn minus(a: &CacheStats, b: &CacheStats) -> CacheStats {
    CacheStats {
        memory_hits: a.memory_hits - b.memory_hits,
        memory_misses: a.memory_misses - b.memory_misses,
        disk_hits: a.disk_hits - b.disk_hits,
        disk_misses: a.disk_misses - b.disk_misses,
        disk_corrupt: a.disk_corrupt - b.disk_corrupt,
        disk_read_errors: a.disk_read_errors - b.disk_read_errors,
        disk_lost: a.disk_lost - b.disk_lost,
        disk_write_errors: a.disk_write_errors - b.disk_write_errors,
        store_fetches: a.store_fetches - b.store_fetches,
        store_bytes: a.store_bytes - b.store_bytes,
        memory_evictions: a.memory_evictions - b.memory_evictions,
        disk_evictions: a.disk_evictions - b.disk_evictions,
        singleflight_joins: a.singleflight_joins - b.singleflight_joins,
    }
}

/// The timed run on a loaded database.
pub async fn run(store: Arc<CountingStore>, cfg: &Config) -> Result<Report, Err> {
    let dyn_store: Arc<dyn ObjectStore> = store.clone();
    let cache = cache_for(&cfg.cache).await?;
    let (db, _) = Db::open(
        real_env(dyn_store.clone()),
        db_opts(&cfg.root, Some(cache.clone()), cfg.group_commit),
    )
    .await
    .map_err(e)?;
    let db = Arc::new(db);
    let mut bg = background(&db);
    if cfg.workload.has_writes() {
        bg.push(compactor_loop(dyn_store.clone(), cfg.root.clone()));
    }
    let generator = Arc::new(Generator::new(cfg.workload, cfg.records));
    clients(&db, &generator, cfg, cfg.warmup_ops, 1).await?;

    let (c0, s0) = (store.counts(), cache.stats());
    let t0 = Instant::now();
    let samples = clients(&db, &generator, cfg, cfg.ops, 2).await?;
    let secs = t0.elapsed().as_secs_f64();
    let (c1, s1) = (store.counts(), cache.stats());
    for t in bg {
        t.abort();
    }

    let mut per_op = Vec::new();
    let mut ops = 0;
    for (kind, (mut v, errors)) in samples {
        v.sort_unstable();
        ops += v.len() as u64 + errors;
        per_op.push(OpStats {
            kind,
            count: v.len() as u64,
            errors,
            p50_us: pct(&v, 0.50),
            p99_us: pct(&v, 0.99),
            p999_us: pct(&v, 0.999),
            mean_us: v.iter().sum::<u64>() as f64 / v.len().max(1) as f64 / 1000.0,
        });
    }
    let stored_bytes = dyn_store
        .list(&cfg.root, None)
        .await
        .map_err(e)?
        .iter()
        .map(|m| m.size)
        .sum();
    Ok(Report {
        ops,
        secs,
        per_op,
        cache: minus(&s1, &s0),
        requests: c1.minus(&c0),
        stored_bytes,
    })
}
