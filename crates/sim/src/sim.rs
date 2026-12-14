//! One simulation run (CLAUDE.md §6): config and workload from a seed, the
//! processes, the checkers, and the final recovery check.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use cirrus_cache::{BlockCache, BlockCacheOptions, CrashMode, DiskFaultConfig, SimDisk};
use cirrus_engine::MemtableFlush;
use cirrus_engine::db::sst_key;
use cirrus_engine::gc::FENCE_OBJECT_BYTES;
use cirrus_engine::manifest::parse_manifest_version;
use cirrus_engine::wal::{WalOptions, parse_wal_id};
use cirrus_engine::{
    Compaction, CompactionPolicy, Compactor, CompactorOptions, Db, DbOptions, Env, Error, Gc,
    GcOptions, Replica, ReplicaOptions, RetryPolicy,
};
use cirrus_format::object::Role;
use cirrus_format::{Manifest, SstReaderOptions, SstWriterOptions};
use cirrus_runtime::{Clock, Rng, SeededRng, Timestamp};
use cirrus_storage::{Fault, FaultConfig, Op, SimObjectStore};

use crate::clock::{SkewedClock, StoreClock};
use crate::executor::{Core, Executor, ProcId, Step};
use crate::model::{Model, Time};
use crate::net::{Component, DelayRule, Latency, NetStore, Observer, Tag};

const ROOT: &str = "db/";
const SEC: u64 = 1_000_000_000;
const MS: u64 = 1_000_000;

// ---------------------------------------------------------------------------
// Configuration and workload
// ---------------------------------------------------------------------------

/// Everything a seed decides besides the workload ("swarm testing": fault
/// types and rates are themselves random per seed).
#[derive(Clone, Debug)]
pub struct Config {
    pub seed: u64,
    pub store_faults: FaultConfig,
    pub latency: Latency,
    pub disk_faults: DiskFaultConfig,
    pub replicas: usize,
    pub keys: usize,
    /// Virtual run time before the final check.
    pub duration_ns: u64,
    pub grace: Duration,
    pub commit_deadline: Duration,
    pub retention: u64,
    pub l0_trigger: usize,
    pub memtable_bytes: u64,
    /// Store clock ahead of true time by this much.
    pub store_offset_ns: u64,
    /// Initial skew range of process clocks (±).
    pub skew_ns: i64,
    /// Keep the whole trace in [`Outcome::trace`] (scenario tests).
    pub keep_trace: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Writer,
    Zombie,
    Replica(usize),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientOp {
    Put {
        key: usize,
        target: Target,
    },
    Delete {
        key: usize,
        target: Target,
    },
    Get {
        key: usize,
        target: Target,
    },
    Scan {
        start: usize,
        end: usize,
        target: Target,
    },
    Think {
        ms: u64,
    },
}

/// Who a clock jump hits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    Writer,
    Compactor,
    Replica(usize),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    CrashWriter,
    StartWriter,
    /// Pause the current writer for `pause_ms` and start a new one: the old
    /// one resumes as a zombie.
    TakeoverWriter {
        pause_ms: u64,
    },
    CrashCompactor,
    StartCompactor,
    TakeoverCompactor {
        pause_ms: u64,
    },
    CrashReplica(usize),
    StartReplica(usize),
    ClockJump {
        who: Who,
        delta_ms: i64,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Workload {
    pub clients: Vec<Vec<ClientOp>>,
    /// (time in ms, event), sorted by time.
    pub events: Vec<(u64, Event)>,
    /// Scripted store delays (scenarios only).
    pub delays: Vec<(u64, DelayRuleSpec)>,
    /// Scripted one-shot store faults (scenarios only): at time (ms), the
    /// next `op` on a key with this prefix fails with the fault.
    pub faults: Vec<(u64, Op, String, Fault)>,
}

/// A [`DelayRule`] installed at a given time (scenarios).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelayRuleSpec {
    pub op: Op,
    pub key_prefix: String,
    pub component: Option<Component>,
    pub instance: Option<u32>,
    pub before_ms: u64,
    pub after_ms: u64,
}

fn rng_for(seed: u64, stream: u64) -> SeededRng {
    SeededRng::new(seed ^ stream.wrapping_mul(0x9E37_79B9_7F4A_7C15))
}

fn unit(r: &SeededRng) -> f64 {
    (r.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
}

impl Config {
    pub fn from_seed(seed: u64) -> Config {
        let r = rng_for(seed, 1);
        let maybe = |p: f64, max: f64| if r.chance(p) { unit(&r) * max } else { 0.0 };
        let store_faults = FaultConfig {
            unavailable: maybe(0.5, 0.08),
            conflict: maybe(0.5, 0.2),
            ambiguous_not_applied: maybe(0.5, 0.05),
            ambiguous_applied: maybe(0.5, 0.05),
        };
        let latency = if r.chance(0.8) {
            Latency {
                base: Duration::from_micros(200 + r.below(20_000)),
                alpha: 1.1 + unit(&r) * 2.0,
                cap: Duration::from_secs(3),
                list_factor: 1.0 + unit(&r) * 20.0,
            }
        } else {
            Latency::ZERO
        };
        let disk_faults = DiskFaultConfig {
            torn_write: maybe(0.5, 0.05),
            fsync_noop: maybe(0.5, 0.1),
            no_space: maybe(0.5, 0.05),
            bit_flip_on_read: maybe(0.5, 0.05),
            read_error: maybe(0.5, 0.05),
        };
        Config {
            seed,
            store_faults,
            latency,
            disk_faults,
            replicas: 1 + r.below(2) as usize,
            keys: 3 + r.below(6) as usize,
            duration_ns: (15 + r.below(25)) * SEC,
            grace: Duration::from_secs(10),
            commit_deadline: Duration::from_secs(4),
            retention: 1 + r.below(4),
            l0_trigger: 2 + r.below(3) as usize,
            memtable_bytes: 256 + r.below(2048),
            store_offset_ns: r.below(3600) * SEC,
            skew_ns: if r.chance(0.5) {
                86_400 * SEC as i64
            } else {
                5 * SEC as i64
            },
            keep_trace: false,
        }
    }

    /// No faults at all (scenarios start from this and add their own).
    pub fn quiet(seed: u64) -> Config {
        Config {
            store_faults: FaultConfig::NONE,
            latency: Latency::ZERO,
            disk_faults: DiskFaultConfig::default(),
            ..Config::from_seed(seed)
        }
    }
}

impl Workload {
    pub fn from_seed(cfg: &Config) -> Workload {
        let r = rng_for(cfg.seed, 2);
        let dur_ms = cfg.duration_ns / MS;
        let target = |r: &SeededRng| match r.below(100) {
            0..=69 => Target::Writer,
            70..=79 => Target::Zombie,
            _ => Target::Replica(r.below(cfg.replicas as u64) as usize),
        };
        let clients = (0..2 + r.below(3))
            .map(|_| {
                (0..10 + r.below(40))
                    .map(|_| {
                        let key = r.below(cfg.keys as u64) as usize;
                        match r.below(100) {
                            0..=34 => ClientOp::Put {
                                key,
                                target: Target::Writer,
                            },
                            35..=44 => ClientOp::Delete {
                                key,
                                target: Target::Writer,
                            },
                            45..=49 => ClientOp::Put {
                                key,
                                target: Target::Zombie,
                            },
                            50..=74 => ClientOp::Get {
                                key,
                                target: target(&r),
                            },
                            75..=84 => {
                                let end = key + 1 + r.below(cfg.keys as u64) as usize;
                                ClientOp::Scan {
                                    start: key,
                                    end,
                                    target: target(&r),
                                }
                            }
                            _ => ClientOp::Think {
                                ms: r.below(dur_ms / 10 + 1),
                            },
                        }
                    })
                    .collect()
            })
            .collect();
        let mut events = Vec::new();
        let at = |r: &SeededRng| 500 + r.below(dur_ms.saturating_sub(1500).max(1));
        for _ in 0..r.below(4) {
            let t = at(&r);
            events.push((t, Event::CrashWriter));
            events.push((t + 50 + r.below(3000), Event::StartWriter));
        }
        for _ in 0..r.below(3) {
            events.push((
                at(&r),
                Event::TakeoverWriter {
                    pause_ms: 200 + r.below(12_000),
                },
            ));
        }
        for _ in 0..r.below(3) {
            let t = at(&r);
            events.push((t, Event::CrashCompactor));
            events.push((t + 50 + r.below(3000), Event::StartCompactor));
        }
        if r.chance(0.3) {
            events.push((
                at(&r),
                Event::TakeoverCompactor {
                    pause_ms: 200 + r.below(12_000),
                },
            ));
        }
        for _ in 0..r.below(3) {
            let i = r.below(cfg.replicas as u64) as usize;
            let t = at(&r);
            events.push((t, Event::CrashReplica(i)));
            events.push((t + 50 + r.below(3000), Event::StartReplica(i)));
        }
        for _ in 0..r.below(5) {
            let who = match r.below(3) {
                0 => Who::Writer,
                1 => Who::Compactor,
                _ => Who::Replica(r.below(cfg.replicas as u64) as usize),
            };
            // Forward jumps of any size; backward ones within the bound the
            // commit-deadline argument allows (docs/design.md §10.4, §11.2).
            let delta_ms = if r.chance(0.7) {
                1 + r.below(3_600_000) as i64
            } else {
                -(1 + r.below(1_000) as i64)
            };
            events.push((at(&r), Event::ClockJump { who, delta_ms }));
        }
        events.sort_by_key(|(t, _)| *t);
        Workload {
            clients,
            events,
            delays: Vec::new(),
            faults: Vec::new(),
        }
    }

    pub fn size(&self) -> usize {
        self.events.len() + self.clients.iter().map(Vec::len).sum::<usize>()
    }
}

// ---------------------------------------------------------------------------
// Shared state, trace and checkers
// ---------------------------------------------------------------------------

struct Trace {
    hash: u64,
    len: u64,
    tail: VecDeque<String>,
    print: bool,
    keep: Option<Vec<String>>,
}

impl Trace {
    fn push(&mut self, t: u64, line: String) {
        let line = format!("{:>9.3}s {line}", t as f64 / SEC as f64);
        for b in line.bytes().chain(std::iter::once(b'\n')) {
            self.hash = (self.hash ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
        }
        self.len += 1;
        if self.print {
            eprintln!("{line}");
        }
        if let Some(k) = &mut self.keep {
            k.push(line.clone());
        }
        if self.tail.len() == 80 {
            self.tail.pop_front();
        }
        self.tail.push_back(line);
    }
}

struct ReplicaView {
    instance: u32,
    manifest: Arc<Manifest>,
    /// Store time at the start of the last successful refresh.
    refreshed_at: Timestamp,
}

struct State {
    model: Model,
    violations: Vec<String>,
    trace: Trace,
    /// (role, epoch) -> the component instance that committed manifests
    /// with it (fencing checker).
    epochs: BTreeMap<(u8, u64), Tag>,
    replicas: BTreeMap<usize, ReplicaView>,
    /// Highest manifest version each replica slot has ever held.
    replica_high: BTreeMap<usize, u64>,
    /// Highest writer epoch in any committed manifest.
    max_writer_epoch: u64,
    /// Highest manifest version ever created, and versions created after a
    /// higher one existed ("revived" after GC deleted them, B-13).
    max_manifest_created: u64,
    revived: std::collections::BTreeSet<u64>,
    stats: Stats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub ops: u64,
    pub acked_writes: u64,
    pub reads_checked: u64,
    pub crashes: u64,
    pub takeovers: u64,
    pub manifest_commits: u64,
    pub gc_deletes: u64,
    pub polls: u64,
}

#[derive(Clone)]
struct Shared {
    st: Arc<Mutex<State>>,
    core: Core,
    sim: Arc<SimObjectStore>,
    store_clock: Arc<StoreClock>,
    grace: Duration,
    retention: u64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn trace(&self, line: String) {
        let t = self.core.now();
        self.lock().trace.push(t, line);
    }

    fn violation(&self, v: String) {
        let t = self.core.now();
        let mut st = self.lock();
        st.trace.push(t, format!("VIOLATION {v}"));
        st.violations.push(v);
    }

    fn latest_manifest(&self) -> Option<(u64, Manifest)> {
        let mut versions: Vec<u64> = self
            .sim
            .keys()
            .iter()
            .filter_map(|k| parse_manifest_version(ROOT, k))
            .collect();
        versions.sort_unstable();
        let v = *versions.last()?;
        let (bytes, _) = self
            .sim
            .peek(&cirrus_engine::manifest::manifest_key(ROOT, v))?;
        match Manifest::decode(&bytes) {
            Ok((_, m)) => Some((v, m)),
            Err(e) => {
                self.violation(format!("structure: manifest {v} doesn't decode: {e}"));
                None
            }
        }
    }

    fn manifests(&self) -> Vec<(u64, Manifest)> {
        let mut out: Vec<(u64, Manifest)> = self
            .sim
            .keys()
            .iter()
            .filter_map(|k| {
                let v = parse_manifest_version(ROOT, k)?;
                let (bytes, _) = self.sim.peek(k)?;
                Manifest::decode(&bytes).ok().map(|(_, m)| (v, m))
            })
            .collect();
        out.sort_by_key(|(v, _)| *v);
        out
    }

    /// Structure of the newest manifest: decodes (runs non-overlapping, SST
    /// infos valid), `next_seq` above every seq, every SST present.
    fn check_structure(&self, when: &str) {
        let Some((v, m)) = self.latest_manifest() else {
            return;
        };
        for s in m.all_ssts() {
            if m.next_seq <= s.max_seq {
                self.violation(format!(
                    "structure ({when}): manifest {v} next_seq {} <= max_seq {} of {}",
                    m.next_seq, s.max_seq, s.id
                ));
            }
            if self.sim.peek(&sst_key(ROOT, s.id)).is_none() {
                self.violation(format!(
                    "structure ({when}): newest manifest {v} references missing SST {}",
                    s.id
                ));
            }
        }
    }

    /// A committer that reports success at a version GC had deleted and it
    /// re-created is wrong: that version isn't the newest, so its edit is
    /// invisible (B-13, docs/design.md §10.3).
    fn check_not_revived(&self, who: &str, instance: u32, version: u64) {
        if self.lock().revived.contains(&version) {
            self.violation(format!(
                "manifest: {who}#{instance} believes it committed version {version}, which it re-created after a newer version existed"
            ));
        }
    }

    /// The GC checker: runs right before a delete applies.
    fn check_delete(&self, tag: &Tag, key: &str) {
        let latest = self.latest_manifest();
        let store_now = self.store_clock.now();
        if let Some(v) = parse_manifest_version(ROOT, key) {
            if latest.as_ref().is_some_and(|(l, _)| *l == v) {
                self.violation(format!("gc: {tag:?} deleted the newest manifest {v}"));
            }
            return;
        }
        if let Some(id) = parse_wal_id(ROOT, key) {
            let size = self.sim.peek(key).map(|(_, m)| m.size);
            if size == Some(FENCE_OBJECT_BYTES) {
                self.violation(format!("gc: {tag:?} deleted fencing WAL object {id}"));
            }
            if let Some((v, m)) = &latest {
                if id > m.replay_after_wal_id && size.is_some() {
                    self.violation(format!(
                        "gc: {tag:?} deleted WAL {id} above replay_after_wal_id {} of manifest {v}",
                        m.replay_after_wal_id
                    ));
                }
            }
            return;
        }
        if !key.starts_with(&format!("{ROOT}sst/")) {
            return;
        }
        let refs = |m: &Manifest| m.all_ssts().any(|s| sst_key(ROOT, s.id) == key);
        let all = self.manifests();
        let newest = all.last().map_or(0, |(v, _)| *v);
        for (v, m) in &all {
            if *v + self.retention > newest && refs(m) {
                self.violation(format!(
                    "gc: {tag:?} deleted {key}, referenced by retained manifest {v} (newest {newest})"
                ));
            }
        }
        let st = self.lock();
        let live: Vec<(usize, u32, u64)> = st
            .replicas
            .iter()
            .filter(|(_, r)| {
                // Refreshed within the grace period (less a second of slack
                // for the refresh's own LIST-to-read delay).
                store_now.saturating_duration_since(r.refreshed_at) + Duration::from_secs(1)
                    < self.grace
                    && refs(&r.manifest)
            })
            .map(|(i, r)| (*i, r.instance, r.manifest.version))
            .collect();
        drop(st);
        for (i, inst, v) in live {
            self.violation(format!(
                "gc: {tag:?} deleted {key}, needed by replica {i}#{inst} on manifest {v} that refreshed within the grace period"
            ));
        }
    }
}

struct Obs(Shared);

impl Observer for Obs {
    fn about_to_apply(&self, tag: &Tag, op: Op, key: &str) {
        if op == Op::Delete {
            self.0.lock().stats.gc_deletes += 1;
            self.0.check_delete(tag, key);
        }
    }

    fn put_done(&self, tag: &Tag, key: &str, data: &Bytes, applied: bool) {
        if !applied || parse_manifest_version(ROOT, key).is_none() {
            return;
        }
        let Ok((header, m)) = Manifest::decode(data) else {
            self.0.violation(format!(
                "structure: {tag:?} wrote an undecodable manifest at {key}"
            ));
            return;
        };
        {
            let mut st = self.0.lock();
            st.stats.manifest_commits += 1;
            if m.version < st.max_manifest_created {
                st.revived.insert(m.version);
            }
            st.max_manifest_created = st.max_manifest_created.max(m.version);
            if header.role() == Role::Writer {
                st.max_writer_epoch = st.max_writer_epoch.max(header.epoch());
            }
        }
        // Fencing: one component instance per (role, epoch). GC's fencing
        // commits copy the epochs of the manifest they copy, so they're
        // exempt (docs/design.md §10.6).
        if matches!(tag.component, Component::Writer | Component::Compactor) {
            let role = header.role();
            let expect = matches!(
                (tag.component, role),
                (Component::Writer, Role::Writer) | (Component::Compactor, Role::Compactor)
            );
            if !expect {
                self.0
                    .violation(format!("fencing: {tag:?} wrote a manifest as {role:?}"));
            }
            let id = (role as u8, header.epoch());
            let prev = self.0.lock().epochs.get(&id).cloned();
            match prev {
                Some(t) if t != *tag => self.0.violation(format!(
                    "fencing: {tag:?} committed manifest {} at {role:?} epoch {}, already used by {t:?}",
                    m.version,
                    header.epoch()
                )),
                Some(_) => {}
                None => {
                    self.0.lock().epochs.insert(id, tag.clone());
                }
            }
        }
        self.0.check_structure("after a manifest commit");
    }

    fn trace(&self, line: String) {
        self.0.trace(line);
    }
}

// ---------------------------------------------------------------------------
// A oneshot channel (client <-> process requests)
// ---------------------------------------------------------------------------

struct Slot<T> {
    value: Option<T>,
    closed: bool,
    waker: Option<Waker>,
}

struct Sender<T>(Arc<Mutex<Slot<T>>>);
struct Receiver<T>(Arc<Mutex<Slot<T>>>);

fn oneshot<T>() -> (Sender<T>, Receiver<T>) {
    let s = Arc::new(Mutex::new(Slot {
        value: None,
        closed: false,
        waker: None,
    }));
    (Sender(s.clone()), Receiver(s))
}

impl<T> Sender<T> {
    fn send(self, v: T) {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        s.value = Some(v);
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        s.closed = true;
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }
}

impl<T> Future for Receiver<T> {
    /// `None`: the process died before answering.
    type Output = Option<T>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(v) = s.value.take() {
            return Poll::Ready(Some(v));
        }
        if s.closed {
            return Poll::Ready(None);
        }
        s.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

// ---------------------------------------------------------------------------
// Processes
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct WriterInst {
    proc: ProcId,
    instance: u32,
    epoch: u64,
    db: Arc<Db>,
}

#[derive(Clone)]
struct ReplicaInst {
    proc: ProcId,
    replica: Arc<Replica>,
}

#[derive(Default)]
struct Slots {
    writer: Option<WriterInst>,
    zombie: Option<WriterInst>,
    replicas: BTreeMap<usize, ReplicaInst>,
}

/// (key index, invocation time, result) of one final read.
type FinalRead = (usize, Time, Result<Option<Bytes>, Error>);
type ScanResult = Result<Vec<(Bytes, Bytes)>, Error>;

/// Results the final check collects from inside the executor.
#[derive(Default)]
struct Final {
    writer_reads: Option<Vec<FinalRead>>,
    writer_scan: Option<(Time, ScanResult)>,
    replica_reads: Option<Vec<Result<Option<Bytes>, Error>>>,
}

struct World {
    cfg: Config,
    ex: Executor,
    shared: Shared,
    slots: Arc<Mutex<Slots>>,
    rules: Arc<Mutex<Vec<DelayRule>>>,
    latency: Arc<Mutex<Latency>>,
    next_proc: ProcId,
    next_instance: u32,
    seeds: SeededRng,
    /// Current proc per role, and their clocks.
    writer_proc: Option<ProcId>,
    zombie_proc: Option<ProcId>,
    compactor_proc: Option<ProcId>,
    zombie_compactor_proc: Option<ProcId>,
    replica_procs: BTreeMap<usize, ProcId>,
    clocks: BTreeMap<ProcId, Arc<SkewedClock>>,
    writer_disk: Arc<SimDisk>,
    replica_disks: BTreeMap<usize, Arc<SimDisk>>,
    /// Resume events created by takeovers: (time ns, proc).
    resumes: Vec<(u64, ProcId)>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn key_name(k: usize) -> String {
    format!("k{k:02}")
}

impl World {
    fn new(cfg: &Config, print_trace: bool) -> World {
        let ex = Executor::new(cfg.seed ^ 0xE7EC);
        let core = ex.core().clone();
        let store_clock = StoreClock::new(core.clone(), cfg.store_offset_ns);
        let sim = Arc::new(SimObjectStore::new(
            store_clock.clone(),
            Arc::new(rng_for(cfg.seed, 3)),
        ));
        sim.set_faults(cfg.store_faults);
        let shared = Shared {
            st: Arc::new(Mutex::new(State {
                model: Model::default(),
                violations: Vec::new(),
                trace: Trace {
                    hash: 0xcbf2_9ce4_8422_2325,
                    len: 0,
                    tail: VecDeque::new(),
                    print: print_trace,
                    keep: cfg.keep_trace.then(Vec::new),
                },
                epochs: BTreeMap::new(),
                replicas: BTreeMap::new(),
                replica_high: BTreeMap::new(),
                max_writer_epoch: 0,
                max_manifest_created: 0,
                revived: std::collections::BTreeSet::new(),
                stats: Stats::default(),
            })),
            core,
            sim,
            store_clock,
            grace: cfg.grace,
            retention: cfg.retention,
        };
        let disk = |stream| {
            let d = Arc::new(SimDisk::new(
                Arc::new(rng_for(cfg.seed, stream)),
                Some(64 * 1024),
            ));
            d.set_faults(cfg.disk_faults);
            d
        };
        let replica_disks = (0..cfg.replicas)
            .map(|i| (i, disk(100 + i as u64)))
            .collect();
        World {
            cfg: cfg.clone(),
            ex,
            shared,
            slots: Arc::new(Mutex::new(Slots::default())),
            rules: Arc::new(Mutex::new(Vec::new())),
            latency: Arc::new(Mutex::new(cfg.latency)),
            next_proc: 10,
            next_instance: 1,
            seeds: rng_for(cfg.seed, 4),
            writer_proc: None,
            zombie_proc: None,
            compactor_proc: None,
            zombie_compactor_proc: None,
            replica_procs: BTreeMap::new(),
            clocks: BTreeMap::new(),
            writer_disk: disk(99),
            replica_disks,
            resumes: Vec::new(),
        }
    }

    fn new_proc(&mut self) -> (ProcId, u32) {
        let p = self.next_proc;
        self.next_proc += 1;
        let i = self.next_instance;
        self.next_instance += 1;
        (p, i)
    }

    fn env(&mut self, proc: ProcId, tag: Tag) -> Env {
        let skew = if self.cfg.skew_ns == 0 {
            0
        } else {
            let span = (self.cfg.skew_ns as u64).saturating_mul(2);
            self.seeds.below(span) as i64 - self.cfg.skew_ns
        };
        let clock = SkewedClock::new(self.shared.core.clone(), skew);
        self.clocks.insert(proc, clock.clone());
        let store = Arc::new(NetStore {
            inner: self.shared.sim.clone(),
            sleep: self.shared.core.sleeper(),
            rng: Arc::new(SeededRng::new(self.seeds.next_u64())),
            latency: *lock(&self.latency),
            tag,
            rules: self.rules.clone(),
            observer: Arc::new(Obs(self.shared.clone())),
        });
        Env {
            store,
            clock,
            rng: Arc::new(SeededRng::new(self.seeds.next_u64())),
            sleep: self.shared.core.sleeper(),
        }
    }

    fn retry(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: 4,
            backoff: Duration::from_millis(20),
        }
    }

    fn db_opts(&self, cache: Option<Arc<BlockCache>>) -> DbOptions {
        DbOptions {
            root: ROOT.to_owned(),
            wal: WalOptions {
                flush_interval: Duration::from_millis(50),
                flush_bytes: 512,
                max_attempts: 4,
                retry_backoff: Duration::from_millis(20),
                max_fence_attempts: 64,
            },
            sst: SstWriterOptions {
                block_size: 256,
                ..Default::default()
            },
            sst_reader: SstReaderOptions::default(),
            memtable_bytes: self.cfg.memtable_bytes,
            max_commit_rounds: 16,
            block_cache: cache,
            commit_deadline: self.cfg.commit_deadline,
        }
    }

    // --- writer ---

    fn start_writer(&mut self, as_takeover: bool) {
        let (proc, instance) = self.new_proc();
        let env = self.env(
            proc,
            Tag {
                component: Component::Writer,
                instance,
            },
        );
        let disk = self.writer_disk.clone();
        let mut opts = self.db_opts(None);
        let slots = self.slots.clone();
        let shared = self.shared.clone();
        let sleep = self.shared.core.sleeper();
        let spawner = self.shared.core.spawner(proc);
        let (memory, disk_bytes) = (4 * 1024, 32 * 1024);
        self.writer_proc = Some(proc);
        shared.trace(format!(
            "writer#{instance} starting (takeover: {as_takeover})"
        ));
        self.ex.spawn(proc, async move {
            let cache = BlockCache::with_disk(
                &BlockCacheOptions {
                    memory_bytes: memory,
                    disk_bytes,
                },
                disk,
            )
            .await;
            opts.block_cache = Some(Arc::new(cache));
            // A writer that finds itself fenced while it is still the newest
            // one clients know (a stale opener fenced its WAL, B-15) restarts,
            // as a supervisor would restart the process.
            loop {
                let db = writer_life(
                    &env, &opts, &shared, &slots, &sleep, &spawner, proc, instance,
                )
                .await;
                let newest = lock(&slots).writer.as_ref().is_some_and(|w| w.proc == proc);
                if !newest {
                    return;
                }
                drop(db);
                shared.trace(format!("writer#{instance} restarting after being fenced"));
                sleep.sleep(Duration::from_millis(200)).await;
            }
        });
    }

    fn crash_writer(&mut self) {
        if let Some(p) = self.writer_proc.take() {
            self.ex.kill(p);
            self.writer_disk.crash(CrashMode::TearUnsynced);
            let mut s = lock(&self.slots);
            if s.writer.as_ref().is_some_and(|w| w.proc == p) {
                s.writer = None;
            }
            drop(s);
            self.shared.lock().stats.crashes += 1;
            self.shared.trace("writer crashed".to_owned());
        }
    }

    // --- compactor (+ GC in the same process, docs/design.md §10.6) ---

    fn start_compactor(&mut self) {
        let (proc, instance) = self.new_proc();
        let cenv = self.env(
            proc,
            Tag {
                component: Component::Compactor,
                instance,
            },
        );
        let genv = self.env(
            proc,
            Tag {
                component: Component::Gc,
                instance,
            },
        );
        let copts = CompactorOptions {
            root: ROOT.to_owned(),
            policy: CompactionPolicy {
                l0_trigger: self.cfg.l0_trigger,
                size_ratio: 2,
                max_sorted_runs: 4,
                target_sst_bytes: 1024,
            },
            sst: SstWriterOptions {
                block_size: 256,
                ..Default::default()
            },
            sst_reader: SstReaderOptions::default(),
            retry: self.retry(),
            max_commit_rounds: 16,
            commit_deadline: self.cfg.commit_deadline,
        };
        let gopts = GcOptions {
            root: ROOT.to_owned(),
            grace_period: self.cfg.grace,
            manifest_retention: self.cfg.retention,
            retry: self.retry(),
            max_commit_rounds: 8,
        };
        let shared = self.shared.clone();
        let sleep = self.shared.core.sleeper();
        let spawner = self.shared.core.spawner(proc);
        self.compactor_proc = Some(proc);
        shared.trace(format!("compactor#{instance} starting"));
        self.ex.spawn(proc, async move {
            let c = loop {
                match Compactor::open(cenv.clone(), copts.clone()).await {
                    Ok(c) => break c,
                    Err(e) => {
                        shared.trace(format!("compactor#{instance} open failed: {e}"));
                        sleep.sleep(Duration::from_millis(500)).await;
                    }
                }
            };
            let g = Gc::new(genv, gopts);
            let gshared = shared.clone();
            let gsleep = sleep.clone();
            spawner.spawn(
                "gc",
                Box::pin(async move {
                    loop {
                        gsleep.sleep(Duration::from_millis(1000)).await;
                        match g.run().await {
                            Ok(r) => gshared.trace(format!(
                                "gc#{instance}: latest {} from {} fenced {:?} raced {} ssts {} wals {} manifests {}",
                                r.latest_manifest,
                                r.protected_from,
                                r.fenced_at,
                                r.raced,
                                r.deleted_ssts.len(),
                                r.deleted_wals.len(),
                                r.deleted_manifests.len()
                            )),
                            Err(e) => gshared.trace(format!("gc#{instance} error: {e}")),
                        }
                    }
                }),
            );
            loop {
                match c.compact().await {
                    Ok(r) => {
                        shared.trace(format!("compactor#{instance}: {r:?}"));
                        if let Compaction::Committed { manifest_version, .. } = r {
                            shared.check_not_revived("compactor", instance, manifest_version);
                        }
                    }
                    Err(e @ Error::EpochFenced { .. }) => {
                        shared.trace(format!("compactor#{instance} stopping: {e}"));
                        return;
                    }
                    Err(e) => shared.trace(format!("compactor#{instance} error: {e}")),
                }
                sleep.sleep(Duration::from_millis(300)).await;
            }
        });
    }

    fn crash_compactor(&mut self) {
        if let Some(p) = self.compactor_proc.take() {
            self.ex.kill(p);
            self.shared.lock().stats.crashes += 1;
            self.shared.trace("compactor crashed".to_owned());
        }
    }

    // --- replicas ---

    fn start_replica(&mut self, i: usize) {
        if self.replica_procs.contains_key(&i) {
            return;
        }
        let (proc, instance) = self.new_proc();
        let env = self.env(
            proc,
            Tag {
                component: Component::Replica,
                instance,
            },
        );
        let disk = self.replica_disks[&i].clone();
        let shared = self.shared.clone();
        let slots = self.slots.clone();
        let sleep = self.shared.core.sleeper();
        let retry = self.retry();
        self.replica_procs.insert(i, proc);
        shared.trace(format!("replica {i}#{instance} starting"));
        self.ex.spawn(proc, async move {
            let cache = BlockCache::with_disk(
                &BlockCacheOptions {
                    memory_bytes: 2 * 1024,
                    disk_bytes: 16 * 1024,
                },
                disk,
            )
            .await;
            let opts = ReplicaOptions {
                root: ROOT.to_owned(),
                sst_reader: SstReaderOptions::default(),
                block_cache: Some(Arc::new(cache)),
                manifest_poll_interval: Duration::from_millis(300),
                retry,
            };
            let (r, started) = loop {
                let started = shared.store_clock.now();
                match Replica::open(env.clone(), opts.clone()).await {
                    Ok(r) => break (Arc::new(r), started),
                    Err(e) => {
                        shared.trace(format!("replica {i}#{instance} open failed: {e}"));
                        sleep.sleep(Duration::from_millis(500)).await;
                    }
                }
            };
            note_replica(&shared, i, instance, &r, started);
            lock(&slots).replicas.insert(
                i,
                ReplicaInst {
                    proc,
                    replica: r.clone(),
                },
            );
            loop {
                sleep.sleep(Duration::from_millis(300)).await;
                let started = shared.store_clock.now();
                match r.refresh().await {
                    Ok(_) => note_replica(&shared, i, instance, &r, started),
                    Err(e) => shared.trace(format!("replica {i}#{instance} refresh: {e}")),
                }
            }
        });
    }

    fn crash_replica(&mut self, i: usize) {
        if let Some(p) = self.replica_procs.remove(&i) {
            self.ex.kill(p);
            self.replica_disks[&i].crash(CrashMode::LoseUnsynced);
            lock(&self.slots).replicas.remove(&i);
            self.shared.lock().replicas.remove(&i);
            self.shared.lock().stats.crashes += 1;
            self.shared.trace(format!("replica {i} crashed"));
        }
    }

    // --- events ---

    fn apply(&mut self, e: &Event) {
        self.shared.trace(format!("event {e:?}"));
        match e {
            Event::CrashWriter => self.crash_writer(),
            Event::StartWriter => {
                if self.writer_proc.is_none() {
                    self.start_writer(false);
                }
            }
            Event::TakeoverWriter { pause_ms } => {
                if let Some(old) = self.writer_proc.take() {
                    // The previous zombie, if any, is gone for good.
                    if let Some(z) = self.zombie_proc.replace(old) {
                        self.ex.kill(z);
                    }
                    self.ex.pause(old);
                    let at = self.shared.core.now() + pause_ms * MS;
                    self.resumes.push((at, old));
                    self.shared.lock().stats.takeovers += 1;
                    self.start_writer(true);
                }
            }
            Event::CrashCompactor => self.crash_compactor(),
            Event::StartCompactor => {
                if self.compactor_proc.is_none() {
                    self.start_compactor();
                }
            }
            Event::TakeoverCompactor { pause_ms } => {
                if let Some(old) = self.compactor_proc.take() {
                    if let Some(z) = self.zombie_compactor_proc.replace(old) {
                        self.ex.kill(z);
                    }
                    self.ex.pause(old);
                    let at = self.shared.core.now() + pause_ms * MS;
                    self.resumes.push((at, old));
                    self.start_compactor();
                }
            }
            Event::CrashReplica(i) => self.crash_replica(*i),
            Event::StartReplica(i) => self.start_replica(*i),
            Event::ClockJump { who, delta_ms } => {
                let p = match who {
                    Who::Writer => self.writer_proc,
                    Who::Compactor => self.compactor_proc,
                    Who::Replica(i) => self.replica_procs.get(i).copied(),
                };
                if let Some(c) = p.and_then(|p| self.clocks.get(&p)) {
                    c.jump(delta_ms * MS as i64);
                }
            }
        }
    }

    // --- clients ---

    fn start_client(&mut self, c: usize, ops: Vec<ClientOp>) {
        let proc = 1_000 + c as ProcId;
        let shared = self.shared.clone();
        let slots = self.slots.clone();
        let sleep = self.shared.core.sleeper();
        let core = self.shared.core.clone();
        let keys = self.cfg.keys;
        self.ex.spawn(proc, async move {
            for (n, op) in ops.into_iter().enumerate() {
                sleep.sleep(Duration::from_millis(5)).await;
                client_op(&shared, &slots, &core, c, n, op, keys).await;
            }
        });
    }
}

/// One writer lifetime inside a writer process: open (retrying failures),
/// register with the client router, then group commit, flushes and manifest
/// refreshes until fenced. Returns the fenced `Db`.
#[allow(clippy::too_many_arguments)]
async fn writer_life(
    env: &Env,
    opts: &DbOptions,
    shared: &Shared,
    slots: &Arc<Mutex<Slots>>,
    sleep: &Arc<dyn cirrus_runtime::Sleep>,
    spawner: &Arc<dyn cirrus_runtime::Spawner>,
    proc: ProcId,
    instance: u32,
) -> Arc<Db> {
    // A failed open is retried, as a supervisor would restart it.
    let db = loop {
        match Db::open(env.clone(), opts.clone()).await {
            Ok((db, rec)) => {
                shared.trace(format!("writer#{instance} open: {rec:?}"));
                break Arc::new(db);
            }
            Err(e) => {
                shared.trace(format!("writer#{instance} open failed: {e}"));
                sleep.sleep(Duration::from_millis(500)).await;
            }
        }
    };
    {
        // Clients talk to the newest-epoch writer; an older one that
        // finished opening late (it was paused) is a zombie.
        let me = WriterInst {
            proc,
            instance,
            epoch: db.writer_epoch(),
            db: db.clone(),
        };
        let mut s = lock(slots);
        if s.writer.as_ref().is_none_or(|w| w.epoch < me.epoch) {
            if let Some(old) = s.writer.replace(me) {
                if s.zombie.as_ref().is_none_or(|z| z.epoch < old.epoch) {
                    s.zombie = Some(old);
                }
            }
        } else if s.zombie.as_ref().is_none_or(|z| z.epoch < me.epoch) {
            s.zombie = Some(me);
        }
    }
    // Group commit.
    let gc_db = db.clone();
    let gshared = shared.clone();
    spawner.spawn(
        "group-commit",
        Box::pin(async move {
            let e = gc_db.wal().run_group_commit().await;
            gshared.trace(format!("writer#{instance} group commit stopped: {e}"));
        }),
    );
    // Memtable flushes and manifest refreshes.
    let mut n = 0u64;
    loop {
        sleep.sleep(Duration::from_millis(100)).await;
        n += 1;
        if db.needs_memtable_flush() || n % 10 == 0 {
            match db.flush_memtable().await {
                Ok(f) => {
                    shared.trace(format!("writer#{instance} flush: {f:?}"));
                    if let MemtableFlush::Committed {
                        manifest_version, ..
                    } = f
                    {
                        shared.check_not_revived("writer", instance, manifest_version);
                    }
                }
                Err(e) => shared.trace(format!("writer#{instance} flush error: {e}")),
            }
        }
        if n % 20 == 0 {
            if let Err(e) = db.refresh_manifest().await {
                shared.trace(format!("writer#{instance} refresh: {e}"));
                if matches!(e, Error::EpochFenced { .. }) {
                    return db;
                }
            }
        }
        if db.wal().fenced().is_some() {
            shared.trace(format!("writer#{instance} fenced; stopping its loops"));
            return db;
        }
    }
}

fn note_replica(shared: &Shared, i: usize, instance: u32, r: &Replica, refreshed_at: Timestamp) {
    let m = r.manifest();
    let v = m.version;
    let mut st = shared.lock();
    let high = st.replica_high.entry(i).or_insert(0);
    let back = v < *high;
    let prev = *high;
    *high = (*high).max(v);
    st.replicas.insert(
        i,
        ReplicaView {
            instance,
            manifest: m,
            refreshed_at,
        },
    );
    drop(st);
    if back {
        shared.violation(format!(
            "replica {i}#{instance} went back in time: manifest {v} after {prev}"
        ));
    }
}

fn utf8(b: &Bytes) -> String {
    String::from_utf8_lossy(b).into_owned()
}

async fn client_op(
    shared: &Shared,
    slots: &Arc<Mutex<Slots>>,
    core: &Core,
    c: usize,
    n: usize,
    op: ClientOp,
    keys: usize,
) {
    let think = core.sleeper();
    let target_of = |op: &ClientOp| match op {
        ClientOp::Put { target, .. }
        | ClientOp::Delete { target, .. }
        | ClientOp::Get { target, .. }
        | ClientOp::Scan { target, .. } => Some(*target),
        ClientOp::Think { .. } => None,
    };
    let Some(target) = target_of(&op) else {
        if let ClientOp::Think { ms } = op {
            think.sleep(Duration::from_millis(ms)).await;
        }
        return;
    };
    shared.lock().stats.ops += 1;
    match target {
        Target::Writer | Target::Zombie => {
            let w = {
                let s = lock(slots);
                if target == Target::Writer {
                    s.writer.clone()
                } else {
                    s.zombie.clone()
                }
            };
            let Some(w) = w else { return };
            // A writer's reads must be linearizable only while no newer
            // writer has committed its epoch: until its next write fails, a
            // superseded writer can't know (docs/design.md §11.4). Checked
            // when the read returns.
            let current = || shared.lock().max_writer_epoch == w.epoch;
            let spawner = core.spawner(w.proc);
            match op {
                ClientOp::Put { key, .. } | ClientOp::Delete { key, .. } => {
                    let k = key_name(key);
                    let value = matches!(op, ClientOp::Put { .. }).then(|| format!("c{c}-{n}"));
                    let id = shared.lock().model.invoke_write(&k, value.clone());
                    shared.trace(format!("c{c} {k} := {value:?} via writer#{}", w.instance));
                    let (tx, rx) = oneshot();
                    let db = w.db.clone();
                    let (kk, vv) = (k.clone(), value.clone());
                    spawner.spawn(
                        "client-write",
                        Box::pin(async move {
                            let r = match vv {
                                Some(v) => db.put(kk, v).await,
                                None => db.delete(kk).await,
                            };
                            tx.send(r);
                        }),
                    );
                    let r = rx.await;
                    match &r {
                        Some(Ok(())) => {
                            let mut st = shared.lock();
                            st.model.ack_write(&id);
                            st.stats.acked_writes += 1;
                        }
                        // Error or lost: outcome unknown ("maybe").
                        _ => {}
                    }
                    shared.trace(format!(
                        "c{c} {k} := {value:?} -> {}",
                        match r {
                            Some(Ok(())) => "acked".to_owned(),
                            Some(Err(e)) => format!("error: {e}"),
                            None => "lost (process died)".to_owned(),
                        }
                    ));
                }
                ClientOp::Get { key, .. } => {
                    let k = key_name(key);
                    let r_inv = shared.lock().model.tick();
                    let (tx, rx) = oneshot();
                    let db = w.db.clone();
                    let kk = k.clone();
                    spawner.spawn(
                        "client-get",
                        Box::pin(async move { tx.send(db.get(kk.as_bytes()).await) }),
                    );
                    if let Some(Ok(v)) = rx.await {
                        let got = v.as_ref().map(utf8);
                        shared.trace(format!("c{c} get {k} via writer#{} = {got:?}", w.instance));
                        let res = {
                            let mut st = shared.lock();
                            st.stats.reads_checked += 1;
                            if st.max_writer_epoch == w.epoch {
                                st.model.read(&k, r_inv, got.as_deref())
                            } else {
                                st.model.read_no_phantom(&k, got.as_deref())
                            }
                        };
                        if let Err(e) = res {
                            shared.violation(format!("model (writer#{}): {e}", w.instance));
                        }
                    }
                }
                ClientOp::Scan { start, end, .. } => {
                    let r_inv = shared.lock().model.tick();
                    let (tx, rx) = oneshot();
                    let db = w.db.clone();
                    let (s, e) = (key_name(start), key_name(end));
                    spawner.spawn(
                        "client-scan",
                        Box::pin(async move {
                            tx.send(db.scan(s.as_bytes(), Some(e.as_bytes())).await)
                        }),
                    );
                    if let Some(Ok(rows)) = rx.await {
                        check_scan(
                            shared,
                            &rows,
                            start,
                            end.min(keys),
                            r_inv,
                            current(),
                            &format!("writer#{}", w.instance),
                        );
                    }
                }
                ClientOp::Think { .. } => {}
            }
        }
        Target::Replica(i) => {
            let Some(r) = lock(slots).replicas.get(&i).cloned() else {
                return;
            };
            let spawner = core.spawner(r.proc);
            match op {
                ClientOp::Get { key, .. } => {
                    let k = key_name(key);
                    let (tx, rx) = oneshot();
                    let rep = r.replica.clone();
                    let kk = k.clone();
                    spawner.spawn(
                        "replica-get",
                        Box::pin(async move { tx.send(rep.get(kk.as_bytes()).await) }),
                    );
                    if let Some(Ok(v)) = rx.await {
                        let got = v.as_ref().map(utf8);
                        let res = shared.lock().model.read_no_phantom(&k, got.as_deref());
                        if let Err(e) = res {
                            shared.violation(format!("model (replica {i}): {e}"));
                        }
                    }
                }
                ClientOp::Scan { start, end, .. } => {
                    let (tx, rx) = oneshot();
                    let rep = r.replica.clone();
                    let (s, e) = (key_name(start), key_name(end));
                    spawner.spawn(
                        "replica-scan",
                        Box::pin(async move {
                            tx.send(rep.scan(s.as_bytes(), Some(e.as_bytes())).await)
                        }),
                    );
                    if let Some(Ok(rows)) = rx.await {
                        check_scan(
                            shared,
                            &rows,
                            start,
                            end.min(keys),
                            0,
                            false,
                            &format!("replica {i}"),
                        );
                    }
                }
                _ => {}
            }
        }
    }
}

/// Scans: sorted, no duplicates, in range; every key of the range checked
/// like a read (absent keys as `None`).
fn check_scan(
    shared: &Shared,
    rows: &[(Bytes, Bytes)],
    start: usize,
    end: usize,
    r_inv: Time,
    full_check: bool,
    who: &str,
) {
    let (lo, hi) = (key_name(start), key_name(end));
    let keys: Vec<String> = rows.iter().map(|(k, _)| utf8(k)).collect();
    if keys.windows(2).any(|w| w[0] >= w[1]) {
        shared.violation(format!(
            "scan ({who}): not sorted or has duplicates: {keys:?}"
        ));
    }
    if keys.iter().any(|k| *k < lo || *k >= hi) {
        shared.violation(format!("scan ({who}): key out of [{lo}, {hi}): {keys:?}"));
    }
    let found: BTreeMap<String, String> = rows.iter().map(|(k, v)| (utf8(k), utf8(v))).collect();
    for k in start..end {
        let name = key_name(k);
        let got = found.get(&name).map(String::as_str);
        let res = {
            let mut st = shared.lock();
            st.stats.reads_checked += 1;
            if full_check {
                st.model.read(&name, r_inv, got)
            } else {
                st.model.read_no_phantom(&name, got)
            }
        };
        if let Err(e) = res {
            shared.violation(format!("scan ({who}): {e}"));
        }
    }
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Outcome {
    pub violations: Vec<String>,
    pub trace_hash: u64,
    pub trace_len: u64,
    pub trace_tail: Vec<String>,
    /// The whole trace, if [`Config::keep_trace`].
    pub trace: Vec<String>,
    pub stats: Stats,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }
}

/// Hard cap on polls, so a livelock is a reported failure, not a hang.
const MAX_POLLS: u64 = 3_000_000;

pub fn run(cfg: &Config, wl: &Workload, print_trace: bool) -> Outcome {
    let mut w = World::new(cfg, print_trace);
    // Logging settings must not reach the trace (CLAUDE.md §5).
    let traced = Config {
        keep_trace: false,
        ..cfg.clone()
    };
    w.shared.trace(format!("config {traced:?}"));
    w.start_writer(false);
    w.start_compactor();
    for i in 0..cfg.replicas {
        w.start_replica(i);
    }
    // Clients start once the first writer had a moment to open.
    for (c, ops) in wl.clients.iter().enumerate() {
        w.start_client(c, ops.clone());
    }
    let mut events: VecDeque<(u64, Event)> =
        wl.events.iter().map(|(t, e)| (t * MS, e.clone())).collect();
    let mut delays: VecDeque<(u64, DelayRuleSpec)> =
        wl.delays.iter().map(|(t, d)| (t * MS, d.clone())).collect();
    let mut faults: VecDeque<(u64, Op, String, Fault)> = wl
        .faults
        .iter()
        .map(|(t, op, k, f)| (t * MS, *op, k.clone(), *f))
        .collect();
    let end = cfg.duration_ns;
    let mut polls = 0u64;
    loop {
        let now = w.shared.core.now();
        while delays.front().is_some_and(|(t, _)| *t <= now) {
            if let Some((_, d)) = delays.pop_front() {
                lock(&w.rules).push(DelayRule {
                    op: d.op,
                    key_prefix: d.key_prefix,
                    component: d.component,
                    instance: d.instance,
                    before: Duration::from_millis(d.before_ms),
                    after: Duration::from_millis(d.after_ms),
                });
            }
        }
        while faults.front().is_some_and(|(t, ..)| *t <= now) {
            if let Some((_, op, key, f)) = faults.pop_front() {
                w.shared.trace(format!("inject {f:?} on next {op:?} {key}"));
                w.shared.sim.inject(op, key, f);
            }
        }
        while events.front().is_some_and(|(t, _)| *t <= now) {
            if let Some((_, e)) = events.pop_front() {
                w.apply(&e);
            }
        }
        let due: Vec<ProcId> = w
            .resumes
            .iter()
            .filter(|(t, _)| *t <= now)
            .map(|(_, p)| *p)
            .collect();
        w.resumes.retain(|(t, _)| *t > now);
        for p in due {
            w.shared.trace(format!("resume proc {p}"));
            w.ex.resume(p);
        }
        if now >= end {
            break;
        }
        let next = [
            events.front().map(|(t, _)| *t),
            delays.front().map(|(t, _)| *t),
            faults.front().map(|(t, ..)| *t),
            w.resumes.iter().map(|(t, _)| *t).min(),
            Some(end),
        ]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(end);
        match w.ex.step(next) {
            Step::Polled => {
                polls += 1;
                if polls > MAX_POLLS {
                    w.shared
                        .violation(format!("liveness: more than {MAX_POLLS} polls"));
                    break;
                }
            }
            Step::Advanced(_) => {}
            Step::Idle => break,
        }
    }
    final_check(&mut w, polls);
    let st = w.shared.lock();
    let mut stats = st.stats;
    stats.polls = polls;
    Outcome {
        violations: st.violations.clone(),
        trace_hash: st.trace.hash,
        trace_len: st.trace.len,
        trace_tail: st.trace.tail.iter().cloned().collect(),
        trace: st.trace.keep.clone().unwrap_or_default(),
        stats,
    }
}

/// Heal everything, recover with a fresh writer, and check that every key
/// reads back consistently with the model; then that a fresh replica sees
/// exactly what the writer sees once everything is flushed.
fn final_check(w: &mut World, mut polls: u64) {
    w.shared.trace("final: healing".to_owned());
    w.shared.sim.set_faults(FaultConfig::NONE);
    *lock(&w.latency) = Latency::ZERO;
    for d in w.replica_disks.values() {
        d.set_faults(DiskFaultConfig::default());
    }
    w.writer_disk.set_faults(DiskFaultConfig::default());
    lock(&w.rules).clear();
    // Every process stops (clients, zombies, paused ones, replicas); in-flight
    // client ops stay "maybe".
    w.ex.kill_where(|p| p >= 1_000);
    w.zombie_proc = None;
    w.zombie_compactor_proc = None;
    let replicas: Vec<usize> = w.replica_procs.keys().copied().collect();
    for i in replicas {
        w.crash_replica(i);
    }
    w.crash_compactor();
    w.crash_writer();
    let live = w.next_proc;
    w.ex.kill_where(|p| p < live);
    lock(&w.slots).zombie = None;
    lock(&w.slots).writer = None;
    w.shared.lock().replicas.clear();
    w.resumes.clear();
    w.start_writer(false);

    let fin = Arc::new(Mutex::new(Final::default()));
    let deadline = w.shared.core.now() + 120 * SEC;
    let mut phase = 0;
    loop {
        if w.shared.core.now() > deadline {
            w.shared.violation(format!(
                "liveness: final recovery didn't finish (phase {phase})"
            ));
            return;
        }
        match phase {
            0 => {
                let writer = lock(&w.slots).writer.clone();
                if let Some(wi) = writer {
                    phase = 1;
                    let (shared, fin2, keys) = (w.shared.clone(), fin.clone(), w.cfg.keys);
                    let db = wi.db.clone();
                    let fsleep = w.shared.core.sleeper();
                    w.ex.spawn(wi.proc, async move {
                        let mut reads = Vec::new();
                        for k in 0..keys {
                            let t = shared.lock().model.tick();
                            reads.push((k, t, db.get(key_name(k).as_bytes()).await));
                        }
                        let t = shared.lock().model.tick();
                        let scan = db.scan(b"", None).await;
                        // Flush everything for the replica comparison.
                        let r = db.flush_wal().await;
                        shared.trace(format!("final: wal flush {r:?}"));
                        for _ in 0..100 {
                            let r = db.flush_memtable().await;
                            shared.trace(format!("final: memtable flush {r:?}"));
                            match r {
                                Ok(MemtableFlush::Nothing) => break,
                                Ok(MemtableFlush::Committed { .. }) => {}
                                Ok(MemtableFlush::AlreadyRunning) | Err(_) => {
                                    fsleep.sleep(Duration::from_millis(50)).await;
                                }
                            }
                        }
                        let mut f = lock(&fin2);
                        f.writer_reads = Some(reads);
                        f.writer_scan = Some((t, scan));
                    });
                }
            }
            1 => {
                if lock(&fin).writer_scan.is_some() {
                    phase = 2;
                    let (p, inst) = w.new_proc();
                    let env = w.env(
                        p,
                        Tag {
                            component: Component::Replica,
                            instance: inst,
                        },
                    );
                    let (fin2, keys) = (fin.clone(), w.cfg.keys);
                    w.ex.spawn(p, async move {
                        let opts = ReplicaOptions {
                            root: ROOT.to_owned(),
                            ..Default::default()
                        };
                        let out = match Replica::open(env, opts).await {
                            Ok(r) => {
                                let mut v = Vec::new();
                                for k in 0..keys {
                                    v.push(r.get(key_name(k).as_bytes()).await);
                                }
                                v
                            }
                            Err(e) => vec![Err(e)],
                        };
                        lock(&fin2).replica_reads = Some(out);
                    });
                }
            }
            _ => {
                if lock(&fin).replica_reads.is_some() {
                    break;
                }
            }
        }
        match w.ex.step(u64::MAX) {
            Step::Polled => {
                polls += 1;
                if polls > MAX_POLLS * 2 {
                    w.shared
                        .violation("liveness: final phase livelock".to_owned());
                    return;
                }
            }
            Step::Advanced(_) => {}
            Step::Idle => {
                if phase < 3 && lock(&fin).replica_reads.is_none() {
                    w.shared
                        .violation(format!("liveness: final phase stuck (phase {phase})"));
                    return;
                }
            }
        }
    }
    let f = std::mem::take(&mut *lock(&fin));
    let reads = f.writer_reads.unwrap_or_default();
    let mut writer_view = Vec::new();
    for (k, t, r) in reads {
        match r {
            Ok(v) => {
                let got = v.as_ref().map(utf8);
                let res = w.shared.lock().model.read(&key_name(k), t, got.as_deref());
                if let Err(e) = res {
                    w.shared
                        .violation(format!("final read after recovery: {e}"));
                }
                writer_view.push(got);
            }
            Err(e) => {
                w.shared.violation(format!(
                    "final read of {} failed with faults off: {e}",
                    key_name(k)
                ));
                writer_view.push(None);
            }
        }
    }
    if let Some((t, scan)) = f.writer_scan {
        match scan {
            Ok(rows) => {
                let keys = w.cfg.keys;
                check_scan(&w.shared, &rows, 0, keys, t, true, "final writer");
            }
            Err(e) => w
                .shared
                .violation(format!("final scan failed with faults off: {e}")),
        }
    }
    let replica: Vec<Option<String>> = f
        .replica_reads
        .unwrap_or_default()
        .into_iter()
        .map(|r| match r {
            Ok(v) => v.as_ref().map(utf8),
            Err(e) => Some(format!("<error: {e}>")),
        })
        .collect();
    if replica != writer_view {
        w.shared.violation(format!(
            "final: a fresh replica disagrees with the writer after a full flush: replica {replica:?}, writer {writer_view:?}"
        ));
    }
    w.shared.check_structure("final");
    let acked = w.shared.lock().model.acked_writes();
    w.shared
        .trace(format!("final: done; {acked} writes effectively acked"));
}

/// Formats a failure report: seed, config, violations, trace tail.
pub fn report(cfg: &Config, wl: &Workload, o: &Outcome) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "seed {:#x} FAILED", cfg.seed);
    let _ = writeln!(s, "config: {cfg:#?}");
    let _ = writeln!(
        s,
        "workload: {} clients, {} ops, {} events: {:?}",
        wl.clients.len(),
        wl.clients.iter().map(Vec::len).sum::<usize>(),
        wl.events.len(),
        wl.events
    );
    let _ = writeln!(s, "stats: {:?}", o.stats);
    for v in &o.violations {
        let _ = writeln!(s, "violation: {v}");
    }
    let _ = writeln!(
        s,
        "trace (last {} of {} events):",
        o.trace_tail.len(),
        o.trace_len
    );
    for l in &o.trace_tail {
        let _ = writeln!(s, "  {l}");
    }
    s
}

/// Shrinks a failing workload: drops events and client ops while the run
/// still fails (any violation). Deterministic: same input, same result.
pub fn shrink(cfg: &Config, wl: &Workload, max_runs: usize) -> (Workload, Outcome) {
    let mut best = wl.clone();
    let mut out = run(cfg, &best, false);
    if out.passed() {
        return (best, out);
    }
    let mut runs = 1;
    let fails = |w: &Workload, runs: &mut usize| -> Option<Outcome> {
        *runs += 1;
        let o = run(cfg, w, false);
        (!o.passed()).then_some(o)
    };
    // Events, one at a time (from the end: later events depend on earlier).
    let mut i = best.events.len();
    while i > 0 && runs < max_runs {
        i -= 1;
        let mut cand = best.clone();
        cand.events.remove(i);
        if let Some(o) = fails(&cand, &mut runs) {
            best = cand;
            out = o;
        }
    }
    // Whole clients, then halves and single ops of each client.
    let mut c = best.clients.len();
    while c > 0 && runs < max_runs {
        c -= 1;
        let mut cand = best.clone();
        cand.clients[c].clear();
        if let Some(o) = fails(&cand, &mut runs) {
            best = cand;
            out = o;
        }
    }
    for c in 0..best.clients.len() {
        let mut chunk = best.clients[c].len().div_ceil(2).max(1);
        while chunk >= 1 && runs < max_runs {
            let mut start = 0;
            while start < best.clients[c].len() && runs < max_runs {
                let mut cand = best.clone();
                let end = (start + chunk).min(cand.clients[c].len());
                cand.clients[c].drain(start..end);
                if let Some(o) = fails(&cand, &mut runs) {
                    best = cand;
                    out = o;
                } else {
                    start += chunk;
                }
            }
            if chunk == 1 {
                break;
            }
            chunk /= 2;
        }
    }
    (best, out)
}
