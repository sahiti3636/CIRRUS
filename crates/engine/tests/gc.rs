//! Garbage collection (CLAUDE.md §4.9, docs/design.md §10).
//!
//! Every test has one **store clock** (the `SimObjectStore`'s, which sets
//! `LastModified`) and a separate clock per process, so GC's decisions can
//! be shown to depend on the store's clock only.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use cirrus_engine::db::sst_key;
use cirrus_engine::gc::{FENCE_OBJECT_BYTES, clock_probe_key};
use cirrus_engine::manifest::{manifest_key, parse_manifest_version};
use cirrus_engine::wal::{WalOptions, parse_wal_id};
use cirrus_engine::{
    Compaction, CompactionPolicy, Compactor, CompactorOptions, Db, DbOptions, Env, Error, Gc,
    GcOptions, GcReport, Replica, ReplicaOptions, RetryPolicy,
};
use cirrus_format::Manifest;
use cirrus_runtime::{BoxFuture, Clock, ManualClock, SeededRng, Tail, Timestamp, block_on};
use cirrus_storage::{
    GetResult, ObjectMeta, ObjectStore, Op, PutMode, PutResult, SimObjectStore, StoreError,
};
use common::{GatedStore, NoSleep, When, poll};
use proptest::prelude::*;

const ROOT: &str = "db/";
const GRACE: Duration = Duration::from_secs(600);
const DAY: Duration = Duration::from_secs(86_400);
/// Store and process clocks start here, so a process clock can lag by a day.
const T0: u64 = 10 * 86_400_000;

struct World {
    store_clock: Arc<ManualClock>,
    sim: Arc<SimObjectStore>,
    store: Arc<GatedStore>,
    seed: std::cell::Cell<u64>,
}

fn world() -> World {
    let store_clock = Arc::new(ManualClock::new(Timestamp::from_millis(T0)));
    let sim = Arc::new(SimObjectStore::new(
        store_clock.clone(),
        Arc::new(SeededRng::new(7)),
    ));
    World {
        store_clock,
        store: GatedStore::new(sim.clone()),
        sim,
        seed: std::cell::Cell::new(100),
    }
}

/// A process: its own clock (`T0` + `skew_ms`) and its own randomness.
fn process(w: &World, store: Arc<dyn ObjectStore>, skew_ms: i64) -> (Env, Arc<ManualClock>) {
    let seed = w.seed.get();
    w.seed.set(seed + 1);
    let start = T0.checked_add_signed(skew_ms).expect("skew within range");
    let clock = Arc::new(ManualClock::new(Timestamp::from_millis(start)));
    let env = Env {
        store,
        clock: clock.clone(),
        rng: Arc::new(SeededRng::new(seed)),
        sleep: Arc::new(NoSleep),
    };
    (env, clock)
}

fn no_backoff() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 4,
        backoff: Duration::ZERO,
    }
}

fn db_opts() -> DbOptions {
    DbOptions {
        root: ROOT.to_owned(),
        // Every write flushes its own WAL batch, so `put` completes in place.
        wal: WalOptions {
            flush_bytes: 1,
            retry_backoff: Duration::ZERO,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn open_db(w: &World) -> (Db, Arc<ManualClock>) {
    let (env, clock) = process(w, w.store.clone(), 0);
    (block_on(Db::open(env, db_opts())).expect("open").0, clock)
}

fn open_compactor(w: &World, l0_trigger: usize) -> (Compactor, Arc<ManualClock>) {
    let (env, clock) = process(w, w.store.clone(), 0);
    let o = CompactorOptions {
        root: ROOT.to_owned(),
        policy: CompactionPolicy {
            l0_trigger,
            ..Default::default()
        },
        retry: no_backoff(),
        ..Default::default()
    };
    (block_on(Compactor::open(env, o)).expect("open"), clock)
}

fn gc_with(w: &World, store: Arc<dyn ObjectStore>, retention: u64, skew_ms: i64) -> Gc {
    let (env, _) = process(w, store, skew_ms);
    Gc::new(
        env,
        GcOptions {
            root: ROOT.to_owned(),
            grace_period: GRACE,
            manifest_retention: retention,
            retry: no_backoff(),
            ..Default::default()
        },
    )
}

fn gc(w: &World, retention: u64) -> Gc {
    gc_with(w, w.store.clone(), retention, 0)
}

fn run(g: &Gc) -> GcReport {
    block_on(g.run()).expect("gc run")
}

fn open_replica(w: &World) -> Replica {
    let (env, _) = process(w, w.store.clone(), 0);
    let o = ReplicaOptions {
        root: ROOT.to_owned(),
        retry: no_backoff(),
        ..Default::default()
    };
    block_on(Replica::open(env, o)).expect("replica open")
}

/// A replica with no block cache: every read goes to the store, so a
/// deleted SST can't hide behind cached blocks.
fn open_uncached_replica(w: &World) -> Replica {
    let (env, _) = process(w, w.store.clone(), 0);
    let o = ReplicaOptions {
        root: ROOT.to_owned(),
        retry: no_backoff(),
        block_cache: Some(Arc::new(cirrus_cache::BlockCache::memory_only(0))),
        ..Default::default()
    };
    block_on(Replica::open(env, o)).expect("replica open")
}

fn put(db: &Db, k: &str, v: &str) {
    block_on(db.put(k.to_owned(), v.to_owned())).expect("put");
}

fn del(db: &Db, k: &str) {
    block_on(db.delete(k.to_owned())).expect("delete");
}

fn flush(db: &Db) {
    block_on(db.flush_memtable()).expect("flush");
}

fn compact(c: &Compactor) -> Compaction {
    block_on(c.compact()).expect("compact")
}

fn get(db: &Db, k: &str) -> Option<String> {
    block_on(db.get(k.as_bytes()))
        .expect("get")
        .map(|v| String::from_utf8(v.to_vec()).expect("utf8"))
}

fn rget(r: &Replica, k: &str) -> Result<Option<String>, Error> {
    block_on(r.get(k.as_bytes())).map(|v| v.map(|v| String::from_utf8(v.to_vec()).expect("utf8")))
}

fn keys(w: &World, prefix: &str) -> Vec<String> {
    let p = format!("{ROOT}{prefix}");
    w.sim
        .keys()
        .into_iter()
        .filter(|k| k.starts_with(&p))
        .collect()
}

fn exists(w: &World, key: &str) -> bool {
    w.sim.peek(key).is_some()
}

fn manifest_versions(w: &World) -> Vec<u64> {
    let mut v: Vec<u64> = keys(w, "manifest/")
        .iter()
        .filter_map(|k| parse_manifest_version(ROOT, k))
        .collect();
    v.sort_unstable();
    v
}

fn latest(w: &World) -> u64 {
    manifest_versions(w).last().copied().unwrap_or(0)
}

fn manifest_at(w: &World, version: u64) -> Manifest {
    let (bytes, _) = w.sim.peek(&manifest_key(ROOT, version)).expect("manifest");
    Manifest::decode(&bytes).expect("decode").1
}

fn sst_keys_of(m: &Manifest) -> BTreeSet<String> {
    m.all_ssts().map(|s| sst_key(ROOT, s.id)).collect()
}

/// WAL ids present, with whether each is a fencing object.
fn wals(w: &World) -> BTreeMap<u64, bool> {
    keys(w, "wal/")
        .iter()
        .filter_map(|k| {
            let size = w.sim.peek(k)?.1.size;
            Some((parse_wal_id(ROOT, k)?, size == FENCE_OBJECT_BYTES))
        })
        .collect()
}

/// Records `f` as the state of every manifest version not seen before.
fn record(
    at: &mut BTreeMap<u64, BTreeMap<String, String>>,
    f: &BTreeMap<String, String>,
    w: &World,
) {
    for v in 0..=latest(w) {
        at.entry(v).or_insert_with(|| f.clone());
    }
}

fn advance_store(w: &World, d: Duration) {
    w.store_clock.advance(d);
}

/// Every SST the newest `retention` manifests reference exists.
fn assert_retained_references_exist(w: &World, retention: u64) {
    let latest = latest(w);
    for v in manifest_versions(w) {
        if v + retention > latest {
            for key in sst_keys_of(&manifest_at(w, v)) {
                assert!(exists(w, &key), "manifest {v} references deleted {key}");
            }
        }
    }
}

/// Uploads an SST and crashes the flush right before its manifest commit:
/// the SST is an orphan. Returns its key.
fn crash_flush_before_commit(w: &World, db: &Db) -> String {
    let before: BTreeSet<String> = keys(w, "sst/").into_iter().collect();
    let gate = w
        .store
        .hold(Op::Put, manifest_key(ROOT, latest(w) + 1), When::Before);
    {
        let mut f = pin!(db.flush_memtable());
        assert!(poll(f.as_mut()).is_pending());
        assert!(gate.hit(), "the flush reached its commit");
    } // dropped: the process "crashed" here
    gate.release();
    let new: Vec<String> = keys(w, "sst/")
        .into_iter()
        .filter(|k| !before.contains(k))
        .collect();
    assert_eq!(new.len(), 1);
    new.into_iter().next().expect("one orphan")
}

// --- The required tests -------------------------------------------------

#[test]
fn gc_never_deletes_a_referenced_object() {
    for retention in [1, 2, 5] {
        let w = world();
        let (db, _) = open_db(&w);
        let (c, _) = open_compactor(&w, 2);
        let g = gc(&w, retention);
        let mut model = BTreeMap::new();
        for round in 0..12 {
            for k in 0..3 {
                let v = format!("v{round}-{k}");
                put(&db, &format!("k{k}"), &v);
                model.insert(format!("k{k}"), v);
            }
            flush(&db);
            if round % 3 == 2 {
                compact(&c);
            }
            // Everything is far older than the grace period every time.
            advance_store(&w, 2 * GRACE);
            let before = manifest_versions(&w);
            let r = run(&g);
            assert_retained_references_exist(&w, retention);
            // Every protected version that existed is still there.
            let after = manifest_versions(&w);
            for v in before.iter().filter(|v| **v >= r.protected_from) {
                assert!(after.contains(v), "protected manifest {v} deleted: {r:?}");
            }
            assert!(
                r.deleted_manifests.iter().all(|v| *v < r.protected_from),
                "{r:?}"
            );
            if retention > 1 && r.latest_manifest > retention {
                assert_eq!(r.protected_from, r.latest_manifest + 1 - retention, "{r:?}");
            }
            // And the newest manifest still reads back the model.
            let rep = open_replica(&w);
            for (k, v) in &model {
                assert_eq!(rget(&rep, k).expect("read").as_ref(), Some(v), "{r:?}");
            }
        }
        // GC did collect something: inputs of the compactions, old WALs and
        // old manifests.
        // At most the retained versions plus GC's own fencing commit.
        assert!(
            manifest_versions(&w).len() <= retention as usize + 1,
            "{:?}",
            manifest_versions(&w)
        );
        assert!(wals(&w).values().all(|fence| *fence), "{:?}", wals(&w));
    }
}

/// B-11: a replica on an old manifest still reads the SSTs a compaction
/// dropped, even when those SSTs are much older than the grace period and
/// the manifests that referenced them are out of the retention window. They
/// go only once the manifest that dropped them is older than the grace period.
#[test]
fn gc_keeps_objects_a_reader_on_an_old_manifest_needs_within_grace() {
    let w = world();
    let (db, _) = open_db(&w);
    let (c, _) = open_compactor(&w, 2);
    put(&db, "a", "1");
    flush(&db);
    put(&db, "b", "2");
    flush(&db);
    let replica = open_replica(&w);
    let inputs = sst_keys_of(&replica.manifest());
    assert_eq!(inputs.len(), 2);
    // The inputs are an hour old by the store's clock...
    advance_store(&w, Duration::from_secs(3600));
    assert!(matches!(compact(&c), Compaction::Committed { .. }));
    // ...and a burst of flushes pushes the replica's manifest far out of a
    // one-version retention window.
    for i in 0..5 {
        put(&db, "x", &i.to_string());
        flush(&db);
    }
    let g = gc(&w, 1);
    // Within the grace period after the compaction: inputs kept.
    advance_store(&w, GRACE - Duration::from_secs(5));
    let r = run(&g);
    assert!(r.deleted_ssts.is_empty(), "{r:?}");
    for k in &inputs {
        assert!(exists(&w, k), "{k}");
    }
    assert_eq!(
        rget(&replica, "a").expect("old manifest reads").as_deref(),
        Some("1")
    );
    assert_eq!(
        rget(&replica, "b").expect("old manifest reads").as_deref(),
        Some("2")
    );

    // Past the grace period (+1 s margin) after the compaction: collected.
    advance_store(&w, Duration::from_secs(7));
    let r = run(&g);
    let deleted: BTreeSet<String> = r.deleted_ssts.iter().cloned().collect();
    assert!(inputs.is_subset(&deleted), "{r:?}");
    // A replica that never refreshed in that time may get errors (here its
    // block cache still has the blocks it read, so it may also get the right
    // value), never wrong data; one refresh fixes it.
    for (k, v) in [("a", "1"), ("b", "2")] {
        if let Ok(got) = rget(&replica, k) {
            assert_eq!(got.as_deref(), Some(v));
        }
    }
    block_on(replica.refresh()).expect("refresh");
    assert_eq!(rget(&replica, "a").expect("read").as_deref(), Some("1"));
}

/// One run with GC's own clock a day ahead or a day behind the store's
/// gives the same result: only the store's clock counts.
#[test]
fn gc_respects_store_clock_not_process_clock() {
    let outcome = |skew_ms: i64, store_age: Duration| {
        let w = world();
        let (db, _) = open_db(&w);
        put(&db, "a", "1");
        let orphan = crash_flush_before_commit(&w, &db);
        advance_store(&w, store_age);
        let g = gc_with(&w, w.store.clone(), 1, skew_ms);
        let r = run(&g);
        (exists(&w, &orphan), r.deleted_ssts.len(), r.store_now)
    };
    let day = i64::try_from(DAY.as_millis()).expect("fits");
    for skew in [day, -day, 0] {
        // Younger than grace by the store's clock: kept, even with GC's
        // clock a day ahead.
        let young = outcome(skew, GRACE);
        assert_eq!((young.0, young.1), (true, 0), "skew {skew}");
        // Older by the store's clock: deleted, even with GC's clock a day
        // behind.
        let old = outcome(skew, GRACE + Duration::from_secs(2));
        assert_eq!((old.0, old.1), (false, 1), "skew {skew}");
        // store_now is the store's time, whatever GC's clock says.
        assert_eq!(
            old.2,
            Timestamp::from_millis(T0 + (GRACE.as_millis() as u64) + 2_000)
        );
    }
}

/// `LastModified` is whole seconds. An object is deleted only when the
/// observed age exceeds grace + 1 s: exactly grace + 1 s is not enough,
/// and the case the margin exists for (true age below grace, observed age
/// above it) is kept.
#[test]
fn gc_rounding_margin() {
    let grace_frac = Duration::from_millis(600_500);
    let case = |obj_at_ms: u64, probe_at_ms: u64, grace: Duration| -> bool {
        let w = world();
        let (db, _) = open_db(&w);
        put(&db, "a", "1");
        w.store_clock
            .advance_to(Timestamp::from_millis(T0 + obj_at_ms));
        let orphan = crash_flush_before_commit(&w, &db);
        w.store_clock
            .advance_to(Timestamp::from_millis(T0 + probe_at_ms));
        let (env, _) = process(&w, w.store.clone(), 0);
        let g = Gc::new(
            env,
            GcOptions {
                root: ROOT.to_owned(),
                grace_period: grace,
                manifest_retention: 1,
                retry: no_backoff(),
                ..Default::default()
            },
        );
        run(&g);
        !exists(&w, &orphan)
    };
    let g = GRACE.as_millis() as u64;
    // Observed age exactly grace + 1 s: kept. One more second: deleted.
    assert!(!case(1_000, 1_000 + g + 1_000, GRACE));
    assert!(case(1_000, 1_000 + g + 2_000, GRACE));
    // True age 600.01 s < grace 600.5 s, but truncation shows 601 s > 600.5 s.
    // Without the margin this would be deleted.
    assert!(!case(990, 601_000, grace_frac));
    // The margin costs at most 2 s: true age grace + 2 s is always deleted.
    assert!(case(990, 990 + 600_500 + 2_000, grace_frac));
}

#[test]
fn gc_deletes_orphan_sst_from_crashed_flush_after_grace() {
    let w = world();
    let (db, _) = open_db(&w);
    put(&db, "a", "1");
    let orphan = crash_flush_before_commit(&w, &db);
    drop(db);
    let g = gc(&w, 1);
    advance_store(&w, GRACE);
    let r = run(&g);
    assert!(
        exists(&w, &orphan),
        "within grace (+1 s margin): kept; {r:?}"
    );
    advance_store(&w, Duration::from_secs(2));
    let r = run(&g);
    assert_eq!(r.deleted_ssts, vec![orphan.clone()]);
    assert!(!exists(&w, &orphan));
    assert!(
        r.fenced_at.is_some(),
        "deleting SSTs requires the fencing commit"
    );
    // The write itself was never lost: it's in the WAL, which GC kept
    // (its id is above replay_after_wal_id).
    let (db, _) = open_db(&w);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
}

#[test]
fn gc_deletes_orphan_compaction_outputs_after_grace() {
    let w = world();
    let (db, _) = open_db(&w);
    let (c, _) = open_compactor(&w, 2);
    for (k, v) in [("a", "1"), ("b", "2")] {
        put(&db, k, v);
        flush(&db);
    }
    let inputs = sst_keys_of(&db.manifest());
    let before: BTreeSet<String> = keys(&w, "sst/").into_iter().collect();
    let gate = w
        .store
        .hold(Op::Put, manifest_key(ROOT, latest(&w) + 1), When::Before);
    {
        let mut job = pin!(c.compact());
        assert!(poll(job.as_mut()).is_pending());
        assert!(gate.hit());
    } // the compactor crashed right before committing
    gate.release();
    let outputs: Vec<String> = keys(&w, "sst/")
        .into_iter()
        .filter(|k| !before.contains(k))
        .collect();
    assert!(!outputs.is_empty());

    let g = gc(&w, 1);
    advance_store(&w, GRACE + Duration::from_secs(2));
    let r = run(&g);
    let deleted: BTreeSet<String> = r.deleted_ssts.iter().cloned().collect();
    assert_eq!(deleted, outputs.iter().cloned().collect(), "{r:?}");
    for k in &inputs {
        assert!(exists(&w, k), "inputs are still referenced: {k}");
    }
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    // A new compactor redoes the job.
    let (c2, _) = open_compactor(&w, 2);
    assert!(matches!(compact(&c2), Compaction::Committed { .. }));
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

/// The newest manifest and every fencing WAL object survive any number of
/// runs, however old; a zombie writer stays fenced.
#[test]
fn gc_never_deletes_latest_manifest_or_fencing_wal() {
    let w = world();
    let (zombie, _) = open_db(&w);
    put(&zombie, "z", "1");
    let mut db = zombie;
    let mut writers = Vec::new();
    for i in 0..3 {
        let (next, _) = open_db(&w); // takeover: one more fencing object
        put(&next, "k", &i.to_string());
        flush(&next);
        writers.push(std::mem::replace(&mut db, next));
    }
    let fences: Vec<u64> = wals(&w)
        .into_iter()
        .filter(|(_, f)| *f)
        .map(|(id, _)| id)
        .collect();
    assert_eq!(fences.len(), 4, "one per writer open");
    let newest = latest(&w);
    assert!(
        db.manifest().replay_after_wal_id > fences[3],
        "fences are below replay_after"
    );

    let g = gc(&w, 1);
    for _ in 0..3 {
        advance_store(&w, 10 * GRACE);
        run(&g);
        assert!(exists(&w, &manifest_key(ROOT, latest(&w))));
        let left = wals(&w);
        for f in &fences {
            assert_eq!(left.get(f), Some(&true), "fence {f} kept");
        }
        // Every non-fencing WAL object at or below replay_after is gone.
        let replay_after = manifest_at(&w, latest(&w)).replay_after_wal_id;
        assert!(
            left.iter().all(|(id, fence)| *fence || *id > replay_after),
            "{left:?}"
        );
    }
    assert!(latest(&w) >= newest);
    assert_eq!(
        manifest_versions(&w),
        vec![latest(&w)],
        "only the newest is left"
    );
    // The first writer, paused through all of that, is still fenced.
    let r = block_on(writers[0].put("z", "2"));
    assert!(matches!(r, Err(Error::Fenced { .. })), "{r:?}");
    assert_eq!(get(&db, "k").as_deref(), Some("2"));
}

/// A store that "crashes" GC at its `n`-th delete: that delete never
/// completes (the future is dropped), and nothing after it happens.
struct CrashAtDelete {
    inner: Arc<dyn ObjectStore>,
    n: u64,
    seen: AtomicU64,
}

impl ObjectStore for CrashAtDelete {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        self.inner.put(key, data, mode)
    }
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        self.inner.get(key)
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        self.inner.get_range(key, offset, len)
    }
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        self.inner.get_suffix(key, len)
    }
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        self.inner.head(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        self.inner.list(prefix, start_after)
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        if self.seen.fetch_add(1, Ordering::SeqCst) == self.n {
            Box::pin(std::future::pending())
        } else {
            self.inner.delete(key)
        }
    }
}

/// A GC run that crashes before any delete, and before each of its
/// deletes in turn, leaves a consistent database, and the next run
/// finishes the job.
#[test]
fn a_crash_in_the_middle_of_a_gc_run_is_finished_by_the_next() {
    // A database with garbage of every kind: an orphan, compaction inputs,
    // old WAL objects and old manifests.
    let build = || {
        let w = world();
        let (db, _) = open_db(&w);
        let (c, _) = open_compactor(&w, 2);
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
            put(&db, k, v);
            flush(&db);
        }
        compact(&c);
        put(&db, "d", "4");
        crash_flush_before_commit(&w, &db);
        drop(db);
        advance_store(&w, 2 * GRACE);
        w
    };
    let total = {
        let w = build();
        let r = run(&gc(&w, 1));
        (r.deleted_ssts.len() + r.deleted_wals.len() + r.deleted_manifests.len()) as u64
    };
    assert!(total >= 6, "every kind of garbage is there: {total}");
    let reference = {
        let w = build();
        run(&gc(&w, 1));
        let mut k = w.sim.keys();
        k.retain(|k| !k.starts_with(&format!("{ROOT}manifest/")) && *k != clock_probe_key(ROOT));
        k
    };
    for n in 0..total {
        let w = build();
        let crashing = Arc::new(CrashAtDelete {
            inner: w.store.clone(),
            n,
            seen: AtomicU64::new(0),
        });
        let g = gc_with(&w, crashing, 1, 0);
        {
            let mut f = pin!(g.run());
            assert!(poll(f.as_mut()).is_pending(), "crash at delete {n}");
        }
        // Consistent: the newest manifest's SSTs all exist and read back.
        assert_retained_references_exist(&w, 1);
        let rep = open_replica(&w);
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
            assert_eq!(
                rget(&rep, k).expect("read").as_deref(),
                Some(v),
                "crash at {n}"
            );
        }
        // The next run finishes: the same objects are left as after a run
        // that never crashed (manifest versions aside: each run may fence).
        run(&gc(&w, 1));
        let mut k = w.sim.keys();
        k.retain(|k| !k.starts_with(&format!("{ROOT}manifest/")) && *k != clock_probe_key(ROOT));
        assert_eq!(k, reference, "after a crash at delete {n}");
        let (db, _) = open_db(&w);
        assert_eq!(
            get(&db, "d").as_deref(),
            Some("4"),
            "the WAL kept the orphan's data"
        );
    }
}

// --- The protocol pieces GC relies on (docs/design.md §10.3–10.4) ---------

/// §10.4: a flush whose commit is held past its deadline loses to GC's
/// fencing commit and is then stopped by the deadline, so the latest
/// manifest never references the SST GC deleted. The next flush uploads
/// again.
#[test]
fn a_late_flush_commit_never_references_an_sst_gc_deleted() {
    let w = world();
    let (db, db_clock) = open_db(&w);
    put(&db, "a", "1");
    let target = manifest_key(ROOT, latest(&w) + 1);
    let gate = w.store.hold(Op::Put, target, When::Before);
    let mut f = Box::pin(db.flush_memtable());
    assert!(poll(f.as_mut()).is_pending());
    assert!(
        gate.hit(),
        "the flush uploaded its SST and is about to commit"
    );
    let sst = keys(&w, "sst/").pop().expect("uploaded");

    // The flush stalls for longer than the grace period.
    advance_store(&w, GRACE + Duration::from_secs(2));
    db_clock.advance(GRACE + Duration::from_secs(2));
    let r = run(&gc(&w, 1));
    assert_eq!(r.deleted_ssts, vec![sst.clone()], "{r:?}");
    let fence = r.fenced_at.expect("fenced");

    gate.release();
    let res = poll(f.as_mut());
    assert!(
        matches!(
            res,
            std::task::Poll::Ready(Err(Error::CommitDeadline { .. }))
        ),
        "{res:?}"
    );
    drop(f);
    assert_eq!(
        latest(&w),
        fence,
        "nothing was committed on top of GC's fence"
    );
    assert!(!sst_keys_of(&manifest_at(&w, fence)).contains(&sst));

    // The next flush uploads a new SST and commits it.
    flush(&db);
    let m = manifest_at(&w, latest(&w));
    assert_eq!(m.l0.len(), 1);
    for k in sst_keys_of(&m) {
        assert!(exists(&w, &k));
    }
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    drop(db);
    let (db, _) = open_db(&w);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
}

/// §10.4: a flush retried after an unknown outcome re-uploads instead of
/// recommitting an SST older than its deadline.
#[test]
fn a_flush_retry_past_its_deadline_uploads_a_new_sst() {
    let w = world();
    let (db, db_clock) = open_db(&w);
    put(&db, "a", "1");
    let target = manifest_key(ROOT, latest(&w) + 1);
    // Db retries 8 times (WalOptions default): fail every attempt.
    for _ in 0..8 {
        w.sim
            .inject(Op::Put, target.clone(), cirrus_storage::Fault::Unavailable);
    }
    assert!(
        block_on(db.flush_memtable()).is_err(),
        "commit outcome unknown"
    );
    let first = keys(&w, "sst/");
    assert_eq!(first.len(), 1);

    db_clock.advance(cirrus_engine::DEFAULT_COMMIT_DEADLINE + Duration::from_secs(1));
    flush(&db);
    let ssts = sst_keys_of(&manifest_at(&w, latest(&w)));
    assert_eq!(ssts.len(), 1);
    assert!(
        !ssts.contains(&first[0]),
        "the expired upload was not reused"
    );
    assert_eq!(
        keys(&w, "sst/").len(),
        2,
        "the expired one is an orphan for GC"
    );
}

/// §10.4: a compaction retried after an unknown outcome, past its deadline,
/// is re-planned with new outputs.
#[test]
fn a_compaction_retry_past_its_deadline_is_replanned() {
    let w = world();
    let (db, _) = open_db(&w);
    let (c, c_clock) = open_compactor(&w, 2);
    for (k, v) in [("a", "1"), ("b", "2")] {
        put(&db, k, v);
        flush(&db);
    }
    let target = manifest_key(ROOT, latest(&w) + 1);
    for _ in 0..4 {
        w.sim
            .inject(Op::Put, target.clone(), cirrus_storage::Fault::Unavailable);
    }
    let before: BTreeSet<String> = keys(&w, "sst/").into_iter().collect();
    assert!(block_on(c.compact()).is_err(), "commit outcome unknown");
    let first: BTreeSet<String> = keys(&w, "sst/")
        .into_iter()
        .filter(|k| !before.contains(k))
        .collect();
    assert_eq!(first.len(), 1);

    c_clock.advance(cirrus_engine::DEFAULT_COMMIT_DEADLINE + Duration::from_secs(1));
    assert!(matches!(
        compact(&c),
        Compaction::Committed { job_id: 1, .. }
    ));
    let m = manifest_at(&w, latest(&w));
    assert!(
        sst_keys_of(&m).is_disjoint(&first),
        "new outputs, not the expired ones"
    );
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
}

/// §10.3: a writer whose base manifest GC deleted can "create" its next
/// version (GC deleted that too), but the commit notices its base is gone,
/// rebases, and lands its flush on the real newest manifest. Without that
/// check the flush would vanish into an old version nobody reads, and WAL
/// GC would later lose the write.
#[test]
fn a_commit_on_a_base_gc_deleted_rebases_instead_of_reviving_an_old_version() {
    let w = world();
    let (db, _) = open_db(&w);
    let base = db.manifest().version;
    // Other processes move the manifest on: each compactor open commits.
    for _ in 0..4 {
        open_compactor(&w, 2);
    }
    advance_store(&w, 2 * GRACE);
    let r = run(&gc(&w, 1));
    assert!(
        r.deleted_manifests.contains(&base) && r.deleted_manifests.contains(&(base + 1)),
        "{r:?}"
    );

    put(&db, "a", "1");
    flush(&db);
    let newest = latest(&w);
    assert!(newest > base + 4, "the flush landed on top");
    let m = manifest_at(&w, newest);
    assert_eq!(m.l0.len(), 1, "the newest manifest has the flush");
    assert_eq!(db.manifest().version, newest);
    // The revived old version is ignored, and collected later.
    assert!(exists(&w, &manifest_key(ROOT, base + 1)));
    advance_store(&w, 2 * GRACE);
    run(&gc(&w, 1));
    assert!(!exists(&w, &manifest_key(ROOT, base + 1)));
    drop(db);
    let (db, _) = open_db(&w);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
}

/// A GC whose fencing commit loses to a newer manifest deletes no SSTs.
#[test]
fn gc_skips_sst_deletion_when_the_manifest_moves_during_the_run() {
    let w = world();
    let (crashed, _) = open_db(&w);
    put(&crashed, "a", "1");
    let orphan = crash_flush_before_commit(&w, &crashed);
    // A new writer: the crashed one's retry would commit the orphan itself.
    drop(crashed);
    let (db, _) = open_db(&w);
    advance_store(&w, 2 * GRACE);
    // GC's fencing commit targets latest + 1; the writer gets there first.
    let target = manifest_key(ROOT, latest(&w) + 1);
    let gate = w.store.hold(Op::Put, target, When::Before);
    let g = gc(&w, 1);
    let mut f = pin!(g.run());
    assert!(poll(f.as_mut()).is_pending());
    assert!(gate.hit());
    put(&db, "b", "2");
    flush(&db); // commits latest + 1 (the gate was GC's)
    gate.release();
    let r = match poll(f.as_mut()) {
        std::task::Poll::Ready(r) => r.expect("run"),
        std::task::Poll::Pending => panic!("gc run still pending"),
    };
    assert!(
        r.raced && r.fenced_at.is_none() && r.deleted_ssts.is_empty(),
        "{r:?}"
    );
    assert!(exists(&w, &orphan));
    // The next run collects it.
    let r = run(&g);
    assert_eq!(r.deleted_ssts, vec![orphan]);
}

#[test]
fn gc_on_an_empty_store_does_nothing() {
    let w = world();
    let r = run(&gc(&w, 1));
    assert_eq!(r.latest_manifest, 0);
    assert_eq!(
        w.sim.keys(),
        vec![clock_probe_key(ROOT)],
        "only the probe was written"
    );
}

// --- Property test ------------------------------------------------------

#[derive(Clone, Debug)]
enum Step {
    Put(u8),
    Delete(u8),
    Flush,
    Compact,
    CrashFlush(u8),
    Reopen,
    Advance(u16),
    Gc,
    ReplicaRefresh,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0u8..5).prop_map(Step::Put),
        1 => (0u8..5).prop_map(Step::Delete),
        3 => Just(Step::Flush),
        2 => Just(Step::Compact),
        1 => (0u8..5).prop_map(Step::CrashFlush),
        1 => Just(Step::Reopen),
        3 => (1u16..1500).prop_map(Step::Advance),
        3 => Just(Step::Gc),
        2 => Just(Step::ReplicaRefresh),
    ]
}

proptest! {
    /// Random writes, flushes, crashed flushes, compactions, writer
    /// takeovers, store-clock jumps, GC runs and replica refreshes. After
    /// every step:
    /// - every SST a retained manifest references exists;
    /// - every fencing WAL object ever written still exists;
    /// - a replica that refreshed within the grace period reads exactly the
    ///   state of the manifest it holds;
    /// - at the end, a new writer recovers every acknowledged write (GC
    ///   never deleted a WAL object replay still needed).
    #[test]
    fn gc_never_loses_data_or_breaks_a_reader_within_grace(
        retention in 1u64..4,
        steps in proptest::collection::vec(step(), 1..40),
    ) {
        let w = world();
        let (mut db, _) = open_db(&w);
        let (c, _) = open_compactor(&w, 2);
        let g = gc(&w, retention);
        let replica = open_uncached_replica(&w);
        let mut model: BTreeMap<String, String> = BTreeMap::new();
        // State as of each manifest version a replica may hold.
        let mut at: BTreeMap<u64, BTreeMap<String, String>> = BTreeMap::new();
        let mut flushed = BTreeMap::new();
        let mut last_refresh = w.store_clock.now();
        let mut fences = BTreeSet::new();
        record(&mut at, &flushed, &w);
        for (n, s) in steps.iter().enumerate() {
            match s {
                Step::Put(i) => {
                    let (k, v) = (format!("k{i}"), format!("v{n}"));
                    put(&db, &k, &v);
                    model.insert(k, v);
                }
                Step::Delete(i) => {
                    let k = format!("k{i}");
                    del(&db, &k);
                    model.remove(&k);
                }
                Step::Flush => {
                    flush(&db);
                    flushed = model.clone();
                }
                Step::CrashFlush(i) => {
                    let (k, v) = (format!("k{i}"), format!("c{n}"));
                    put(&db, &k, &v);
                    model.insert(k, v);
                    crash_flush_before_commit(&w, &db);
                    // The crashed process is gone; a new writer recovers.
                    let (next, _) = open_db(&w);
                    db = next;
                }
                Step::Reopen => {
                    let (next, _) = open_db(&w);
                    db = next;
                }
                Step::Compact => {
                    compact(&c);
                }
                Step::Advance(secs) => {
                    advance_store(&w, Duration::from_secs(u64::from(*secs)));
                }
                Step::Gc => {
                    run(&g);
                }
                Step::ReplicaRefresh => {
                    block_on(replica.refresh()).expect("refresh");
                    last_refresh = w.store_clock.now();
                }
            }
            record(&mut at, &flushed, &w);
            fences.extend(wals(&w).into_iter().filter(|(_, f)| *f).map(|(id, _)| id));

            assert_retained_references_exist(&w, retention);
            let left = wals(&w);
            for f in &fences {
                prop_assert_eq!(left.get(f), Some(&true), "fence {} deleted", f);
            }
            // A replica that refreshed within the grace period reads its
            // manifest's state exactly (GC kept everything it needs).
            let since = w.store_clock.now().saturating_duration_since(last_refresh);
            if since < GRACE {
                let v = replica.version();
                let want = at.get(&v).cloned().unwrap_or_default();
                for i in 0..5u8 {
                    let k = format!("k{i}");
                    let got = rget(&replica, &k);
                    prop_assert!(got.is_ok(), "replica at v{} read {} failed after {:?}: {:?}", v, k, since, got);
                    prop_assert_eq!(got.ok().flatten(), want.get(&k).cloned(), "replica at v{} key {}", v, k);
                }
            }
        }
        // Run GC far in the future, then recover: no acknowledged write lost.
        advance_store(&w, 10 * GRACE);
        run(&g);
        run(&g);
        drop(db);
        let (db, _) = open_db(&w);
        for i in 0..5u8 {
            let k = format!("k{i}");
            prop_assert_eq!(get(&db, &k), model.get(&k).cloned(), "key {}", k);
        }
    }
}

// --- Boundaries and bookkeeping (closing mutation-testing misses) ---------

#[test]
fn the_probe_key_is_the_documented_layout() {
    // CLAUDE.md §4.1: `{db_root}/gc/clock-probe`.
    assert_eq!(clock_probe_key("db/"), "db/gc/clock-probe");
    assert_eq!(clock_probe_key(""), "gc/clock-probe");
    let w = world();
    let g = gc(&w, 3);
    assert_eq!(format!("{g:?}"), "Gc { root: \"db/\", .. }");
}

/// Manifests are immutable, so GC reads each protected one once and serves
/// later runs from its cache.
#[test]
fn gc_reads_each_manifest_once() {
    let w = world();
    let (db, _) = open_db(&w);
    for i in 0..3 {
        put(&db, "k", &i.to_string());
        flush(&db);
    }
    let g = gc(&w, 10);
    run(&g);
    let gets = w.sim.stats().get;
    run(&g);
    assert_eq!(w.sim.stats().get, gets, "the second run read no manifest");
}

/// A flush whose commit attempt comes exactly `commit_deadline` after its
/// upload started still commits: the deadline is "more than", like GC's
/// age rule.
#[test]
fn a_flush_commit_exactly_at_its_deadline_still_commits() {
    let w = world();
    let (db, db_clock) = open_db(&w);
    put(&db, "a", "1");
    let gate = w
        .store
        .hold(Op::Put, manifest_key(ROOT, latest(&w) + 1), When::Before);
    let mut f = Box::pin(db.flush_memtable());
    assert!(poll(f.as_mut()).is_pending());
    assert!(gate.hit());
    // Someone else commits first, so the flush rebases and re-checks.
    let (c, _) = open_compactor(&w, 100);
    drop(c);
    db_clock.advance(cirrus_engine::DEFAULT_COMMIT_DEADLINE);
    gate.release();
    let r = poll(f.as_mut());
    assert!(
        matches!(
            r,
            std::task::Poll::Ready(Ok(cirrus_engine::MemtableFlush::Committed { .. }))
        ),
        "{r:?}"
    );
}

/// The compactor checks its deadline on every commit attempt: a job that
/// loses its CAS race after the deadline stops instead of committing old
/// outputs. Exactly at the deadline it still commits.
#[test]
fn a_compaction_commit_that_rebases_checks_its_deadline() {
    for (extra, commits) in [(Duration::from_secs(1), false), (Duration::ZERO, true)] {
        let w = world();
        let (db, _) = open_db(&w);
        let (c, c_clock) = open_compactor(&w, 2);
        for (k, v) in [("a", "1"), ("b", "2")] {
            put(&db, k, v);
            flush(&db);
        }
        let gate = w
            .store
            .hold(Op::Put, manifest_key(ROOT, latest(&w) + 1), When::Before);
        let mut job = Box::pin(c.compact());
        assert!(poll(job.as_mut()).is_pending());
        assert!(gate.hit());
        // The writer commits first; the compactor must rebase.
        put(&db, "c", "3");
        flush(&db);
        c_clock.advance(cirrus_engine::DEFAULT_COMMIT_DEADLINE + extra);
        gate.release();
        let r = poll(job.as_mut());
        if commits {
            assert!(
                matches!(r, std::task::Poll::Ready(Ok(Compaction::Committed { .. }))),
                "{r:?}"
            );
        } else {
            assert!(
                matches!(r, std::task::Poll::Ready(Err(Error::CommitDeadline { .. }))),
                "{r:?}"
            );
            drop(job);
            // The job is dropped, not kept pending: the next call re-plans.
            assert!(matches!(compact(&c), Compaction::Committed { .. }));
        }
        drop(db);
        let (db, _) = open_db(&w);
        assert_eq!(get(&db, "a").as_deref(), Some("1"));
        assert_eq!(get(&db, "c").as_deref(), Some("3"));
    }
}

/// A pending compaction retried exactly at its deadline is still retried
/// (not re-planned): same outputs.
#[test]
fn a_compaction_retry_exactly_at_its_deadline_reuses_its_outputs() {
    let w = world();
    let (db, _) = open_db(&w);
    let (c, c_clock) = open_compactor(&w, 2);
    for (k, v) in [("a", "1"), ("b", "2")] {
        put(&db, k, v);
        flush(&db);
    }
    let target = manifest_key(ROOT, latest(&w) + 1);
    for _ in 0..4 {
        w.sim
            .inject(Op::Put, target.clone(), cirrus_storage::Fault::Unavailable);
    }
    let before: BTreeSet<String> = keys(&w, "sst/").into_iter().collect();
    assert!(block_on(c.compact()).is_err());
    let first: BTreeSet<String> = keys(&w, "sst/")
        .into_iter()
        .filter(|k| !before.contains(k))
        .collect();
    c_clock.advance(cirrus_engine::DEFAULT_COMMIT_DEADLINE);
    assert!(matches!(compact(&c), Compaction::Committed { .. }));
    assert_eq!(
        sst_keys_of(&manifest_at(&w, latest(&w))),
        first,
        "same outputs"
    );
}
