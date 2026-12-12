//! M3c: read replicas (docs/design.md §9): they follow the writer and the
//! compactor by polling the manifest, never go back in time, keep serving
//! while loading, and never write.

mod common;

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use cirrus_engine::db::sst_key;
use cirrus_engine::manifest::{manifest_key, manifest_prefix, parse_manifest_version};
use cirrus_engine::wal::WalOptions;
use cirrus_engine::{
    CompactionPolicy, Compactor, CompactorOptions, Db, DbOptions, Env, Error, Refresh, Replica,
    ReplicaOptions, RetryPolicy,
};
use cirrus_runtime::{BoxFuture, ManualClock, SeededRng, Sleep, Tail, Timestamp, block_on};
use cirrus_storage::{
    GetResult, ObjectMeta, ObjectStore, Op, PutMode, PutResult, SimObjectStore, StoreError,
};
use common::{GatedStore, NoSleep, When, poll};
use proptest::prelude::*;

const ROOT: &str = "db/";

// ------------------------------------------------------------------ harness

/// What the replica's store does on top of the shared store: counts every
/// mutating request, can make LIST lag (hide manifest versions above a
/// bound), and can make GET of one key return another key's bytes.
#[derive(Default)]
struct SpyCtl {
    writes: AtomicU64,
    reads: AtomicU64,
    hide_manifests_above: Mutex<Option<u64>>,
    lie: Mutex<Option<(String, String)>>,
}

struct Spy {
    inner: Arc<dyn ObjectStore>,
    ctl: Arc<SpyCtl>,
}

impl ObjectStore for Spy {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        self.ctl.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.put(key, data, mode)
    }
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        self.ctl.reads.fetch_add(1, Ordering::SeqCst);
        let swap = self.ctl.lie.lock().expect("lock").clone();
        match swap {
            Some((asked, served)) if asked == key => {
                Box::pin(async move { self.inner.get(&served).await })
            }
            _ => self.inner.get(key),
        }
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        self.ctl.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get_range(key, offset, len)
    }
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        self.ctl.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get_suffix(key, len)
    }
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        self.ctl.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.head(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        self.ctl.reads.fetch_add(1, Ordering::SeqCst);
        let bound = *self.ctl.hide_manifests_above.lock().expect("lock");
        Box::pin(async move {
            let mut metas = self.inner.list(prefix, start_after).await?;
            if let Some(b) = bound {
                metas.retain(|m| parse_manifest_version(ROOT, &m.key).is_none_or(|v| v <= b));
            }
            Ok(metas)
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.ctl.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.delete(key)
    }
}

struct World {
    sim: Arc<SimObjectStore>,
    store: Arc<GatedStore>,
    seed: std::cell::Cell<u64>,
}

fn world() -> World {
    let sim = Arc::new(SimObjectStore::new(
        Arc::new(ManualClock::new(Timestamp::from_millis(5_000))),
        Arc::new(SeededRng::new(7)),
    ));
    World {
        store: GatedStore::new(sim.clone()),
        sim,
        seed: std::cell::Cell::new(100),
    }
}

fn env_on(w: &World, store: Arc<dyn ObjectStore>, sleep: Arc<dyn Sleep>) -> Env {
    let seed = w.seed.get();
    w.seed.set(seed + 1);
    Env {
        store,
        clock: Arc::new(ManualClock::new(Timestamp::from_millis(5_000 + seed))),
        rng: Arc::new(SeededRng::new(seed)),
        sleep,
    }
}

fn open_db(w: &World) -> Db {
    let opts = DbOptions {
        root: ROOT.to_owned(),
        wal: WalOptions {
            retry_backoff: Duration::ZERO,
            ..Default::default()
        },
        ..Default::default()
    };
    block_on(Db::open(
        env_on(w, w.store.clone(), Arc::new(NoSleep)),
        opts,
    ))
    .expect("open")
    .0
}

fn ropts() -> ReplicaOptions {
    ReplicaOptions {
        root: ROOT.to_owned(),
        manifest_poll_interval: Duration::from_millis(250),
        retry: RetryPolicy {
            max_attempts: 3,
            backoff: Duration::ZERO,
        },
        ..Default::default()
    }
}

/// A replica on its own spy over the shared store.
fn open_replica_with(w: &World, sleep: Arc<dyn Sleep>) -> (Replica, Arc<SpyCtl>) {
    open_replica_opts(w, sleep, ropts())
}

fn open_replica_opts(
    w: &World,
    sleep: Arc<dyn Sleep>,
    opts: ReplicaOptions,
) -> (Replica, Arc<SpyCtl>) {
    let ctl = Arc::new(SpyCtl::default());
    let spy = Arc::new(Spy {
        inner: w.store.clone(),
        ctl: ctl.clone(),
    });
    let r = block_on(Replica::open(env_on(w, spy, sleep), opts)).expect("replica open");
    (r, ctl)
}

fn open_replica(w: &World) -> (Replica, Arc<SpyCtl>) {
    open_replica_with(w, Arc::new(NoSleep))
}

fn open_compactor(w: &World, l0_trigger: usize) -> Compactor {
    let o = CompactorOptions {
        root: ROOT.to_owned(),
        policy: CompactionPolicy {
            l0_trigger,
            ..Default::default()
        },
        retry: RetryPolicy {
            max_attempts: 8,
            backoff: Duration::ZERO,
        },
        ..Default::default()
    };
    block_on(Compactor::open(
        env_on(w, w.store.clone(), Arc::new(NoSleep)),
        o,
    ))
    .expect("open")
}

fn put_acked(db: &Db, k: &str, v: &str) {
    let mut put = pin!(db.put(k.to_owned(), v.to_owned()));
    assert!(poll(put.as_mut()).is_pending());
    block_on(db.flush_wal()).expect("wal flush");
    assert!(matches!(poll(put.as_mut()), Poll::Ready(Ok(()))));
}

fn del_acked(db: &Db, k: &str) {
    let mut del = pin!(db.delete(k.to_owned()));
    assert!(poll(del.as_mut()).is_pending());
    block_on(db.flush_wal()).expect("wal flush");
    assert!(matches!(poll(del.as_mut()), Poll::Ready(Ok(()))));
}

fn flush(db: &Db) {
    block_on(db.flush_memtable()).expect("flush");
}

fn rget(r: &Replica, k: &str) -> Option<String> {
    block_on(r.get(k.as_bytes()))
        .expect("replica get")
        .map(|v| String::from_utf8(v.to_vec()).expect("utf8"))
}

fn rscan(r: &Replica) -> Vec<(String, String)> {
    block_on(r.scan(b"", None))
        .expect("replica scan")
        .into_iter()
        .map(|(k, v)| {
            (
                String::from_utf8(k.to_vec()).expect("utf8"),
                String::from_utf8(v.to_vec()).expect("utf8"),
            )
        })
        .collect()
}

fn refresh(r: &Replica) -> Refresh {
    block_on(r.refresh()).expect("refresh")
}

fn latest_version(w: &World) -> u64 {
    w.sim
        .keys()
        .iter()
        .filter_map(|k| parse_manifest_version(ROOT, k))
        .max()
        .unwrap_or(0)
}

fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
    p.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

// -------------------------------------------------------------------- tests

#[test]
fn a_replica_on_an_empty_store_serves_nothing_and_writes_nothing() {
    let w = world();
    let (r, ctl) = open_replica(&w);
    assert_eq!(r.version(), 0);
    assert_eq!(rget(&r, "a"), None);
    assert_eq!(rscan(&r), vec![]);
    assert_eq!(refresh(&r), Refresh::Unchanged { version: 0 });
    assert!(w.sim.keys().is_empty(), "opening a replica created nothing");
    assert_eq!(ctl.writes.load(Ordering::SeqCst), 0);
}

#[test]
fn a_replica_sees_a_write_once_its_flush_is_committed() {
    let w = world();
    let db = open_db(&w);
    put_acked(&db, "a", "1");
    flush(&db);
    put_acked(&db, "b", "2"); // acknowledged, in the WAL, not flushed
    let (r, _) = open_replica(&w);
    assert_eq!(rget(&r, "a").as_deref(), Some("1"));
    assert_eq!(rget(&r, "b"), None, "replicas don't tail the WAL");
    assert_eq!(rscan(&r), pairs(&[("a", "1")]));

    let held = r.version();
    flush(&db);
    assert_eq!(rget(&r, "b"), None, "not before a refresh");
    assert_eq!(
        refresh(&r),
        Refresh::Advanced {
            from: held,
            to: held + 1
        }
    );
    assert_eq!(rget(&r, "b").as_deref(), Some("2"));
    del_acked(&db, "a");
    flush(&db);
    refresh(&r);
    assert_eq!(rget(&r, "a"), None);
    assert_eq!(rscan(&r), pairs(&[("b", "2")]));
    assert_eq!(refresh(&r), Refresh::Unchanged { version: held + 2 });
}

#[test]
fn a_replica_follows_compactions_and_drops_readers_it_no_longer_needs() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w, 2);
    for (k, v) in [("a", "1"), ("b", "1"), ("a", "2")] {
        put_acked(&db, k, v);
        flush(&db);
    }
    let (r, _) = open_replica(&w);
    assert_eq!(r.open_ssts(), 3);
    block_on(c.compact()).expect("compact");
    // Still on the old manifest: the inputs are still in the store.
    assert_eq!(rget(&r, "a").as_deref(), Some("2"));
    assert!(matches!(refresh(&r), Refresh::Advanced { .. }));
    assert_eq!(r.manifest().sorted_runs.len(), 1);
    assert_eq!(r.open_ssts(), 1, "the three input readers were dropped");
    assert_eq!(rscan(&r), pairs(&[("a", "2"), ("b", "1")]));
}

#[test]
fn the_version_never_goes_backwards_when_a_list_lags() {
    let w = world();
    let db = open_db(&w);
    let (r, ctl) = open_replica(&w);
    for i in 0..4 {
        put_acked(&db, "k", &format!("v{i}"));
        flush(&db);
    }
    refresh(&r);
    let held = r.version();
    assert_eq!(held, latest_version(&w));
    assert_eq!(rget(&r, "k").as_deref(), Some("v3"));

    // LIST now shows an older newest manifest.
    *ctl.hide_manifests_above.lock().expect("lock") = Some(held - 2);
    assert_eq!(
        refresh(&r),
        Refresh::Stale {
            held,
            seen: held - 2
        }
    );
    assert_eq!(r.version(), held);
    assert_eq!(
        rget(&r, "k").as_deref(),
        Some("v3"),
        "still the newest data"
    );
    // ...or no manifest at all.
    *ctl.hide_manifests_above.lock().expect("lock") = Some(0);
    assert_eq!(refresh(&r), Refresh::Stale { held, seen: 0 });
    assert_eq!(r.version(), held);

    *ctl.hide_manifests_above.lock().expect("lock") = None;
    put_acked(&db, "k", "v4");
    flush(&db);
    assert_eq!(
        refresh(&r),
        Refresh::Advanced {
            from: held,
            to: held + 1
        }
    );
    assert_eq!(rget(&r, "k").as_deref(), Some("v4"));
}

#[test]
fn a_get_that_returns_another_manifest_is_rejected_and_nothing_changes() {
    let w = world();
    let db = open_db(&w);
    let (r, ctl) = open_replica(&w);
    put_acked(&db, "k", "old");
    flush(&db);
    refresh(&r);
    let held = r.version();
    put_acked(&db, "k", "new");
    flush(&db);
    // GET of the newest manifest's key serves an older version's bytes.
    *ctl.lie.lock().expect("lock") =
        Some((manifest_key(ROOT, held + 1), manifest_key(ROOT, held - 1)));
    assert!(matches!(
        block_on(r.refresh()),
        Err(Error::ManifestMismatch { .. })
    ));
    assert_eq!(r.version(), held);
    assert_eq!(rget(&r, "k").as_deref(), Some("old"), "still serving");
    *ctl.lie.lock().expect("lock") = None;
    assert!(matches!(refresh(&r), Refresh::Advanced { .. }));
    assert_eq!(rget(&r, "k").as_deref(), Some("new"));
}

/// While a refresh is opening the next manifest's SSTs, reads keep being
/// served from the held manifest.
#[test]
fn a_replica_keeps_serving_while_it_loads_the_next_manifest() {
    let w = world();
    let db = open_db(&w);
    put_acked(&db, "k", "old");
    flush(&db);
    let (r, _) = open_replica(&w);
    put_acked(&db, "k", "new");
    flush(&db);
    let new_sst = sst_key(ROOT, db.manifest().l0[0].id);
    let gate = w.store.hold(Op::GetSuffix, new_sst, When::Before);

    let held = r.version();
    let mut loading = pin!(r.refresh());
    assert!(poll(loading.as_mut()).is_pending());
    assert!(gate.hit(), "the refresh is opening the new SST");
    for _ in 0..3 {
        assert_eq!(rget(&r, "k").as_deref(), Some("old"));
        assert_eq!(rscan(&r), pairs(&[("k", "old")]));
        assert_eq!(r.version(), held);
    }
    gate.release();
    assert!(matches!(
        poll(loading.as_mut()),
        Poll::Ready(Ok(Refresh::Advanced { .. }))
    ));
    assert_eq!(rget(&r, "k").as_deref(), Some("new"));
}

/// Two refreshes race; the one that loses must not swap in its (older)
/// manifest after the winner swapped in a newer one.
#[test]
fn a_refresh_overtaken_by_a_newer_one_does_not_go_back() {
    let w = world();
    let db = open_db(&w);
    put_acked(&db, "k", "1");
    flush(&db);
    let (r, _) = open_replica(&w);
    put_acked(&db, "k", "2");
    flush(&db);
    let slow_sst = sst_key(ROOT, db.manifest().l0[0].id);
    let gate = w.store.hold(Op::GetSuffix, slow_sst, When::Before);
    let mut slow = pin!(r.refresh()); // loads v_n, stalls opening its SST
    assert!(poll(slow.as_mut()).is_pending());
    assert!(gate.hit());
    gate.release(); // the fast refresh below opens the same SST unhindered

    put_acked(&db, "k", "3");
    flush(&db);
    let newest = latest_version(&w);
    assert!(matches!(refresh(&r), Refresh::Advanced { to, .. } if to == newest));
    let r2 = poll(slow.as_mut());
    assert!(
        matches!(r2, Poll::Ready(Ok(Refresh::Stale { held, .. })) if held == newest),
        "{r2:?}"
    );
    assert_eq!(r.version(), newest);
    assert_eq!(rget(&r, "k").as_deref(), Some("3"));
}

/// Replicas never write: not on open, refresh, follow, get or scan, while
/// the writer and the compactor are busy on the same store.
#[test]
fn a_replica_never_writes() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w, 2);
    let (r, ctl) = open_replica(&w);
    for i in 0..12 {
        put_acked(&db, &format!("k{}", i % 4), &format!("v{i}"));
        if i % 2 == 1 {
            flush(&db);
        }
        if i % 4 == 3 {
            block_on(c.compact()).expect("compact");
        }
        refresh(&r);
        rget(&r, "k1");
        rscan(&r);
    }
    let mut n = 0;
    block_on(r.follow(|res| {
        res.expect("refresh");
        n += 1;
        if n == 3 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }));
    assert!(
        ctl.reads.load(Ordering::SeqCst) > 0,
        "the spy saw the replica's reads"
    );
    assert_eq!(
        ctl.writes.load(Ordering::SeqCst),
        0,
        "and not a single write"
    );
    assert!(
        w.sim.stats().put > 0,
        "while the writer and compactor did write"
    );
}

#[derive(Default)]
struct RecordingSleep(Mutex<Vec<Duration>>);
impl Sleep for RecordingSleep {
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        self.0.lock().expect("lock").push(d);
        Box::pin(std::future::ready(()))
    }
}

#[test]
fn follow_polls_every_interval_and_reports_every_outcome() {
    let w = world();
    let db = open_db(&w);
    let sleep = Arc::new(RecordingSleep::default());
    // A non-zero backoff, so retry sleeps are told apart from poll sleeps.
    let mut opts = ropts();
    opts.retry.backoff = Duration::from_millis(1);
    let (r, ctl) = open_replica_opts(&w, sleep.clone(), opts);
    let mut seen = Vec::new();
    block_on(r.follow(|res| {
        seen.push(res.map_err(|e| e.to_string()));
        match seen.len() {
            1 => {
                put_acked(&db, "k", "1");
                flush(&db);
                ControlFlow::Continue(())
            }
            2 => {
                // The next poll fails: LIST is unavailable for every retry.
                for _ in 0..3 {
                    w.sim.inject(
                        Op::List,
                        manifest_prefix(ROOT),
                        cirrus_storage::Fault::Unavailable,
                    );
                }
                ControlFlow::Continue(())
            }
            3 | 4 => ControlFlow::Continue(()),
            _ => ControlFlow::Break(()),
        }
    }));
    let v = latest_version(&w);
    assert_eq!(seen.len(), 5);
    assert_eq!(seen[0], Ok(Refresh::Unchanged { version: v - 1 }));
    assert_eq!(seen[1], Ok(Refresh::Advanced { from: v - 1, to: v }));
    assert!(
        seen[2].is_err(),
        "errors are reported, not fatal: {:?}",
        seen[2]
    );
    assert_eq!(seen[3], Ok(Refresh::Unchanged { version: v }));
    let poll = Duration::from_millis(250);
    let ms = Duration::from_millis;
    assert_eq!(
        *sleep.0.lock().expect("lock"),
        // One poll interval between consecutive refreshes; the failed third
        // refresh made 3 LIST attempts, with backoffs of 1 ms and 2 ms.
        vec![poll, poll, ms(1), ms(2), poll, poll],
    );
    assert_eq!(rget(&r, "k").as_deref(), Some("1"));
    assert_eq!(ctl.writes.load(Ordering::SeqCst), 0);
}

/// Why GC must respect the grace period (docs/design.md §9.3): a replica
/// still on a pre-compaction manifest reads the compaction's *inputs*. If
/// they were deleted, its reads would fail until it refreshed.
#[test]
fn a_replica_on_an_old_manifest_needs_the_compacted_inputs() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w, 2);
    put_acked(&db, "a", "1");
    flush(&db);
    put_acked(&db, "b", "1");
    flush(&db);
    let (r, _) = open_replica(&w);
    let inputs: Vec<String> = r
        .manifest()
        .all_ssts()
        .map(|s| sst_key(ROOT, s.id))
        .collect();
    block_on(c.compact()).expect("compact");
    // Simulate a GC that ignored the grace period.
    for k in &inputs {
        block_on(w.sim.delete(k)).expect("delete");
    }
    assert!(
        block_on(r.get(b"a")).is_err(),
        "blocks of a deleted input can't be read"
    );
    refresh(&r);
    assert_eq!(rget(&r, "a").as_deref(), Some("1"), "after a refresh, fine");
}

// --------------------------------------------------------- property test

#[derive(Clone, Debug)]
enum Step {
    Put(u8),
    Delete(u8),
    Flush,
    Compact,
    /// Refresh with LIST hiding the newest `n` manifest versions.
    RefreshLagging(u64),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0u8..5).prop_map(Step::Put),
        2 => (0u8..5).prop_map(Step::Delete),
        3 => Just(Step::Flush),
        2 => Just(Step::Compact),
        4 => (0u64..4).prop_map(Step::RefreshLagging),
    ]
}

proptest! {
    /// Under random writes, flushes, compactions and lagging LISTs:
    /// the replica's version never decreases and only moves to versions that
    /// exist, and its reads always equal the database as of the manifest it
    /// holds (the model recorded when that version was committed).
    #[test]
    fn replica_reads_match_the_manifest_it_holds_and_never_go_back(
        steps in proptest::collection::vec(step(), 1..40),
    ) {
        let w = world();
        let db = open_db(&w);
        let c = open_compactor(&w, 2);
        let (r, ctl) = open_replica(&w);
        let mut model: BTreeMap<String, String> = BTreeMap::new();
        // Committed state per manifest version (the replica can hold any).
        let mut at: BTreeMap<u64, BTreeMap<String, String>> = BTreeMap::new();
        let mut flushed = BTreeMap::new();
        let record = |at: &mut BTreeMap<u64, BTreeMap<String, String>>, f: &BTreeMap<String, String>| {
            for v in 0..=latest_version(&w) {
                at.entry(v).or_insert_with(|| f.clone());
            }
        };
        record(&mut at, &flushed);
        let mut last = r.version();
        for (n, s) in steps.iter().enumerate() {
            match s {
                Step::Put(i) => {
                    let (k, v) = (format!("k{i}"), format!("v{n}"));
                    put_acked(&db, &k, &v);
                    model.insert(k, v);
                }
                Step::Delete(i) => {
                    let k = format!("k{i}");
                    del_acked(&db, &k);
                    model.remove(&k);
                }
                Step::Flush => {
                    flush(&db);
                    flushed = model.clone();
                    record(&mut at, &flushed);
                }
                Step::Compact => {
                    block_on(c.compact()).expect("compact");
                    record(&mut at, &flushed);
                }
                Step::RefreshLagging(lag) => {
                    let newest = latest_version(&w);
                    *ctl.hide_manifests_above.lock().expect("lock") =
                        Some(newest.saturating_sub(*lag));
                    refresh(&r);
                    *ctl.hide_manifests_above.lock().expect("lock") = None;
                }
            }
            let v = r.version();
            prop_assert!(v >= last, "version went back: {} -> {}", last, v);
            last = v;
            let want = at.get(&v).cloned().unwrap_or_default();
            let want_pairs: Vec<(String, String)> = want.clone().into_iter().collect();
            prop_assert_eq!(rscan(&r), want_pairs, "scan at v{}", v);
            for i in 0..5u8 {
                let k = format!("k{i}");
                prop_assert_eq!(rget(&r, &k), want.get(&k).cloned(), "get {} at v{}", k, v);
            }
        }
        prop_assert_eq!(ctl.writes.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn debug_names_the_root_and_the_held_version() {
    let w = world();
    let db = open_db(&w);
    put_acked(&db, "k", "1");
    flush(&db);
    let (r, _) = open_replica(&w);
    let s = format!("{r:?}");
    assert!(s.starts_with("Replica"), "{s}");
    assert!(s.contains(&format!("{ROOT:?}")), "{s}");
    assert!(s.contains(&format!("version: {}", r.version())), "{s}");
}
