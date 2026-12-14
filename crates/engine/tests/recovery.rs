//! M2c: manifest CAS with rebase, crash recovery and WAL replay
//! (docs/design.md §6), under hand-scripted interleavings.
//!
//! Every crash point between WAL PUT → ack → memtable flush (SST PUT) →
//! manifest commit is exercised by pausing the chosen request with
//! `GatedStore` and dropping the futures and the `Db` there.

mod common;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use cirrus_engine::manifest::manifest_key;
use cirrus_engine::wal::{WalOptions, read_wal, wal_key};
use cirrus_engine::{Db, DbOptions, Env, Error, MemtableFlush, Recovery};
use cirrus_format::object::Role;
use cirrus_format::{Manifest, WriteToken};
use cirrus_runtime::{ManualClock, SeededRng, Timestamp, block_on};
use cirrus_storage::{Fault, ObjectStore, Op, PutMode, SimObjectStore, StoreError};
use common::{GatedStore, NoSleep, When, poll};

const ROOT: &str = "db/";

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

fn opts() -> DbOptions {
    DbOptions {
        root: ROOT.to_owned(),
        wal: WalOptions {
            retry_backoff: Duration::ZERO,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn env(w: &World) -> Env {
    // Each process gets its own Rng stream (distinct write tokens).
    let seed = w.seed.get();
    w.seed.set(seed + 1);
    Env {
        store: w.store.clone(),
        clock: Arc::new(ManualClock::new(Timestamp::from_millis(5_000))),
        rng: Arc::new(SeededRng::new(seed)),
        sleep: Arc::new(NoSleep),
    }
}

fn open_with(w: &World, o: DbOptions) -> (Db, Recovery) {
    block_on(Db::open(env(w), o)).expect("open")
}

fn open(w: &World) -> (Db, Recovery) {
    open_with(w, opts())
}

/// A put, acknowledged: start it, write its WAL batch, then it completes.
fn put_acked(db: &Db, k: &'static str, v: &'static str) {
    let mut put = pin!(db.put(k, v));
    assert!(
        poll(put.as_mut()).is_pending(),
        "not acked before its WAL PUT"
    );
    block_on(db.flush_wal()).expect("wal flush");
    assert!(
        matches!(poll(put.as_mut()), Poll::Ready(Ok(()))),
        "acked after its WAL PUT"
    );
}

fn del_acked(db: &Db, k: &'static str) {
    let mut del = pin!(db.delete(k));
    assert!(poll(del.as_mut()).is_pending());
    block_on(db.flush_wal()).expect("wal flush");
    assert!(matches!(poll(del.as_mut()), Poll::Ready(Ok(()))));
}

fn get(db: &Db, k: &str) -> Option<String> {
    block_on(db.get(k.as_bytes()))
        .expect("get")
        .map(|v| String::from_utf8(v.to_vec()).expect("utf8"))
}

fn sst_keys(w: &World) -> Vec<String> {
    w.sim
        .keys()
        .into_iter()
        .filter(|k| k.starts_with("db/sst/"))
        .collect()
}

fn latest_manifest(w: &World) -> Manifest {
    let v = w
        .sim
        .keys()
        .iter()
        .filter_map(|k| cirrus_engine::manifest::parse_manifest_version(ROOT, k))
        .max()
        .expect("a manifest exists");
    let (data, _) = w.sim.peek(&manifest_key(ROOT, v)).expect("exists");
    Manifest::decode(&data).expect("valid").1
}

fn drive<F: Future>(f: std::pin::Pin<&mut F>) -> F::Output {
    let r = poll(f);
    assert!(r.is_ready(), "expected the future to finish");
    match r {
        Poll::Ready(v) => v,
        Poll::Pending => unreachable!("checked above"),
    }
}

// ------------------------------------------------------------------ basics

#[test]
fn fresh_database_bootstraps_epoch_1() {
    let w = world();
    let (db, rec) = open(&w);
    assert_eq!(
        rec,
        Recovery {
            writer_epoch: 1,
            manifest_version: 1,
            fence_id: 1,
            replayed_objects: 0,
            replayed_records: 0
        }
    );
    put_acked(&db, "a", "1");
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(get(&db, "missing"), None);
}

#[test]
fn reopen_replays_acked_writes_and_bumps_the_epoch() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    put_acked(&db, "b", "2");
    drop(db);
    let (db, rec) = open(&w);
    assert_eq!((rec.writer_epoch, rec.manifest_version), (2, 2));
    // W1's empty fencing object (id 1) plus the two batches.
    assert_eq!((rec.replayed_objects, rec.replayed_records), (3, 2));
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

/// B-14: reads see only durable writes. Before the fix, `get` returned a
/// write whose WAL object wasn't confirmed; if that write was then lost
/// (fenced, crash), a reader had seen a value that vanished.
#[test]
fn reads_see_a_write_only_once_it_is_durable() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "0");
    let mut put = pin!(db.put("a", "1"));
    assert!(poll(put.as_mut()).is_pending());
    assert_eq!(get(&db, "a").as_deref(), Some("0"), "not durable yet");
    let scan = block_on(db.scan(b"", None)).expect("scan");
    assert_eq!(scan, vec![(Bytes::from("a"), Bytes::from("0"))]);
    block_on(db.flush_wal()).expect("wal flush");
    assert_eq!(
        get(&db, "a").as_deref(),
        Some("1"),
        "durable, before the ack is polled"
    );
    assert!(matches!(poll(put.as_mut()), Poll::Ready(Ok(()))));
    assert_eq!(get(&db, "a").as_deref(), Some("1"), "read-your-writes");
}

/// B-14, the failing case: a fenced writer's unconfirmed write is never
/// visible, neither before nor after the fence is discovered.
#[test]
fn a_fenced_writers_lost_write_is_never_visible() {
    let w = world();
    let (a, _) = open(&w);
    put_acked(&a, "k", "old");
    let mut put = pin!(a.put("k", "lost"));
    assert!(poll(put.as_mut()).is_pending());
    assert_eq!(get(&a, "k").as_deref(), Some("old"));
    let (b, _) = open(&w); // takes over: fences A's next WAL id
    assert!(matches!(block_on(a.flush_wal()), Err(Error::Fenced { .. })));
    assert!(matches!(
        poll(put.as_mut()),
        Poll::Ready(Err(Error::Fenced { .. }))
    ));
    assert_eq!(get(&a, "k").as_deref(), Some("old"), "never saw `lost`");
    assert_eq!(get(&b, "k").as_deref(), Some("old"), "and it is lost");
}

/// A memtable flush commits records whose WAL batch may be unconfirmed;
/// once in a committed SST they are durable, so reads see them.
#[test]
fn records_in_a_committed_sst_are_visible_before_their_wal_confirms() {
    let w = world();
    let (db, _) = open(&w);
    let mut put = pin!(db.put("a", "1"));
    assert!(poll(put.as_mut()).is_pending());
    assert_eq!(get(&db, "a"), None);
    // Hold the WAL PUT: only the flush (SST + manifest) completes.
    let wal = w.store.hold(Op::Put, wal_key(ROOT, 2), When::Before);
    let r = block_on(db.flush_memtable()).expect("flush");
    assert!(matches!(r, MemtableFlush::Committed { .. }), "{r:?}");
    assert!(!wal.hit(), "the WAL PUT never ran");
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    let scan = block_on(db.scan(b"", None)).expect("scan");
    assert_eq!(scan, vec![(Bytes::from("a"), Bytes::from("1"))]);
}

#[test]
fn flushed_data_is_served_from_l0_and_survives_reopen() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    put_acked(&db, "b", "2");
    let r = block_on(db.flush_memtable()).expect("flush");
    let MemtableFlush::Committed {
        manifest_version,
        replay_after_wal_id,
    } = r
    else {
        panic!("{r:?}")
    };
    assert_eq!(manifest_version, 2);
    // WAL: fence 1, "a" at 2, "b" at 3; the new memtable starts at 4.
    assert_eq!(replay_after_wal_id, 3);
    assert_eq!(db.manifest().l0.len(), 1);
    assert_eq!(get(&db, "a").as_deref(), Some("1"), "from L0 now");
    drop(db);

    let (db, rec) = open(&w);
    assert_eq!(rec.replayed_records, 0, "everything is in the SST");
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

#[test]
fn deletes_survive_flush_and_recovery() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    put_acked(&db, "b", "2");
    block_on(db.flush_memtable()).expect("flush");
    del_acked(&db, "a"); // tombstone only in the WAL
    drop(db);
    let (db, _) = open(&w);
    assert_eq!(get(&db, "a"), None, "WAL tombstone hides the L0 value");
    block_on(db.flush_memtable()).expect("flush");
    drop(db);
    let (db, _) = open(&w);
    assert_eq!(get(&db, "a"), None, "L0 tombstone hides the older L0 value");
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

#[test]
fn seqs_keep_increasing_across_recovery() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    block_on(db.flush_memtable()).expect("flush");
    let sst_max = db.manifest().l0[0].max_seq;
    drop(db);
    let (db, _) = open(&w);
    put_acked(&db, "a", "2");
    let wal = block_on(read_wal(&*w.sim, ROOT, 0)).expect("wal");
    let newest = wal
        .iter()
        .flat_map(|o| o.records.iter())
        .map(|r| r.key.seq)
        .max()
        .expect("records");
    assert!(
        newest > sst_max,
        "new write seq {newest} must exceed SST max {sst_max}"
    );
    assert_eq!(get(&db, "a").as_deref(), Some("2"));
    block_on(db.flush_memtable()).expect("flush");
    drop(db);
    let (db, _) = open(&w);
    assert_eq!(
        get(&db, "a").as_deref(),
        Some("2"),
        "newer L0 wins after both are flushed"
    );
}

/// Every seq in the WAL, in WAL order.
fn wal_seqs(w: &World) -> Vec<u64> {
    let wal = block_on(read_wal(&*w.sim, ROOT, 0)).expect("wal");
    wal.iter()
        .flat_map(|o| o.records.iter().map(|r| r.key.seq))
        .collect()
}

#[test]
fn seqs_are_unique_and_increasing_within_and_across_writers() {
    // Seqs identify versions; two writes sharing one would make "newest
    // wins" undefined (and the SST writer rejects such input).
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    put_acked(&db, "b", "2");
    put_acked(&db, "a", "3");
    drop(db);
    let (db, _) = open(&w); // WAL-only recovery: next_seq comes from replay
    put_acked(&db, "c", "4");
    drop(db);
    let (db, _) = open(&w);
    put_acked(&db, "d", "5");
    let seqs = wal_seqs(&w);
    assert_eq!(seqs.len(), 5);
    assert!(
        seqs.windows(2).all(|p| p[0] < p[1]),
        "seqs {seqs:?} must strictly increase"
    );
    assert_eq!(get(&db, "a").as_deref(), Some("3"));
}

#[test]
fn memtable_flush_threshold() {
    let w = world();
    let mut o = opts();
    o.memtable_bytes = 200;
    let (db, _) = open_with(&w, o);
    assert!(!db.needs_memtable_flush());
    let mut n = 0;
    while !db.needs_memtable_flush() {
        put_acked(&db, "k", "0123456789");
        n += 1;
        assert!(n < 100, "threshold never reached");
    }
    assert!(n > 1, "a single small write must not cross 200 bytes");
    block_on(db.flush_memtable()).expect("flush");
    assert!(
        !db.needs_memtable_flush(),
        "fresh memtable after the freeze"
    );
}

#[test]
fn manifest_headers_carry_the_committing_roles_epoch() {
    let w = world();
    let (_w1, _) = open(&w);
    let (db, _) = open(&w);
    assert_eq!(db.writer_epoch(), 2);
    assert!(
        format!("{db:?}").starts_with("Db {"),
        "Debug names the type"
    );
    for v in [1u64, 2] {
        let (data, _) = w.sim.peek(&manifest_key(ROOT, v)).expect("exists");
        let (h, m) = Manifest::decode(&data).expect("valid");
        assert_eq!(
            (h.role(), h.epoch()),
            (Role::Writer, m.writer_epoch),
            "v{v}"
        );
        assert_eq!(m.writer_epoch, v);
    }
}

// ------------------------------------------------------------------ crash points

#[test]
fn crash_before_wal_put_loses_only_the_unacked_write() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "kept", "1");
    {
        let mut put = pin!(db.put("lost", "2"));
        assert!(poll(put.as_mut()).is_pending());
    }
    drop(db); // crash with "lost" only in memory
    let (db, _) = open(&w);
    assert_eq!(get(&db, "kept").as_deref(), Some("1"));
    assert_eq!(get(&db, "lost"), None, "never acknowledged, never durable");
}

#[test]
fn crash_after_wal_put_before_ack_is_a_maybe_write() {
    let w = world();
    let (db, _) = open(&w);
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 2), When::After);
    {
        let mut put = pin!(db.put("maybe", "1"));
        assert!(poll(put.as_mut()).is_pending());
        let mut flush = pin!(db.flush_wal());
        assert!(poll(flush.as_mut()).is_pending());
        assert!(gate.hit(), "PUT applied; response held");
        assert!(poll(put.as_mut()).is_pending(), "not acked");
    }
    drop(db);
    let (db, _) = open(&w);
    assert_eq!(
        get(&db, "maybe").as_deref(),
        Some("1"),
        "durable, so replayed"
    );
}

#[test]
fn crash_after_ack_before_memtable_flush() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    drop(db);
    let (db, rec) = open(&w);
    assert_eq!(rec.replayed_records, 1);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
}

#[test]
fn crash_after_sst_put_before_manifest_commit() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    put_acked(&db, "b", "2");
    let gate = w.store.hold(Op::Put, manifest_key(ROOT, 2), When::Before);
    {
        let mut flush = pin!(db.flush_memtable());
        assert!(poll(flush.as_mut()).is_pending());
        assert!(gate.hit(), "SST uploaded; manifest CAS about to be sent");
    }
    assert_eq!(sst_keys(&w).len(), 1, "the SST is in the store");
    drop(db);

    let (db, rec) = open(&w);
    let m = latest_manifest(&w);
    assert!(m.l0.is_empty(), "the flush never committed");
    assert_eq!(m.replay_after_wal_id, 0);
    assert_eq!(rec.replayed_records, 2, "recovered from the WAL instead");
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
    // The orphan SST is unreferenced: GC's job (M3), harmless meanwhile.
    assert_eq!(sst_keys(&w).len(), 1);
}

#[test]
fn crash_after_manifest_commit_applied_but_response_lost() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    put_acked(&db, "b", "2");
    let gate = w.store.hold(Op::Put, manifest_key(ROOT, 2), When::After);
    {
        let mut flush = pin!(db.flush_memtable());
        assert!(poll(flush.as_mut()).is_pending());
        assert!(gate.hit(), "manifest v2 applied; response held");
    }
    drop(db);

    let (db, rec) = open(&w);
    let m = latest_manifest(&w);
    assert_eq!(m.version, 3, "v2 = flush, v3 = new epoch");
    assert_eq!(m.l0.len(), 1);
    assert_eq!(m.replay_after_wal_id, 3);
    assert_eq!(rec.replayed_records, 0);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

#[test]
fn freeze_inside_a_shared_wal_batch_loses_nothing() {
    // "a" is buffered (not yet in a WAL object). Freeze + flush the memtable,
    // then "b" (new memtable) joins the SAME WAL batch as "a". If
    // replay_after_wal_id were set to a's WAL id, replay would skip "b".
    let w = world();
    let (db, _) = open(&w);
    {
        let mut put_a = pin!(db.put("a", "1"));
        assert!(poll(put_a.as_mut()).is_pending());
        let r = block_on(db.flush_memtable()).expect("flush");
        let MemtableFlush::Committed {
            replay_after_wal_id,
            ..
        } = r
        else {
            panic!("{r:?}")
        };
        assert_eq!(
            replay_after_wal_id, 1,
            "the open batch (id 2) still needs replay"
        );

        let mut put_b = pin!(db.put("b", "2"));
        assert!(poll(put_b.as_mut()).is_pending());
        block_on(db.flush_wal()).expect("wal flush");
        assert!(matches!(poll(put_a.as_mut()), Poll::Ready(Ok(()))));
        assert!(matches!(poll(put_b.as_mut()), Poll::Ready(Ok(()))));
        let wal = block_on(read_wal(&*w.sim, ROOT, 0)).expect("wal");
        assert_eq!(
            wal.iter().find(|o| o.wal_id == 2).map(|o| o.records.len()),
            Some(2),
            "a and b share object 2"
        );
    }
    drop(db);

    let (db, _) = open(&w);
    assert_eq!(
        get(&db, "b").as_deref(),
        Some("2"),
        "b is replayed from object 2"
    );
    assert_eq!(
        get(&db, "a").as_deref(),
        Some("1"),
        "a is in the SST (and replayed again: dedup)"
    );
}

// ------------------------------------------------------------------ manifest CAS

#[test]
fn ambiguous_manifest_commit_is_resolved_by_token() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    w.sim
        .inject(Op::Put, manifest_key(ROOT, 2), Fault::AmbiguousApplied);
    let r = block_on(db.flush_memtable()).expect("412 on retry + our token = success");
    assert!(
        matches!(
            r,
            MemtableFlush::Committed {
                manifest_version: 2,
                ..
            }
        ),
        "{r:?}"
    );
    assert_eq!(latest_manifest(&w).l0.len(), 1);
}

#[test]
fn flush_retried_after_unknown_commit_outcome_is_idempotent() {
    let w = world();
    let mut o = opts();
    o.wal.max_attempts = 1;
    let (db, _) = open_with(&w, o);
    put_acked(&db, "a", "1");
    w.sim
        .inject(Op::Put, manifest_key(ROOT, 2), Fault::AmbiguousApplied);
    assert!(matches!(
        block_on(db.flush_memtable()),
        Err(Error::Store(StoreError::Ambiguous(_)))
    ));
    // The commit actually landed. Retrying must not add a second SST.
    let r = block_on(db.flush_memtable()).expect("retry");
    assert!(
        matches!(
            r,
            MemtableFlush::Committed {
                manifest_version: 2,
                ..
            }
        ),
        "{r:?}"
    );
    assert_eq!(latest_manifest(&w).version, 2, "no extra version written");
    assert_eq!(latest_manifest(&w).l0.len(), 1);
    assert_eq!(sst_keys(&w).len(), 1, "the same SST, not a re-upload");
    assert_eq!(
        block_on(db.flush_memtable()).expect("nothing left"),
        MemtableFlush::Nothing
    );
}

/// Commits `edit(latest)` as the next version, as another process (the
/// compactor) would. Returns the committed manifest.
fn commit_as_compactor(w: &World, edit: impl FnOnce(&mut Manifest)) -> Manifest {
    let mut m = latest_manifest(w);
    m.version += 1;
    edit(&mut m);
    let token = WriteToken::generate(&SeededRng::new(m.version * 7919));
    block_on(w.sim.put(
        &manifest_key(ROOT, m.version),
        m.encode(Role::Compactor, m.compactor_epoch, token),
        PutMode::Create,
    ))
    .expect("compactor commit");
    m
}

#[test]
fn flush_retry_after_compaction_moved_the_sst_does_nothing() {
    // 1. The flush commit lands, but its response is lost.
    // 2. The compactor moves that SST from L0 into a sorted run.
    // 3. The writer retries the flush: it must see "already applied", not
    //    re-add the SST (duplicate reference; GC could later delete it while
    //    the manifest still points at it).
    let w = world();
    let mut o = opts();
    o.wal.max_attempts = 1;
    let (db, _) = open_with(&w, o);
    put_acked(&db, "a", "1");
    w.sim
        .inject(Op::Put, manifest_key(ROOT, 2), Fault::AmbiguousApplied);
    assert!(block_on(db.flush_memtable()).is_err(), "outcome unknown");

    let compacted = commit_as_compactor(&w, |m| {
        let ssts = std::mem::take(&mut m.l0);
        assert_eq!(ssts.len(), 1, "our flush landed");
        m.sorted_runs
            .insert(0, cirrus_format::SortedRun { id: 1, ssts });
        m.compactor_epoch = 1;
    });
    assert_eq!(compacted.version, 3);

    let r = block_on(db.flush_memtable()).expect("retry");
    assert!(
        matches!(
            r,
            MemtableFlush::Committed {
                manifest_version: 3,
                ..
            }
        ),
        "{r:?}"
    );
    let m = latest_manifest(&w);
    assert_eq!(m.version, 3, "nothing new was committed");
    assert!(m.l0.is_empty(), "the SST was not re-added to L0");
    assert_eq!(m.all_ssts().count(), 1, "exactly one reference to the SST");
    assert_eq!(sst_keys(&w).len(), 1, "and no re-upload");
    assert_eq!(
        block_on(db.flush_memtable()).expect("nothing left"),
        MemtableFlush::Nothing
    );
    // The data is readable from the sorted run (item 2: get reads sorted runs).
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    drop(db);
    let (db, _) = open(&w);
    assert_eq!(
        get(&db, "a").as_deref(),
        Some("1"),
        "after reopen, from the sorted run"
    );
}

#[test]
fn get_reads_sorted_runs_by_key_range() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "b", "1");
    put_acked(&db, "c", "2");
    block_on(db.flush_memtable()).expect("flush"); // SST [b..c]
    put_acked(&db, "f", "3");
    put_acked(&db, "g", "4");
    block_on(db.flush_memtable()).expect("flush"); // SST [f..g]
    drop(db);

    // The compactor turns the two L0 SSTs into one sorted run, ascending.
    commit_as_compactor(&w, |m| {
        let mut ssts = std::mem::take(&mut m.l0);
        ssts.sort_by(|x, y| x.first_key.cmp(&y.first_key));
        m.sorted_runs
            .insert(0, cirrus_format::SortedRun { id: 1, ssts });
    });
    let (db, _) = open(&w);
    assert!(db.manifest().l0.is_empty(), "everything is in the run");
    for (k, v) in [("b", "1"), ("c", "2"), ("f", "3"), ("g", "4")] {
        assert_eq!(get(&db, k).as_deref(), Some(v), "{k}");
    }
    for k in ["a", "d", "e", "h"] {
        assert_eq!(
            get(&db, k),
            None,
            "{k}: before, between and after the run's SSTs"
        );
    }
    // Newer layers still win over the run.
    del_acked(&db, "c");
    block_on(db.flush_memtable()).expect("flush"); // L0 tombstone
    assert_eq!(get(&db, "c"), None, "L0 tombstone hides the run's value");
    drop(db);
    let (db, _) = open(&w);
    assert_eq!(get(&db, "c"), None);
    assert_eq!(get(&db, "b").as_deref(), Some("1"));
}

#[test]
fn next_seq_covers_a_write_the_fenced_writer_acked_just_before_the_fence() {
    // W2 lists (max = 2) and is about to fence at 3. W1 gets one more write
    // in at id 3 and acks it. W2 re-lists, fences at 4, and must replay that
    // write AND assign its own seqs above it.
    let w = world();
    let (w1, _) = open(&w);
    put_acked(&w1, "a", "1"); // id 2
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 3), When::Before);
    let mut w2_open = pin!(Db::open(env(&w), opts()));
    assert!(poll(w2_open.as_mut()).is_pending());
    assert!(gate.hit());
    put_acked(&w1, "b", "2"); // id 3, acked before W2's fence exists
    gate.release();
    let (w2, rec) = drive(w2_open.as_mut()).expect("W2 opens");
    assert_eq!((rec.fence_id, rec.replayed_records), (4, 2));
    assert_eq!(get(&w2, "b").as_deref(), Some("2"));

    let w1_last = *wal_seqs(&w).last().expect("W1's write");
    put_acked(&w2, "c", "3");
    let seqs = wal_seqs(&w);
    assert!(seqs.windows(2).all(|p| p[0] < p[1]), "{seqs:?}");
    assert!(
        *seqs.last().expect("W2's write") > w1_last,
        "W2's seq is above W1's last acked seq"
    );
    assert_eq!(get(&w2, "c").as_deref(), Some("3"));
}

#[test]
fn writer_rebases_over_a_concurrent_commit() {
    // Another role (e.g. the compactor, M3) commits v2 while our flush's CAS
    // for v2 is in flight. Ours loses, re-reads v2, re-applies, commits v3.
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    let gate = w.store.hold(Op::Put, manifest_key(ROOT, 2), When::Before);
    let mut flush = pin!(db.flush_memtable());
    assert!(poll(flush.as_mut()).is_pending());
    assert!(gate.hit());

    let mut theirs = latest_manifest(&w);
    theirs.version = 2;
    theirs.compactor_epoch = 1;
    let token = WriteToken::generate(&SeededRng::new(9999));
    block_on(w.sim.put(
        &manifest_key(ROOT, 2),
        theirs.encode(Role::Compactor, 1, token),
        PutMode::Create,
    ))
    .expect("compactor commits v2");

    gate.release();
    let r = drive(flush.as_mut()).expect("rebased");
    assert!(
        matches!(
            r,
            MemtableFlush::Committed {
                manifest_version: 3,
                ..
            }
        ),
        "{r:?}"
    );
    let m = latest_manifest(&w);
    assert_eq!(
        (m.version, m.compactor_epoch, m.l0.len()),
        (3, 1, 1),
        "both changes survive"
    );
    assert_eq!(
        get(&db, "a").as_deref(),
        Some("1"),
        "and the data is readable"
    );
}

// ------------------------------------------------------------------ takeover

#[test]
fn zombie_flush_after_takeover_is_epoch_fenced() {
    let w = world();
    let (w1, _) = open(&w);
    put_acked(&w1, "a", "1");
    let (w2, rec2) = open(&w);
    assert_eq!(rec2.writer_epoch, 2);
    assert_eq!(
        get(&w2, "a").as_deref(),
        Some("1"),
        "W2 replayed W1's acked write"
    );

    let r = block_on(w1.flush_memtable());
    assert_eq!(
        r,
        Err(Error::EpochFenced {
            mine: 1,
            current: 2
        })
    );
    assert!(
        latest_manifest(&w).l0.is_empty(),
        "the zombie's SST was never committed"
    );
    // And its WAL is fenced too.
    let mut put = pin!(w1.put("z", "9"));
    assert!(poll(put.as_mut()).is_pending());
    assert!(matches!(
        block_on(w1.flush_wal()),
        Err(Error::Fenced { .. })
    ));
    assert!(matches!(
        poll(put.as_mut()),
        Poll::Ready(Err(Error::Fenced { .. }))
    ));
}

#[test]
fn crash_between_epoch_bump_and_fence() {
    let w = world();
    let (w1, _) = open(&w);
    put_acked(&w1, "a", "1"); // WAL id 2
    // W2 commits epoch 2, then crashes before its WAL fence (id 3) lands.
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 3), When::Before);
    {
        let mut w2 = pin!(Db::open(env(&w), opts()));
        assert!(poll(w2.as_mut()).is_pending());
        assert!(gate.hit());
    }
    assert_eq!(latest_manifest(&w).writer_epoch, 2);

    // W1 can still write WAL objects (nobody fenced the WAL)...
    put_acked(&w1, "b", "2"); // WAL id 3
    // ...but can no longer commit manifests.
    assert_eq!(
        block_on(w1.flush_memtable()),
        Err(Error::EpochFenced {
            mine: 1,
            current: 2
        })
    );

    let (w3, rec3) = open(&w);
    assert_eq!((rec3.writer_epoch, rec3.fence_id), (3, 4));
    assert_eq!(get(&w3, "a").as_deref(), Some("1"));
    assert_eq!(
        get(&w3, "b").as_deref(),
        Some("2"),
        "W1's write after W2's bump is replayed"
    );
}

#[test]
fn two_writers_opening_concurrently_get_distinct_epochs() {
    let w = world();
    let gate = w.store.hold(Op::Put, manifest_key(ROOT, 1), When::Before);
    let mut a = pin!(Db::open(env(&w), opts()));
    assert!(poll(a.as_mut()).is_pending());
    let (b, rb) = open(&w);
    gate.release();
    let (a, ra) = drive(a.as_mut()).expect("A rebases and re-bumps");
    assert_eq!((rb.writer_epoch, ra.writer_epoch), (1, 2));
    assert_eq!((rb.manifest_version, ra.manifest_version), (1, 2));
    // A is the active writer; B is fenced on both the manifest and the WAL.
    put_acked(&a, "k", "v");
    assert!(matches!(
        block_on(b.flush_memtable()),
        Ok(MemtableFlush::Nothing)
    ));
    let mut put = pin!(b.put("x", "1"));
    assert!(poll(put.as_mut()).is_pending());
    assert!(matches!(block_on(b.flush_wal()), Err(Error::Fenced { .. })));
    let _ = rb;
    let _ = Bytes::new();
}

// ------------------------------------------------ block cache on the read path

/// Ranged GETs of SST data blocks (tail reads at SST open are `get_suffix`).
fn data_block_gets(w: &World) -> u64 {
    w.sim.stats().get_range
}

#[test]
fn repeated_get_from_an_sst_is_served_by_the_block_cache() {
    let w = world();
    let (db, _) = open(&w);
    put_acked(&db, "a", "1");
    assert!(matches!(
        block_on(db.flush_memtable()),
        Ok(MemtableFlush::Committed { .. })
    ));
    let before = data_block_gets(&w);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(
        data_block_gets(&w),
        before + 1,
        "first read fetches the block"
    );
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(
        data_block_gets(&w),
        before + 1,
        "second read is a cache hit"
    );
    let s = db.block_cache().stats();
    assert_eq!((s.memory_hits, s.store_fetches), (1, 1));
}

#[test]
fn a_restarted_writer_reads_blocks_from_the_disk_cache() {
    use cirrus_cache::{BlockCache, BlockCacheOptions, SimDisk};
    use cirrus_runtime::DiskStore;
    let w = world();
    let disk = Arc::new(SimDisk::new(Arc::new(SeededRng::new(1)), None));
    let cache = || {
        let d: Arc<dyn DiskStore> = disk.clone();
        Some(Arc::new(block_on(BlockCache::with_disk(
            &BlockCacheOptions::default(),
            d,
        ))))
    };
    let (db, _) = open_with(
        &w,
        DbOptions {
            block_cache: cache(),
            ..opts()
        },
    );
    put_acked(&db, "a", "1");
    block_on(db.flush_memtable()).expect("flush");
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    drop(db); // crash: memory is gone, the disk cache survives

    let (db2, _) = open_with(
        &w,
        DbOptions {
            block_cache: cache(),
            ..opts()
        },
    );
    let before = data_block_gets(&w);
    assert_eq!(get(&db2, "a").as_deref(), Some("1"));
    assert_eq!(data_block_gets(&w), before, "served from the disk tier");
    assert_eq!(db2.block_cache().stats().disk_hits, 1);
}

/// B-15: a writer paused between its epoch bump and its WAL fence must not
/// become the WAL's owner behind a newer writer's back. Before the fix, A
/// finished opening (epoch 1, WAL fence above B's), acknowledged writes it
/// could never flush, and B, the writer with the newest epoch, served reads
/// that missed them.
#[test]
fn a_writer_paused_between_epoch_bump_and_wal_fence_gives_up() {
    let w = world();
    let gate = w.store.hold(Op::List, "db/wal/", When::Before);
    let mut a = Box::pin(Db::open(env(&w), opts()));
    assert!(
        poll(a.as_mut()).is_pending(),
        "A paused before its WAL fence"
    );
    assert!(gate.hit());
    let (b, rec) = open(&w);
    assert_eq!(rec.writer_epoch, 2);
    put_acked(&b, "k", "from-b");
    gate.release();
    match block_on(a) {
        Err(Error::EpochFenced {
            mine: 1,
            current: 2,
        }) => {}
        other => panic!("A must give up: {:?}", other.map(|(_, r)| r)),
    }
    // A's fence did take B's next WAL id: B finds out on its next write and
    // stops (liveness); a restarted writer sees everything B acknowledged.
    let mut put = Box::pin(b.put("k", "lost"));
    assert!(poll(put.as_mut()).is_pending());
    assert!(matches!(block_on(b.flush_wal()), Err(Error::Fenced { .. })));
    drop(put);
    drop(b);
    let (c, _) = open(&w);
    assert_eq!(get(&c, "k").as_deref(), Some("from-b"));
}
