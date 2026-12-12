//! M3b: the compactor (docs/design.md §8) against a live writer, under
//! hand-scripted interleavings, crash points and a model-checked property
//! test.

mod common;

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use cirrus_engine::manifest::{manifest_key, parse_manifest_version};
use cirrus_engine::wal::WalOptions;
use cirrus_engine::{
    Compaction, CompactionPolicy, Compactor, CompactorOptions, Db, DbOptions, Env, Error,
    MemtableFlush, RetryPolicy,
};
use cirrus_format::{Manifest, SstReader, SstReaderOptions, SstWriterOptions};
use cirrus_runtime::{ManualClock, SeededRng, Timestamp, block_on};
use cirrus_storage::{Fault, ObjectReader, ObjectStore, Op, SimObjectStore};
use common::{GatedStore, NoSleep, When, poll};
use proptest::prelude::*;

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

fn env(w: &World) -> Env {
    let seed = w.seed.get();
    w.seed.set(seed + 1);
    Env {
        store: w.store.clone(),
        clock: Arc::new(ManualClock::new(Timestamp::from_millis(5_000 + seed))),
        rng: Arc::new(SeededRng::new(seed)),
        sleep: Arc::new(NoSleep),
    }
}

fn db_opts() -> DbOptions {
    DbOptions {
        root: ROOT.to_owned(),
        wal: WalOptions {
            retry_backoff: Duration::ZERO,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn policy() -> CompactionPolicy {
    CompactionPolicy {
        l0_trigger: 2,
        ..Default::default()
    }
}

fn copts(policy: CompactionPolicy, max_attempts: u32) -> CompactorOptions {
    CompactorOptions {
        root: ROOT.to_owned(),
        policy,
        retry: RetryPolicy {
            max_attempts,
            backoff: Duration::ZERO,
        },
        ..Default::default()
    }
}

fn open_db(w: &World) -> Db {
    block_on(Db::open(env(w), db_opts())).expect("open").0
}

fn open_compactor_with(w: &World, o: CompactorOptions) -> Compactor {
    block_on(Compactor::open(env(w), o)).expect("compactor open")
}

fn open_compactor(w: &World) -> Compactor {
    open_compactor_with(w, copts(policy(), 8))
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

fn flush(db: &Db) -> MemtableFlush {
    block_on(db.flush_memtable()).expect("flush")
}

fn get(db: &Db, k: &str) -> Option<String> {
    block_on(db.get(k.as_bytes()))
        .expect("get")
        .map(|v| String::from_utf8(v.to_vec()).expect("utf8"))
}

fn scan(db: &Db) -> Vec<(String, String)> {
    block_on(db.scan(b"", None))
        .expect("scan")
        .into_iter()
        .map(|(k, v)| {
            (
                String::from_utf8(k.to_vec()).expect("utf8"),
                String::from_utf8(v.to_vec()).expect("utf8"),
            )
        })
        .collect()
}

fn versions(w: &World) -> Vec<u64> {
    let mut v: Vec<u64> = w
        .sim
        .keys()
        .iter()
        .filter_map(|k| parse_manifest_version(ROOT, k))
        .collect();
    v.sort_unstable();
    v
}

fn latest(w: &World) -> Manifest {
    let v = *versions(w).last().expect("a manifest exists");
    let (data, _) = w.sim.peek(&manifest_key(ROOT, v)).expect("exists");
    Manifest::decode(&data).expect("valid").1
}

fn sst_keys(w: &World) -> Vec<String> {
    w.sim
        .keys()
        .into_iter()
        .filter(|k| k.starts_with("db/sst/"))
        .collect()
}

fn referenced(m: &Manifest) -> Vec<String> {
    let mut v: Vec<String> = m
        .all_ssts()
        .map(|s| cirrus_engine::db::sst_key(ROOT, s.id))
        .collect();
    v.sort();
    v
}

/// Writes `pairs` and flushes them as one L0 SST.
fn flushed(db: &Db, pairs: &[(&str, &str)]) {
    for (k, v) in pairs {
        put_acked(db, k, v);
    }
    assert!(matches!(flush(db), MemtableFlush::Committed { .. }));
}

/// `(job_id, manifest_version)` of a committed compaction.
fn committed(c: Compaction) -> (u64, u64) {
    match c {
        Compaction::Committed {
            job_id,
            manifest_version,
            ..
        } => Ok((job_id, manifest_version)),
        other => Err(other),
    }
    .expect("a committed compaction")
}

// ------------------------------------------------------------------ basics

#[test]
fn opening_a_compactor_bumps_only_the_compactor_epoch() {
    let w = world();
    let db = open_db(&w);
    let before = latest(&w);
    let c = open_compactor(&w);
    let after = latest(&w);
    assert_eq!(c.epoch(), 1);
    assert_eq!(after.compactor_epoch, 1);
    assert_eq!(
        Manifest {
            version: before.version,
            compactor_epoch: before.compactor_epoch,
            ..after.clone()
        },
        before,
        "nothing else changed"
    );
    // The writer is not fenced by it: its next flush rebases over it.
    flushed(&db, &[("a", "1")]);
    assert_eq!(latest(&w).compactor_epoch, 1);
    assert_eq!(open_compactor(&w).epoch(), 2);
}

#[test]
fn compaction_merges_l0_into_a_sorted_run_and_keeps_the_newest_versions() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w);
    assert_eq!(block_on(c.compact()).expect("compact"), Compaction::Nothing);
    flushed(&db, &[("a", "1"), ("b", "1"), ("c", "1")]);
    flushed(&db, &[("a", "2")]);
    del_acked(&db, "b");
    flushed(&db, &[]);
    let (job, _) = committed(block_on(c.compact()).expect("compact"));
    assert_eq!(job, 1);
    let m = latest(&w);
    assert!(m.l0.is_empty());
    assert_eq!(m.sorted_runs.len(), 1);
    assert_eq!(m.sorted_runs[0].id, 1, "run id = job id");
    assert_eq!(m.last_compaction_id, 1);
    let out = &m.sorted_runs[0].ssts;
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].num_entries, 2,
        "one version per key; b's tombstone dropped (no older run exists)"
    );
    // Seqs and the flush marker are untouched by compaction.
    assert_eq!(block_on(db.refresh_manifest()).expect("refresh"), m.version);
    assert_eq!(get(&db, "a").as_deref(), Some("2"));
    assert_eq!(get(&db, "b"), None);
    assert_eq!(
        scan(&db),
        vec![("a".into(), "2".into()), ("c".into(), "1".into())]
    );
    drop(db);
    let db = open_db(&w);
    assert_eq!(
        scan(&db),
        vec![("a".into(), "2".into()), ("c".into(), "1".into())]
    );
}

#[test]
fn outputs_are_split_into_non_overlapping_ssts() {
    let w = world();
    let db = open_db(&w);
    let mut o = copts(policy(), 8);
    o.policy.target_sst_bytes = 1; // every key closes an SST
    o.sst = SstWriterOptions::default();
    let c = open_compactor_with(&w, o);
    flushed(&db, &[("a", "1"), ("c", "1"), ("e", "1")]);
    flushed(&db, &[("b", "2"), ("d", "2")]);
    committed(block_on(c.compact()).expect("compact"));
    let run = &latest(&w).sorted_runs[0];
    assert_eq!(run.ssts.len(), 5);
    assert!(
        run.ssts
            .windows(2)
            .all(|p| p[0].last_key.user_key < p[1].first_key.user_key)
    );
    block_on(db.refresh_manifest()).expect("refresh");
    for k in ["a", "b", "c", "d", "e"] {
        assert!(get(&db, k).is_some(), "{k}");
    }
    assert_eq!(scan(&db).len(), 5);
}

#[test]
fn a_tombstone_survives_while_an_older_version_sits_in_an_unmerged_run() {
    let w = world();
    let db = open_db(&w);
    // size_ratio 0: jobs never pull a run in unless the run count forces it.
    let c = open_compactor_with(
        &w,
        copts(
            CompactionPolicy {
                l0_trigger: 1,
                size_ratio: 0,
                ..Default::default()
            },
            8,
        ),
    );
    flushed(&db, &[("k", "old"), ("x", "1")]);
    committed(block_on(c.compact()).expect("compact")); // run 1 holds k=old
    del_acked(&db, "k");
    flushed(&db, &[]);
    committed(block_on(c.compact()).expect("compact")); // L0 only; run 1 untouched
    let m = latest(&w);
    assert_eq!(m.sorted_runs.len(), 2);
    assert_eq!(
        m.sorted_runs[0].ssts[0].num_entries, 1,
        "the tombstone is kept: run 1 below still holds k=old"
    );
    block_on(db.refresh_manifest()).expect("refresh");
    assert_eq!(get(&db, "k"), None, "dropping it would resurrect k=old");
    assert_eq!(scan(&db), vec![("x".into(), "1".into())]);
    drop(db);
    let db = open_db(&w);
    assert_eq!(get(&db, "k"), None);

    // A job that reaches the bottom-most run may drop it.
    let c2 = open_compactor_with(
        &w,
        copts(
            CompactionPolicy {
                l0_trigger: 1,
                max_sorted_runs: 1,
                ..Default::default()
            },
            8,
        ),
    );
    committed(block_on(c2.compact()).expect("compact"));
    let m = latest(&w);
    assert_eq!(m.sorted_runs.len(), 1);
    assert_eq!(
        m.all_ssts().map(|s| s.num_entries).sum::<u64>(),
        1,
        "only x"
    );
    block_on(db.refresh_manifest()).expect("refresh");
    assert_eq!(get(&db, "k"), None);
    assert_eq!(get(&db, "x").as_deref(), Some("1"));
}

// ------------------------------------------- interleavings with the writer

/// The writer flushes after the compactor read the manifest, before its
/// commit: the compactor loses the CAS, rebases, and keeps the new L0 SST.
#[test]
fn writer_flush_between_compactor_read_and_commit() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w);
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    let v = latest(&w).version;
    let gate = w
        .store
        .hold(Op::Put, manifest_key(ROOT, v + 1), When::Before);
    let mut job = pin!(c.compact());
    assert!(poll(job.as_mut()).is_pending());
    assert!(
        gate.hit(),
        "compactor read v{v}, merged, and is about to commit"
    );

    flushed(&db, &[("c", "1")]); // takes v+1
    let new_l0 = latest(&w).l0[0].id;
    gate.release();
    let (_, version) = committed(match poll(job.as_mut()) {
        Poll::Ready(r) => r.expect("compact"),
        Poll::Pending => Compaction::Nothing,
    });
    assert_eq!(version, v + 2, "rebased on the writer's commit");
    let m = latest(&w);
    assert_eq!(
        m.l0.iter().map(|s| s.id).collect::<Vec<_>>(),
        vec![new_l0],
        "the concurrent flush's SST is still in L0"
    );
    assert_eq!(m.sorted_runs.len(), 1);
    block_on(db.refresh_manifest()).expect("refresh");
    for k in ["a", "b", "c"] {
        assert_eq!(get(&db, k).as_deref(), Some("1"), "{k}");
    }
}

/// The compactor commits after the writer's flush took its base, before its
/// commit: the writer loses the CAS, rebases, and keeps the compacted run.
#[test]
fn compactor_commit_between_writer_flush_read_and_commit() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w);
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    put_acked(&db, "c", "1");
    let v = latest(&w).version;
    let gate = w
        .store
        .hold(Op::Put, manifest_key(ROOT, v + 1), When::Before);
    let mut fl = pin!(db.flush_memtable());
    assert!(poll(fl.as_mut()).is_pending());
    assert!(
        gate.hit(),
        "the writer uploaded its SST and is about to commit"
    );

    let (_, cv) = committed(block_on(c.compact()).expect("compact"));
    assert_eq!(
        cv,
        v + 1,
        "the compactor took the version the writer wanted"
    );
    let run = latest(&w).sorted_runs[0].clone();
    gate.release();
    let r = match poll(fl.as_mut()) {
        Poll::Ready(r) => r.expect("flush"),
        Poll::Pending => MemtableFlush::Nothing,
    };
    assert!(
        matches!(r, MemtableFlush::Committed { manifest_version, .. } if manifest_version == v + 2),
        "{r:?}"
    );
    let m = latest(&w);
    assert_eq!(
        m.sorted_runs,
        vec![run],
        "the compacted run survives the rebase"
    );
    assert_eq!(m.l0.len(), 1, "plus the writer's new SST");
    assert_eq!(m.last_compaction_id, 1);
    for k in ["a", "b", "c"] {
        assert_eq!(get(&db, k).as_deref(), Some("1"), "{k}");
    }
}

/// The compactor's commit lands but its response is lost; the writer then
/// flushes on top; the compactor's retry must see "already applied" via the
/// marker (its outputs' presence is not the test) and write nothing.
#[test]
fn compactor_retry_after_writer_flush_does_nothing() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor_with(&w, copts(policy(), 1));
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    let v = latest(&w).version;
    w.sim
        .inject(Op::Put, manifest_key(ROOT, v + 1), Fault::AmbiguousApplied);
    assert!(
        matches!(block_on(c.compact()), Err(Error::Store(_))),
        "outcome unknown"
    );
    assert_eq!(latest(&w).last_compaction_id, 1, "but it landed");

    flushed(&db, &[("c", "1")]);
    let (ssts_before, versions_before) = (sst_keys(&w).len(), versions(&w));
    assert_eq!(
        block_on(c.compact()).expect("retry"),
        Compaction::AlreadyApplied { job_id: 1 }
    );
    assert_eq!(versions(&w), versions_before, "no new manifest");
    assert_eq!(sst_keys(&w).len(), ssts_before, "no new SSTs");
    let m = latest(&w);
    assert_eq!(m.sorted_runs.len(), 1);
    assert_eq!(m.l0.len(), 1);
    block_on(db.refresh_manifest()).expect("refresh");
    for k in ["a", "b", "c"] {
        assert_eq!(get(&db, k).as_deref(), Some("1"), "{k}");
    }
}

/// The writer-side mirror (docs/design.md §6), now with the real compactor:
/// the flush commit lands, its response is lost, the compactor merges that
/// SST away, and the flush retry must do nothing.
#[test]
fn flush_retry_after_real_compaction_moved_the_sst_does_nothing() {
    let w = world();
    let mut o = db_opts();
    o.wal.max_attempts = 1;
    let db = block_on(Db::open(env(&w), o)).expect("open").0;
    let c = open_compactor_with(
        &w,
        copts(
            CompactionPolicy {
                l0_trigger: 1,
                ..Default::default()
            },
            8,
        ),
    );
    put_acked(&db, "a", "1");
    let v = latest(&w).version;
    w.sim
        .inject(Op::Put, manifest_key(ROOT, v + 1), Fault::AmbiguousApplied);
    assert!(block_on(db.flush_memtable()).is_err(), "outcome unknown");
    committed(block_on(c.compact()).expect("compact"));
    let m = latest(&w);
    assert!(m.l0.is_empty(), "the flushed SST was merged into a run");

    let r = block_on(db.flush_memtable()).expect("retry");
    assert!(
        matches!(r, MemtableFlush::Committed { manifest_version, .. } if manifest_version == m.version),
        "{r:?}"
    );
    assert_eq!(latest(&w), m, "nothing new was committed");
    assert_eq!(m.all_ssts().count(), 1, "one reference to a's data");
    assert_eq!(flush(&db), MemtableFlush::Nothing);
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    drop(db);
    assert_eq!(get(&open_db(&w), "a").as_deref(), Some("1"));
}

// ------------------------------------------------ fencing and crash points

#[test]
fn a_stale_compactor_is_epoch_fenced() {
    let w = world();
    let db = open_db(&w);
    let old = open_compactor(&w);
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    let _new = open_compactor(&w);
    let before = versions(&w);
    assert!(matches!(
        block_on(old.compact()),
        Err(Error::EpochFenced {
            mine: 1,
            current: 2
        })
    ));
    assert_eq!(
        versions(&w),
        before,
        "the stale compactor committed nothing"
    );
}

/// The stale compactor had already merged and uploaded when the new one
/// took over, and the new one then committed its own job with the *same*
/// id. The stale retry must be fenced, not told "already applied" (epoch is
/// checked before the marker, docs/design.md §8.3).
#[test]
fn a_stale_compactors_pending_job_is_epoch_fenced() {
    let w = world();
    let db = open_db(&w);
    let old = open_compactor_with(&w, copts(policy(), 1));
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    let v = latest(&w).version;
    w.sim
        .inject(Op::Put, manifest_key(ROOT, v + 1), Fault::Unavailable);
    assert!(block_on(old.compact()).is_err(), "commit not applied");
    assert_eq!(latest(&w).version, v);

    let new = open_compactor(&w);
    let (job, _) = committed(block_on(new.compact()).expect("compact"));
    assert_eq!(job, 1, "the same job id the stale compactor holds");
    let before = versions(&w);
    assert!(matches!(
        block_on(old.compact()),
        Err(Error::EpochFenced {
            mine: 1,
            current: 2
        })
    ));
    assert_eq!(
        versions(&w),
        before,
        "the stale compactor committed nothing"
    );
    let m = latest(&w);
    assert_eq!((m.compactor_epoch, m.last_compaction_id), (2, 1));
    // The stale job is dropped: asking again is still fenced, never a retry.
    assert!(matches!(
        block_on(old.compact()),
        Err(Error::EpochFenced { .. })
    ));
}

/// Crash after uploading outputs, before the commit: the outputs are orphans
/// no manifest references, and the next compactor's job works.
#[test]
fn crash_after_outputs_before_commit_leaves_orphans_and_the_next_job_works() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w);
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "2")]);
    let v = latest(&w).version;
    let gate = w
        .store
        .hold(Op::Put, manifest_key(ROOT, v + 1), When::Before);
    {
        let mut job = pin!(c.compact());
        assert!(poll(job.as_mut()).is_pending());
        assert!(gate.hit());
    } // crash: the job future and the process are gone
    drop(c);
    let m = latest(&w);
    assert_eq!(m.version, v);
    let orphans: Vec<String> = sst_keys(&w)
        .into_iter()
        .filter(|k| !referenced(&m).contains(k))
        .collect();
    assert_eq!(orphans.len(), 1, "the crashed job's output");

    let c2 = open_compactor(&w);
    let (job, _) = committed(block_on(c2.compact()).expect("compact"));
    assert_eq!(
        job, 1,
        "the crashed job never committed, so its id is reused"
    );
    let m = latest(&w);
    assert!(
        !referenced(&m).contains(&orphans[0]),
        "still an orphan (GC's job)"
    );
    block_on(db.refresh_manifest()).expect("refresh");
    assert_eq!(get(&db, "a").as_deref(), Some("1"));
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

/// Commit applied, response lost, then a retry inside the same call: the
/// create-only PUT fails, and the header token proves the version is ours.
#[test]
fn ambiguous_compaction_commit_is_resolved_by_token() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor(&w);
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    let v = latest(&w).version;
    w.sim
        .inject(Op::Put, manifest_key(ROOT, v + 1), Fault::AmbiguousApplied);
    let (job, version) = committed(block_on(c.compact()).expect("compact"));
    assert_eq!((job, version), (1, v + 1));
    assert_eq!(versions(&w).last(), Some(&(v + 1)), "exactly one commit");
}

/// Commit applied, response lost, retries exhausted, process crashed: the
/// next compactor sees the marker and picks a fresh job, never redoing it.
#[test]
fn crash_after_an_ambiguous_commit_is_resolved_by_the_marker() {
    let w = world();
    let db = open_db(&w);
    let c = open_compactor_with(&w, copts(policy(), 1));
    flushed(&db, &[("a", "1")]);
    flushed(&db, &[("b", "1")]);
    let v = latest(&w).version;
    w.sim
        .inject(Op::Put, manifest_key(ROOT, v + 1), Fault::AmbiguousApplied);
    assert!(block_on(c.compact()).is_err());
    drop(c);
    let c2 = open_compactor(&w);
    assert_eq!(
        block_on(c2.compact()).expect("compact"),
        Compaction::Nothing
    );
    let m = latest(&w);
    assert_eq!((m.last_compaction_id, m.sorted_runs.len()), (1, 1));
    flushed(&db, &[("c", "1")]);
    flushed(&db, &[("d", "1")]);
    let (job, _) = committed(block_on(c2.compact()).expect("compact"));
    assert_eq!(job, 2);
}

// --------------------------------------------------------- property test

#[derive(Clone, Debug)]
enum Step {
    Put(u8),
    Delete(u8),
    Flush,
    Compact,
    Refresh,
    ReopenWriter,
    ReopenCompactor,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => (0u8..6).prop_map(Step::Put),
        2 => (0u8..6).prop_map(Step::Delete),
        3 => Just(Step::Flush),
        3 => Just(Step::Compact),
        1 => Just(Step::Refresh),
        1 => Just(Step::ReopenWriter),
        1 => Just(Step::ReopenCompactor),
    ]
}

fn arb_policy() -> impl Strategy<Value = CompactionPolicy> {
    (
        1usize..4,
        0u64..4,
        1usize..4,
        prop_oneof![Just(1u64), Just(1 << 20)],
    )
        .prop_map(
            |(l0_trigger, size_ratio, max_sorted_runs, target_sst_bytes)| CompactionPolicy {
                l0_trigger,
                size_ratio,
                max_sorted_runs,
                target_sst_bytes,
            },
        )
}

fn check(db: &Db, model: &BTreeMap<String, String>) -> Result<(), TestCaseError> {
    for i in 0..6u8 {
        let k = format!("k{i}");
        prop_assert_eq!(get(db, &k), model.get(&k).cloned(), "get {}", k);
    }
    let want: Vec<(String, String)> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    prop_assert_eq!(scan(db), want, "full scan");
    let sub: Vec<(String, String)> = model
        .range("k1".to_owned().."k4".to_owned())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let got: Vec<(String, String)> = block_on(db.scan(b"k1", Some(b"k4")))
        .expect("scan")
        .into_iter()
        .map(|(k, v)| {
            (
                String::from_utf8(k.to_vec()).expect("utf8"),
                String::from_utf8(v.to_vec()).expect("utf8"),
            )
        })
        .collect();
    prop_assert_eq!(got, sub, "range scan");
    Ok(())
}

/// Structure: runs don't overlap; L0 and runs hold every acknowledged key's
/// data somewhere (checked via reads), and every referenced SST opens.
fn check_structure(w: &World) -> Result<(), TestCaseError> {
    let m = latest(w);
    for r in &m.sorted_runs {
        prop_assert!(
            r.ssts
                .windows(2)
                .all(|p| p[0].last_key.user_key < p[1].first_key.user_key)
        );
    }
    for s in m.all_ssts() {
        let store: Arc<dyn ObjectStore> = w.sim.clone();
        let r = block_on(SstReader::open(
            ObjectReader::new(store, cirrus_engine::db::sst_key(ROOT, s.id)),
            &SstReaderOptions::default(),
        ));
        prop_assert!(r.is_ok(), "referenced SST {} opens", s.id);
    }
    Ok(())
}

proptest! {

    /// Random puts, deletes, flushes, compactions, manifest refreshes and
    /// restarts; after every step every `get` and two scans match a
    /// `BTreeMap` of acknowledged writes, on the writer and (after each
    /// compaction) on a freshly opened writer reading the compacted manifest.
    #[test]
    fn reads_match_the_model_under_any_interleaving(
        steps in proptest::collection::vec(step(), 1..40),
        policy in arb_policy(),
    ) {
        let w = world();
        let mut db = open_db(&w);
        let mut c = open_compactor_with(&w, copts(policy.clone(), 8));
        let mut model = BTreeMap::new();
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
                }
                Step::Compact => {
                    block_on(c.compact()).expect("compact");
                }
                Step::Refresh => {
                    block_on(db.refresh_manifest()).expect("refresh");
                }
                Step::ReopenWriter => {
                    drop(db);
                    db = open_db(&w);
                }
                Step::ReopenCompactor => {
                    c = open_compactor_with(&w, copts(policy.clone(), 8));
                }
            }
            check(&db, &model)?;
            if matches!(s, Step::Compact) {
                // A fresh writer reads the compacted manifest directly.
                drop(db);
                db = open_db(&w);
                check(&db, &model)?;
            }
        }
        check_structure(&w)?;
        drop(db);
        check(&open_db(&w), &model)?;
    }
}
