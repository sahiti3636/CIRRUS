//! M2b: WAL group commit and writer fencing (CLAUDE.md §4.3–4.4) under
//! hand-scripted interleavings.
//!
//! Interleavings are scripted with `GatedStore`, which can pause a chosen
//! request *before* it reaches the store or *after* it was applied but before
//! its response returns. Futures are polled by hand; dropping a future or a
//! writer is a crash at that await point.
//!
//! Every scenario ends by checking the fencing invariants against what is
//! actually in the store:
//!   - every acknowledged write is in a WAL object with id < the newest fence;
//!   - a fenced writer never wrote at an id above the id it was fenced at.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use cirrus_engine::Error;
use cirrus_engine::wal::{FlushOutcome, WalOptions, WalWriter, read_wal, wal_key};
use cirrus_format::{InternalKey, ValueKind, WalRecord};
use cirrus_runtime::{ManualClock, SeededRng, Timestamp, block_on};
use cirrus_storage::{Fault, ObjectStore, Op, PutMode, SimObjectStore, StoreError};

const ROOT: &str = "db/";

mod common;
use common::{GatedStore, ManualSleep, NoSleep, When, poll};

struct World {
    sim: Arc<SimObjectStore>,
    store: Arc<GatedStore>,
}

fn world() -> World {
    let sim = Arc::new(SimObjectStore::new(
        Arc::new(ManualClock::new(Timestamp::from_millis(1_000))),
        Arc::new(SeededRng::new(11)),
    ));
    World {
        store: GatedStore::new(sim.clone()),
        sim,
    }
}

fn opts() -> WalOptions {
    WalOptions {
        retry_backoff: Duration::ZERO,
        ..Default::default()
    }
}

fn open_fut(
    w: &World,
    epoch: u64,
    o: WalOptions,
) -> impl Future<Output = Result<WalWriter, Error>> + use<> {
    WalWriter::open(
        w.store.clone(),
        ROOT,
        0,
        epoch,
        Arc::new(SeededRng::new(1000 + epoch)),
        Arc::new(NoSleep),
        o,
    )
}

fn open(w: &World, epoch: u64) -> WalWriter {
    block_on(open_fut(w, epoch, opts())).expect("open")
}

fn rec(seq: u64) -> WalRecord {
    WalRecord {
        key: InternalKey::new(format!("k{seq}"), seq, ValueKind::Put),
        value: Bytes::from(format!("v{seq}")),
    }
}

/// seq -> (wal_id, writer_epoch) for every record durably in the WAL.
fn durable(w: &World) -> Vec<(u64, u64, u64)> {
    let objs = block_on(read_wal(&*w.sim, ROOT, 0)).expect("read wal");
    objs.iter()
        .flat_map(|o| {
            o.records
                .iter()
                .map(move |r| (r.key.seq, o.wal_id, o.writer_epoch))
        })
        .collect()
}

fn wal_ids(w: &World) -> Vec<(u64, u64)> {
    block_on(read_wal(&*w.sim, ROOT, 0))
        .expect("read wal")
        .iter()
        .map(|o| (o.wal_id, o.writer_epoch))
        .collect()
}

/// The fencing invariants (CLAUDE.md §4.4), checked against the store.
fn check_invariants(w: &World, acked: &[u64], newest_fence: u64) {
    let d = durable(w);
    for seq in acked {
        let found = d.iter().find(|(s, _, _)| s == seq);
        assert!(found.is_some(), "acked write {seq} is not in the WAL");
        let (_, wal_id, _) = found.expect("checked above");
        assert!(
            *wal_id < newest_fence,
            "acked write {seq} is at id {wal_id}, not below the fence {newest_fence}"
        );
    }
    let seqs: BTreeSet<_> = d.iter().map(|(s, _, _)| *s).collect();
    assert_eq!(seqs.len(), d.len(), "a record appears in two WAL objects");
}

fn acked(wal: &WalWriter, t: cirrus_engine::wal::Ticket) -> bool {
    let mut f = pin!(wal.wait_durable(t));
    matches!(poll(f.as_mut()), Poll::Ready(Ok(())))
}

fn fenced_err(wal: &WalWriter, t: cirrus_engine::wal::Ticket) -> bool {
    let mut f = pin!(wal.wait_durable(t));
    matches!(poll(f.as_mut()), Poll::Ready(Err(Error::Fenced { .. })))
}

// ------------------------------------------------------------------ basics

#[test]
fn first_writer_fences_id_1_and_group_commits() {
    let w = world();
    let wal = open(&w, 1);
    assert_eq!(wal.fence_id(), 1);

    let t1 = wal.append([rec(1), rec(2)]).expect("append");
    let t2 = wal.append([rec(3)]).expect("append");
    assert_eq!(t1, t2, "same batch until sealed");
    assert!(!acked(&wal, t1), "not acked before the PUT");
    assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::Wrote { wal_id: 2 }));
    assert!(acked(&wal, t1));

    let t3 = wal.append([rec(4)]).expect("append");
    assert!(t3 > t1);
    assert!(!acked(&wal, t3));
    assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::Wrote { wal_id: 3 }));
    assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::Idle));
    assert_eq!(
        wal_ids(&w),
        [(1, 1), (2, 1), (3, 1)],
        "fence object, then one object per batch"
    );
    assert_eq!(
        durable(&w).iter().map(|d| d.0).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
}

#[test]
fn needs_flush_at_flush_bytes() {
    let w = world();
    let wal = block_on(open_fut(
        &w,
        1,
        WalOptions {
            flush_bytes: 100,
            ..opts()
        },
    ))
    .expect("open");
    assert!(!wal.needs_flush());
    while !wal.needs_flush() {
        wal.append([rec(1)]).expect("append");
    }
    block_on(wal.flush()).expect("flush");
    assert!(!wal.needs_flush());
}

#[test]
fn fence_respects_replay_floor_even_if_wal_prefix_is_empty() {
    // GC may delete WAL ids <= replay_after_wal_id. A new writer must not
    // reuse them, or replay would skip its acked writes.
    let w = world();
    let wal = block_on(WalWriter::open(
        w.store.clone(),
        ROOT,
        41,
        1,
        Arc::new(SeededRng::new(1)),
        Arc::new(NoSleep),
        opts(),
    ))
    .expect("open");
    assert_eq!(wal.fence_id(), 42);
}

#[test]
fn group_commit_driver_flushes_on_each_interval_until_fenced() {
    let w = world();
    let sleep = Arc::new(ManualSleep::default());
    let wal = block_on(WalWriter::open(
        w.store.clone(),
        ROOT,
        0,
        1,
        Arc::new(SeededRng::new(3)),
        sleep.clone(),
        opts(),
    ))
    .expect("open");
    let mut driver = pin!(wal.run_group_commit());
    assert!(
        poll(driver.as_mut()).is_pending(),
        "waiting for the first interval"
    );

    let t = wal.append([rec(1)]).expect("append");
    assert!(poll(driver.as_mut()).is_pending());
    assert!(
        !acked(&wal, t),
        "nothing flushes before the interval elapses"
    );
    sleep.tick();
    assert!(
        poll(driver.as_mut()).is_pending(),
        "flushed, now waiting again"
    );
    assert!(acked(&wal, t));

    // A new writer fences this one; the driver stops with the fencing error.
    let _w2 = open(&w, 2);
    wal.append([rec(2)])
        .expect("append still buffers before the next flush");
    sleep.tick();
    assert_eq!(
        poll(driver.as_mut()),
        Poll::Ready(Error::Fenced { wal_id: 3 })
    );
}

// ------------------------------------------------------------------ fencing races

#[test]
fn clean_handover_fences_the_old_writer_permanently() {
    let w = world();
    let w1 = open(&w, 1);
    let t1 = w1.append([rec(1)]).expect("append");
    block_on(w1.flush()).expect("flush"); // id 2
    assert!(acked(&w1, t1));

    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 3);

    let t2 = w1.append([rec(2)]).expect("buffers fine");
    assert_eq!(block_on(w1.flush()), Err(Error::Fenced { wal_id: 3 }));
    assert!(fenced_err(&w1, t2), "unacked write fails with Fenced");
    assert_eq!(w1.append([rec(3)]), Err(Error::Fenced { wal_id: 3 }));
    let puts = w.sim.stats().put;
    assert_eq!(block_on(w1.flush()), Err(Error::Fenced { wal_id: 3 }));
    assert_eq!(
        w.sim.stats().put,
        puts,
        "a fenced writer issues no more PUTs (never skips ahead)"
    );

    assert_eq!(wal_ids(&w), [(1, 1), (2, 1), (3, 2)]);
    check_invariants(&w, &[1], w2.fence_id());
}

#[test]
fn zombie_race_for_n_plus_1_old_writer_wins() {
    // W2 lists (max = 2) and is about to claim 3; W1 writes 3 first and acks.
    let w = world();
    let w1 = open(&w, 1);
    w1.append([rec(1)]).expect("append");
    block_on(w1.flush()).expect("flush"); // id 2

    let gate = w.store.hold(Op::Put, wal_key(ROOT, 3), When::Before);
    let mut w2_open = pin!(open_fut(&w, 2, opts()));
    assert!(poll(w2_open.as_mut()).is_pending());
    assert!(gate.hit(), "W2 listed and is about to PUT its fence at 3");

    let t = w1.append([rec(2)]).expect("append");
    assert_eq!(block_on(w1.flush()), Ok(FlushOutcome::Wrote { wal_id: 3 }));
    assert!(acked(&w1, t), "W1 acks a write at id 3");

    gate.release();
    let Poll::Ready(Ok(w2)) = poll(w2_open.as_mut()) else {
        panic!("W2 open should finish")
    };
    assert_eq!(
        w2.fence_id(),
        4,
        "412 at 3, token not ours, re-list, claim 4"
    );

    let t3 = w1.append([rec(3)]).expect("append");
    assert_eq!(block_on(w1.flush()), Err(Error::Fenced { wal_id: 4 }));
    assert!(fenced_err(&w1, t3));
    assert_eq!(wal_ids(&w), [(1, 1), (2, 1), (3, 1), (4, 2)]);
    // W1's write acked at id 3 is below W2's fence: W2's replay covers it.
    check_invariants(&w, &[1, 2], w2.fence_id());
}

#[test]
fn zombie_race_for_n_plus_1_new_writer_wins() {
    // W1's PUT at 2 is delayed in the network; W2 claims 2 first.
    let w = world();
    let w1 = open(&w, 1);
    let t = w1.append([rec(1)]).expect("append");
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 2), When::Before);
    let mut flush = pin!(w1.flush());
    assert!(poll(flush.as_mut()).is_pending());
    assert!(gate.hit());

    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 2);

    gate.release();
    assert_eq!(
        poll(flush.as_mut()),
        Poll::Ready(Err(Error::Fenced { wal_id: 2 }))
    );
    assert!(
        fenced_err(&w1, t),
        "W1 never acks the write that lost the race"
    );
    assert_eq!(wal_ids(&w), [(1, 1), (2, 2)], "W1 did not move on to id 3");
    check_invariants(&w, &[], w2.fence_id());
}

#[test]
fn two_new_writers_race_for_the_same_fence() {
    let w = world();
    let w0 = open(&w, 1); // id 1
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 2), When::Before);
    let mut a = pin!(open_fut(&w, 2, opts()));
    assert!(poll(a.as_mut()).is_pending());
    let b = open(&w, 3); // claims 2
    gate.release();
    let Poll::Ready(Ok(a)) = poll(a.as_mut()) else {
        panic!("A should finish")
    };
    assert_eq!((b.fence_id(), a.fence_id()), (2, 3));
    // A is now the active writer; B and W0 are both fenced.
    assert_eq!(block_on(w0.flush()), Ok(FlushOutcome::Idle));
    w0.append([rec(1)]).expect("append");
    assert!(matches!(block_on(w0.flush()), Err(Error::Fenced { .. })));
    b.append([rec(2)]).expect("append");
    assert_eq!(block_on(b.flush()), Err(Error::Fenced { wal_id: 3 }));
}

// ------------------------------------------------------------------ ambiguous PUTs

#[test]
fn ambiguous_put_retried_and_resolved_as_our_own_success() {
    let w = world();
    let wal = open(&w, 1);
    let t = wal.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousApplied);
    // Attempt 1: applied, response lost. Attempt 2: 412. Read-back: our token.
    assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::Wrote { wal_id: 2 }));
    assert!(acked(&wal, t));
    assert_eq!(
        wal.fenced(),
        None,
        "412 on a retry of our own write is not fencing"
    );
    check_invariants(&w, &[1], 3);
}

#[test]
fn ambiguous_put_applied_then_crash_before_ack() {
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    let t = w1.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousApplied);
    assert!(matches!(
        block_on(w1.flush()),
        Err(Error::Store(StoreError::Ambiguous(_)))
    ));
    assert!(!acked(&w1, t), "not acked: outcome unknown");
    drop(w1); // crash

    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 3, "the applied object occupies 2");
    // A "maybe" write: never acked, but durable. Replay (M2c) will apply it,
    // which is allowed; it must just stay applied from now on.
    assert_eq!(durable(&w), [(1, 2, 1)]);
    check_invariants(&w, &[], w2.fence_id());
}

#[test]
fn ambiguous_put_not_applied_then_crash_before_ack() {
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    let t = w1.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousNotApplied);
    assert!(block_on(w1.flush()).is_err());
    assert!(!acked(&w1, t));
    drop(w1); // crash

    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 2, "id 2 was never written; W2 takes it");
    assert!(
        durable(&w).is_empty(),
        "the unacked write is gone, which is allowed"
    );
}

#[test]
fn ambiguous_put_applied_then_fenced_then_retry_acks_safely() {
    // W1's object at 2 landed but W1 didn't learn it; W2 fences at 3; W1's
    // retry of 2 gets 412 + its own token, so it acks. Safe: 2 < fence 3.
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    let t = w1.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousApplied);
    assert!(block_on(w1.flush()).is_err());

    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 3);

    assert_eq!(
        block_on(w1.flush()),
        Ok(FlushOutcome::Wrote { wal_id: 2 }),
        "retries the in-flight object, not new data"
    );
    assert!(acked(&w1, t));
    w1.append([rec(2)]).expect("append");
    assert_eq!(block_on(w1.flush()), Err(Error::Fenced { wal_id: 3 }));
    check_invariants(&w, &[1], w2.fence_id());
}

#[test]
fn ambiguous_put_not_applied_then_fenced_at_same_id_then_retry_is_fenced() {
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    let t = w1.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousNotApplied);
    assert!(block_on(w1.flush()).is_err());

    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 2);
    assert_eq!(
        block_on(w1.flush()),
        Err(Error::Fenced { wal_id: 2 }),
        "412 + someone else's token"
    );
    assert!(fenced_err(&w1, t));
    assert_eq!(wal_ids(&w), [(1, 1), (2, 2)]);
    check_invariants(&w, &[], w2.fence_id());
}

#[test]
fn object_vanishing_between_412_and_read_back_is_treated_as_fenced() {
    // W1's retry gets 412, but the object is gone before W1 reads its header
    // (deleted out from under it). W1 cannot prove the object was its own, so
    // it must stop rather than ack: acking would claim durability for bytes
    // that are not in the store.
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    let t = w1.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousApplied);
    assert!(block_on(w1.flush()).is_err());

    let gate = w.store.hold(Op::GetRange, wal_key(ROOT, 2), When::Before);
    let mut flush = pin!(w1.flush());
    assert!(
        poll(flush.as_mut()).is_pending(),
        "412 on retry; now reading the header back"
    );
    assert!(gate.hit());
    block_on(w.sim.delete(&wal_key(ROOT, 2))).expect("delete");
    gate.release();
    assert_eq!(
        poll(flush.as_mut()),
        Poll::Ready(Err(Error::Fenced { wal_id: 2 }))
    );
    assert!(fenced_err(&w1, t), "never acked");
}

#[test]
fn response_lost_after_apply_then_crash_mid_request() {
    // The PUT is applied; the writer crashes while waiting for the response.
    let w = world();
    let w1 = open(&w, 1);
    let t = w1.append([rec(1)]).expect("append");
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 2), When::After);
    {
        let mut flush = pin!(w1.flush());
        assert!(poll(flush.as_mut()).is_pending());
        assert!(gate.hit());
        assert!(!acked(&w1, t));
    } // flush future dropped: crash at this await point
    drop(w1);
    let w2 = open(&w, 2);
    assert_eq!(w2.fence_id(), 3);
    assert_eq!(durable(&w), [(1, 2, 1)]);
}

// ------------------------------------------------------------------ never skip ahead

#[test]
fn transient_failure_keeps_the_sealed_object_in_flight() {
    let w = world();
    let wal = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 2,
            ..opts()
        },
    ))
    .expect("open");
    let ta = wal.append([rec(1)]).expect("append");
    w.sim.inject(Op::Put, wal_key(ROOT, 2), Fault::Unavailable);
    w.sim.inject(Op::Put, wal_key(ROOT, 2), Fault::Unavailable);
    assert!(matches!(
        block_on(wal.flush()),
        Err(Error::Store(StoreError::Unavailable(_)))
    ));

    let tb = wal
        .append([rec(2)])
        .expect("new writes join the next batch");
    assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::Wrote { wal_id: 2 }));
    assert!(acked(&wal, ta));
    assert!(
        !acked(&wal, tb),
        "the retried object holds only the sealed batch"
    );
    assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::Wrote { wal_id: 3 }));
    assert!(acked(&wal, tb));
    assert_eq!(durable(&w), [(1, 2, 1), (2, 3, 1)]);
}

#[test]
fn concurrent_flush_is_serialized_and_cancellation_releases_it() {
    let w = world();
    let wal = open(&w, 1);
    let t = wal.append([rec(1)]).expect("append");
    let gate = w.store.hold(Op::Put, wal_key(ROOT, 2), When::Before);
    {
        let mut first = pin!(wal.flush());
        assert!(poll(first.as_mut()).is_pending());
        assert!(gate.hit());
        assert_eq!(block_on(wal.flush()), Ok(FlushOutcome::AlreadyRunning));
    } // first flush cancelled before its PUT reached the store
    assert_eq!(
        block_on(wal.flush()),
        Ok(FlushOutcome::Wrote { wal_id: 2 }),
        "same id, not skipped"
    );
    assert!(acked(&wal, t));
}

#[test]
fn crash_with_buffered_writes_loses_only_unacked_writes() {
    let w = world();
    let w1 = open(&w, 1);
    let t1 = w1.append([rec(1)]).expect("append");
    block_on(w1.flush()).expect("flush");
    let t2 = w1.append([rec(2)]).expect("append");
    assert!(acked(&w1, t1) && !acked(&w1, t2));
    drop(w1);
    let w2 = open(&w, 2);
    assert_eq!(durable(&w), [(1, 2, 1)]);
    check_invariants(&w, &[1], w2.fence_id());
}

#[test]
fn identical_record_batches_from_two_writers_are_told_apart_by_token() {
    // Both writers try to write byte-identical record batches at the same id
    // (content etags would be equal); only the token tells them apart.
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        7,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    w1.append([rec(1)]).expect("append");
    w.sim
        .inject(Op::Put, wal_key(ROOT, 2), Fault::AmbiguousNotApplied);
    assert!(block_on(w1.flush()).is_err());

    // A second process at the SAME epoch (misconfiguration) writes the same
    // records at id 2: identical bodies, different tokens.
    let w_same = block_on(WalWriter::open(
        w.store.clone(),
        ROOT,
        1,
        7,
        Arc::new(SeededRng::new(99)),
        Arc::new(NoSleep),
        opts(),
    ))
    .expect("open");
    assert_eq!(w_same.fence_id(), 2);
    assert_eq!(block_on(w1.flush()), Err(Error::Fenced { wal_id: 2 }));
}

/// W1 is fenced by W2 at 3, then W2 is fenced by W3 at 4. W1 (a paused
/// zombie) still targets id 3, W2's fencing object.
fn writer_chain() -> (World, WalWriter, cirrus_engine::wal::Ticket, WalWriter) {
    let w = world();
    let w1 = block_on(open_fut(
        &w,
        1,
        WalOptions {
            max_attempts: 1,
            ..opts()
        },
    ))
    .expect("open");
    w1.append([rec(1)]).expect("append");
    block_on(w1.flush()).expect("flush"); // id 2
    let t = w1.append([rec(2)]).expect("append");
    let _w2 = open(&w, 2); // fence 3
    let w3 = open(&w, 3); // fence 4
    assert_eq!(w3.fence_id(), 4);
    (w, w1, t, w3)
}

#[test]
fn zombie_two_takeovers_behind_is_still_fenced_by_the_retained_fence_object() {
    let (w, w1, t, w3) = writer_chain();
    assert_eq!(block_on(w1.flush()), Err(Error::Fenced { wal_id: 3 }));
    assert!(fenced_err(&w1, t));
    check_invariants(&w, &[1], w3.fence_id());
}

#[test]
fn deleting_a_superseded_fence_object_would_let_a_zombie_ack() {
    // Negative control for the GC rule "never delete ANY fencing object"
    // (docs/design.md §4.2): delete W2's superseded fence at 3, as a GC that
    // kept only the latest fence would, and the zombie's create-only PUT at 3
    // succeeds. W1 acks a write W3 never replayed (W3 fenced at 4 after
    // reading ids < 4). This test asserts the BAD outcome on purpose: it
    // shows the rule is load-bearing. If it ever starts failing, fencing no
    // longer depends on the rule and docs/design.md §4.2 should be revisited.
    let (w, w1, t, _w3) = writer_chain();
    block_on(w.sim.delete(&wal_key(ROOT, 3))).expect("rule-violating GC");
    assert_eq!(block_on(w1.flush()), Ok(FlushOutcome::Wrote { wal_id: 3 }));
    assert!(
        acked(&w1, t),
        "zombie acked a write below the newest fence (4) that was never replayed"
    );
}

#[test]
fn gated_store_sanity() {
    // The harness itself: a Before gate holds the request un-applied.
    let w = world();
    let g = w.store.hold(Op::Put, "x", When::Before);
    let mut f = pin!(w.store.put("x", Bytes::from_static(b"1"), PutMode::Create));
    assert!(poll(f.as_mut()).is_pending());
    assert!(w.sim.peek("x").is_none());
    g.release();
    assert!(matches!(poll(f.as_mut()), Poll::Ready(Ok(_))));
}
