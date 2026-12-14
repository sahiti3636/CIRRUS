//! Scripted simulator scenarios (docs/design.md §11.6): interleavings that
//! random seeds reach rarely, forced with delay rules, pauses and one-shot
//! faults. Every scenario runs the full checker set, and also asserts from
//! the trace that the interleaving it is about really happened, so a change
//! in timing can't turn it into a test of nothing.
//!
//! Process instances are numbered in start order: writer#1, compactor#2,
//! replica#3, then whatever starts later.

use cirrus_sim::net::Component;
use cirrus_sim::sim::{ClientOp, DelayRuleSpec, Event, Target, Who};
use cirrus_sim::{Config, Outcome, Workload, run};
use cirrus_storage::{Fault, Op};

fn config(seed: u64) -> Config {
    Config {
        replicas: 1,
        keys: 4,
        duration_ns: 20_000_000_000,
        retention: 1,
        l0_trigger: 2,
        memtable_bytes: 1 << 20,
        store_offset_ns: 0,
        skew_ns: 0,
        keep_trace: true,
        ..Config::quiet(seed)
    }
}

fn delay(
    at_ms: u64,
    op: Op,
    prefix: &str,
    instance: Option<u32>,
    before_ms: u64,
) -> (u64, DelayRuleSpec) {
    (
        at_ms,
        DelayRuleSpec {
            op,
            key_prefix: prefix.to_owned(),
            component: instance.map(|_| Component::Writer),
            instance,
            before_ms,
            after_ms: 0,
        },
    )
}

fn put(key: usize) -> ClientOp {
    ClientOp::Put {
        key,
        target: Target::Writer,
    }
}

fn get(key: usize) -> ClientOp {
    ClientOp::Get {
        key,
        target: Target::Writer,
    }
}

fn think(ms: u64) -> ClientOp {
    ClientOp::Think { ms }
}

fn has(o: &Outcome, needle: &str) -> bool {
    o.trace.iter().any(|l| l.contains(needle))
}

/// Index of the first trace line containing `needle`.
fn at(o: &Outcome, needle: &str) -> Option<usize> {
    o.trace.iter().position(|l| l.contains(needle))
}

fn assert_passed(o: &Outcome) {
    if std::env::var_os("SCENARIO_TRACE").is_some() {
        eprintln!("{}", o.trace.join("\n"));
    }
    assert!(
        o.passed(),
        "violations: {:#?}\ntrace tail:\n{}",
        o.violations,
        o.trace_tail.join("\n")
    );
}

/// B-15. writer#1 bumps the epoch, then is paused before its WAL fence;
/// writer#4 takes over completely; writer#1 resumes and fences the WAL
/// above writer#4. It must give up (and its restart becomes the newest
/// writer). Without the post-fence epoch check, writer#1 acknowledges a
/// write that writer#4, the writer with the newest epoch, can't see.
#[test]
fn a_writer_paused_between_epoch_bump_and_wal_fence_gives_up() {
    let cfg = config(15);
    let wl = Workload {
        clients: vec![vec![
            think(2_550),
            ClientOp::Put {
                key: 0,
                target: Target::Zombie,
            },
            think(30),
            get(0),
            think(600),
            put(1),
            get(1),
        ]],
        events: vec![(300, Event::TakeoverWriter { pause_ms: 2_000 })],
        delays: vec![delay(0, Op::List, "db/wal/", Some(1), 500)],
        faults: vec![],
    };
    let o = run(&cfg, &wl, false);
    assert_passed(&o);
    assert!(
        has(&o, "writer#4 open: Recovery { writer_epoch: 2"),
        "writer#4 took over"
    );
    assert!(
        has(&o, "writer#1 open failed: epoch fenced"),
        "writer#1 gave up after fencing the WAL"
    );
}

/// The fence floor (docs/design.md §4.2): GC deletes every WAL object up to
/// `replay_after_wal_id`; a writer restarted after that must fence above
/// `replay_after_wal_id`, not above the listed max (only fencing objects
/// are left). Otherwise its writes land at ids replay skips: a crash before
/// the next flush loses them.
#[test]
fn a_writer_restarted_after_gc_emptied_the_wal_fences_above_replay_after() {
    let cfg = config(16);
    let wl = Workload {
        clients: vec![vec![
            think(300),
            put(0),
            put(1),
            put(2),
            think(12_850),
            put(3),
            think(1_500),
            get(3),
        ]],
        events: vec![
            (13_000, Event::CrashWriter),
            (13_050, Event::StartWriter),
            (13_400, Event::CrashWriter),
            (13_450, Event::StartWriter),
        ],
        delays: vec![],
        faults: vec![],
    };
    let o = run(&cfg, &wl, false);
    assert_passed(&o);
    let deleted_wals = o
        .trace
        .iter()
        .filter(|l| l.contains("Gc#2 Delete db/wal/"))
        .count();
    assert!(
        deleted_wals >= 3,
        "GC emptied the WAL ({deleted_wals} deletes)"
    );
    let restart = at(&o, "writer#6 open").expect("writer#6 opened");
    let gc = at(&o, "Gc#2 Delete db/wal/").expect("gc deleted WAL objects");
    assert!(gc < restart, "GC ran before the restart");
    assert!(
        has(&o, "c0 k03 := Some(\"c0-5\") -> acked"),
        "the write after the restart was acked"
    );
}

/// The zombie wins the race for WAL id n+1 (CLAUDE.md §4.4): writer#4 lists
/// max = 1 and tries id 2, but writer#1's PUT of id 2 lands first. writer#4
/// must re-list and fence at 3, and replay writer#1's write at id 2.
#[test]
fn the_zombie_wins_the_race_for_the_next_wal_id() {
    let cfg = config(17);
    let wl = Workload {
        clients: vec![vec![think(500), put(0), think(1_500), get(0)]],
        events: vec![(600, Event::TakeoverWriter { pause_ms: 1 })],
        delays: vec![
            delay(400, Op::Put, "db/wal/", Some(1), 300),
            delay(400, Op::Put, "db/wal/", Some(4), 500),
        ],
        faults: vec![],
    };
    let o = run(&cfg, &wl, false);
    assert_passed(&o);
    assert!(has(
        &o,
        "Writer#1 Put db/wal/00000000000000000002.wal -> ok"
    ));
    assert!(has(
        &o,
        "Writer#4 Put db/wal/00000000000000000002.wal -> precondition failed"
    ));
    // Replay covers ids 1..3: writer#1's fence and its write at 2.
    assert!(has(
        &o,
        "writer#4 open: Recovery { writer_epoch: 2, manifest_version: 3, fence_id: 3, replayed_objects: 2, replayed_records: 1"
    ));
    assert!(has(&o, "c0 k00 := Some(\"c0-1\") -> acked"));
    assert!(has(&o, "c0 get k00 via writer#4 = Some(\"c0-1\")"));
}

/// Faults that make a manifest commit's outcome unknown: the create lands,
/// its response is lost, and reading it back fails until the request
/// retries run out.
fn unknown_commit(at_ms: u64) -> Vec<(u64, Op, String, Fault)> {
    let mut f = vec![(
        at_ms,
        Op::Put,
        "db/manifest/".to_owned(),
        Fault::AmbiguousApplied,
    )];
    // The create's read-back (comparing write tokens) is a ranged GET;
    // plain GETs (other processes loading the manifest) are left alone.
    for _ in 0..8 {
        f.push((
            at_ms,
            Op::GetRange,
            "db/manifest/".to_owned(),
            Fault::Unavailable,
        ));
    }
    f
}

/// Ambiguous flush commit → compaction → flush retry (docs/design.md §8.3):
/// the flush's manifest commit lands but the writer can't tell; the
/// compactor then moves that SST into a run; the writer's retry must see
/// its own commit through the `flushed_seq` marker and do nothing, not
/// add the SST again.
#[test]
fn an_ambiguous_flush_commit_then_a_compaction_then_the_retry() {
    let cfg = Config {
        l0_trigger: 1,
        ..config(18)
    };
    let wl = Workload {
        clients: vec![vec![
            think(200),
            put(0),
            put(1),
            think(3_000),
            get(0),
            get(1),
        ]],
        events: vec![],
        delays: vec![],
        faults: unknown_commit(900),
    };
    let o = run(&cfg, &wl, false);
    assert_passed(&o);
    // The flush's create of version 3 landed but its response was lost,
    // and reading it back failed: outcome unknown, the flush keeps trying.
    let lost = at(
        &o,
        "Writer#1 Put db/manifest/00000000000000000003.pb -> precondition failed",
    )
    .expect("the flush's own create came back as taken");
    let compacted = at(
        &o,
        "compactor#2: Committed { job_id: 1, manifest_version: 4",
    )
    .expect("the compactor moved the SST meanwhile");
    let done = at(&o, "writer#1 flush: Committed { manifest_version: 4")
        .expect("the retry rebased onto the compaction and found its flush applied");
    assert!(
        lost < compacted && compacted < done,
        "{lost} < {compacted} < {done}"
    );
    assert!(
        !has(&o, "Writer#1 Put db/manifest/00000000000000000005.pb"),
        "the SST was not added a second time"
    );
}

/// Ambiguous compactor commit: the compactor's manifest create lands but it
/// can't tell; its retry must recognise the job through `last_compaction_id`
/// (AlreadyApplied), never merge the inputs again.
#[test]
fn an_ambiguous_compactor_commit_is_recognised_on_retry() {
    let cfg = Config {
        l0_trigger: 1,
        ..config(19)
    };
    let wl = Workload {
        clients: vec![vec![
            think(200),
            put(0),
            put(1),
            think(3_000),
            get(0),
            get(1),
        ]],
        events: vec![],
        delays: vec![],
        // The writer's flush commits at ~1.0 s; the compactor's next pass
        // (every 300 ms) is the next manifest create.
        faults: unknown_commit(1_050),
    };
    let o = run(&cfg, &wl, false);
    assert_passed(&o);
    let err = at(&o, "compactor#2 error").expect("the compaction's commit outcome was unknown");
    let again = at(&o, "compactor#2: AlreadyApplied").expect("the retry found the job applied");
    assert!(err < again);
    assert!(
        !has(&o, "compactor#2: Committed"),
        "the job was never committed twice"
    );
}

/// GC under heavy clock skew (CLAUDE.md §4.9): process clocks a day apart,
/// the store an hour ahead, and the GC process's clock jumping forward a
/// day mid-run. GC uses only the store's clock, so the GC checker (nothing
/// a retained manifest or a recently refreshed replica needs is deleted)
/// must hold, while GC still collects garbage.
#[test]
fn gc_under_heavy_clock_skew_deletes_only_garbage() {
    let cfg = Config {
        skew_ns: 86_400_000_000_000,
        store_offset_ns: 3_600_000_000_000,
        duration_ns: 30_000_000_000,
        replicas: 2,
        ..config(20)
    };
    let mut ops = Vec::new();
    for i in 0..60 {
        ops.push(put(i % 4));
        ops.push(think(150));
        ops.push(ClientOp::Get {
            key: i % 4,
            target: Target::Replica(i % 2),
        });
    }
    let wl = Workload {
        clients: vec![ops],
        events: vec![
            (
                5_000,
                Event::ClockJump {
                    who: Who::Compactor,
                    delta_ms: 86_400_000,
                },
            ),
            (
                9_000,
                Event::ClockJump {
                    who: Who::Replica(0),
                    delta_ms: -900,
                },
            ),
            (
                12_000,
                Event::ClockJump {
                    who: Who::Writer,
                    delta_ms: 3_600_000,
                },
            ),
        ],
        delays: vec![],
        faults: vec![],
    };
    let o = run(&cfg, &wl, false);
    assert_passed(&o);
    assert!(has(&o, "Gc#2 Delete db/sst/"), "GC collected SSTs");
    assert!(
        has(&o, "Gc#2 Delete db/manifest/"),
        "GC collected manifests"
    );
}

/// The simulator is deterministic: the same scenario twice gives the same
/// trace, with or without printing it.
#[test]
fn a_scenario_is_deterministic() {
    let cfg = config(21);
    let wl = Workload::from_seed(&Config::from_seed(21));
    let a = run(&cfg, &wl, false);
    let b = run(&cfg, &wl, false);
    assert_eq!((a.trace_hash, a.trace_len), (b.trace_hash, b.trace_len));
    assert_eq!(a.trace, b.trace);
}
