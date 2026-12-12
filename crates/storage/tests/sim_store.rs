//! Sim-only tests for `SimObjectStore`: fault injection (including ambiguous
//! success), the store clock, content-derived etags, stats, determinism.
//! The store-agnostic contract (docs/design.md §3) lives in
//! `src/contract.rs` and runs against every store.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use cirrus_runtime::{Clock, ManualClock, SeededRng, Timestamp, block_on};
use cirrus_storage::{
    Fault, FaultConfig, ObjectReader, ObjectStore, Op, PutMode, SimObjectStore, StoreError,
    content_etag,
};

fn store_at(t: Timestamp) -> (Arc<SimObjectStore>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(t));
    let store = Arc::new(SimObjectStore::new(
        clock.clone(),
        Arc::new(SeededRng::new(1)),
    ));
    (store, clock)
}

fn store() -> Arc<SimObjectStore> {
    store_at(Timestamp::from_millis(1_000_000)).0
}

fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

fn put(
    s: &SimObjectStore,
    k: &str,
    d: &'static str,
    m: PutMode,
) -> Result<cirrus_storage::PutResult, StoreError> {
    block_on(s.put(k, b(d), m))
}

fn data(s: &SimObjectStore, k: &str) -> Option<Bytes> {
    s.peek(k).map(|(d, _)| d)
}

// ---------------------------------------------------------------- Content-derived etags

#[test]
fn identical_content_has_identical_etag_so_if_match_cannot_see_aba() {
    // The sim models S3's worst case: single-part etags are content MD5s, so
    // a rewrite with identical bytes keeps the etag and IfMatch still succeeds.
    // Protocols must not rely on etags to detect such writes; they use write
    // tokens (docs/format.md §Object header).
    let s = store();
    let e1 = put(&s, "k", "same", PutMode::Overwrite).expect("ok").etag;
    assert_eq!(e1, content_etag(b"same"));
    let e_again = put(&s, "k", "same", PutMode::Overwrite).expect("ok").etag;
    assert_eq!(e1, e_again);
    put(&s, "k", "next", PutMode::IfMatch(e1)).expect("ABA is invisible to IfMatch");
}

// ---------------------------------------------------------------- LastModified

#[test]
fn last_modified_comes_from_the_store_clock_truncated_to_seconds() {
    let (s, store_clock) = store_at(Timestamp::from_millis(10_999));
    // A process clock skewed far ahead must have no influence.
    let process_clock = ManualClock::new(Timestamp::from_millis(99_000_000));
    put(&s, "k", "1", PutMode::Create).expect("ok");
    let m = block_on(s.head("k")).expect("exists");
    assert_eq!(m.last_modified, Timestamp::from_millis(10_000));
    assert_ne!(m.last_modified, process_clock.now());

    store_clock.advance(Duration::from_millis(2_500));
    put(&s, "k", "2", PutMode::Overwrite).expect("ok");
    assert_eq!(
        block_on(s.head("k")).expect("exists").last_modified,
        Timestamp::from_millis(13_000)
    );
}

// ---------------------------------------------------------------- Non-ambiguous faults

#[test]
fn unavailable_and_conflict_are_not_applied() {
    let s = store();
    s.inject(Op::Put, "k", Fault::Unavailable);
    assert!(matches!(
        put(&s, "k", "1", PutMode::Create),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(data(&s, "k"), None);

    s.inject(Op::Put, "k", Fault::Conflict);
    assert_eq!(
        put(&s, "k", "1", PutMode::Create),
        Err(StoreError::Conflict)
    );
    assert_eq!(data(&s, "k"), None);

    put(&s, "k", "1", PutMode::Create).expect("retry succeeds");
}

#[test]
fn conflict_only_applies_to_conditional_puts() {
    let s = store();
    s.inject(Op::Put, "k", Fault::Conflict);
    put(&s, "k", "1", PutMode::Overwrite).expect("409 is never returned for unconditional PUTs");
    assert!(s.pending_rules().is_empty(), "the rule was consumed");
}

#[test]
fn pending_rules_and_keys_report_state() {
    let s = store();
    s.inject(Op::Get, "a/", Fault::Unavailable);
    s.inject(Op::Put, "b/", Fault::Conflict);
    let rules = s.pending_rules();
    assert_eq!(rules.len(), 2);
    assert_eq!(
        (rules[0].op, rules[0].key_prefix.as_str(), rules[0].fault),
        (Op::Get, "a/", Fault::Unavailable)
    );
    assert_eq!(
        (rules[1].op, rules[1].key_prefix.as_str(), rules[1].fault),
        (Op::Put, "b/", Fault::Conflict)
    );

    assert!(s.keys().is_empty());
    for k in ["z", "a/1", "m"] {
        put(&s, k, "x", PutMode::Overwrite).expect("ok");
    }
    assert_eq!(
        s.keys(),
        ["a/1", "m", "z"],
        "sorted, exactly the stored keys"
    );
}

#[test]
fn scripted_rules_match_op_and_prefix_and_are_one_shot() {
    let s = store();
    s.inject(Op::Put, "wal/", Fault::Unavailable);
    put(&s, "sst/1", "x", PutMode::Create).expect("prefix doesn't match");
    block_on(s.get("sst/1")).expect("op doesn't match");
    assert!(put(&s, "wal/1", "x", PutMode::Create).is_err());
    put(&s, "wal/1", "x", PutMode::Create).expect("rule was consumed");
}

#[test]
fn read_faults_have_no_effect() {
    let s = store();
    put(&s, "k", "1", PutMode::Create).expect("ok");
    s.inject(Op::Get, "k", Fault::AmbiguousApplied);
    assert!(matches!(
        block_on(s.get("k")),
        Err(StoreError::Ambiguous(_))
    ));
    assert_eq!(data(&s, "k"), Some(b("1")));
}

// ---------------------------------------------------------------- Ambiguous success

#[test]
fn ambiguous_applied_and_not_applied_look_identical_to_the_caller() {
    let s = store();
    s.inject(Op::Put, "a", Fault::AmbiguousApplied);
    s.inject(Op::Put, "b", Fault::AmbiguousNotApplied);
    let ra = put(&s, "a", "x", PutMode::Create);
    let rb = put(&s, "b", "x", PutMode::Create);
    assert!(ra.as_ref().is_err_and(StoreError::outcome_unknown));
    assert!(rb.as_ref().is_err_and(StoreError::outcome_unknown));
    // Only the store knows the difference.
    assert_eq!(data(&s, "a"), Some(b("x")));
    assert_eq!(data(&s, "b"), None);
}

/// A WAL object whose header carries the writer's token (CLAUDE.md §4.4).
fn wal_object(token: &str, payload: &str) -> Bytes {
    Bytes::from(format!("{token}|{payload}"))
}

/// The resolution procedure from §4.4: after Ambiguous, retry the Create;
/// on PreconditionFailed, read back and compare the token.
fn create_resolving_ambiguity(
    s: &SimObjectStore,
    key: &str,
    body: Bytes,
    token: &str,
) -> Result<(), StoreError> {
    loop {
        match block_on(s.put(key, body.clone(), PutMode::Create)) {
            Ok(_) => return Ok(()),
            Err(e) if e.outcome_unknown() => continue, // retry
            Err(StoreError::PreconditionFailed) => {
                let got = block_on(s.get(key))?;
                let ours = got.data.split(|&c| c == b'|').next() == Some(token.as_bytes());
                return if ours {
                    Ok(())
                } else {
                    Err(StoreError::PreconditionFailed)
                };
            }
            Err(e) => return Err(e),
        }
    }
}

#[test]
fn ambiguous_create_then_precondition_failed_was_our_own_success() {
    let s = store();
    let body = wal_object("writer-A", "puts...");

    // The naive client: Ambiguous, retry, 412. It looks like it lost.
    s.inject(Op::Put, "wal/8", Fault::AmbiguousApplied);
    assert!(
        block_on(s.put("wal/8", body.clone(), PutMode::Create)).is_err_and(|e| e.outcome_unknown())
    );
    assert_eq!(
        block_on(s.put("wal/8", body.clone(), PutMode::Create)),
        Err(StoreError::PreconditionFailed)
    );
    // ...but the object is ours. Treating this as "fenced" would wrongly stop
    // a live writer; treating its writes as failed would lose acked data.
    assert_eq!(data(&s, "wal/8"), Some(body.clone()));

    // The resolving client reaches the right answer.
    s.inject(Op::Put, "wal/9", Fault::AmbiguousApplied);
    assert_eq!(
        create_resolving_ambiguity(&s, "wal/9", wal_object("writer-A", "p"), "writer-A"),
        Ok(())
    );
}

#[test]
fn ambiguous_create_then_precondition_failed_can_be_a_competitor() {
    let s = store();
    // A's request is lost; meanwhile B creates the same id (B is the new
    // writer fencing A). A's retry gets 412, and the token says it's not A's.
    s.inject(Op::Put, "wal/7", Fault::AmbiguousNotApplied);
    assert!(
        block_on(s.put("wal/7", wal_object("writer-A", "p"), PutMode::Create))
            .is_err_and(|e| e.outcome_unknown())
    );
    block_on(s.put("wal/7", wal_object("writer-B", "fence"), PutMode::Create)).expect("B wins");

    let r = block_on(s.put("wal/7", wal_object("writer-A", "p"), PutMode::Create));
    assert_eq!(r, Err(StoreError::PreconditionFailed));
    let got = block_on(s.get("wal/7")).expect("exists").data;
    assert!(got.starts_with(b"writer-B|"), "A was genuinely fenced");

    // Same procedure, opposite verdict to the previous test.
    s.inject(Op::Put, "wal/8", Fault::AmbiguousNotApplied);
    block_on(s.put("wal/8", wal_object("writer-B", "fence"), PutMode::Create))
        .expect_err("lost request");
    block_on(s.put("wal/8", wal_object("writer-B", "fence"), PutMode::Create)).expect("B retries");
    assert_eq!(
        create_resolving_ambiguity(&s, "wal/8", wal_object("writer-A", "p"), "writer-A"),
        Err(StoreError::PreconditionFailed)
    );
}

#[test]
fn ambiguous_if_match_applied_then_retry_sees_precondition_failed() {
    let s = store();
    let e1 = put(&s, "gc/clock-probe", "t1", PutMode::Overwrite)
        .expect("ok")
        .etag;
    s.inject(Op::Put, "gc/clock-probe", Fault::AmbiguousApplied);
    assert!(
        block_on(s.put("gc/clock-probe", b("t2"), PutMode::IfMatch(e1.clone())))
            .is_err_and(|e| e.outcome_unknown())
    );
    // Our write landed, so a retry with the old etag now fails.
    assert_eq!(
        block_on(s.put("gc/clock-probe", b("t2"), PutMode::IfMatch(e1))),
        Err(StoreError::PreconditionFailed)
    );
    assert_eq!(data(&s, "gc/clock-probe"), Some(b("t2")));
}

#[test]
fn ambiguous_applied_with_a_false_condition_still_applies_nothing() {
    // The response is lost, but the store did evaluate the condition.
    let s = store();
    put(&s, "k", "theirs", PutMode::Create).expect("ok");
    s.inject(Op::Put, "k", Fault::AmbiguousApplied);
    assert!(put(&s, "k", "ours", PutMode::Create).is_err_and(|e| e.outcome_unknown()));
    assert_eq!(data(&s, "k"), Some(b("theirs")));
}

#[test]
fn ambiguous_delete_applied_then_retry_succeeds() {
    let s = store();
    put(&s, "k", "1", PutMode::Create).expect("ok");
    s.inject(Op::Delete, "k", Fault::AmbiguousApplied);
    assert!(block_on(s.delete("k")).is_err_and(|e| e.outcome_unknown()));
    assert_eq!(data(&s, "k"), None);
    block_on(s.delete("k")).expect("idempotent retry");
}

// ---------------------------------------------------------------- Random faults

fn run_random_workload(seed: u64) -> (Vec<Result<(), StoreError>>, Vec<String>) {
    let clock = Arc::new(ManualClock::new(Timestamp::ZERO));
    let s = SimObjectStore::new(clock, Arc::new(SeededRng::new(seed)));
    s.set_faults(FaultConfig {
        unavailable: 0.1,
        conflict: 0.1,
        ambiguous_not_applied: 0.1,
        ambiguous_applied: 0.1,
    });
    let mut out = Vec::new();
    for i in 0..300u32 {
        let key = format!("k{}", i % 7);
        let r = match i % 3 {
            0 => block_on(s.put(&key, Bytes::from(i.to_string()), PutMode::Create)).map(|_| ()),
            1 => block_on(s.delete(&key)),
            _ => block_on(s.get(&key)).map(|_| ()),
        };
        out.push(r);
    }
    (out, s.keys())
}

#[test]
fn random_faults_are_deterministic_per_seed() {
    assert_eq!(run_random_workload(42), run_random_workload(42));
    assert_ne!(run_random_workload(42), run_random_workload(43));
}

#[test]
fn random_fault_rates_are_roughly_as_configured() {
    let (results, _) = run_random_workload(7);
    let ambiguous = results
        .iter()
        .filter(|r| r.as_ref().is_err_and(StoreError::outcome_unknown))
        .count();
    // 20% of requests are ambiguous (both kinds); allow a wide band.
    assert!((30..=90).contains(&ambiguous), "{ambiguous}/300");
}

#[test]
fn ambiguous_applied_rate_lands_writes_that_report_failure() {
    let clock = Arc::new(ManualClock::new(Timestamp::ZERO));
    let s = SimObjectStore::new(clock, Arc::new(SeededRng::new(9)));
    s.set_faults(FaultConfig {
        ambiguous_applied: 1.0,
        ..FaultConfig::NONE
    });
    for i in 0..20 {
        let k = format!("k{i}");
        assert!(block_on(s.put(&k, b("v"), PutMode::Create)).is_err_and(|e| e.outcome_unknown()));
        assert_eq!(
            data(&s, &k),
            Some(b("v")),
            "every write applied despite the error"
        );
    }
}

// ---------------------------------------------------------------- Stats + ReadAt

#[test]
fn stats_count_every_attempt_including_failures() {
    let s = store();
    s.inject(Op::Put, "k", Fault::Unavailable);
    let _ = put(&s, "k", "1", PutMode::Create);
    put(&s, "k", "1", PutMode::Create).expect("ok");
    let _ = put(&s, "k", "1", PutMode::Create); // 412
    let _ = block_on(s.head("k"));
    let st = s.stats();
    assert_eq!((st.put, st.head, st.get), (3, 1, 0));
}

#[test]
fn sst_reads_through_object_reader_in_one_request() {
    use cirrus_format::{InternalKey, SstReader, SstWriter, SstWriterOptions, ValueKind};

    let s = store();
    let mut w = SstWriter::new(SstWriterOptions::default());
    for i in 0..100u32 {
        w.add(
            &InternalKey::new(format!("k{i:03}"), u64::from(i) + 1, ValueKind::Put),
            b"v",
        )
        .expect("sorted");
    }
    let (bytes, meta) = w.finish().expect("non-empty");
    assert!(meta.size < 256 * 1024);
    block_on(s.put("sst/01.sst", bytes, PutMode::Create)).expect("ok");

    let before = s.stats();
    let r = block_on(SstReader::open(
        ObjectReader::new(s.clone(), "sst/01.sst"),
        &Default::default(),
    ))
    .expect("opens");
    let after = s.stats();
    assert_eq!(
        (
            after.get_suffix - before.get_suffix,
            after.get_range - before.get_range
        ),
        (1, 0)
    );
    let got = block_on(r.get(b"k042", u64::MAX)).expect("get");
    assert_eq!(got.map(|(k, _)| k.seq), Some(43));

    // Store faults surface as transient read errors, not corruption.
    s.inject(Op::GetSuffix, "sst/", Fault::Unavailable);
    let e = block_on(SstReader::open(
        ObjectReader::new(s.clone(), "sst/01.sst"),
        &Default::default(),
    ))
    .expect_err("503");
    assert!(!e.is_corruption());
    assert!(matches!(
        e,
        cirrus_format::FormatError::Read(cirrus_runtime::ReadError::Transient(_))
    ));
}
