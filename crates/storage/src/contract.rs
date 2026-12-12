//! The object-store contract (docs/design.md §3) as an executable suite that
//! every [`ObjectStore`] must pass: `SimObjectStore`, LocalFs and S3/MinIO.
//! The simulator is only meaningful if `SimObjectStore` behaves like the real
//! stores, and this suite is what keeps them aligned.
//!
//! Each case takes the store and a key prefix (so it can share a real bucket
//! with other runs) and panics on violation. Use
//! [`object_store_contract_tests!`](crate::object_store_contract_tests) to
//! generate one `#[test]` per case for a store.
//!
//! Only behavior every conforming store must show is here. Sim-only properties
//! (fault injection, the store clock, content-derived etags) are tested in
//! `tests/sim_store.rs`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;

use crate::{ObjectStore, PutMode, StoreError};

/// Generates one `#[test]` per contract case.
///
/// - optional leading attributes, applied to every generated test, e.g.
///   `#[ignore = "needs an S3 endpoint"]` for a store that needs external setup;
/// - `make`: returns `(S, String)`, where `S` derefs to an `ObjectStore` and
///   the string is a fresh key prefix. There is deliberately **no skip path**:
///   a store that can't be made must fail (panic), never return early and be
///   counted as passed. Stores needing setup are `#[ignore]`d instead, so a
///   run without the setup *shows* them as skipped;
/// - `block_on`: how to drive a future in this store's runtime.
#[macro_export]
macro_rules! object_store_contract_tests {
    ($(#[$attr:meta])* make = $make:expr, block_on = $block_on:path $(,)?) => {
        $crate::object_store_contract_tests!(@cases [$(#[$attr])*] $make, $block_on;
            create_on_absent_key_writes,
            create_on_existing_key_fails_and_changes_nothing,
            create_with_identical_content_still_fails,
            if_match_with_current_etag_replaces,
            if_match_with_stale_etag_is_precondition_failed,
            if_match_on_missing_key_is_not_found,
            different_content_gets_a_different_etag,
            overwrite_always_writes,
            delete_is_idempotent,
            missing_key_is_not_found_for_every_read,
            get_range_is_exact_or_out_of_range,
            get_suffix_semantics,
            get_suffix_on_empty_object_is_empty_not_an_error,
            list_semantics,
            metadata_is_consistent_and_whole_seconds,
            racing_creates_have_exactly_one_winner,
            racing_if_match_writers_have_exactly_one_winner,
            keys_are_validated,
        );
    };
    (@cases $attrs:tt $make:expr, $block_on:path; $($case:ident),* $(,)?) => {
        $( $crate::object_store_contract_tests!(@case $attrs $make, $block_on, $case); )*
    };
    (@case [$($attr:tt)*] $make:expr, $block_on:path, $case:ident) => {
        #[test]
        $($attr)*
        fn $case() {
            let (store, prefix) = ($make)();
            $block_on($crate::contract::$case(&*store, &prefix));
        }
    };
}

fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

/// Polls all futures concurrently on the current task, so racing requests are
/// genuinely in flight together on stores with real I/O.
pub struct JoinAll<F: Future> {
    futs: Vec<Pin<Box<F>>>,
    outs: Vec<Option<F::Output>>,
}

pub fn join_all<F: Future>(futs: impl IntoIterator<Item = F>) -> JoinAll<F> {
    let futs: Vec<_> = futs.into_iter().map(Box::pin).collect();
    let outs = futs.iter().map(|_| None).collect();
    JoinAll { futs, outs }
}

impl<F: Future> Future for JoinAll<F>
where
    F::Output: Unpin,
{
    type Output = Vec<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut all_done = true;
        for (f, out) in this.futs.iter_mut().zip(this.outs.iter_mut()) {
            if out.is_none() {
                match f.as_mut().poll(cx) {
                    Poll::Ready(v) => *out = Some(v),
                    Poll::Pending => all_done = false,
                }
            }
        }
        if all_done {
            Poll::Ready(this.outs.iter_mut().filter_map(Option::take).collect())
        } else {
            Poll::Pending
        }
    }
}

pub async fn create_on_absent_key_writes(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}create/absent");
    let r = s
        .put(&k, b("hello"), PutMode::Create)
        .await
        .expect("absent key");
    let got = s.get(&k).await.expect("exists");
    assert_eq!(got.data, b("hello"));
    assert_eq!(got.meta.etag, r.etag, "GET etag = PUT etag");
    assert_eq!(got.meta.size, 5);
}

pub async fn create_on_existing_key_fails_and_changes_nothing(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}create/existing");
    s.put(&k, b("first"), PutMode::Create)
        .await
        .expect("absent");
    let before = s.head(&k).await.expect("exists");
    let r = s.put(&k, b("second"), PutMode::Create).await;
    assert_eq!(
        r,
        Err(StoreError::PreconditionFailed),
        "If-None-Match: * on an existing key is 412"
    );
    assert_eq!(s.get(&k).await.expect("exists").data, b("first"));
    assert_eq!(
        s.head(&k).await.expect("exists"),
        before,
        "failed condition changes no metadata"
    );
}

pub async fn create_with_identical_content_still_fails(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}create/identical");
    s.put(&k, b("same"), PutMode::Create).await.expect("absent");
    assert_eq!(
        s.put(&k, b("same"), PutMode::Create).await,
        Err(StoreError::PreconditionFailed),
        "the condition is on existence, not content"
    );
}

pub async fn if_match_with_current_etag_replaces(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}ifmatch/current");
    let e1 = s
        .put(&k, b("v1"), PutMode::Overwrite)
        .await
        .expect("ok")
        .etag;
    let e2 = s
        .put(&k, b("v2"), PutMode::IfMatch(e1.clone()))
        .await
        .expect("etag matches")
        .etag;
    assert_ne!(e1, e2);
    let got = s.get(&k).await.expect("exists");
    assert_eq!((got.data, got.meta.etag), (b("v2"), e2));
}

pub async fn if_match_with_stale_etag_is_precondition_failed(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}ifmatch/stale");
    let e1 = s
        .put(&k, b("v1"), PutMode::Overwrite)
        .await
        .expect("ok")
        .etag;
    s.put(&k, b("v2"), PutMode::Overwrite).await.expect("ok");
    assert_eq!(
        s.put(&k, b("v3"), PutMode::IfMatch(e1)).await,
        Err(StoreError::PreconditionFailed)
    );
    assert_eq!(s.get(&k).await.expect("exists").data, b("v2"));
}

pub async fn if_match_on_missing_key_is_not_found(s: &dyn ObjectStore, p: &str) {
    // S3 documents 404 here (not 412); a store returning 412 must be mapped.
    let k = format!("{p}ifmatch/missing");
    let etag = s
        .put(&format!("{p}ifmatch/donor"), b("x"), PutMode::Overwrite)
        .await
        .expect("ok")
        .etag;
    assert_eq!(
        s.put(&k, b("v"), PutMode::IfMatch(etag)).await,
        Err(StoreError::NotFound)
    );
    assert_eq!(s.head(&k).await, Err(StoreError::NotFound));
}

pub async fn different_content_gets_a_different_etag(s: &dyn ObjectStore, p: &str) {
    // Required for IfMatch to mean anything. The converse (identical content
    // gives an identical etag) holds on S3 but is NOT part of the contract;
    // protocols must use write tokens instead (docs/format.md §Object header).
    let k = format!("{p}etag/diff");
    let e1 = s
        .put(&k, b("a"), PutMode::Overwrite)
        .await
        .expect("ok")
        .etag;
    let e2 = s
        .put(&k, b("b"), PutMode::Overwrite)
        .await
        .expect("ok")
        .etag;
    assert_ne!(e1, e2);
}

pub async fn overwrite_always_writes(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}overwrite");
    s.put(&k, b("1"), PutMode::Overwrite).await.expect("absent");
    s.put(&k, b("2"), PutMode::Overwrite)
        .await
        .expect("present");
    assert_eq!(s.get(&k).await.expect("exists").data, b("2"));
}

pub async fn delete_is_idempotent(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}delete");
    s.put(&k, b("1"), PutMode::Create).await.expect("ok");
    s.delete(&k).await.expect("present");
    assert_eq!(s.head(&k).await, Err(StoreError::NotFound));
    s.delete(&k).await.expect("deleting a missing key succeeds");
    s.put(&k, b("2"), PutMode::Create)
        .await
        .expect("Create works again after delete");
}

pub async fn missing_key_is_not_found_for_every_read(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}missing");
    assert_eq!(s.get(&k).await.map(|_| ()), Err(StoreError::NotFound));
    assert_eq!(s.head(&k).await.map(|_| ()), Err(StoreError::NotFound));
    assert_eq!(
        s.get_range(&k, 0, 1).await.map(|_| ()),
        Err(StoreError::NotFound)
    );
    assert_eq!(
        s.get_suffix(&k, 8).await.map(|_| ()),
        Err(StoreError::NotFound)
    );
}

pub async fn get_range_is_exact_or_out_of_range(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}range");
    s.put(&k, b("0123456789"), PutMode::Create)
        .await
        .expect("ok");
    assert_eq!(s.get_range(&k, 2, 3).await, Ok(b("234")));
    assert_eq!(
        s.get_range(&k, 7, 3).await,
        Ok(b("789")),
        "range ending exactly at the end"
    );
    assert_eq!(s.get_range(&k, 0, 10).await, Ok(b("0123456789")));
    assert_eq!(
        s.get_range(&k, 10, 0).await,
        Ok(Bytes::new()),
        "empty range at the end"
    );
    assert_eq!(
        s.get_range(&k, 3, 0).await,
        Ok(Bytes::new()),
        "empty range inside"
    );
    for (off, len) in [(8u64, 3u64), (10, 1), (11, 0), (u64::MAX, 2)] {
        let r = s.get_range(&k, off, len).await;
        assert!(
            matches!(r, Err(StoreError::OutOfRange { size: 10, .. })),
            "{off}+{len}: a short read is not allowed, got {r:?}"
        );
    }
}

pub async fn get_suffix_semantics(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}suffix");
    s.put(&k, b("0123456789"), PutMode::Create)
        .await
        .expect("ok");
    let t = s.get_suffix(&k, 4).await.expect("ok");
    assert_eq!((t.bytes, t.object_size), (b("6789"), 10));
    let t = s.get_suffix(&k, 10).await.expect("ok");
    assert_eq!((t.bytes, t.object_size), (b("0123456789"), 10));
    // Suffix longer than the object: the whole object (RFC 9110 §14.1.2).
    let t = s.get_suffix(&k, 256 * 1024).await.expect("ok");
    assert_eq!((t.bytes, t.object_size), (b("0123456789"), 10));
    // Zero-length suffix: no bytes, but the size.
    let t = s.get_suffix(&k, 0).await.expect("ok");
    assert_eq!((t.bytes, t.object_size), (Bytes::new(), 10));
}

pub async fn get_suffix_on_empty_object_is_empty_not_an_error(s: &dyn ObjectStore, p: &str) {
    // S3 answers `Range: bytes=-N` on a 0-byte object with 416; the adapter
    // must translate that to an empty tail.
    let k = format!("{p}suffix-empty");
    s.put(&k, Bytes::new(), PutMode::Create).await.expect("ok");
    let t = s
        .get_suffix(&k, 100)
        .await
        .expect("empty object tail is not an error");
    assert_eq!((t.bytes, t.object_size), (Bytes::new(), 0));
    assert_eq!(s.get_range(&k, 0, 0).await, Ok(Bytes::new()));
    assert!(matches!(
        s.get_range(&k, 0, 1).await,
        Err(StoreError::OutOfRange { size: 0, .. })
    ));
}

pub async fn list_semantics(s: &dyn ObjectStore, p: &str) {
    let w = |id: u64| format!("{p}list/wal/{id:020}.wal");
    for k in [
        w(2),
        w(10),
        w(1),
        format!("{p}list/sst/a"),
        format!("{p}list/walrus"),
    ] {
        s.put(&k, b("x"), PutMode::Create).await.expect("ok");
    }
    let prefix = format!("{p}list/wal/");
    let keys = |v: Vec<crate::ObjectMeta>| v.into_iter().map(|m| m.key).collect::<Vec<_>>();
    assert_eq!(
        keys(s.list(&prefix, None).await.expect("ok")),
        [w(1), w(2), w(10)],
        "bytewise order; zero-padded ids sort numerically"
    );
    assert_eq!(
        keys(s.list(&prefix, Some(&w(2))).await.expect("ok")),
        [w(10)],
        "start_after is exclusive"
    );
    assert_eq!(
        keys(s.list(&prefix, Some(&w(10))).await.expect("ok")),
        Vec::<String>::new()
    );
    // start_after sorting before the prefix, with a non-matching key
    // (list/sst/a) in between, is the same as no start_after.
    assert_eq!(
        keys(
            s.list(&prefix, Some(&format!("{p}list/a")))
                .await
                .expect("ok")
        ),
        [w(1), w(2), w(10)]
    );
    let metas = s.list(&prefix, None).await.expect("ok");
    for m in &metas {
        assert_eq!(
            &s.head(&m.key).await.expect("exists"),
            m,
            "LIST metadata = HEAD metadata"
        );
    }
    assert!(
        s.list(&format!("{p}list/none/"), None)
            .await
            .expect("ok")
            .is_empty()
    );
}

pub async fn metadata_is_consistent_and_whole_seconds(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}meta");
    let r = s.put(&k, b("abc"), PutMode::Create).await.expect("ok");
    let h = s.head(&k).await.expect("exists");
    let g = s.get(&k).await.expect("exists");
    assert_eq!(h, g.meta);
    assert_eq!((h.key.as_str(), h.size, &h.etag), (k.as_str(), 3, &r.etag));
    assert_eq!(
        h.last_modified.as_nanos() % 1_000_000_000,
        0,
        "LastModified has whole-second resolution"
    );
}

pub async fn racing_creates_have_exactly_one_winner(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}race/create");
    let bodies: Vec<Bytes> = (0..8).map(|i| Bytes::from(format!("writer-{i}"))).collect();
    let results = join_all(
        bodies
            .iter()
            .map(|body| s.put(&k, body.clone(), PutMode::Create)),
    )
    .await;
    let winners: Vec<usize> = results
        .iter()
        .enumerate()
        .filter(|(_, r)| r.is_ok())
        .map(|(i, _)| i)
        .collect();
    for r in &results {
        assert!(
            matches!(
                r,
                Ok(_) | Err(StoreError::PreconditionFailed | StoreError::Conflict)
            ),
            "a losing conditional write is 412 or 409, got {r:?}"
        );
    }
    assert!(
        winners.len() <= 1,
        "two Create PUTs both succeeded: {winners:?}"
    );
    match winners[..] {
        [w] => assert_eq!(s.get(&k).await.expect("winner's object").data, bodies[w]),
        // No winner is only possible if every attempt got 409 (not applied):
        // a 412 implies someone's Create was applied.
        _ => {
            assert!(
                results.iter().all(|r| *r == Err(StoreError::Conflict)),
                "{results:?}"
            );
            assert_eq!(s.head(&k).await.map(|_| ()), Err(StoreError::NotFound));
        }
    }
}

pub async fn racing_if_match_writers_have_exactly_one_winner(s: &dyn ObjectStore, p: &str) {
    let k = format!("{p}race/ifmatch");
    let e0 = s
        .put(&k, b("base"), PutMode::Overwrite)
        .await
        .expect("ok")
        .etag;
    let bodies: Vec<Bytes> = (0..8).map(|i| Bytes::from(format!("writer-{i}"))).collect();
    let results = join_all(
        bodies
            .iter()
            .map(|body| s.put(&k, body.clone(), PutMode::IfMatch(e0.clone()))),
    )
    .await;
    let winners: Vec<usize> = results
        .iter()
        .enumerate()
        .filter(|(_, r)| r.is_ok())
        .map(|(i, _)| i)
        .collect();
    for r in &results {
        assert!(
            matches!(
                r,
                Ok(_) | Err(StoreError::PreconditionFailed | StoreError::Conflict)
            ),
            "got {r:?}"
        );
    }
    assert!(
        winners.len() <= 1,
        "two IfMatch PUTs on one etag both succeeded: {winners:?}"
    );
    let stored = s.get(&k).await.expect("exists").data;
    match winners[..] {
        [w] => assert_eq!(stored, bodies[w]),
        _ => assert_eq!(stored, b("base")),
    }
}

pub async fn keys_are_validated(s: &dyn ObjectStore, p: &str) {
    assert!(matches!(
        s.put("", b("x"), PutMode::Create).await,
        Err(StoreError::InvalidKey(_))
    ));
    let long = format!("{p}{}", "k".repeat(1025));
    assert!(matches!(
        s.put(&long, b("x"), PutMode::Create).await,
        Err(StoreError::InvalidKey(_))
    ));
}

#[cfg(test)]
mod sim_store_contract {
    use std::sync::Arc;

    use cirrus_runtime::{ManualClock, SeededRng, Timestamp};

    use crate::{ObjectStore, SimObjectStore};

    fn make() -> (Arc<dyn ObjectStore>, String) {
        let clock = Arc::new(ManualClock::new(Timestamp::from_millis(1_234_567)));
        let store = SimObjectStore::new(clock, Arc::new(SeededRng::new(0)));
        (Arc::new(store), "contract/".to_owned())
    }

    crate::object_store_contract_tests!(make = make, block_on = cirrus_runtime::block_on);
}
