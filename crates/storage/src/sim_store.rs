//! In-memory, deterministic object store with fault injection
//! (CLAUDE.md §6.3, docs/design.md §3).
//!
//! Each request has one linearization point: it either takes effect
//! atomically there or not at all. Faults are decided *before* that point,
//! either by a scripted one-shot rule ([`SimObjectStore::inject`], used by
//! hand-written tests) or by a seeded random draw against [`FaultConfig`]
//! (swarm testing). Exactly one `Rng` draw is made per request whatever the
//! config, so a seed's fault sequence only depends on the request sequence.
//!
//! Not yet modelled (needs the M4 virtual clock): latency around the
//! linearization point, slow LISTs, "weak store" mode.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Clock, Rng, Tail, Timestamp};

use crate::store::validate_key;
use crate::{ETag, GetResult, ObjectMeta, ObjectStore, PutMode, PutResult, StoreError};

/// Which request a fault applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Op {
    Put,
    Get,
    GetRange,
    GetSuffix,
    Head,
    List,
    Delete,
}

/// An injected fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// 503: rejected, not applied.
    Unavailable,
    /// 409 `ConditionalRequestConflict`: not applied. Only meaningful for
    /// conditional PUTs; on other requests it is ignored.
    Conflict,
    /// The request was lost before reaching the store: not applied, and the
    /// caller sees [`StoreError::Ambiguous`].
    AmbiguousNotApplied,
    /// The request was applied (if its condition held), then the response was
    /// lost: the caller sees [`StoreError::Ambiguous`]. On reads it is the
    /// same as `AmbiguousNotApplied`.
    AmbiguousApplied,
}

/// Per-request fault probabilities. Each request draws once; the fault is
/// chosen by cumulative probability in field order. Sum should be `<= 1`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FaultConfig {
    pub unavailable: f64,
    /// Applied to conditional PUTs only; for other requests this slice of
    /// the distribution means "no fault".
    pub conflict: f64,
    pub ambiguous_not_applied: f64,
    /// Ambiguous success: applied, response lost. Mutating requests only;
    /// for reads it behaves like `ambiguous_not_applied`.
    pub ambiguous_applied: f64,
}

impl FaultConfig {
    pub const NONE: FaultConfig = FaultConfig {
        unavailable: 0.0,
        conflict: 0.0,
        ambiguous_not_applied: 0.0,
        ambiguous_applied: 0.0,
    };

    fn pick(&self, unit: f64) -> Option<Fault> {
        let mut acc = 0.0;
        for (p, f) in [
            (self.unavailable, Fault::Unavailable),
            (self.conflict, Fault::Conflict),
            (self.ambiguous_not_applied, Fault::AmbiguousNotApplied),
            (self.ambiguous_applied, Fault::AmbiguousApplied),
        ] {
            acc += p.max(0.0);
            if unit < acc {
                return Some(f);
            }
        }
        None
    }
}

/// A one-shot scripted fault: applies to the next request of kind `op` whose
/// key starts with `key_prefix` (for LIST, the list prefix), then is removed.
/// Rules are matched in insertion order and take precedence over random faults.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultRule {
    pub op: Op,
    pub key_prefix: String,
    pub fault: Fault,
}

/// Request counts, including failed attempts (S3 bills those too).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RequestStats {
    pub put: u64,
    pub get: u64,
    pub get_range: u64,
    pub get_suffix: u64,
    pub head: u64,
    pub list: u64,
    pub delete: u64,
}

impl RequestStats {
    fn bump(&mut self, op: Op) {
        let c = match op {
            Op::Put => &mut self.put,
            Op::Get => &mut self.get,
            Op::GetRange => &mut self.get_range,
            Op::GetSuffix => &mut self.get_suffix,
            Op::Head => &mut self.head,
            Op::List => &mut self.list,
            Op::Delete => &mut self.delete,
        };
        *c += 1;
    }
}

#[derive(Clone, Debug)]
struct Stored {
    data: Bytes,
    etag: ETag,
    last_modified: Timestamp,
}

#[derive(Debug, Default)]
struct State {
    objects: BTreeMap<String, Stored>,
    faults: FaultConfig,
    rules: VecDeque<FaultRule>,
    stats: RequestStats,
}

/// Simulated S3. Cheap to share via `Arc`.
pub struct SimObjectStore {
    state: Mutex<State>,
    /// The store's own clock, independent of every process clock
    /// (CLAUDE.md §6.2). Sets `LastModified`.
    clock: Arc<dyn Clock>,
    rng: Arc<dyn Rng>,
}

impl std::fmt::Debug for SimObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimObjectStore").finish_non_exhaustive()
    }
}

/// Content-derived etag: identical bytes ⇒ identical etag, as with S3's MD5
/// etag for single-part PUTs. (FNV-1a-64 + length; not MD5, but the property
/// protocols can observe is the same.)
pub fn content_etag(data: &[u8]) -> ETag {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    ETag::new(format!("\"{h:016x}-{:x}\"", data.len()))
}

/// S3 `LastModified` has whole-second resolution.
fn truncate_to_second(t: Timestamp) -> Timestamp {
    Timestamp::from_nanos(t.as_nanos() / 1_000_000_000 * 1_000_000_000)
}

fn meta_of(key: &str, o: &Stored) -> ObjectMeta {
    ObjectMeta {
        key: key.to_owned(),
        size: o.data.len() as u64,
        etag: o.etag.clone(),
        last_modified: o.last_modified,
    }
}

fn fault_error(f: Fault) -> StoreError {
    match f {
        Fault::Unavailable => StoreError::Unavailable("injected 503 SlowDown".into()),
        Fault::Conflict => StoreError::Conflict,
        Fault::AmbiguousNotApplied => StoreError::Ambiguous("injected: request lost".into()),
        Fault::AmbiguousApplied => StoreError::Ambiguous("injected: response lost".into()),
    }
}

impl SimObjectStore {
    pub fn new(clock: Arc<dyn Clock>, rng: Arc<dyn Rng>) -> Self {
        SimObjectStore {
            state: Mutex::new(State::default()),
            clock,
            rng,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Each request mutates state in one step under the lock, so a panic in
        // another thread cannot leave it half-applied.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn set_faults(&self, faults: FaultConfig) {
        self.lock().faults = faults;
    }

    /// Adds a one-shot scripted fault (see [`FaultRule`]).
    pub fn inject(&self, op: Op, key_prefix: impl Into<String>, fault: Fault) {
        self.lock().rules.push_back(FaultRule {
            op,
            key_prefix: key_prefix.into(),
            fault,
        });
    }

    /// Scripted rules not yet consumed.
    pub fn pending_rules(&self) -> Vec<FaultRule> {
        self.lock().rules.iter().cloned().collect()
    }

    pub fn stats(&self) -> RequestStats {
        self.lock().stats
    }

    /// Reads an object bypassing faults and stats. For checkers and tests;
    /// never for code under test.
    pub fn peek(&self, key: &str) -> Option<(Bytes, ObjectMeta)> {
        self.lock()
            .objects
            .get(key)
            .map(|o| (o.data.clone(), meta_of(key, o)))
    }

    /// All keys, bypassing faults and stats. For checkers and tests.
    pub fn keys(&self) -> Vec<String> {
        self.lock().objects.keys().cloned().collect()
    }

    /// Counts the request and decides its fault. Always makes exactly one
    /// `Rng` draw so the fault stream depends only on the request sequence.
    fn admit(&self, st: &mut State, op: Op, key: &str, conditional: bool) -> Option<Fault> {
        st.stats.bump(op);
        let unit = (self.rng.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64);
        let scripted = st
            .rules
            .iter()
            .position(|r| r.op == op && key.starts_with(&r.key_prefix))
            .and_then(|i| st.rules.remove(i))
            .map(|r| r.fault);
        let fault = scripted.or_else(|| st.faults.pick(unit))?;
        match fault {
            Fault::Conflict if !conditional => None,
            f => Some(f),
        }
    }

    fn put_now(&self, key: &str, data: Bytes, mode: PutMode) -> Result<PutResult, StoreError> {
        validate_key(key)?;
        let mut st = self.lock();
        let conditional = !matches!(mode, PutMode::Overwrite);
        let fault = self.admit(&mut st, Op::Put, key, conditional);
        if let Some(f @ (Fault::Unavailable | Fault::Conflict | Fault::AmbiguousNotApplied)) = fault
        {
            return Err(fault_error(f));
        }

        // Linearization point: evaluate the condition and apply atomically.
        let outcome = match (&mode, st.objects.get(key)) {
            (PutMode::Create, Some(_)) => Err(StoreError::PreconditionFailed),
            (PutMode::IfMatch(_), None) => Err(StoreError::NotFound),
            (PutMode::IfMatch(want), Some(cur)) if &cur.etag != want => {
                Err(StoreError::PreconditionFailed)
            }
            _ => {
                let etag = content_etag(&data);
                let stored = Stored {
                    data,
                    etag: etag.clone(),
                    last_modified: truncate_to_second(self.clock.now()),
                };
                st.objects.insert(key.to_owned(), stored);
                Ok(PutResult { etag })
            }
        };

        match fault {
            // Response lost: the caller can't see whether the condition held.
            Some(Fault::AmbiguousApplied) => Err(fault_error(Fault::AmbiguousApplied)),
            _ => outcome,
        }
    }

    fn delete_now(&self, key: &str) -> Result<(), StoreError> {
        validate_key(key)?;
        let mut st = self.lock();
        let fault = self.admit(&mut st, Op::Delete, key, false);
        if let Some(f @ (Fault::Unavailable | Fault::AmbiguousNotApplied)) = fault {
            return Err(fault_error(f));
        }
        st.objects.remove(key); // idempotent: absent is fine
        match fault {
            Some(f @ Fault::AmbiguousApplied) => Err(fault_error(f)),
            _ => Ok(()),
        }
    }

    /// Shared prologue for reads: count, decide fault, find the object.
    fn read<T>(
        &self,
        op: Op,
        key: &str,
        f: impl FnOnce(&str, &Stored) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        validate_key(key)?;
        let mut st = self.lock();
        if let Some(fault) = self.admit(&mut st, op, key, false) {
            return Err(fault_error(fault));
        }
        let o = st.objects.get(key).ok_or(StoreError::NotFound)?;
        f(key, o)
    }

    fn get_range_now(&self, key: &str, offset: u64, len: u64) -> Result<Bytes, StoreError> {
        self.read(Op::GetRange, key, |_, o| {
            let size = o.data.len() as u64;
            let oob = StoreError::OutOfRange { offset, len, size };
            let end = offset.checked_add(len).ok_or(oob.clone())?;
            if end > size {
                return Err(oob);
            }
            Ok(o.data.slice(offset as usize..end as usize))
        })
    }

    fn get_suffix_now(&self, key: &str, len: u64) -> Result<Tail, StoreError> {
        self.read(Op::GetSuffix, key, |_, o| {
            let size = o.data.len() as u64;
            let start = size.saturating_sub(len);
            Ok(Tail {
                bytes: o.data.slice(start as usize..),
                object_size: size,
            })
        })
    }

    fn list_now(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let mut st = self.lock();
        if let Some(fault) = self.admit(&mut st, Op::List, prefix, false) {
            return Err(fault_error(fault));
        }
        let lower = match start_after {
            Some(s) if s >= prefix => Bound::Excluded(s),
            _ => Bound::Included(prefix),
        };
        Ok(st
            .objects
            .range::<str, _>((lower, Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, o)| meta_of(k, o))
            .collect())
    }
}

impl ObjectStore for SimObjectStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        Box::pin(async move { self.put_now(key, data, mode) })
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        Box::pin(async move {
            self.read(Op::Get, key, |k, o| {
                Ok(GetResult {
                    data: o.data.clone(),
                    meta: meta_of(k, o),
                })
            })
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        Box::pin(async move { self.get_range_now(key, offset, len) })
    }

    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        Box::pin(async move { self.get_suffix_now(key, len) })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        Box::pin(async move { self.read(Op::Head, key, |k, o| Ok(meta_of(k, o))) })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        Box::pin(async move { self.list_now(prefix, start_after) })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move { self.delete_now(key) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pick_never_fires_a_zero_probability_fault() {
        // Including when the draw is exactly 0.0 (probability 2^-53 per
        // request, but it would make a "no faults" seed inject one).
        assert_eq!(FaultConfig::NONE.pick(0.0), None);
        let only_conflict = FaultConfig {
            conflict: 0.5,
            ..FaultConfig::NONE
        };
        assert_eq!(only_conflict.pick(0.0), Some(Fault::Conflict));
        assert_eq!(only_conflict.pick(0.4999), Some(Fault::Conflict));
        assert_eq!(only_conflict.pick(0.5), None, "half-open intervals");
        let all = FaultConfig {
            unavailable: 0.25,
            conflict: 0.25,
            ambiguous_not_applied: 0.25,
            ambiguous_applied: 0.25,
        };
        assert_eq!(all.pick(0.0), Some(Fault::Unavailable));
        assert_eq!(all.pick(0.25), Some(Fault::Conflict));
        assert_eq!(all.pick(0.5), Some(Fault::AmbiguousNotApplied));
        assert_eq!(all.pick(0.75), Some(Fault::AmbiguousApplied));
        assert_eq!(all.pick(0.9999), Some(Fault::AmbiguousApplied));
        let negative = FaultConfig {
            unavailable: -1.0,
            ..FaultConfig::NONE
        };
        assert_eq!(
            negative.pick(0.0),
            None,
            "negative probabilities count as 0"
        );
    }

    #[test]
    fn debug_does_not_dump_state() {
        let s = SimObjectStore::new(
            Arc::new(cirrus_runtime::ManualClock::default()),
            Arc::new(cirrus_runtime::SeededRng::new(0)),
        );
        assert_eq!(format!("{s:?}"), "SimObjectStore { .. }");
    }
}
