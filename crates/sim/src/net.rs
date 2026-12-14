//! The network between a process and the simulated object store
//! (CLAUDE.md §6.3): heavy-tailed latency, slow LISTs, scripted delays, and
//! hooks that let the checkers see every write at the moment it applies.
//! Faults themselves (503, 409, both kinds of ambiguous result) come from
//! `SimObjectStore`'s seeded `FaultConfig`.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Rng, Sleep, Tail};
use cirrus_storage::{
    GetResult, ObjectMeta, ObjectStore, Op, PutMode, PutResult, SimObjectStore, StoreError,
};

/// Who is talking to the store: the checkers attribute writes to a
/// component instance (e.g. the fencing checker).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Tag {
    pub component: Component,
    /// Process instance: unique per (re)start.
    pub instance: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Component {
    Writer,
    Compactor,
    Gc,
    Replica,
}

/// Latency model: `base × Pareto(alpha)`, capped. Small alpha = heavy tail.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Latency {
    pub base: Duration,
    pub alpha: f64,
    pub cap: Duration,
    /// LISTs are this many times slower.
    pub list_factor: f64,
}

impl Latency {
    pub const ZERO: Latency = Latency {
        base: Duration::ZERO,
        alpha: 2.0,
        cap: Duration::ZERO,
        list_factor: 1.0,
    };

    fn sample(&self, rng: &dyn Rng, op: Op) -> Duration {
        if self.base.is_zero() {
            return Duration::ZERO;
        }
        // Inverse CDF of Pareto(x_m = 1, alpha): (1 - u)^(-1/alpha).
        let u = (rng.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64);
        let factor = (1.0 - u).powf(-1.0 / self.alpha.max(0.1));
        let factor = if op == Op::List {
            factor * self.list_factor
        } else {
            factor
        };
        self.base.mul_f64(factor.min(1e6)).min(self.cap)
    }
}

/// A scripted delay (scenarios): the next matching request waits `before`
/// before reaching the store and `after` before its response returns.
#[derive(Clone, Debug)]
pub struct DelayRule {
    pub op: Op,
    pub key_prefix: String,
    pub component: Option<Component>,
    /// Only this instance of the component (instances are numbered in
    /// start order, so a scenario can name "the first writer").
    pub instance: Option<u32>,
    pub before: Duration,
    pub after: Duration,
}

/// What the simulator wants to know about store traffic.
pub trait Observer: Send + Sync {
    /// A request is about to reach the store (after its latency). For
    /// deletes, this is where the GC checker runs: the delete applies
    /// atomically right after.
    fn about_to_apply(&self, tag: &Tag, op: Op, key: &str);
    /// A PUT finished. `applied` is true if `data` is now stored at `key`
    /// (also after an ambiguous result whose write landed).
    fn put_done(&self, tag: &Tag, key: &str, data: &Bytes, applied: bool);
    /// One line of the event trace.
    fn trace(&self, line: String);
}

pub struct NetStore {
    pub inner: Arc<SimObjectStore>,
    pub sleep: Arc<dyn Sleep>,
    pub rng: Arc<dyn Rng>,
    pub latency: Latency,
    pub tag: Tag,
    pub rules: Arc<Mutex<Vec<DelayRule>>>,
    pub observer: Arc<dyn Observer>,
}

impl NetStore {
    fn rule(&self, op: Op, key: &str) -> (Duration, Duration) {
        let mut rules = self.rules.lock().unwrap_or_else(PoisonError::into_inner);
        let i = rules.iter().position(|r| {
            r.op == op
                && key.starts_with(&r.key_prefix)
                && r.component.is_none_or(|c| c == self.tag.component)
                && r.instance.is_none_or(|i| i == self.tag.instance)
        });
        match i {
            Some(i) => {
                let r = rules.remove(i);
                (r.before, r.after)
            }
            None => (Duration::ZERO, Duration::ZERO),
        }
    }

    async fn around<T>(
        &self,
        op: Op,
        key: &str,
        f: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        let (before, after) = self.rule(op, key);
        let d = self.latency.sample(&*self.rng, op) + before;
        if !d.is_zero() {
            self.sleep.sleep(d).await;
        }
        self.observer.about_to_apply(&self.tag, op, key);
        let r = f.await;
        if !after.is_zero() {
            self.sleep.sleep(after).await;
        }
        self.observer.trace(format!(
            "store {:?}#{} {op:?} {key} -> {}",
            self.tag.component,
            self.tag.instance,
            match &r {
                Ok(_) => "ok".to_owned(),
                Err(e) => format!("{e}"),
            }
        ));
        r
    }
}

impl ObjectStore for NetStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        Box::pin(async move {
            let d2 = data.clone();
            // "Applied" means this request wrote the bytes. A retry of a
            // write whose first attempt already landed finds them there
            // (write tokens make the bytes unique), and isn't an apply.
            let already = self.inner.peek(key).is_some_and(|(b, _)| b == d2);
            let r = self
                .around(Op::Put, key, self.inner.put(key, data, mode))
                .await;
            let applied = !already
                && match &r {
                    Ok(_) => true,
                    Err(StoreError::Ambiguous(_)) => {
                        self.inner.peek(key).is_some_and(|(b, _)| b == d2)
                    }
                    Err(_) => false,
                };
            self.observer.put_done(&self.tag, key, &d2, applied);
            r
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        Box::pin(self.around(Op::Get, key, self.inner.get(key)))
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        Box::pin(self.around(Op::GetRange, key, self.inner.get_range(key, offset, len)))
    }

    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        Box::pin(self.around(Op::GetSuffix, key, self.inner.get_suffix(key, len)))
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        Box::pin(self.around(Op::Head, key, self.inner.head(key)))
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        Box::pin(self.around(Op::List, prefix, self.inner.list(prefix, start_after)))
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.around(Op::Delete, key, self.inner.delete(key)))
    }
}
