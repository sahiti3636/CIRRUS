//! Shared harness for scripted-interleaving tests: hand-polled futures, a
//! manually ticked `Sleep`, and `GatedStore`, which pauses chosen requests
//! before they reach the store or after they were applied.
#![allow(dead_code)] // each test binary uses a different subset

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Sleep, Tail};
use cirrus_storage::{
    GetResult, ObjectMeta, ObjectStore, Op, PutMode, PutResult, SimObjectStore, StoreError,
};

pub fn poll<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

pub struct NoSleep;
impl Sleep for NoSleep {
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// A Sleep whose timers fire only when the test calls `tick()`.
#[derive(Default)]
pub struct ManualSleep {
    generation: Arc<Mutex<u64>>,
}
impl ManualSleep {
    pub fn tick(&self) {
        *self.generation.lock().expect("lock") += 1;
    }
}
impl Sleep for ManualSleep {
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        let g = Arc::clone(&self.generation);
        let target = *g.lock().expect("lock") + 1;
        Box::pin(std::future::poll_fn(move |_| {
            if *g.lock().expect("lock") >= target {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum When {
    /// Pause before the request reaches the store (it is not applied yet).
    Before,
    /// Apply the request, then pause before returning its response.
    After,
}

#[derive(Default)]
struct GateCtl {
    open: bool,
    hit: bool,
}

#[derive(Clone)]
pub struct GateHandle(Arc<Mutex<GateCtl>>);
impl GateHandle {
    pub fn release(&self) {
        self.0.lock().expect("lock").open = true;
    }
    pub fn hit(&self) -> bool {
        self.0.lock().expect("lock").hit
    }
}

struct Gate {
    op: Op,
    key: String,
    when: When,
    ctl: GateHandle,
}

/// Wraps the sim store; one-shot gates pause matching requests.
pub struct GatedStore {
    pub inner: Arc<SimObjectStore>,
    gates: Mutex<Vec<Gate>>,
}

impl GatedStore {
    pub fn new(inner: Arc<SimObjectStore>) -> Arc<Self> {
        Arc::new(GatedStore {
            inner,
            gates: Mutex::new(Vec::new()),
        })
    }

    /// Pauses the next `op` on exactly `key` (for LIST: the prefix).
    pub fn hold(&self, op: Op, key: impl Into<String>, when: When) -> GateHandle {
        let ctl = GateHandle(Arc::default());
        self.gates.lock().expect("lock").push(Gate {
            op,
            key: key.into(),
            when,
            ctl: ctl.clone(),
        });
        ctl
    }

    fn take(&self, op: Op, key: &str) -> Option<(When, GateHandle)> {
        let mut gates = self.gates.lock().expect("lock");
        let i = gates.iter().position(|g| g.op == op && g.key == key)?;
        let g = gates.remove(i);
        Some((g.when, g.ctl))
    }
}

async fn wait_gate(g: &GateHandle) {
    std::future::poll_fn(|_| {
        let mut c = g.0.lock().expect("lock");
        c.hit = true;
        if c.open {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await
}

async fn gated<T>(gate: Option<(When, GateHandle)>, fut: impl Future<Output = T>) -> T {
    match gate {
        None => fut.await,
        Some((When::Before, g)) => {
            wait_gate(&g).await;
            fut.await
        }
        Some((When::After, g)) => {
            let r = fut.await;
            wait_gate(&g).await;
            r
        }
    }
}

impl ObjectStore for GatedStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        let g = self.take(Op::Put, key);
        Box::pin(gated(g, self.inner.put(key, data, mode)))
    }
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        let g = self.take(Op::Get, key);
        Box::pin(gated(g, self.inner.get(key)))
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        let g = self.take(Op::GetRange, key);
        Box::pin(gated(g, self.inner.get_range(key, offset, len)))
    }
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        let g = self.take(Op::GetSuffix, key);
        Box::pin(gated(g, self.inner.get_suffix(key, len)))
    }
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        let g = self.take(Op::Head, key);
        Box::pin(gated(g, self.inner.head(key)))
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        let g = self.take(Op::List, prefix);
        Box::pin(gated(g, self.inner.list(prefix, start_after)))
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        let g = self.take(Op::Delete, key);
        Box::pin(gated(g, self.inner.delete(key)))
    }
}
