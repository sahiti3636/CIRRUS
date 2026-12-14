//! Counts every request and its bytes, per operation, and optionally adds a
//! fixed latency per request (to show the effect of S3-like latency on a
//! local store; reported as *injected*, never as measured S3 latency).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Tail};
use cirrus_storage::{GetResult, ObjectMeta, ObjectStore, PutMode, PutResult, StoreError};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub put: u64,
    pub get: u64,
    pub get_range: u64,
    pub get_suffix: u64,
    pub head: u64,
    pub list: u64,
    pub delete: u64,
    pub bytes_up: u64,
    pub bytes_down: u64,
}

impl Counts {
    pub fn minus(&self, o: &Counts) -> Counts {
        Counts {
            put: self.put - o.put,
            get: self.get - o.get,
            get_range: self.get_range - o.get_range,
            get_suffix: self.get_suffix - o.get_suffix,
            head: self.head - o.head,
            list: self.list - o.list,
            delete: self.delete - o.delete,
            bytes_up: self.bytes_up - o.bytes_up,
            bytes_down: self.bytes_down - o.bytes_down,
        }
    }

    /// S3 "tier 1" requests (PUT, COPY, POST, LIST).
    pub fn class_a(&self) -> u64 {
        self.put + self.list
    }

    /// S3 "tier 2" requests (GET, HEAD and the rest; ranged GETs are GETs).
    pub fn class_b(&self) -> u64 {
        self.get + self.get_range + self.get_suffix + self.head
    }
}

#[derive(Default)]
struct Atomic {
    put: AtomicU64,
    get: AtomicU64,
    get_range: AtomicU64,
    get_suffix: AtomicU64,
    head: AtomicU64,
    list: AtomicU64,
    delete: AtomicU64,
    bytes_up: AtomicU64,
    bytes_down: AtomicU64,
}

/// Added latency per request kind.
#[derive(Clone, Copy, Debug, Default)]
pub struct AddedLatency {
    pub read: Duration,
    pub write: Duration,
}

pub struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    c: Atomic,
    latency: AddedLatency,
}

fn add(a: &AtomicU64, n: u64) {
    a.fetch_add(n, Ordering::Relaxed);
}

impl CountingStore {
    pub fn new(inner: Arc<dyn ObjectStore>, latency: AddedLatency) -> Self {
        CountingStore {
            inner,
            c: Atomic::default(),
            latency,
        }
    }

    pub fn counts(&self) -> Counts {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        Counts {
            put: l(&self.c.put),
            get: l(&self.c.get),
            get_range: l(&self.c.get_range),
            get_suffix: l(&self.c.get_suffix),
            head: l(&self.c.head),
            list: l(&self.c.list),
            delete: l(&self.c.delete),
            bytes_up: l(&self.c.bytes_up),
            bytes_down: l(&self.c.bytes_down),
        }
    }

    async fn wait(&self, d: Duration) {
        if !d.is_zero() {
            tokio::time::sleep(d).await;
        }
    }
}

impl ObjectStore for CountingStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        Box::pin(async move {
            add(&self.c.put, 1);
            add(&self.c.bytes_up, data.len() as u64);
            self.wait(self.latency.write).await;
            self.inner.put(key, data, mode).await
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        Box::pin(async move {
            add(&self.c.get, 1);
            self.wait(self.latency.read).await;
            let r = self.inner.get(key).await;
            if let Ok(g) = &r {
                add(&self.c.bytes_down, g.data.len() as u64);
            }
            r
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        Box::pin(async move {
            add(&self.c.get_range, 1);
            self.wait(self.latency.read).await;
            let r = self.inner.get_range(key, offset, len).await;
            if let Ok(b) = &r {
                add(&self.c.bytes_down, b.len() as u64);
            }
            r
        })
    }

    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        Box::pin(async move {
            add(&self.c.get_suffix, 1);
            self.wait(self.latency.read).await;
            let r = self.inner.get_suffix(key, len).await;
            if let Ok(t) = &r {
                add(&self.c.bytes_down, t.bytes.len() as u64);
            }
            r
        })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        Box::pin(async move {
            add(&self.c.head, 1);
            self.wait(self.latency.read).await;
            self.inner.head(key).await
        })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        Box::pin(async move {
            add(&self.c.list, 1);
            self.wait(self.latency.read).await;
            self.inner.list(prefix, start_after).await
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            add(&self.c.delete, 1);
            self.wait(self.latency.write).await;
            self.inner.delete(key).await
        })
    }
}
