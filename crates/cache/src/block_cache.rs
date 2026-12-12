use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, ReadAt, ReadError, Tail};

use crate::entry::{self, ENTRY_OVERHEAD};
use crate::lru::Lru;
use crate::stats::{CacheStats, Counters, bump};
use cirrus_runtime::{DiskError, DiskStore};

/// A data block's identity. SSTs are immutable, so the bytes under a key never
/// change and the cache never needs invalidation (CLAUDE.md §4.1, §4.10).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockKey {
    pub sst: u128,
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockCacheOptions {
    /// Memory tier limit, in block bytes.
    pub memory_bytes: u64,
    /// Disk tier limit, in on-disk entry bytes (block + [`ENTRY_OVERHEAD`]).
    pub disk_bytes: u64,
}

impl Default for BlockCacheOptions {
    fn default() -> Self {
        BlockCacheOptions {
            memory_bytes: 64 * 1024 * 1024,
            disk_bytes: 1024 * 1024 * 1024,
        }
    }
}

/// Tiered block cache: memory → disk → object store (CLAUDE.md §4.7, §4.10).
///
/// - Both tiers are byte-bounded LRUs.
/// - Every disk read is verified (crc32c, key, length). Any disk failure
///   (bad entry, I/O error, ENOSPC, a file lost to a crash) is a **miss**,
///   never an error: the entry is dropped and the block comes from the store.
/// - Concurrent misses on one block are single-flighted: one leader does the
///   disk lookup and the store read, the others wait for its result. If the
///   leader is cancelled, a waiter takes over.
/// - Store errors are returned to every waiter and never cached.
pub struct BlockCache {
    // Lock order: `flights` before `memory` (only `hit_join_or_lead` holds
    // both). No lock is ever held across an `.await`.
    memory: Mutex<Lru<BlockKey, Bytes>>,
    disk: Option<DiskTier>,
    flights: Mutex<BTreeMap<BlockKey, Arc<Flight>>>,
    stats: Counters,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("memory_used", &self.memory_used())
            .field("disk_used", &self.disk_used())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

struct DiskTier {
    store: Arc<dyn DiskStore>,
    /// Which entries are on disk; the charge is the entry's size on disk.
    index: Mutex<Lru<BlockKey, ()>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().expect("invariant: cache locks are never poisoned")
}

impl BlockCache {
    /// A cache without a disk tier.
    pub fn memory_only(memory_bytes: u64) -> Self {
        BlockCache {
            memory: Mutex::new(Lru::new(memory_bytes)),
            disk: None,
            flights: Mutex::new(BTreeMap::new()),
            stats: Counters::default(),
        }
    }

    /// A cache over `disk`, indexing the entries already there (they survive
    /// process restarts). Files the cache didn't create are left alone. If the
    /// disk can't be listed, the disk tier starts empty: a cache failure is
    /// never a database failure.
    pub async fn with_disk(opts: &BlockCacheOptions, disk: Arc<dyn DiskStore>) -> Self {
        let mut index = Lru::new(opts.disk_bytes);
        let mut over_limit = Vec::new();
        let mut files = disk.list().await.unwrap_or_default();
        files.sort(); // deterministic initial LRU order, whatever list() returns
        for (name, size) in files {
            if let Some(key) = entry::parse_name(&name) {
                match index.insert(key, (), size) {
                    Some(evicted) => over_limit.extend(evicted.into_iter().map(|(k, ())| k)),
                    None => over_limit.push(key),
                }
            }
        }
        let cache = BlockCache {
            memory: Mutex::new(Lru::new(opts.memory_bytes)),
            disk: None,
            flights: Mutex::new(BTreeMap::new()),
            stats: Counters::default(),
        };
        for key in over_limit {
            bump(&cache.stats.disk_evictions, 1);
            let _ = disk.remove(&entry::file_name(key)).await;
        }
        BlockCache {
            disk: Some(DiskTier {
                store: disk,
                index: Mutex::new(index),
            }),
            ..cache
        }
    }

    pub fn stats(&self) -> CacheStats {
        self.stats.snapshot()
    }

    /// Block bytes held in memory.
    pub fn memory_used(&self) -> u64 {
        lock(&self.memory).used()
    }

    /// Entry bytes the disk tier accounts for (0 without a disk tier).
    pub fn disk_used(&self) -> u64 {
        self.disk.as_ref().map_or(0, |d| lock(&d.index).used())
    }

    /// A [`ReadAt`] for one SST whose ranged reads go through this cache.
    pub fn reader<R: ReadAt>(self: &Arc<Self>, sst: u128, inner: R) -> CachedReader<R> {
        CachedReader {
            cache: Arc::clone(self),
            sst,
            inner,
        }
    }

    /// The `len` bytes of block `key`, read from `src` on a miss.
    pub async fn read(
        &self,
        key: BlockKey,
        len: u64,
        src: &dyn ReadAt,
    ) -> Result<Bytes, ReadError> {
        loop {
            match self.hit_join_or_lead(key) {
                Role::Hit(b) if b.len() as u64 == len => {
                    bump(&self.stats.memory_hits, 1);
                    return Ok(b);
                }
                // Same offset, different length: not a block read we cached.
                Role::Hit(_) => return self.fetch_uncached(key, len, src).await,
                Role::Lead(flight) => {
                    bump(&self.stats.memory_misses, 1);
                    let mut leader = Leader {
                        cache: self,
                        key,
                        flight,
                        finished: false,
                    };
                    let r = self.fill(key, len, src).await;
                    leader.finish(&r);
                    return r;
                }
                Role::Join(flight) => {
                    bump(&self.stats.memory_misses, 1);
                    bump(&self.stats.singleflight_joins, 1);
                    match (Wait { flight }).await {
                        Outcome::Done(Ok(b)) if b.len() as u64 == len => return Ok(b),
                        Outcome::Done(Ok(_)) => return self.fetch_uncached(key, len, src).await,
                        Outcome::Done(Err(e)) => return Err(e),
                        // The leader was cancelled: start over (maybe as leader).
                        Outcome::Abandoned => continue,
                    }
                }
            }
        }
    }

    /// A memory hit, or else join the in-flight miss on `key`, or else
    /// register a new one to lead. One decision under the flights lock: a
    /// leader fills memory *before* it removes its flight (also under this
    /// lock), so a reader always sees the flight or the block, never neither,
    /// and a burst of misses costs exactly one fetch.
    fn hit_join_or_lead(&self, key: BlockKey) -> Role {
        let mut flights = lock(&self.flights);
        if let Some(f) = flights.get(&key) {
            return Role::Join(Arc::clone(f));
        }
        if let Some(b) = self.memory_get(key) {
            return Role::Hit(b);
        }
        let f = Arc::new(Flight::default());
        flights.insert(key, Arc::clone(&f));
        Role::Lead(f)
    }

    fn memory_get(&self, key: BlockKey) -> Option<Bytes> {
        lock(&self.memory).get(&key).cloned()
    }

    fn memory_insert(&self, key: BlockKey, b: &Bytes) {
        if let Some(evicted) = lock(&self.memory).insert(key, b.clone(), b.len() as u64) {
            bump(&self.stats.memory_evictions, evicted.len() as u64);
        }
    }

    async fn fetch_uncached(
        &self,
        key: BlockKey,
        len: u64,
        src: &dyn ReadAt,
    ) -> Result<Bytes, ReadError> {
        bump(&self.stats.store_fetches, 1);
        let b = src.read_range(key.offset, len).await?;
        bump(&self.stats.store_bytes, b.len() as u64);
        Ok(b)
    }

    /// The leader's work: disk, then store; populate both tiers.
    async fn fill(&self, key: BlockKey, len: u64, src: &dyn ReadAt) -> Result<Bytes, ReadError> {
        if let Some(disk) = &self.disk {
            if let Some(b) = disk.lookup(key, len, &self.stats).await {
                bump(&self.stats.disk_hits, 1);
                self.memory_insert(key, &b);
                return Ok(b);
            }
            bump(&self.stats.disk_misses, 1);
        }
        let b = self.fetch_uncached(key, len, src).await?;
        if b.len() as u64 == len {
            self.memory_insert(key, &b);
            if let Some(disk) = &self.disk {
                disk.store(key, &b, &self.stats).await;
            }
        }
        Ok(b)
    }
}

impl DiskTier {
    /// The block, if an intact entry for it is on disk. Anything else drops
    /// the entry and returns `None`.
    async fn lookup(&self, key: BlockKey, len: u64, stats: &Counters) -> Option<Bytes> {
        if !lock(&self.index).contains(&key) {
            return None;
        }
        let name = entry::file_name(key);
        match self.store.read(&name).await {
            Ok(raw) => match entry::decode(key, &raw) {
                Ok(b) if b.len() as u64 == len => {
                    lock(&self.index).get(&key); // mark recently used
                    return Some(b);
                }
                _ => bump(&stats.disk_corrupt, 1),
            },
            Err(DiskError::NotFound) => bump(&stats.disk_lost, 1),
            Err(_) => bump(&stats.disk_read_errors, 1),
        }
        lock(&self.index).remove(&key);
        let _ = self.store.remove(&name).await;
        None
    }

    /// Best effort: on any failure the block simply isn't on disk.
    async fn store(&self, key: BlockKey, b: &Bytes, stats: &Counters) {
        let charge = b.len() as u64 + ENTRY_OVERHEAD;
        let Some(evicted) = lock(&self.index).insert(key, (), charge) else {
            return; // larger than the whole disk tier
        };
        for (victim, ()) in evicted {
            bump(&stats.disk_evictions, 1);
            let _ = self.store.remove(&entry::file_name(victim)).await;
        }
        let name = entry::file_name(key);
        if self
            .store
            .write(&name, entry::encode(key, b))
            .await
            .is_err()
        {
            bump(&stats.disk_write_errors, 1);
            lock(&self.index).remove(&key);
            // A failed write (ENOSPC) may leave a partial file behind.
            let _ = self.store.remove(&name).await;
        }
    }
}

/// One in-progress miss, shared by the leader and its waiters.
#[derive(Default)]
struct Flight(Mutex<FlightState>);

#[derive(Default)]
enum FlightState {
    #[default]
    Running,
    Waiting(Vec<Waker>),
    Done(Result<Bytes, ReadError>),
    Abandoned,
}

enum Role {
    Hit(Bytes),
    Lead(Arc<Flight>),
    Join(Arc<Flight>),
}

enum Outcome {
    Done(Result<Bytes, ReadError>),
    Abandoned,
}

impl Flight {
    fn end(&self, state: FlightState) {
        let old = std::mem::replace(&mut *lock(&self.0), state);
        if let FlightState::Waiting(wakers) = old {
            wakers.into_iter().for_each(Waker::wake);
        }
    }
}

/// Ends the flight when the leader finishes, or abandons it if the leader's
/// future is dropped first, so waiters never hang.
struct Leader<'a> {
    cache: &'a BlockCache,
    key: BlockKey,
    flight: Arc<Flight>,
    finished: bool,
}

impl Leader<'_> {
    fn finish(&mut self, r: &Result<Bytes, ReadError>) {
        self.finished = true;
        self.release(FlightState::Done(r.clone()));
    }

    fn release(&self, state: FlightState) {
        {
            let mut flights = lock(&self.cache.flights);
            if flights
                .get(&self.key)
                .is_some_and(|f| Arc::ptr_eq(f, &self.flight))
            {
                flights.remove(&self.key);
            }
        }
        self.flight.end(state);
    }
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.release(FlightState::Abandoned);
        }
    }
}

struct Wait {
    flight: Arc<Flight>,
}

impl Future for Wait {
    type Output = Outcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome> {
        let mut s = lock(&self.flight.0);
        match &mut *s {
            FlightState::Done(r) => Poll::Ready(Outcome::Done(r.clone())),
            FlightState::Abandoned => Poll::Ready(Outcome::Abandoned),
            FlightState::Waiting(wakers) => {
                if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
                    wakers.push(cx.waker().clone());
                }
                Poll::Pending
            }
            FlightState::Running => {
                *s = FlightState::Waiting(vec![cx.waker().clone()]);
                Poll::Pending
            }
        }
    }
}

/// A [`ReadAt`] over one SST whose ranged reads (data blocks, keyed by their
/// offset) go through a [`BlockCache`]. Tail reads (once per SST open) pass
/// straight through.
pub struct CachedReader<R> {
    cache: Arc<BlockCache>,
    sst: u128,
    inner: R,
}

impl<R> std::fmt::Debug for CachedReader<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedReader")
            .field("sst", &format_args!("{:032x}", self.sst))
            .finish_non_exhaustive()
    }
}

impl<R: ReadAt> ReadAt for CachedReader<R> {
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
        Box::pin(async move {
            let key = BlockKey {
                sst: self.sst,
                offset,
            };
            self.cache.read(key, len, &self.inner).await
        })
    }

    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
        self.inner.read_tail(len)
    }
}
