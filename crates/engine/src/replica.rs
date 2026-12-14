//! Read replicas (CLAUDE.md §4.7, docs/design.md §9): any number of
//! read-only processes that follow the writer by polling the manifest.
//!
//! - A replica reads **only SSTs** referenced by the manifest it holds; it
//!   doesn't tail the WAL (a stretch goal), so it sees a write once the
//!   writer's flush commits it.
//! - Its manifest version **never goes backwards**: a refresh adopts a
//!   manifest only if its version is strictly higher than the one held,
//!   decided under the same lock that swaps it in.
//! - It **keeps serving** from its current manifest while it loads the next
//!   one (opening the new SSTs happens before the swap, outside the lock).
//! - It **never writes**: only LIST, GET and ranged GETs reach the store.
//!
//! Deterministic and runtime-agnostic, like the rest of the engine: polling
//! sleeps through the injected `Sleep`.

use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use cirrus_cache::BlockCache;
use cirrus_format::{Manifest, SstId, SstReaderOptions};

use crate::Error;
use crate::db::{DEFAULT_BLOCK_CACHE_BYTES, Env};
use crate::io::{Io, RetryPolicy};
use crate::manifest::load_latest;
use crate::read::{self, SstSet};

#[derive(Clone, Debug)]
pub struct ReplicaOptions {
    /// Key prefix of the database, as in `DbOptions::root`.
    pub root: String,
    pub sst_reader: SstReaderOptions,
    /// Shared block cache, or `None` for a private memory-only one of
    /// [`DEFAULT_BLOCK_CACHE_BYTES`].
    pub block_cache: Option<Arc<BlockCache>>,
    /// How often [`Replica::follow`] polls the manifest. Default 1 s: a
    /// LIST + GET per second is cheap, and staleness stays far below the GC
    /// grace period that protects the SSTs a replica still reads
    /// (docs/design.md §9.3).
    pub manifest_poll_interval: Duration,
    pub retry: RetryPolicy,
}

impl Default for ReplicaOptions {
    fn default() -> Self {
        ReplicaOptions {
            root: String::new(),
            sst_reader: SstReaderOptions::default(),
            block_cache: None,
            manifest_poll_interval: Duration::from_secs(1),
            retry: RetryPolicy {
                max_attempts: 8,
                backoff: Duration::from_millis(10),
            },
        }
    }
}

/// The outcome of [`Replica::refresh`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refresh {
    /// Now serving `to` (was `from`).
    Advanced { from: u64, to: u64 },
    /// The newest manifest is the one held.
    Unchanged { version: u64 },
    /// The store showed an *older* manifest than the one held (e.g. a
    /// LIST that lags, or a refresh that lost to a concurrent one). Ignored:
    /// the replica keeps `held`. `seen` is 0 if the store showed none.
    Stale { held: u64, seen: u64 },
}

pub struct Replica {
    env: Env,
    opts: ReplicaOptions,
    ssts: SstSet,
    current: Mutex<Arc<Manifest>>,
}

impl std::fmt::Debug for Replica {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replica")
            .field("root", &self.opts.root)
            .field("version", &self.version())
            .finish_non_exhaustive()
    }
}

impl Replica {
    fn io(&self) -> Io<'_> {
        Io::new(&*self.env.store, &*self.env.sleep, self.opts.retry)
    }

    fn lock(&self) -> MutexGuard<'_, Arc<Manifest>> {
        self.current.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Loads the newest manifest (or the empty one, version 0, for a
    /// database that has none yet) and opens its SSTs. Writes nothing.
    pub async fn open(env: Env, opts: ReplicaOptions) -> Result<Replica, Error> {
        let cache = opts
            .block_cache
            .clone()
            .unwrap_or_else(|| Arc::new(BlockCache::memory_only(DEFAULT_BLOCK_CACHE_BYTES)));
        let ssts = SstSet::new(
            Arc::clone(&env.store),
            opts.root.clone(),
            opts.sst_reader.clone(),
            cache,
        );
        let io = Io::new(&*env.store, &*env.sleep, opts.retry);
        let m = load_latest(&io, &opts.root).await?.unwrap_or_default();
        ssts.open_all(&m).await?;
        Ok(Replica {
            env,
            opts,
            ssts,
            current: Mutex::new(Arc::new(m)),
        })
    }

    /// The manifest reads are served from.
    pub fn manifest(&self) -> Arc<Manifest> {
        Arc::clone(&self.lock())
    }

    pub fn version(&self) -> u64 {
        self.lock().version
    }

    pub fn block_cache(&self) -> &Arc<BlockCache> {
        self.ssts.cache()
    }

    /// SST readers currently open (those of the held manifest, plus any a
    /// read opened on demand).
    pub fn open_ssts(&self) -> usize {
        self.ssts.open_count()
    }

    /// Loads the newest manifest and adopts it if it is newer than the one
    /// held. Its SSTs are opened *before* the swap, so reads keep using the
    /// held manifest meanwhile. On error nothing changes.
    pub async fn refresh(&self) -> Result<Refresh, Error> {
        let held = self.version();
        let latest = load_latest(&self.io(), &self.opts.root).await?;
        let seen = latest.as_ref().map_or(0, |m| m.version);
        let Some(next) = latest.filter(|m| m.version > held) else {
            return Ok(if seen == held {
                Refresh::Unchanged { version: held }
            } else {
                Refresh::Stale { held, seen }
            });
        };
        self.ssts.open_all(&next).await?;
        let from = {
            let mut cur = self.lock();
            // Decided again under the lock: a concurrent refresh may have
            // moved past `next` while we were opening its SSTs.
            if next.version <= cur.version {
                return Ok(Refresh::Stale {
                    held: cur.version,
                    seen,
                });
            }
            std::mem::replace(&mut *cur, Arc::new(next)).version
        };
        // Readers of SSTs the new manifest dropped are no longer needed by
        // new reads; reads in flight hold their own `Arc`s.
        self.ssts.retain_only(&self.manifest());
        Ok(Refresh::Advanced { from, to: seen })
    }

    /// Polls forever: refresh, report, sleep `manifest_poll_interval`.
    /// `on_refresh` sees every outcome, errors included (they are never
    /// fatal: the replica keeps serving what it holds), and returns
    /// `ControlFlow::Break` to stop.
    pub async fn follow(
        &self,
        mut on_refresh: impl FnMut(Result<Refresh, Error>) -> ControlFlow<()>,
    ) {
        loop {
            if on_refresh(self.refresh().await).is_break() {
                return;
            }
            self.env.sleep.sleep(self.opts.manifest_poll_interval).await;
        }
    }

    /// Point read at the held manifest: L0 newest first, then sorted runs
    /// newest first; first match wins (the writer's order, minus memtables).
    pub async fn get(&self, user_key: &[u8]) -> Result<Option<Bytes>, Error> {
        let candidates = read::point_candidates(&self.manifest(), user_key);
        Ok(read::get_in(&self.ssts, &candidates, user_key)
            .await?
            .flatten())
    }

    /// Every visible `(key, value)` with `start <= key < end` at the held
    /// manifest, in key order.
    pub async fn scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Result<Vec<(Bytes, Bytes)>, Error> {
        let ids: Vec<SstId> = self.manifest().all_ssts().map(|s| s.id).collect();
        let children = read::sources(&self.ssts, &ids).await?;
        read::range(children, start, end, cirrus_format::key::MAX_SEQ).await
    }
}
