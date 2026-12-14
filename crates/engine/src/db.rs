//! The writer-side database: open/recovery, writes, reads, memtable flush
//! (CLAUDE.md §4.3–4.7, docs/design.md §6).
//!
//! Open order (docs/design.md §6.1): **epoch bump → WAL fence → replay**.
//! Flush order: freeze → SST PUT → manifest CAS (adds the SST, advances
//! `replay_after_wal_id`). A crash between any two steps loses no
//! acknowledged write: the WAL still holds everything the manifest doesn't.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use cirrus_cache::BlockCache;
use cirrus_core::{Lookup, Memtable, SourceIter};
use cirrus_format::object::Role;
use cirrus_format::{
    InternalKey, Manifest, SstId, SstInfo, SstReaderOptions, SstWriterOptions, ValueKind, WalRecord,
};
use cirrus_runtime::{Clock, Rng, Sleep, Timestamp};
use cirrus_storage::{ObjectStore, PutMode};

use crate::Error;
use crate::io::Io;
use crate::manifest::{Edit, commit, load_latest};
use crate::read::{self, SstSet};
use crate::wal::{FlushOutcome, WalOptions, WalWriter, read_wal};

/// Every source of nondeterminism and I/O, injected (CLAUDE.md §5).
#[derive(Clone)]
pub struct Env {
    pub store: Arc<dyn ObjectStore>,
    pub clock: Arc<dyn Clock>,
    pub rng: Arc<dyn Rng>,
    pub sleep: Arc<dyn Sleep>,
}

#[derive(Clone, Debug)]
pub struct DbOptions {
    /// Key prefix of the database in the bucket, e.g. `"db1/"`.
    pub root: String,
    pub wal: WalOptions,
    pub sst: SstWriterOptions,
    pub sst_reader: SstReaderOptions,
    /// Freeze the active memtable at this size (CLAUDE.md §4.3: 64 MiB).
    pub memtable_bytes: u64,
    /// Rebase rounds per manifest commit before giving up.
    pub max_commit_rounds: u32,
    /// Block cache for SST data blocks (CLAUDE.md §4.7 step 4, §4.10). Share
    /// one across `Db`s to share its memory and disk budget. `None`: a private
    /// memory-only cache of [`DEFAULT_BLOCK_CACHE_BYTES`].
    pub block_cache: Option<Arc<BlockCache>>,
    /// A flush commits its SST only if the upload started less than this
    /// long ago (by this process's clock); otherwise it uploads the memtable
    /// again under a new id. Must be well below GC's grace period, which
    /// treats unreferenced SSTs older than that as orphans (docs/design.md
    /// §10.4). Default 5 min, half the default grace period.
    pub commit_deadline: Duration,
}

/// Default [`DbOptions::commit_deadline`] and
/// `CompactorOptions::commit_deadline`.
pub const DEFAULT_COMMIT_DEADLINE: Duration = Duration::from_secs(300);

/// Memory budget of the private block cache a `Db` creates when
/// [`DbOptions::block_cache`] is `None`.
pub const DEFAULT_BLOCK_CACHE_BYTES: u64 = 64 * 1024 * 1024;

impl Default for DbOptions {
    fn default() -> Self {
        DbOptions {
            root: String::new(),
            wal: WalOptions::default(),
            sst: SstWriterOptions::default(),
            sst_reader: SstReaderOptions::default(),
            memtable_bytes: 64 * 1024 * 1024,
            max_commit_rounds: 32,
            block_cache: None,
            commit_deadline: DEFAULT_COMMIT_DEADLINE,
        }
    }
}

pub fn sst_key(root: &str, id: SstId) -> String {
    format!("{root}sst/{id}.sst")
}

/// A frozen memtable awaiting flush.
struct Frozen {
    table: Arc<Memtable>,
    /// `replay_after_wal_id` its flush may advance to: one below the lowest
    /// WAL id any *later* record can land in, captured at freeze time
    /// (docs/design.md §6.2). Later records may share a WAL batch with this
    /// memtable's last records, so this is not "this memtable's last WAL id".
    replay_after: u64,
    /// Set once the SST is uploaded, so a flush retried after an unknown
    /// commit outcome recommits the *same* SST instead of uploading another,
    /// with the process time the upload started (for `commit_deadline`).
    uploaded: Option<(SstInfo, Timestamp)>,
}

struct State {
    manifest: Manifest,
    active: Arc<Memtable>,
    /// Oldest first.
    frozen: VecDeque<Frozen>,
    next_seq: u64,
    /// Every seq `<=` this is durable: in a confirmed WAL object, replayed,
    /// or in a committed SST. Reads see only these (B-14).
    durable_seq: u64,
    /// `(batch, highest seq appended to it)` for WAL batches not yet known
    /// to be confirmed, oldest first.
    unconfirmed: VecDeque<(u64, u64)>,
}

impl State {
    /// Advances `durable_seq` past every batch `<= durable_batch` and
    /// returns the snapshot reads use (B-14, docs/design.md §6.4).
    fn snapshot(&mut self, durable_batch: u64) -> u64 {
        while let Some(&(batch, seq)) = self.unconfirmed.front() {
            if batch > durable_batch {
                break;
            }
            self.durable_seq = self.durable_seq.max(seq);
            self.unconfirmed.pop_front();
        }
        // A committed SST is durable even if its WAL batch never confirmed
        // (the flush doesn't wait for the WAL); every SST seq is <=
        // flushed_seq, and every memtable seq is above it.
        self.durable_seq.max(self.manifest.flushed_seq)
    }
}

/// What recovery found; returned by [`Db::open`] for tests and logging.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovery {
    pub writer_epoch: u64,
    pub manifest_version: u64,
    pub fence_id: u64,
    pub replayed_objects: u64,
    pub replayed_records: u64,
}

pub struct Db {
    env: Env,
    opts: DbOptions,
    epoch: u64,
    wal: WalWriter,
    ssts: SstSet,
    state: Mutex<State>,
    flushing_memtable: AtomicBool,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db")
            .field("root", &self.opts.root)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

/// The outcome of [`Db::flush_memtable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemtableFlush {
    Nothing,
    AlreadyRunning,
    /// An SST was committed in this manifest version.
    Committed {
        manifest_version: u64,
        replay_after_wal_id: u64,
    },
}

impl Db {
    fn io(&self) -> Io<'_> {
        Io::new(
            &*self.env.store,
            &*self.env.sleep,
            self.opts.wal.retry_policy(),
        )
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Becomes the active writer and recovers (docs/design.md §6.1):
    /// 1. CAS-commit `writer_epoch + 1` (stale writers can no longer commit);
    /// 2. fence the WAL above `replay_after_wal_id`, then check that no newer
    ///    writer bumped the epoch meanwhile (`EpochFenced` if one did, B-15);
    /// 3. replay WAL ids in `(replay_after_wal_id, fence)` into the memtable.
    pub async fn open(env: Env, opts: DbOptions) -> Result<(Db, Recovery), Error> {
        let root = opts.root.clone();
        let io = Io::new(&*env.store, &*env.sleep, opts.wal.retry_policy());

        // 1. Epoch bump. The edit always bumps relative to the base it is
        //    applied to, so a rebase after losing a race re-bumps.
        let base = load_latest(&io, &root).await?.unwrap_or_default();
        let manifest = commit(
            &io,
            &root,
            &*env.rng,
            Role::Writer,
            base,
            opts.max_commit_rounds,
            |b| {
                Ok(Edit::Commit(Manifest {
                    writer_epoch: b.writer_epoch + 1,
                    ..b.clone()
                }))
            },
        )
        .await?;
        let epoch = manifest.writer_epoch;

        // 2. WAL fence.
        let wal = WalWriter::open(
            Arc::clone(&env.store),
            root.clone(),
            manifest.replay_after_wal_id,
            epoch,
            Arc::clone(&env.rng),
            Arc::clone(&env.sleep),
            opts.wal.clone(),
        )
        .await?;

        // 2b. Still the newest writer? Steps 1 and 2 are separate requests:
        //     a writer paused between them can fence the WAL after a newer
        //     writer opened. Without this check it would then acknowledge
        //     writes it can never flush (its epoch is stale) while the
        //     newer writer, the one readers trust, misses them (B-15,
        //     docs/design.md §6.1). Re-read and give up; the newer writer
        //     is WAL-fenced by us and restarts (liveness, not safety).
        //     The newest manifest may also carry compactions since step 1.
        let manifest = match load_latest(&io, &root).await? {
            Some(m) if m.writer_epoch == epoch => m,
            Some(m) => {
                return Err(Error::EpochFenced {
                    mine: epoch,
                    current: m.writer_epoch,
                });
            }
            None => manifest,
        };

        // 3. Replay. Everything an earlier writer acknowledged is at an id
        //    below our fence (docs/design.md §4.2), and everything above
        //    replay_after_wal_id may be missing from SSTs.
        let table = Arc::new(Memtable::new());
        let mut max_seq = 0;
        let mut replayed_objects = 0;
        let mut replayed_records = 0;
        for obj in read_wal(&*env.store, &root, manifest.replay_after_wal_id).await? {
            if obj.wal_id >= wal.fence_id() {
                break;
            }
            replayed_objects += 1;
            for r in obj.records {
                max_seq = max_seq.max(r.key.seq);
                table.insert(r.key, r.value);
                replayed_records += 1;
            }
        }
        let next_seq = manifest.next_seq.max(max_seq + 1).max(1);

        let cache = opts
            .block_cache
            .clone()
            .unwrap_or_else(|| Arc::new(BlockCache::memory_only(DEFAULT_BLOCK_CACHE_BYTES)));
        let ssts = SstSet::new(
            Arc::clone(&env.store),
            root.clone(),
            opts.sst_reader.clone(),
            cache,
        );
        ssts.open_all(&manifest).await?;

        let recovery = Recovery {
            writer_epoch: epoch,
            manifest_version: manifest.version,
            fence_id: wal.fence_id(),
            replayed_objects,
            replayed_records,
        };
        let state = State {
            active: table,
            manifest,
            frozen: VecDeque::new(),
            next_seq,
            // Everything replayed is durable (it came from the WAL).
            durable_seq: next_seq - 1,
            unconfirmed: VecDeque::new(),
        };
        let db = Db {
            env,
            opts,
            epoch,
            wal,
            ssts,
            state: Mutex::new(state),
            flushing_memtable: AtomicBool::new(false),
        };
        Ok((db, recovery))
    }

    pub fn writer_epoch(&self) -> u64 {
        self.epoch
    }

    pub fn wal(&self) -> &WalWriter {
        &self.wal
    }

    /// The manifest this writer last committed or loaded.
    pub fn manifest(&self) -> Manifest {
        self.lock().manifest.clone()
    }

    pub async fn put(&self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<(), Error> {
        self.write(key.into(), ValueKind::Put, value.into()).await
    }

    pub async fn delete(&self, key: impl Into<Bytes>) -> Result<(), Error> {
        self.write(key.into(), ValueKind::Delete, Bytes::new())
            .await
    }

    /// Appends to the WAL batch and the active memtable atomically (one lock,
    /// so WAL order matches seq order and `first_wal_id` bounds hold), then
    /// waits until the batch is durable (CLAUDE.md §4.3). The batch is
    /// written by the group-commit driver, by [`Db::flush_wal`], or right here
    /// once it reaches `flush_bytes`.
    async fn write(&self, user_key: Bytes, kind: ValueKind, value: Bytes) -> Result<(), Error> {
        let ticket = {
            let mut st = self.lock();
            let key = InternalKey::new(user_key, st.next_seq, kind);
            let ticket = self.wal.append([WalRecord {
                key: key.clone(),
                value: value.clone(),
            }])?;
            let seq = st.next_seq;
            st.next_seq += 1;
            st.active.insert(key, value);
            match st.unconfirmed.back_mut() {
                Some((batch, max)) if *batch == ticket.batch() => *max = seq,
                _ => st.unconfirmed.push_back((ticket.batch(), seq)),
            }
            ticket
        };
        if self.wal.needs_flush() {
            self.wal.flush().await?;
        }
        self.wal.wait_durable(ticket).await
    }

    /// Point read of the newest version (CLAUDE.md §4.7): memtables (newest
    /// first), then L0 SSTs (newest first), then sorted runs (newest first;
    /// within a run, binary search by key range). Bloom filters skip SSTs
    /// that can't hold the key.
    ///
    /// Sees only durable writes (B-14, docs/design.md §6.4): a write whose
    /// WAL object isn't confirmed yet may still be lost (crash, fencing), and
    /// a reader that saw it would have seen a value that later vanishes. A
    /// write is visible to every reader once `put`/`delete` returned `Ok`
    /// (read-your-writes, CLAUDE.md §6.4).
    pub async fn get(&self, user_key: &[u8]) -> Result<Option<Bytes>, Error> {
        let durable_batch = self.wal.durable_batch();
        let candidates = {
            let mut st = self.lock();
            let snapshot = st.snapshot(durable_batch);
            let mems = std::iter::once(&st.active).chain(st.frozen.iter().rev().map(|f| &f.table));
            for m in mems {
                match m.get(user_key, snapshot) {
                    Some(Lookup::Value { value, .. }) => return Ok(Some(value)),
                    Some(Lookup::Deleted { .. }) => return Ok(None),
                    None => {}
                }
            }
            read::point_candidates(&st.manifest, user_key)
        };
        Ok(read::get_in(&self.ssts, &candidates, user_key)
            .await?
            .flatten())
    }

    /// Every visible `(key, value)` with `start <= key < end` (`end: None`:
    /// to the last key), in key order, as of now. Same sources and the same
    /// newest-first order as [`Db::get`]; a tombstone hides older versions.
    /// Durable writes only, like [`Db::get`].
    pub async fn scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Result<Vec<(Bytes, Bytes)>, Error> {
        let durable_batch = self.wal.durable_batch();
        let (mems, ids, snapshot): (Vec<Arc<Memtable>>, Vec<SstId>, u64) = {
            let mut st = self.lock();
            let snapshot = st.snapshot(durable_batch);
            let mems = std::iter::once(&st.active)
                .chain(st.frozen.iter().rev().map(|f| &f.table))
                .cloned()
                .collect();
            (
                mems,
                st.manifest.all_ssts().map(|i| i.id).collect(),
                snapshot,
            )
        };
        let mut children: Vec<read::Source> = mems
            .iter()
            .map(|m| SourceIter::Memtable(m.iter()))
            .collect();
        children.extend(read::sources(&self.ssts, &ids).await?);
        read::range(children, start, end, snapshot).await
    }

    /// Adopts the newest manifest if it is newer than ours, e.g. after the
    /// compactor committed (otherwise the writer only sees compactions when
    /// its next flush rebases). Returns the version now held. `EpochFenced`
    /// if a newer writer took over.
    pub async fn refresh_manifest(&self) -> Result<u64, Error> {
        let latest = load_latest(&self.io(), &self.opts.root).await?;
        let mut st = self.lock();
        if let Some(m) = latest.filter(|m| m.version > st.manifest.version) {
            if m.writer_epoch != self.epoch {
                return Err(Error::EpochFenced {
                    mine: self.epoch,
                    current: m.writer_epoch,
                });
            }
            st.manifest = m;
        }
        Ok(st.manifest.version)
    }

    /// The block cache this `Db` reads SST data blocks through (its counters
    /// feed the M6 hit-rate benchmark).
    pub fn block_cache(&self) -> &Arc<BlockCache> {
        self.ssts.cache()
    }

    /// Writes the current WAL batch (or retries the in-flight one).
    pub async fn flush_wal(&self) -> Result<FlushOutcome, Error> {
        self.wal.flush().await
    }

    /// True once the active memtable reached `memtable_bytes`.
    pub fn needs_memtable_flush(&self) -> bool {
        self.lock().active.approximate_bytes() >= self.opts.memtable_bytes
    }

    /// Freezes the active memtable (if non-empty) and flushes the oldest
    /// frozen one: SST PUT, then manifest CAS adding it to L0 and advancing
    /// `replay_after_wal_id` and `flushed_seq` (docs/design.md §6.2). Safe to
    /// cancel anywhere and to retry after an unknown outcome.
    pub async fn flush_memtable(&self) -> Result<MemtableFlush, Error> {
        if self.flushing_memtable.swap(true, Ordering::SeqCst) {
            return Ok(MemtableFlush::AlreadyRunning);
        }
        let _guard = ResetOnDrop(&self.flushing_memtable);

        let (table, uploaded, replay_after) = {
            let mut st = self.lock();
            if !st.active.is_empty() {
                // Appends happen under this lock, so every record appended
                // after this point lands at WAL id >= wal_id_of(open_ticket()).
                let replay_after = self.wal.wal_id_of(self.wal.open_ticket()) - 1;
                let table = std::mem::replace(&mut st.active, Arc::new(Memtable::new()));
                st.frozen.push_back(Frozen {
                    table,
                    replay_after,
                    uploaded: None,
                });
            }
            let Some(oldest) = st.frozen.front() else {
                return Ok(MemtableFlush::Nothing);
            };
            (
                Arc::clone(&oldest.table),
                oldest.uploaded.clone(),
                oldest.replay_after,
            )
        };
        let io = self.io();

        let now = self.env.clock.now();
        let fresh = |started: Timestamp| {
            now.saturating_duration_since(started) <= self.opts.commit_deadline
        };
        let (info, started) = match uploaded {
            // Retry after an unknown commit outcome, while still in time.
            Some((info, started)) if fresh(started) => (info, started),
            // Too old to reference (GC may count it as an orphan), or never
            // uploaded: upload now. If the old commit did land, the marker
            // check below reports it and the new upload is an orphan.
            Some(_) | None => {
                let Some((bytes, meta)) = table.build_sst(self.opts.sst.clone())? else {
                    self.lock().frozen.pop_front();
                    return Ok(MemtableFlush::Nothing);
                };
                let mut rand = [0u8; 16];
                self.env.rng.fill_bytes(&mut rand);
                let id = SstId::new(self.env.clock.now().as_millis(), u128::from_le_bytes(rand));
                let key = sst_key(&self.opts.root, id);
                let started = self.env.clock.now();
                // SST ids are unique, so a plain PUT is idempotent under retries.
                io.retry(|| self.env.store.put(&key, bytes.clone(), PutMode::Overwrite))
                    .await?;
                let info = SstInfo {
                    id,
                    first_key: meta.first_key,
                    last_key: meta.last_key,
                    size: meta.size,
                    min_seq: meta.min_seq,
                    max_seq: meta.max_seq,
                    num_entries: meta.num_entries,
                };
                if let Some(front) = self.lock().frozen.front_mut() {
                    front.uploaded = Some((info.clone(), started));
                }
                (info, started)
            }
        };
        let base = self.lock().manifest.clone();
        let epoch = self.epoch;
        let committed = commit(
            &io,
            &self.opts.root,
            &*self.env.rng,
            Role::Writer,
            base,
            self.opts.max_commit_rounds,
            |b| {
                if b.writer_epoch != epoch {
                    return Err(Error::EpochFenced {
                        mine: epoch,
                        current: b.writer_epoch,
                    });
                }
                // "Already applied" must test a marker that only moves
                // forward. SST presence in L0 is NOT one: compaction can move
                // the SST out of L0 after our commit landed (docs/design.md
                // §6.2). flushed_seq only grows, and only writer flushes move it.
                if b.flushed_seq >= info.max_seq {
                    return Ok(Edit::AlreadyApplied);
                }
                // Checked before every attempt, rebases included: a commit
                // must never reference an SST GC may treat as an orphan.
                let elapsed = self.env.clock.now().saturating_duration_since(started);
                if elapsed > self.opts.commit_deadline {
                    return Err(Error::CommitDeadline { elapsed });
                }
                let mut m = b.clone();
                m.l0.insert(0, info.clone());
                m.replay_after_wal_id = m.replay_after_wal_id.max(replay_after);
                m.next_seq = m.next_seq.max(info.max_seq + 1);
                m.flushed_seq = info.max_seq;
                Ok(Edit::Commit(m))
            },
        )
        .await;
        let committed = match committed {
            Ok(m) => m,
            Err(e @ Error::CommitDeadline { .. }) => {
                // Upload again next time (the expired SST is an orphan).
                if let Some(front) = self.lock().frozen.front_mut() {
                    front.uploaded = None;
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        };

        let mut st = self.lock();
        st.manifest = committed.clone();
        st.frozen.pop_front();
        Ok(MemtableFlush::Committed {
            manifest_version: committed.version,
            replay_after_wal_id: committed.replay_after_wal_id,
        })
    }
}

struct ResetOnDrop<'a>(&'a AtomicBool);
impl Drop for ResetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}
