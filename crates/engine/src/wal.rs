//! WAL objects, group commit, and writer fencing (CLAUDE.md §4.3–4.4,
//! docs/design.md §4).
//!
//! Invariants this module maintains:
//! - **I1 (dense, create-only):** every WAL PUT is `If-None-Match: *`, at the
//!   id after the last one this writer confirmed, so each id is written at most
//!   once by exactly one writer.
//! - **I2 (never skip):** once an object is sealed for id `i`, the writer
//!   resends *exactly those bytes* (same token) at `i` until it is confirmed or
//!   the writer is fenced. It never moves on to `i+1` with `i` unresolved.
//! - **I3 (resolve before judging):** `PreconditionFailed` on our PUT means
//!   "ours or theirs"; the header's write token decides. Ours ⇒ success.
//!   Theirs ⇒ fenced, permanently.
//! - **I4 (ack only durable):** a ticket resolves `Ok` only after the object
//!   holding its records is confirmed; on fencing, every unconfirmed ticket
//!   resolves `Err(Fenced)`.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use cirrus_format::object::ObjectKind;
use cirrus_format::{WalRecord, WriteToken, decode_wal_object, encode_wal_object};
use cirrus_runtime::{Rng, Sleep};
use cirrus_storage::ObjectStore;

use crate::Error;
use crate::io::{Claim, Io, RetryPolicy};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalOptions {
    /// Group-commit interval (CLAUDE.md §4.3: 100 ms).
    pub flush_interval: Duration,
    /// Flush once the buffer reaches this many bytes (CLAUDE.md §4.3: 4 MiB).
    pub flush_bytes: usize,
    /// Attempts per PUT/GET on retryable errors before giving up for now.
    pub max_attempts: u32,
    /// Backoff before the first retry; doubles per attempt.
    pub retry_backoff: Duration,
    /// Rounds of "list, try to claim max+1" before `open` gives up.
    pub max_fence_attempts: u32,
}

impl WalOptions {
    pub fn retry_policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: self.max_attempts,
            backoff: self.retry_backoff,
        }
    }
}

impl Default for WalOptions {
    fn default() -> Self {
        WalOptions {
            flush_interval: Duration::from_millis(100),
            flush_bytes: 4 * 1024 * 1024,
            max_attempts: 8,
            retry_backoff: Duration::from_millis(10),
            max_fence_attempts: 64,
        }
    }
}

/// `{root}wal/{id:020}.wal` (CLAUDE.md §4.1). `root` is a prefix such as
/// `"db1/"` or `""`.
pub fn wal_key(root: &str, id: u64) -> String {
    format!("{root}wal/{id:020}.wal")
}

pub fn wal_prefix(root: &str) -> String {
    format!("{root}wal/")
}

/// Parses a key produced by [`wal_key`]. Rejects anything else.
pub fn parse_wal_id(root: &str, key: &str) -> Option<u64> {
    let digits = key.strip_prefix(&wal_prefix(root))?.strip_suffix(".wal")?;
    if digits.len() != 20 || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// A write's durability handle: the group-commit batch its records joined.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Ticket(u64);

impl Ticket {
    /// The batch number. Batches are sealed and confirmed in order, so a
    /// batch is durable iff its number is `<= WalWriter::durable_batch()`.
    pub fn batch(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushOutcome {
    /// Nothing buffered and nothing in flight.
    Idle,
    /// Another flush is running; it (or the next one) covers our records.
    AlreadyRunning,
    /// One WAL object was confirmed at this id.
    Wrote { wal_id: u64 },
}

/// A sealed WAL object awaiting confirmation (invariant I2).
#[derive(Clone, Debug)]
struct InFlight {
    wal_id: u64,
    bytes: Bytes,
    token: WriteToken,
    batch: u64,
}

#[derive(Debug)]
struct State {
    /// Id for the next object to seal.
    next_wal_id: u64,
    buffer: Vec<WalRecord>,
    buffer_bytes: usize,
    /// Batch number the buffered records belong to.
    open_batch: u64,
    in_flight: Option<InFlight>,
    flushing: bool,
    /// Highest batch confirmed durable.
    durable_batch: u64,
    fenced: Option<u64>,
    waiters: Vec<Waker>,
}

/// The active writer's WAL. Shared by client tasks (`append`, `wait_durable`)
/// and the group-commit driver (`flush` / [`WalWriter::run_group_commit`]).
pub struct WalWriter {
    store: Arc<dyn ObjectStore>,
    root: String,
    epoch: u64,
    rng: Arc<dyn Rng>,
    sleep: Arc<dyn Sleep>,
    opts: WalOptions,
    fence_id: u64,
    state: Mutex<State>,
}

impl std::fmt::Debug for WalWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalWriter")
            .field("root", &self.root)
            .field("epoch", &self.epoch)
            .field("fence_id", &self.fence_id)
            .finish_non_exhaustive()
    }
}

/// Highest WAL id present, or 0 if none.
async fn max_wal_id(io: &Io<'_>, root: &str) -> Result<u64, Error> {
    let prefix = wal_prefix(root);
    let objs = io.retry(|| io.store.list(&prefix, None)).await?;
    Ok(objs
        .iter()
        .filter_map(|m| parse_wal_id(root, &m.key))
        .max()
        .unwrap_or(0))
}

impl WalWriter {
    /// Becomes the active writer by claiming the fence id
    /// `max(listed max, replay_after_wal_id) + 1` with an empty fencing
    /// object (CLAUDE.md §4.4), re-listing when another writer took that id.
    ///
    /// `replay_after_wal_id` comes from the latest manifest (M2c). The floor
    /// matters because GC may delete WAL objects `<= replay_after_wal_id`: if
    /// it deleted all of them, the listed max would be 0 and, without the
    /// floor, this writer would write ids that replay skips (lost acked writes).
    #[allow(clippy::too_many_arguments)] // replaced by a config struct with the Db (M2c)
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        root: impl Into<String>,
        replay_after_wal_id: u64,
        epoch: u64,
        rng: Arc<dyn Rng>,
        sleep: Arc<dyn Sleep>,
        opts: WalOptions,
    ) -> Result<WalWriter, Error> {
        let root = root.into();
        let fence_id = {
            let io = Io::new(&*store, &*sleep, opts.retry_policy());
            let mut claimed = None;
            for _ in 0..opts.max_fence_attempts.max(1) {
                let id = max_wal_id(&io, &root).await?.max(replay_after_wal_id) + 1;
                let token = WriteToken::generate(&*rng);
                let bytes = encode_wal_object(epoch, token, &[]);
                if let Claim::Ours = io
                    .create(&wal_key(&root, id), &bytes, token, ObjectKind::Wal)
                    .await?
                {
                    claimed = Some(id);
                    break;
                }
                // Lost the race for `id` (the old writer, or another new
                // writer, got there first): list again and try the new max+1.
            }
            claimed.ok_or(Error::FenceContention {
                attempts: opts.max_fence_attempts,
            })?
        };
        Ok(WalWriter {
            store,
            root,
            epoch,
            rng,
            sleep,
            opts,
            fence_id,
            state: Mutex::new(State {
                next_wal_id: fence_id + 1,
                buffer: Vec::new(),
                buffer_bytes: 0,
                open_batch: 1,
                in_flight: None,
                flushing: false,
                durable_batch: 0,
                fenced: None,
                waiters: Vec::new(),
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The fencing id this writer claimed. Every write acknowledged by any
    /// earlier writer is in a WAL object with id `< fence_id` (docs/design.md §4).
    pub fn fence_id(&self) -> u64 {
        self.fence_id
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The WAL id the batch `ticket` is (or will be) written at. Batches are
    /// sealed one at a time in order, so batch `b` always lands at
    /// `fence_id + b`.
    pub fn wal_id_of(&self, ticket: Ticket) -> u64 {
        self.fence_id + ticket.0
    }

    /// The batch that the next `append` will join. Every record appended from
    /// now on lands at WAL id `>= wal_id_of(open_ticket())`.
    pub fn open_ticket(&self) -> Ticket {
        Ticket(self.lock().open_batch)
    }

    /// Highest batch confirmed durable (0: none yet). Monotone. Every
    /// ticket with `batch() <=` this is durable (B-14, docs/design.md §6.4).
    pub fn durable_batch(&self) -> u64 {
        self.lock().durable_batch
    }

    /// `Some(id)` once fenced at `id`.
    pub fn fenced(&self) -> Option<u64> {
        self.lock().fenced
    }

    /// Adds records to the current group-commit batch. Never does I/O.
    pub fn append(&self, records: impl IntoIterator<Item = WalRecord>) -> Result<Ticket, Error> {
        let mut st = self.lock();
        if let Some(wal_id) = st.fenced {
            return Err(Error::Fenced { wal_id });
        }
        for r in records {
            st.buffer_bytes += r.key.encoded_len() + r.value.len() + 4;
            st.buffer.push(r);
        }
        Ok(Ticket(st.open_batch))
    }

    /// True once the buffer reached `flush_bytes` (CLAUDE.md §4.3).
    pub fn needs_flush(&self) -> bool {
        self.lock().buffer_bytes >= self.opts.flush_bytes
    }

    /// Resolves when the ticket's records are durable, or with `Err(Fenced)`.
    pub fn wait_durable(&self, ticket: Ticket) -> WaitDurable<'_> {
        WaitDurable { wal: self, ticket }
    }

    /// Writes at most one WAL object: the in-flight one if any (I2), else the
    /// buffered records. Safe to call concurrently (one runs at a time) and
    /// safe to cancel (drop) at any await point.
    pub async fn flush(&self) -> Result<FlushOutcome, Error> {
        let Some(_guard) = FlushGuard::acquire(self) else {
            return Ok(FlushOutcome::AlreadyRunning);
        };
        let job = {
            let mut st = self.lock();
            if let Some(wal_id) = st.fenced {
                return Err(Error::Fenced { wal_id });
            }
            if st.in_flight.is_none() {
                if st.buffer.is_empty() {
                    return Ok(FlushOutcome::Idle);
                }
                let records = std::mem::take(&mut st.buffer);
                st.buffer_bytes = 0;
                let token = WriteToken::generate(&*self.rng);
                st.in_flight = Some(InFlight {
                    wal_id: st.next_wal_id,
                    bytes: encode_wal_object(self.epoch, token, &records),
                    token,
                    batch: st.open_batch,
                });
                st.open_batch += 1;
            }
            st.in_flight.clone()
        };
        let Some(job) = job else {
            return Ok(FlushOutcome::Idle);
        };

        let io = Io::new(&*self.store, &*self.sleep, self.opts.retry_policy());
        let claim = io
            .create(
                &wal_key(&self.root, job.wal_id),
                &job.bytes,
                job.token,
                ObjectKind::Wal,
            )
            .await?; // transient: stays in flight (I2)

        let mut st = self.lock();
        let waiters = std::mem::take(&mut st.waiters);
        let out = match claim {
            Claim::Ours => {
                st.in_flight = None;
                st.next_wal_id = job.wal_id + 1;
                st.durable_batch = job.batch;
                Ok(FlushOutcome::Wrote { wal_id: job.wal_id })
            }
            Claim::Theirs => {
                // Fenced. Never retry at a later id (CLAUDE.md §4.4).
                st.fenced = Some(job.wal_id);
                st.buffer.clear();
                Err(Error::Fenced { wal_id: job.wal_id })
            }
        };
        drop(st);
        for w in waiters {
            w.wake();
        }
        out
    }

    /// The group-commit driver: flushes every `flush_interval` until fenced.
    /// Transient store errors are retried on the next tick (the in-flight
    /// object is kept, I2). Returns the fencing error.
    pub async fn run_group_commit(&self) -> Error {
        loop {
            self.sleep.sleep(self.opts.flush_interval).await;
            loop {
                match self.flush().await {
                    Ok(FlushOutcome::Wrote { .. }) if self.has_pending() => continue,
                    Ok(_) => break,
                    Err(e @ Error::Fenced { .. }) => return e,
                    Err(_) => break, // transient; retry next tick
                }
            }
        }
    }

    fn has_pending(&self) -> bool {
        let st = self.lock();
        st.in_flight.is_some() || !st.buffer.is_empty()
    }
}

/// Clears `flushing` on drop, including when a flush future is cancelled.
struct FlushGuard<'a>(&'a WalWriter);

impl<'a> FlushGuard<'a> {
    fn acquire(wal: &'a WalWriter) -> Option<Self> {
        let mut st = wal.lock();
        if st.flushing {
            return None;
        }
        st.flushing = true;
        Some(FlushGuard(wal))
    }
}

impl Drop for FlushGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().flushing = false;
    }
}

/// Future returned by [`WalWriter::wait_durable`].
pub struct WaitDurable<'a> {
    wal: &'a WalWriter,
    ticket: Ticket,
}

impl Future for WaitDurable<'_> {
    type Output = Result<(), Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut st = self.wal.lock();
        if st.durable_batch >= self.ticket.0 {
            return Poll::Ready(Ok(()));
        }
        if let Some(wal_id) = st.fenced {
            return Poll::Ready(Err(Error::Fenced { wal_id }));
        }
        if !st.waiters.iter().any(|w| w.will_wake(cx.waker())) {
            st.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// One WAL object as read back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalObject {
    pub wal_id: u64,
    pub writer_epoch: u64,
    pub token: WriteToken,
    pub records: Vec<WalRecord>,
}

/// Reads every WAL object with id `> after_id`, in id order. The basis for
/// replay (M2c); also used by tests to check what is durable.
pub async fn read_wal(
    store: &dyn ObjectStore,
    root: &str,
    after_id: u64,
) -> Result<Vec<WalObject>, Error> {
    let prefix = wal_prefix(root);
    let start = (after_id > 0).then(|| wal_key(root, after_id));
    let metas = store.list(&prefix, start.as_deref()).await?;
    let mut out = Vec::new();
    for m in metas {
        let Some(wal_id) = parse_wal_id(root, &m.key) else {
            continue;
        };
        let obj = store.get(&m.key).await?;
        let (h, records) = decode_wal_object(&obj.data)?;
        out.push(WalObject {
            wal_id,
            writer_epoch: h.epoch(),
            token: h.token(),
            records,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_keys_roundtrip_and_sort_numerically() {
        assert_eq!(wal_key("db/", 42), "db/wal/00000000000000000042.wal");
        assert_eq!(parse_wal_id("db/", &wal_key("db/", 42)), Some(42));
        assert_eq!(
            parse_wal_id("db/", &wal_key("db/", u64::MAX)),
            Some(u64::MAX)
        );
        assert!(wal_key("", 9) < wal_key("", 10));
        for bad in [
            "db/wal/42.wal",
            "db/wal/0000000000000000004x.wal",
            "db/sst/00000000000000000042.wal",
            "db/wal/00000000000000000042.tmp",
        ] {
            assert_eq!(parse_wal_id("db/", bad), None, "{bad}");
        }
    }
}
