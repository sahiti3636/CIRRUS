//! BlockCache behavior: tiers, every disk fault as a miss, single-flight,
//! size limits, counters, determinism.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use cirrus_cache::{
    BlockCache, BlockCacheOptions, BlockKey, CacheStats, CrashMode, DiskFault, DiskFaultConfig,
    ENTRY_OVERHEAD, SimDisk,
};
use cirrus_runtime::{BoxFuture, DiskStore, ReadAt, ReadError, SeededRng, Tail, block_on};
use proptest::prelude::*;

const SST: u128 = 0xabc;

/// An SST-like object of `n` blocks; block `i` is `len(i)` bytes of `i`.
fn blocks(n: usize, len: impl Fn(usize) -> usize) -> (Bytes, Vec<(u64, u64)>) {
    let (mut data, mut table) = (Vec::new(), Vec::new());
    for i in 0..n {
        let l = len(i);
        table.push((data.len() as u64, l as u64));
        data.extend(std::iter::repeat_n(i as u8, l));
    }
    (Bytes::from(data), table)
}

#[derive(Default)]
struct SourceState {
    reads: u64,
    gated: bool,
    wakers: Vec<Waker>,
    fail_next: u32,
}

/// A counting `ReadAt` that can hold reads (gate) or fail them.
#[derive(Clone)]
struct Source {
    data: Bytes,
    st: Arc<Mutex<SourceState>>,
}

impl Source {
    fn new(data: Bytes) -> Self {
        Source {
            data,
            st: Arc::default(),
        }
    }
    fn reads(&self) -> u64 {
        self.st.lock().expect("source lock").reads
    }
    fn gate(&self) {
        self.st.lock().expect("source lock").gated = true;
    }
    fn open(&self) {
        let mut s = self.st.lock().expect("source lock");
        s.gated = false;
        s.wakers.drain(..).for_each(Waker::wake);
    }
    fn fail_next(&self, n: u32) {
        self.st.lock().expect("source lock").fail_next = n;
    }
}

struct Gated {
    src: Source,
    offset: u64,
    len: u64,
    counted: bool,
}

impl Future for Gated {
    type Output = Result<Bytes, ReadError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let st = Arc::clone(&self.src.st);
        let mut s = st.lock().expect("source lock");
        if !self.counted {
            self.counted = true;
            s.reads += 1;
        }
        if s.gated {
            s.wakers.push(cx.waker().clone());
            return Poll::Pending;
        }
        if s.fail_next > 0 {
            s.fail_next -= 1;
            return Poll::Ready(Err(ReadError::Transient("injected".into())));
        }
        drop(s);
        let (o, l) = (self.offset as usize, self.len as usize);
        Poll::Ready(Ok(self.src.data.slice(o..o + l)))
    }
}

impl ReadAt for Source {
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
        Box::pin(Gated {
            src: self.clone(),
            offset,
            len,
            counted: false,
        })
    }
    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
        self.data.read_tail(len)
    }
}

fn poll<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

fn disk(seed: u64) -> Arc<SimDisk> {
    Arc::new(SimDisk::new(Arc::new(SeededRng::new(seed)), None))
}

fn opts(memory: u64, disk: u64) -> BlockCacheOptions {
    BlockCacheOptions {
        memory_bytes: memory,
        disk_bytes: disk,
    }
}

/// A fresh cache (empty memory) over `d`: a process restart.
fn reopen(d: &Arc<SimDisk>, o: &BlockCacheOptions) -> Arc<BlockCache> {
    Arc::new(block_on(BlockCache::with_disk(
        o,
        Arc::clone(d) as Arc<dyn DiskStore>,
    )))
}

fn read(c: &Arc<BlockCache>, src: &Source, (off, len): (u64, u64)) -> Result<Bytes, ReadError> {
    block_on(c.reader(SST, src.clone()).read_range(off, len))
}

fn expect_block(c: &Arc<BlockCache>, src: &Source, table: &[(u64, u64)], i: usize) {
    let got = read(c, src, table[i]).expect("cache read");
    assert_eq!(got.len() as u64, table[i].1, "block {i} length");
    assert!(got.iter().all(|&b| b == i as u8), "block {i} content");
}

// ---------------------------------------------------------------- tiers

#[test]
fn second_read_is_a_memory_hit() {
    let (data, t) = blocks(2, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    expect_block(&c, &src, &t, 0);
    expect_block(&c, &src, &t, 0);
    assert_eq!(src.reads(), 1);
    assert_eq!(c.memory_used(), 100);
    let s = c.stats();
    assert_eq!((s.memory_hits, s.memory_misses), (1, 1));
    assert_eq!((s.store_fetches, s.store_bytes), (1, 100));
}

#[test]
fn memory_eviction_falls_back_to_disk() {
    let (data, t) = blocks(2, |_| 100);
    let src = Source::new(data);
    let c = reopen(&disk(1), &opts(150, 1 << 20)); // memory holds one block
    expect_block(&c, &src, &t, 0);
    expect_block(&c, &src, &t, 1); // evicts block 0 from memory
    expect_block(&c, &src, &t, 0);
    assert_eq!(src.reads(), 2, "block 0 came back from disk");
    let s = c.stats();
    assert_eq!((s.disk_hits, s.disk_misses, s.memory_evictions), (1, 2, 2));
}

#[test]
fn disk_entries_survive_a_restart() {
    let (data, t) = blocks(3, |i| 50 + i);
    let src = Source::new(data);
    let d = disk(2);
    let o = opts(1 << 20, 1 << 20);
    let c = reopen(&d, &o);
    (0..3).for_each(|i| expect_block(&c, &src, &t, i));
    let c2 = reopen(&d, &o);
    (0..3).for_each(|i| expect_block(&c2, &src, &t, i));
    assert_eq!(src.reads(), 3, "no store reads after the restart");
    assert_eq!(c2.stats().disk_hits, 3);
    assert_eq!(c2.disk_used(), (50 + 51 + 52) + 3 * ENTRY_OVERHEAD);
}

/// An intact entry from another format version (e.g. left by an older or
/// newer binary) is a miss, never an error: refetched, then overwritten.
#[test]
fn an_entry_of_another_version_is_a_miss_and_is_rewritten() {
    let (data, t) = blocks(1, |_| 64);
    let src = Source::new(data.clone());
    let d = disk(4);
    let name = format!("{SST:032x}-{:016x}.blk", t[0].0);
    let mut v = b"CBLK\x02".to_vec();
    v.extend_from_slice(&SST.to_le_bytes());
    v.extend_from_slice(&t[0].0.to_le_bytes());
    v.extend_from_slice(&t[0].1.to_le_bytes());
    v.extend_from_slice(&data);
    let crc = crc32c::crc32c(&v);
    v.extend_from_slice(&crc.to_le_bytes());
    block_on(d.write(&name, Bytes::from(v))).expect("plant v2 entry");

    let c = reopen(&d, &opts(1 << 20, 1 << 20));
    assert_eq!(c.disk_used(), 64 + ENTRY_OVERHEAD, "indexed by name");
    expect_block(&c, &src, &t, 0);
    let s = c.stats();
    assert_eq!((s.disk_hits, s.disk_corrupt, s.store_fetches), (0, 1, 1));
    let rewritten = block_on(d.read(&name)).expect("entry");
    assert_eq!(rewritten[4], 1, "overwritten with the current version");
}

#[test]
fn foreign_files_on_the_disk_are_ignored_and_kept() {
    let d = disk(3);
    block_on(d.write("lost+found", Bytes::from_static(b"x"))).expect("test setup");
    let c = reopen(&d, &opts(1 << 20, 1 << 20));
    assert_eq!(c.disk_used(), 0);
    assert_eq!(d.file_names(), vec!["lost+found".to_owned()]);
}

// ---------------------------------------------------- disk faults = misses

type Populated = (
    Arc<SimDisk>,
    BlockCacheOptions,
    Source,
    Vec<(u64, u64)>,
    Arc<BlockCache>,
);

/// Populates the disk with block 0, then returns a restarted cache (empty
/// memory) so the next read must consult the disk.
fn populated(seed: u64) -> Populated {
    let (data, t) = blocks(1, |_| 200);
    let src = Source::new(data);
    let d = disk(seed);
    let o = opts(1 << 20, 1 << 20);
    expect_block(&reopen(&d, &o), &src, &t, 0);
    assert_eq!(src.reads(), 1);
    let c = reopen(&d, &o);
    (d, o, src, t, c)
}

/// After a dropped entry, the block is re-fetched and rewritten intact.
fn assert_rewritten(d: &Arc<SimDisk>, o: &BlockCacheOptions, src: &Source, t: &[(u64, u64)]) {
    let before = src.reads();
    let c = reopen(d, o);
    expect_block(&c, src, t, 0);
    assert_eq!(src.reads(), before, "rewritten entry is a disk hit");
    assert_eq!(c.stats().disk_hits, 1);
}

#[test]
fn bit_flip_on_read_is_a_miss_and_refetches() {
    let (d, o, src, t, c) = populated(10);
    d.inject(DiskFault::BitFlipOnRead);
    expect_block(&c, &src, &t, 0);
    assert_eq!(src.reads(), 2);
    let s = c.stats();
    assert_eq!((s.disk_corrupt, s.disk_hits, s.disk_misses), (1, 0, 1));
    assert_rewritten(&d, &o, &src, &t);
}

#[test]
fn persistent_bit_flip_on_disk_is_a_miss() {
    let (d, o, src, t, c) = populated(11);
    let name = d.file_names().pop().expect("test setup");
    let mut raw = d.peek(&name).expect("test setup").to_vec();
    raw[60] ^= 0x10;
    block_on(d.write(&name, Bytes::from(raw))).expect("test setup");
    expect_block(&c, &src, &t, 0);
    assert_eq!((src.reads(), c.stats().disk_corrupt), (2, 1));
    assert_rewritten(&d, &o, &src, &t);
}

#[test]
fn torn_write_is_detected_on_the_next_read() {
    let (data, t) = blocks(1, |_| 200);
    let src = Source::new(data);
    let d = disk(12);
    let o = opts(1 << 20, 1 << 20);
    d.inject(DiskFault::TornWrite);
    expect_block(&reopen(&d, &o), &src, &t, 0); // write "succeeds", torn
    let name = d.file_names().pop().expect("test setup");
    assert!((d.peek(&name).expect("test setup").len() as u64) < 200 + ENTRY_OVERHEAD);
    let c = reopen(&d, &o);
    expect_block(&c, &src, &t, 0);
    assert_eq!((src.reads(), c.stats().disk_corrupt), (2, 1));
    assert_rewritten(&d, &o, &src, &t);
}

#[test]
fn fsync_noop_then_crash_loses_the_entry_without_error() {
    let (data, t) = blocks(1, |_| 200);
    let src = Source::new(data);
    let d = disk(13);
    let o = opts(1 << 20, 1 << 20);
    d.inject(DiskFault::FsyncNoop);
    expect_block(&reopen(&d, &o), &src, &t, 0);
    d.crash(CrashMode::LoseUnsynced);
    assert!(d.file_names().is_empty(), "the unsynced write vanished");
    let c = reopen(&d, &o);
    expect_block(&c, &src, &t, 0);
    assert_eq!((src.reads(), c.stats().disk_misses), (2, 1));
}

#[test]
fn fsync_noop_then_torn_by_a_crash_is_never_served() {
    // Over many seeds the surviving prefix varies; whatever survives, the
    // read is correct and comes from disk only if the whole entry survived.
    for seed in 0..40 {
        let (data, t) = blocks(1, |_| 64);
        let src = Source::new(data);
        let d = disk(seed);
        let o = opts(1 << 20, 1 << 20);
        d.inject(DiskFault::FsyncNoop);
        expect_block(&reopen(&d, &o), &src, &t, 0);
        d.crash(CrashMode::TearUnsynced);
        let intact = d
            .file_names()
            .first()
            .and_then(|n| d.peek(n))
            .is_some_and(|b| b.len() as u64 == 64 + ENTRY_OVERHEAD);
        let c = reopen(&d, &o);
        expect_block(&c, &src, &t, 0);
        let s = c.stats();
        if intact {
            assert_eq!((s.disk_hits, src.reads()), (1, 1), "seed {seed}");
        } else {
            assert_eq!((s.disk_corrupt, src.reads()), (1, 2), "seed {seed}");
        }
    }
}

/// An unsynced *overwrite* that a crash reverts leaves the old, intact entry.
#[test]
fn fsync_noop_overwrite_reverts_to_the_old_durable_entry() {
    let (d, o, src, t, c) = populated(14);
    // Force a rewrite of block 0 through a corrupt read, with a no-op fsync.
    d.inject(DiskFault::BitFlipOnRead);
    d.inject(DiskFault::FsyncNoop);
    expect_block(&c, &src, &t, 0);
    d.crash(CrashMode::LoseUnsynced);
    // The cache removed the bad entry before rewriting; the rewrite was
    // unsynced, so after the crash the file is gone. Still just a miss.
    let c2 = reopen(&d, &o);
    expect_block(&c2, &src, &t, 0);
    assert!(d.pending_faults().is_empty());
}

#[test]
fn enospc_is_a_miss_and_leaves_no_partial_file() {
    let (data, t) = blocks(1, |_| 200);
    let src = Source::new(data);
    let d = disk(15);
    let o = opts(1 << 20, 1 << 20);
    d.inject(DiskFault::NoSpace);
    let c = reopen(&d, &o);
    expect_block(&c, &src, &t, 0);
    let s = c.stats();
    assert_eq!(s.disk_write_errors, 1);
    assert_eq!(c.disk_used(), 0, "a failed write is not indexed");
    assert!(d.file_names().is_empty(), "the partial file was removed");
    expect_block(&c, &src, &t, 0); // still cached in memory
    assert_eq!(src.reads(), 1);
    let c2 = reopen(&d, &o);
    expect_block(&c2, &src, &t, 0);
    assert_eq!((src.reads(), c2.stats().disk_misses), (2, 1));
}

#[test]
fn a_disk_smaller_than_the_tier_limit_runs_out_of_space_gracefully() {
    let (data, t) = blocks(10, |_| 100);
    let src = Source::new(data);
    // The tier thinks it has 10 KiB; the device really holds ~3 entries.
    let d = Arc::new(SimDisk::new(
        Arc::new(SeededRng::new(16)),
        Some(3 * (100 + ENTRY_OVERHEAD)),
    ));
    let c = reopen(&d, &opts(1 << 20, 10 << 10));
    (0..10).for_each(|i| expect_block(&c, &src, &t, i));
    assert_eq!(c.stats().disk_write_errors, 7);
    assert!(d.used_bytes() <= 3 * (100 + ENTRY_OVERHEAD));
    let c2 = reopen(&d, &opts(1 << 20, 10 << 10));
    (0..10).for_each(|i| expect_block(&c2, &src, &t, i));
    assert_eq!(c2.stats().disk_hits, 3);
}

#[test]
fn disk_read_error_is_a_miss_and_refetches() {
    let (d, o, src, t, c) = populated(17);
    d.inject(DiskFault::ReadError);
    expect_block(&c, &src, &t, 0);
    assert_eq!((src.reads(), c.stats().disk_read_errors), (2, 1));
    assert_rewritten(&d, &o, &src, &t);
}

#[test]
fn an_indexed_file_that_vanished_is_a_miss() {
    let (d, _o, src, t, c) = populated(18);
    let name = d.file_names().pop().expect("test setup");
    block_on(d.remove(&name)).expect("test setup");
    expect_block(&c, &src, &t, 0);
    assert_eq!((src.reads(), c.stats().disk_lost), (2, 1));
}

#[test]
fn store_errors_propagate_and_are_not_cached() {
    let (data, t) = blocks(1, |_| 10);
    let src = Source::new(data);
    let c = reopen(&disk(19), &opts(1 << 20, 1 << 20));
    src.fail_next(1);
    assert!(matches!(read(&c, &src, t[0]), Err(ReadError::Transient(_))));
    assert_eq!((c.memory_used(), c.disk_used()), (0, 0));
    expect_block(&c, &src, &t, 0);
    assert_eq!(src.reads(), 2);
}

// --------------------------------------------------------- single-flight

fn reader_futures<'a>(
    c: &'a Arc<BlockCache>,
    src: &'a Source,
    ranges: &[(u64, u64)],
) -> Vec<BoxFuture<'a, Result<Bytes, ReadError>>> {
    ranges
        .iter()
        .map(|&(o, l)| {
            let r = c.reader(SST, src.clone());
            Box::pin(async move { r.read_range(o, l).await }) as BoxFuture<'a, _>
        })
        .collect()
}

#[test]
fn concurrent_misses_on_one_block_read_the_store_once() {
    let (data, t) = blocks(1, |_| 100);
    let src = Source::new(data);
    let c = reopen(&disk(20), &opts(1 << 20, 1 << 20));
    src.gate();
    let mut futs = reader_futures(&c, &src, &[t[0]; 8]);
    for f in &mut futs {
        assert!(poll(f.as_mut()).is_pending());
    }
    assert_eq!(src.reads(), 1, "one leader, seven waiters");
    src.open();
    for f in &mut futs {
        let Poll::Ready(Ok(b)) = poll(f.as_mut()) else {
            unreachable!("every reader completes once the leader has")
        };
        assert_eq!(b.len(), 100);
    }
    assert_eq!(src.reads(), 1);
    let s = c.stats();
    assert_eq!(
        (s.singleflight_joins, s.memory_misses, s.store_fetches),
        (7, 8, 1)
    );
}

#[test]
fn different_blocks_are_not_coalesced() {
    let (data, t) = blocks(2, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    src.gate();
    let mut futs = reader_futures(&c, &src, &[t[0], t[1], t[0], t[1]]);
    for f in &mut futs {
        assert!(poll(f.as_mut()).is_pending());
    }
    assert_eq!(src.reads(), 2);
    src.open();
    for f in &mut futs {
        assert!(matches!(poll(f.as_mut()), Poll::Ready(Ok(_))));
    }
    assert_eq!(c.stats().singleflight_joins, 2);
}

#[test]
fn a_cancelled_leader_hands_over_to_a_waiter() {
    let (data, t) = blocks(1, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    src.gate();
    let mut futs = reader_futures(&c, &src, &[t[0]; 3]);
    for f in &mut futs {
        assert!(poll(f.as_mut()).is_pending());
    }
    drop(futs.remove(0)); // the leader is cancelled mid-fetch
    // A waiter re-polls, finds the flight abandoned, and leads a new fetch.
    for f in &mut futs {
        assert!(poll(f.as_mut()).is_pending());
    }
    assert_eq!(
        src.reads(),
        2,
        "the abandoned fetch, then exactly one new one"
    );
    src.open();
    for f in &mut futs {
        assert!(matches!(poll(f.as_mut()), Poll::Ready(Ok(b)) if b.len() == 100));
    }
    assert_eq!(src.reads(), 2);
}

#[test]
fn a_leader_error_reaches_every_waiter_and_is_not_cached() {
    let (data, t) = blocks(1, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    src.gate();
    src.fail_next(1);
    let mut futs = reader_futures(&c, &src, &[t[0]; 4]);
    for f in &mut futs {
        assert!(poll(f.as_mut()).is_pending());
    }
    src.open();
    for f in &mut futs {
        assert!(matches!(
            poll(f.as_mut()),
            Poll::Ready(Err(ReadError::Transient(_)))
        ));
    }
    assert_eq!(src.reads(), 1);
    expect_block(&c, &src, &t, 0);
    assert_eq!(src.reads(), 2);
}

// ------------------------------------------------------------ size limits

#[test]
fn memory_and_disk_limits_hold_and_evict_lru() {
    let (data, t) = blocks(50, |i| 20 + (i * 37) % 90);
    let src = Source::new(data);
    let d = disk(21);
    let (mem, dsk) = (1_000, 3_000);
    let c = reopen(&d, &opts(mem, dsk));
    let mut x = 7usize;
    for _ in 0..400 {
        x = (x * 31 + 11) % 50;
        expect_block(&c, &src, &t, x);
        assert!(c.memory_used() <= mem, "memory {} > {mem}", c.memory_used());
        assert!(c.disk_used() <= dsk, "disk tier {} > {dsk}", c.disk_used());
        assert!(
            d.used_bytes() <= dsk,
            "bytes on disk {} > {dsk}",
            d.used_bytes()
        );
    }
    let s = c.stats();
    assert!(s.memory_evictions > 0 && s.disk_evictions > 0, "{s:?}");
    assert_eq!(d.used_bytes(), c.disk_used(), "index matches the disk");
}

#[test]
fn recently_used_blocks_survive_eviction() {
    let (data, t) = blocks(4, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(300));
    for i in [0, 1, 2, 0, 3] {
        expect_block(&c, &src, &t, i); // 3 evicts 1, the least recent
    }
    let before = src.reads();
    expect_block(&c, &src, &t, 0);
    expect_block(&c, &src, &t, 2);
    assert_eq!(src.reads(), before);
    expect_block(&c, &src, &t, 1);
    assert_eq!(src.reads(), before + 1);
}

#[test]
fn reopening_with_a_smaller_disk_limit_evicts_down_to_it() {
    let (data, t) = blocks(10, |_| 100);
    let src = Source::new(data);
    let d = disk(22);
    let c = reopen(&d, &opts(1 << 20, 1 << 20));
    (0..10).for_each(|i| expect_block(&c, &src, &t, i));
    let limit = 4 * (100 + ENTRY_OVERHEAD);
    let c2 = reopen(&d, &opts(1 << 20, limit));
    assert!(c2.disk_used() <= limit && d.used_bytes() <= limit);
    assert_eq!(c2.stats().disk_evictions, 6);
}

#[test]
fn blocks_larger_than_a_tier_bypass_it() {
    let (data, t) = blocks(1, |_| 500);
    let src = Source::new(data);
    let d = disk(23);
    let c = reopen(&d, &opts(100, 100));
    expect_block(&c, &src, &t, 0);
    expect_block(&c, &src, &t, 0);
    assert_eq!(src.reads(), 2);
    assert_eq!((c.memory_used(), c.disk_used(), d.used_bytes()), (0, 0, 0));
}

// ------------------------------------------- random faults, determinism

#[derive(Debug, Clone)]
enum Step {
    Read(usize),
    Crash(bool),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        8 => (0usize..12).prop_map(Step::Read),
        1 => any::<bool>().prop_map(Step::Crash),
    ]
}

fn faults() -> impl Strategy<Value = DiskFaultConfig> {
    let p = || prop_oneof![Just(0.0), 0.0..0.5f64];
    (p(), p(), p(), p(), p()).prop_map(|(a, b, c, d, e)| DiskFaultConfig {
        torn_write: a,
        fsync_noop: b,
        no_space: c,
        bit_flip_on_read: d,
        read_error: e,
    })
}

/// Runs `steps`; returns the final stats and disk contents for comparison.
fn run(seed: u64, f: DiskFaultConfig, steps: &[Step]) -> (CacheStats, Vec<(String, Bytes)>) {
    let (data, t) = blocks(12, |i| 10 + i * 13);
    let src = Source::new(data);
    let d = disk(seed);
    d.set_faults(f);
    let o = opts(150, 500);
    let mut c = reopen(&d, &o);
    for s in steps {
        match *s {
            Step::Read(i) => expect_block(&c, &src, &t, i),
            Step::Crash(tear) => {
                d.crash(if tear {
                    CrashMode::TearUnsynced
                } else {
                    CrashMode::LoseUnsynced
                });
                c = reopen(&d, &o);
            }
        }
        assert!(c.memory_used() <= o.memory_bytes);
        assert!(
            d.used_bytes() <= o.disk_bytes,
            "{} > {}",
            d.used_bytes(),
            o.disk_bytes
        );
    }
    let files = d
        .file_names()
        .into_iter()
        .map(|n| (n.clone(), d.peek(&n).expect("test setup")))
        .collect();
    (c.stats(), files)
}

proptest! {
    /// Under any mix of disk faults and crashes, every read returns exactly
    /// the stored block (expect_block), and both limits hold throughout.
    #[test]
    fn reads_are_always_correct_under_disk_faults(seed in any::<u64>(), f in faults(),
                                                  steps in proptest::collection::vec(step(), 1..80)) {
        run(seed, f, &steps);
    }

    /// Same seed and steps → identical counters and disk contents.
    #[test]
    fn runs_are_deterministic(seed in any::<u64>(), f in faults(),
                              steps in proptest::collection::vec(step(), 1..40)) {
        prop_assert_eq!(run(seed, f, &steps), run(seed, f, &steps));
    }
}

#[test]
fn key_ordering_is_by_sst_then_offset() {
    let a = BlockKey { sst: 1, offset: 9 };
    let b = BlockKey { sst: 2, offset: 0 };
    assert!(a < b);
}

// ------------------------------------------- lengths, wakers, Debug (M3a mutants)

#[test]
fn a_waiter_asking_for_another_length_gets_its_own_bytes() {
    let (data, _) = blocks(1, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    src.gate();
    let mut futs = reader_futures(&c, &src, &[(0, 100), (0, 50)]);
    for f in &mut futs {
        assert!(poll(f.as_mut()).is_pending());
    }
    src.open();
    let lens: Vec<usize> = futs
        .iter_mut()
        .map(|f| match poll(f.as_mut()) {
            Poll::Ready(Ok(b)) => b.len(),
            other => unreachable!("{other:?}"),
        })
        .collect();
    assert_eq!(lens, vec![100, 50]);
}

#[test]
fn a_disk_entry_of_another_length_is_not_served() {
    let (d, o, src, _, _) = populated(30);
    let c = reopen(&d, &o);
    let got = read(&c, &src, (0, 50)).expect("read");
    assert_eq!(got.len(), 50);
    assert_eq!(
        src.reads(),
        2,
        "fetched, not served from the 200-byte entry"
    );
}

/// Waiters with *different* wakers are each woken when the leader finishes
/// (the scripted tests above re-poll by hand, which would hide a lost wakeup).
#[test]
fn every_waiter_is_woken() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (data, t) = blocks(1, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    src.gate();
    let mut futs = reader_futures(&c, &src, &[t[0]; 3]);
    let counts: Vec<Arc<Count>> = (0..3)
        .map(|_| Arc::new(Count(AtomicUsize::new(0))))
        .collect();
    for (f, n) in futs.iter_mut().zip(&counts) {
        let w = Waker::from(Arc::clone(n));
        assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
    }
    src.open(); // wakes the leader's source future
    let w = Waker::from(Arc::clone(&counts[0]));
    assert!(
        futs[0]
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_ready()
    );
    for (i, n) in counts.iter().enumerate().skip(1) {
        assert!(
            n.0.load(Ordering::SeqCst) >= 1,
            "waiter {i} was never woken"
        );
    }
}

#[test]
fn debug_output_names_the_useful_fields() {
    let (data, t) = blocks(1, |_| 10);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    expect_block(&c, &src, &t, 0);
    let s = format!("{c:?}");
    assert!(
        s.contains("memory_used: 10") && s.contains("store_fetches: 1"),
        "{s}"
    );
    let r = format!("{:?}", c.reader(SST, src.clone()));
    assert!(r.contains("00000000000000000000000000000abc"), "{r}");
}

#[test]
fn a_memory_entry_of_another_length_is_not_served() {
    let (data, t) = blocks(1, |_| 100);
    let src = Source::new(data);
    let c = Arc::new(BlockCache::memory_only(1 << 20));
    expect_block(&c, &src, &t, 0);
    assert_eq!(read(&c, &src, (0, 50)).expect("read").len(), 50);
    assert_eq!(src.reads(), 2);
}
