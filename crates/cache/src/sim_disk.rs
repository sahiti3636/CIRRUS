//! In-memory, deterministic, fault-injecting [`DiskStore`] for tests and the
//! simulator (CLAUDE.md §6.3, "Disk cache"). Every random choice comes from
//! the injected [`Rng`].

use std::collections::{BTreeMap, VecDeque};
use std::future;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Rng};

use cirrus_runtime::{DiskError, DiskStore};

/// One injected disk fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskFault {
    /// The write stores only a random prefix (possibly empty) yet returns `Ok`.
    TornWrite,
    /// The write is visible and returns `Ok`, but fsync did nothing: a crash
    /// (see [`CrashMode`]) loses or tears it.
    FsyncNoop,
    /// ENOSPC: the write fails after storing a random proper prefix.
    NoSpace,
    /// The read returns the data with one random bit flipped.
    BitFlipOnRead,
    /// The read fails with an I/O error.
    ReadError,
}

impl DiskFault {
    fn is_write_fault(self) -> bool {
        matches!(
            self,
            DiskFault::TornWrite | DiskFault::FsyncNoop | DiskFault::NoSpace
        )
    }
}

/// Per-request fault probabilities ("swarm testing" picks these per seed).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DiskFaultConfig {
    pub torn_write: f64,
    pub fsync_noop: f64,
    pub no_space: f64,
    pub bit_flip_on_read: f64,
    pub read_error: f64,
}

/// What a crash does to writes whose fsync did nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashMode {
    /// They vanish (the file reverts to its last durable content, or is gone).
    LoseUnsynced,
    /// A random prefix of them survives as the file's content.
    TearUnsynced,
}

#[derive(Debug, Clone)]
struct File {
    data: Bytes,
    /// What survives a crash; `None`: the file vanishes.
    durable: Option<Bytes>,
}

#[derive(Debug, Default)]
struct Inner {
    files: BTreeMap<String, File>,
    queued: VecDeque<DiskFault>,
    faults: DiskFaultConfig,
    reads: u64,
    writes: u64,
}

/// See the module docs.
pub struct SimDisk {
    rng: Arc<dyn Rng>,
    /// Total bytes the disk holds; `None` = unlimited.
    capacity: Option<u64>,
    inner: Mutex<Inner>,
}

impl std::fmt::Debug for SimDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimDisk")
            .field("capacity", &self.capacity)
            .field("used_bytes", &self.used_bytes())
            .finish_non_exhaustive()
    }
}

impl SimDisk {
    pub fn new(rng: Arc<dyn Rng>, capacity: Option<u64>) -> Self {
        SimDisk {
            rng,
            capacity,
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .expect("invariant: SimDisk lock is never poisoned")
    }

    pub fn set_faults(&self, faults: DiskFaultConfig) {
        self.lock().faults = faults;
    }

    /// Applies `fault` to the next request it can apply to (write faults to
    /// the next write, read faults to the next read), in injection order.
    pub fn inject(&self, fault: DiskFault) {
        self.lock().queued.push_back(fault);
    }

    /// Faults injected but not yet applied.
    pub fn pending_faults(&self) -> Vec<DiskFault> {
        self.lock().queued.iter().copied().collect()
    }

    /// The process (and its page cache) crashes; only durable data survives.
    pub fn crash(&self, mode: CrashMode) {
        let mut g = self.lock();
        let files = std::mem::take(&mut g.files);
        for (name, f) in files {
            let survivor = match (mode, f.durable) {
                (_, Some(d)) if d == f.data => Some(d),
                (CrashMode::LoseUnsynced, durable) => durable,
                (CrashMode::TearUnsynced, _) => Some(self.prefix(&f.data, f.data.len() + 1)),
            };
            if let Some(d) = survivor {
                g.files.insert(
                    name,
                    File {
                        durable: Some(d.clone()),
                        data: d,
                    },
                );
            }
        }
    }

    /// Bytes currently stored (visible content of every file).
    pub fn used_bytes(&self) -> u64 {
        self.lock()
            .files
            .values()
            .map(|f| f.data.len() as u64)
            .sum()
    }

    pub fn file_names(&self) -> Vec<String> {
        self.lock().files.keys().cloned().collect()
    }

    /// The visible content of `name`, without counting it as a read.
    pub fn peek(&self, name: &str) -> Option<Bytes> {
        self.lock().files.get(name).map(|f| f.data.clone())
    }

    /// `(reads, writes)` served so far.
    pub fn request_counts(&self) -> (u64, u64) {
        let g = self.lock();
        (g.reads, g.writes)
    }

    /// A random prefix of `data` of length `< bound`.
    fn prefix(&self, data: &Bytes, bound: usize) -> Bytes {
        data.slice(..self.rng.below(bound as u64) as usize)
    }

    /// The fault for this request: the first queued one of the right kind,
    /// else a draw from the configured probabilities.
    fn next_fault(&self, g: &mut Inner, write: bool) -> Option<DiskFault> {
        if let Some(i) = g.queued.iter().position(|f| f.is_write_fault() == write) {
            return g.queued.remove(i);
        }
        let c = g.faults;
        let table: &[(f64, DiskFault)] = if write {
            &[
                (c.torn_write, DiskFault::TornWrite),
                (c.fsync_noop, DiskFault::FsyncNoop),
                (c.no_space, DiskFault::NoSpace),
            ]
        } else {
            &[
                (c.bit_flip_on_read, DiskFault::BitFlipOnRead),
                (c.read_error, DiskFault::ReadError),
            ]
        };
        // Draw for every entry, even after a hit, so the RNG stream consumed
        // per request doesn't depend on the outcome (reproducible traces).
        let mut hit = None;
        for &(p, f) in table {
            if self.rng.chance(p) && hit.is_none() {
                hit = Some(f);
            }
        }
        hit
    }

    fn do_write(&self, name: &str, data: Bytes) -> Result<(), DiskError> {
        let mut g = self.lock();
        g.writes += 1;
        let fault = self.next_fault(&mut g, true);
        let others: u64 = g
            .files
            .iter()
            .filter(|(n, _)| n.as_str() != name)
            .map(|(_, f)| f.data.len() as u64)
            .sum();
        let free = self.capacity.map(|c| c.saturating_sub(others));
        let out_of_space = free.is_some_and(|free| data.len() as u64 > free);
        let old_durable = g.files.get(name).and_then(|f| f.durable.clone());
        let (stored, durable, result) = if out_of_space || fault == Some(DiskFault::NoSpace) {
            // ENOSPC after a partial write: a proper prefix (shorter than the
            // data) that also fits in the free space.
            let fits = free.map_or(data.len(), |f| usize::try_from(f).unwrap_or(usize::MAX));
            let p = self.prefix(&data, fits.saturating_add(1).min(data.len()));
            (p.clone(), Some(p), Err(DiskError::NoSpace))
        } else {
            match fault {
                Some(DiskFault::TornWrite) => {
                    let p = self.prefix(&data, data.len().max(1));
                    (p.clone(), Some(p), Ok(()))
                }
                Some(DiskFault::FsyncNoop) => (data, old_durable, Ok(())),
                _ => (data.clone(), Some(data), Ok(())),
            }
        };
        g.files.insert(
            name.to_owned(),
            File {
                data: stored,
                durable,
            },
        );
        result
    }

    fn do_read(&self, name: &str) -> Result<Bytes, DiskError> {
        let mut g = self.lock();
        g.reads += 1;
        let fault = self.next_fault(&mut g, false);
        let data = g.files.get(name).ok_or(DiskError::NotFound)?.data.clone();
        match fault {
            Some(DiskFault::ReadError) => Err(DiskError::Io("injected read error".into())),
            Some(DiskFault::BitFlipOnRead) if !data.is_empty() => {
                let mut v = data.to_vec();
                let bit = self.rng.below(v.len() as u64 * 8) as usize;
                v[bit / 8] ^= 1 << (bit % 8);
                Ok(Bytes::from(v))
            }
            _ => Ok(data),
        }
    }
}

impl DiskStore for SimDisk {
    fn list(&self) -> BoxFuture<'_, Result<Vec<(String, u64)>, DiskError>> {
        let files = self
            .lock()
            .files
            .iter()
            .map(|(n, f)| (n.clone(), f.data.len() as u64))
            .collect();
        Box::pin(future::ready(Ok(files)))
    }

    fn read<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Bytes, DiskError>> {
        Box::pin(future::ready(self.do_read(name)))
    }

    fn write<'a>(&'a self, name: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), DiskError>> {
        Box::pin(future::ready(self.do_write(name, data)))
    }

    fn remove<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), DiskError>> {
        self.lock().files.remove(name);
        Box::pin(future::ready(Ok(())))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use cirrus_runtime::{SeededRng, block_on};

    use super::*;

    fn sim(seed: u64) -> SimDisk {
        SimDisk::new(Arc::new(SeededRng::new(seed)), None)
    }

    fn write(d: &SimDisk, name: &str, data: &[u8]) -> Result<(), DiskError> {
        block_on(d.write(name, Bytes::copy_from_slice(data)))
    }

    /// The shared `DiskStore` contract, with no faults configured.
    mod contract {
        fn make() -> std::sync::Arc<super::SimDisk> {
            std::sync::Arc::new(super::sim(0))
        }
        cirrus_runtime::disk_store_contract_tests!(
            make = make,
            block_on = cirrus_runtime::block_on
        );
    }

    #[test]
    fn configured_fault_rates_apply() {
        let d = sim(1);
        write(&d, "f", b"abc").unwrap();
        d.set_faults(DiskFaultConfig {
            read_error: 1.0,
            ..Default::default()
        });
        assert!(matches!(block_on(d.read("f")), Err(DiskError::Io(_))));
        d.set_faults(DiskFaultConfig {
            no_space: 1.0,
            ..Default::default()
        });
        assert_eq!(write(&d, "g", b"abc"), Err(DiskError::NoSpace));
    }

    #[test]
    fn injected_faults_queue_in_order_and_are_consumed() {
        let d = sim(2);
        d.inject(DiskFault::ReadError);
        d.inject(DiskFault::TornWrite);
        assert_eq!(
            d.pending_faults(),
            vec![DiskFault::ReadError, DiskFault::TornWrite]
        );
        write(&d, "f", b"abcdef").unwrap(); // takes the write fault, skipping the read fault
        assert_eq!(d.pending_faults(), vec![DiskFault::ReadError]);
        assert!(block_on(d.read("f")).is_err());
        assert!(d.pending_faults().is_empty());
        assert_eq!(d.request_counts(), (1, 1));
        block_on(d.read("f")).unwrap();
        write(&d, "f", b"x").unwrap();
        write(&d, "f", b"y").unwrap();
        assert_eq!(d.request_counts(), (2, 3));
    }

    #[test]
    fn crash_keeps_synced_files_and_reverts_unsynced_overwrites() {
        for mode in [CrashMode::LoseUnsynced, CrashMode::TearUnsynced] {
            let d = sim(3);
            write(&d, "synced", b"durable").unwrap();
            write(&d, "over", b"old").unwrap();
            d.inject(DiskFault::FsyncNoop);
            write(&d, "over", b"NEWNEWNEW").unwrap();
            d.inject(DiskFault::FsyncNoop);
            write(&d, "fresh", b"zzzz").unwrap();
            d.crash(mode);
            assert_eq!(
                d.peek("synced").as_deref(),
                Some(&b"durable"[..]),
                "{mode:?}"
            );
            match mode {
                CrashMode::LoseUnsynced => {
                    assert_eq!(d.peek("over").as_deref(), Some(&b"old"[..]));
                    assert_eq!(d.peek("fresh"), None);
                }
                CrashMode::TearUnsynced => {
                    let over = d.peek("over").unwrap();
                    assert!(
                        b"NEWNEWNEW".starts_with(&over),
                        "a prefix of the new data: {over:?}"
                    );
                    assert!(b"zzzz".starts_with(&d.peek("fresh").unwrap()));
                }
            }
        }
    }

    /// Tears (crash or write) cover every prefix length, including empty and,
    /// for a crash, the whole write; bit flips land anywhere and always change
    /// the data.
    #[test]
    fn random_damage_covers_the_whole_range() {
        let (mut crash_lens, mut torn_lens, mut flip_bytes) =
            (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for seed in 0..300 {
            let d = sim(seed);
            d.inject(DiskFault::FsyncNoop);
            write(&d, "c", b"ab").unwrap();
            d.crash(CrashMode::TearUnsynced);
            crash_lens.insert(d.peek("c").unwrap().len());

            d.inject(DiskFault::TornWrite);
            write(&d, "t", b"abcd").unwrap();
            torn_lens.insert(d.peek("t").unwrap().len());

            write(&d, "f", &[0xFF; 16]).unwrap();
            d.inject(DiskFault::BitFlipOnRead);
            let got = block_on(d.read("f")).unwrap();
            let changed: Vec<usize> = (0..16).filter(|&i| got[i] != 0xFF).collect();
            assert_eq!(changed.len(), 1, "exactly one byte changed (seed {seed})");
            assert_eq!(got[changed[0]].count_ones(), 7, "by exactly one bit");
            flip_bytes.insert(changed[0]);
        }
        assert_eq!(crash_lens, (0..=2).collect());
        assert_eq!(
            torn_lens,
            (0..4).collect(),
            "a torn write is a proper prefix"
        );
        assert_eq!(flip_bytes, (0..16).collect());
    }

    #[test]
    fn a_bit_flip_on_an_empty_file_returns_it_unchanged() {
        let d = sim(6);
        write(&d, "e", b"").unwrap();
        d.inject(DiskFault::BitFlipOnRead);
        assert_eq!(block_on(d.read("e")), Ok(Bytes::new()));
        assert!(d.pending_faults().is_empty(), "the fault was consumed");
    }

    #[test]
    fn capacity_is_enforced_with_a_partial_write() {
        let d = SimDisk::new(Arc::new(SeededRng::new(4)), Some(10));
        write(&d, "a", b"123456").unwrap();
        assert_eq!(write(&d, "b", b"123456"), Err(DiskError::NoSpace));
        assert!(d.used_bytes() <= 10);
        assert!(d.peek("b").unwrap().len() < 6);
        block_on(d.remove("b")).unwrap();
        write(&d, "a", b"1234567890").expect("rewriting a file reuses its own space");
    }

    #[test]
    fn debug_shows_capacity_and_usage() {
        let d = SimDisk::new(Arc::new(SeededRng::new(5)), Some(10));
        write(&d, "a", b"xyz").unwrap();
        let s = format!("{d:?}");
        assert!(
            s.contains("capacity: Some(10)") && s.contains("used_bytes: 3"),
            "{s}"
        );
    }
}
