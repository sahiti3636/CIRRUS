//! `LocalDisk`: a [`DiskStore`] on a real local directory, the production
//! backend of the block cache's disk tier (docs/design.md §7).
//!
//! Real filesystem I/O, so this module is exempt from the determinism lint
//! (CLAUDE.md §5 exemption table). Operations are synchronous inside the
//! returned futures, like `LocalFs`.
//!
//! Layout under the directory given to [`LocalDisk::open`]:
//! ```text
//! LOCK        flock held for the life of the LocalDisk: one owner per directory
//! entries/    one file per name; only complete, fsynced files ever appear here
//! tmp/        writes in progress; anything left here is garbage from a crash
//! ```
//!
//! **Atomic entries.** A write goes to a uniquely named temp file, which is
//! written, fsynced, renamed over `entries/<name>`, and then `entries/` itself
//! is fsynced. Readers see the old file or the new one, never a mix, and a
//! crash leaves at most a temp file, which the next `open` deletes. The cache's
//! entry checksum still guards against whatever a disk does wrong anyway
//! (docs/format.md §Disk cache entry).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)] // real-I/O adapter (CLAUDE.md §5)

use std::fs::{self, File, OpenOptions};
use std::future;
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, DiskError, DiskStore};
use fs4::fs_std::FileExt;

/// See the module docs.
#[derive(Debug)]
pub struct LocalDisk {
    entries: PathBuf,
    tmp: PathBuf,
    /// Held (locked) until drop.
    _lock: File,
    /// Makes temp names unique within this process.
    seq: AtomicU64,
}

fn io_err(e: io::Error) -> DiskError {
    if e.kind() == ErrorKind::NotFound {
        DiskError::NotFound
    } else if e.kind() == ErrorKind::StorageFull {
        // ENOSPC maps to StorageFull on every Unix std supports (Rust ≥ 1.83).
        DiskError::NoSpace
    } else {
        DiskError::Io(e.to_string())
    }
}

fn fsync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// The `DiskStore` name rule: 1–255 bytes of `[A-Za-z0-9._-]`, no leading
/// `.`. It keeps every name a plain file in `entries/`, never a path.
fn check_name(name: &str) -> Result<(), DiskError> {
    let ok = !name.is_empty()
        && name.len() <= 255
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(DiskError::Io(format!(
            "invalid disk cache file name {name:?}"
        )))
    }
}

impl LocalDisk {
    /// Opens (creating if needed) the cache directory `dir`, takes its lock,
    /// and deletes leftover temp files from a crashed writer.
    ///
    /// Fails if another `LocalDisk` (in this or any process) holds `dir`:
    /// deleting "leftover" temp files is only safe for the sole owner.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref();
        let entries = dir.join("entries");
        let tmp = dir.join("tmp");
        fs::create_dir_all(&entries)?;
        fs::create_dir_all(&tmp)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("LOCK"))?;
        if !lock.try_lock_exclusive()? {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                format!("disk cache directory {} is in use", dir.display()),
            ));
        }
        // We hold the lock, so nothing else touches tmp/: every file here is
        // a crashed write's leftover, and it can't vanish under us.
        for e in fs::read_dir(&tmp)? {
            fs::remove_file(e?.path())?;
        }
        fsync_dir(&tmp)?;
        Ok(LocalDisk {
            entries,
            tmp,
            _lock: lock,
            seq: AtomicU64::new(0),
        })
    }

    fn do_list(&self) -> Result<Vec<(String, u64)>, DiskError> {
        let mut out = Vec::new();
        for e in fs::read_dir(&self.entries).map_err(io_err)? {
            let e = e.map_err(io_err)?;
            // An entry that can't be stat'ed (most often: removed between
            // read_dir and metadata) is left out. Failing the whole list
            // would start the cache's disk tier empty; skipping costs at
            // most that one entry, which the cache then never indexes.
            let Ok(meta) = e.metadata() else { continue };
            if let (true, Ok(name)) = (meta.is_file(), e.file_name().into_string()) {
                out.push((name, meta.len()));
            }
        }
        Ok(out)
    }

    fn do_read(&self, name: &str) -> Result<Bytes, DiskError> {
        check_name(name)?;
        fs::read(self.entries.join(name))
            .map(Bytes::from)
            .map_err(io_err)
    }

    fn do_write(&self, name: &str, data: &[u8]) -> Result<(), DiskError> {
        check_name(name)?;
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        // Fixed-length and independent of `name`, so a 255-byte entry name
        // still fits the OS limit. Unique without a pid: the directory lock
        // makes this process `tmp/`'s only writer.
        let temp = self.tmp.join(format!("{n:016x}.tmp"));
        let result = (|| {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)?;
            f.write_all(data)?;
            f.sync_all()?;
            fs::rename(&temp, self.entries.join(name))?;
            fsync_dir(&self.entries)
        })();
        if result.is_err() {
            // ENOSPC or an I/O error part-way: don't leave the temp file.
            let _ = fs::remove_file(&temp);
        }
        result.map_err(io_err)
    }

    fn do_remove(&self, name: &str) -> Result<(), DiskError> {
        check_name(name)?;
        match fs::remove_file(self.entries.join(name)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err(e)),
        }
    }
}

impl DiskStore for LocalDisk {
    fn list(&self) -> BoxFuture<'_, Result<Vec<(String, u64)>, DiskError>> {
        Box::pin(future::ready(self.do_list()))
    }

    fn read<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Bytes, DiskError>> {
        Box::pin(future::ready(self.do_read(name)))
    }

    fn write<'a>(&'a self, name: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), DiskError>> {
        Box::pin(future::ready(self.do_write(name, &data)))
    }

    fn remove<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), DiskError>> {
        Box::pin(future::ready(self.do_remove(name)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use cirrus_runtime::block_on;

    use super::*;

    /// A LocalDisk in a fresh temp directory, deleted on drop.
    pub(crate) struct TempDisk {
        pub disk: Option<LocalDisk>,
        pub dir: PathBuf,
    }

    impl std::ops::Deref for TempDisk {
        type Target = LocalDisk;
        fn deref(&self) -> &LocalDisk {
            self.disk.as_ref().expect("open")
        }
    }

    impl Drop for TempDisk {
        fn drop(&mut self) {
            self.disk = None; // release the lock first
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    static N: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn temp_disk() -> TempDisk {
        let n = N.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("cirrus-localdisk-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        TempDisk {
            disk: Some(LocalDisk::open(&dir).expect("open")),
            dir,
        }
    }

    mod contract {
        fn make() -> super::TempDisk {
            super::temp_disk()
        }
        cirrus_runtime::disk_store_contract_tests!(
            make = make,
            block_on = cirrus_runtime::block_on
        );
    }

    #[test]
    fn open_deletes_leftover_temp_files_and_keeps_entries() {
        let mut t = temp_disk();
        block_on(t.write("kept", Bytes::from_static(b"entry"))).unwrap();
        t.disk = None; // "crash"
        fs::write(t.dir.join("tmp").join("kept.123.0"), b"half a wri").unwrap();
        t.disk = Some(LocalDisk::open(&t.dir).unwrap());
        assert_eq!(fs::read_dir(t.dir.join("tmp")).unwrap().count(), 0);
        assert_eq!(block_on(t.list()).unwrap(), vec![("kept".to_owned(), 5)]);
    }

    #[test]
    fn a_directory_has_one_owner_at_a_time() {
        let mut t = temp_disk();
        let second = LocalDisk::open(&t.dir);
        assert_eq!(
            second.map(|_| ()).map_err(|e| e.kind()),
            Err(ErrorKind::WouldBlock)
        );
        t.disk = None;
        t.disk = Some(LocalDisk::open(&t.dir).expect("free again after the owner drops"));
    }

    #[test]
    fn writes_leave_nothing_in_tmp() {
        let t = temp_disk();
        for i in 0..20 {
            block_on(t.write("a", Bytes::from(vec![i; 100]))).unwrap();
        }
        assert_eq!(fs::read_dir(t.dir.join("tmp")).unwrap().count(), 0);
    }

    #[test]
    fn names_that_are_not_plain_files_are_rejected() {
        let t = temp_disk();
        for bad in ["", ".hidden", "../escape", "a/b", "a b", &"x".repeat(256)] {
            assert!(
                matches!(block_on(t.write(bad, Bytes::new())), Err(DiskError::Io(_))),
                "{bad:?}"
            );
            assert!(
                matches!(block_on(t.read(bad)), Err(DiskError::Io(_))),
                "{bad:?}"
            );
            assert!(
                matches!(block_on(t.remove(bad)), Err(DiskError::Io(_))),
                "{bad:?}"
            );
        }
        assert!(!t.dir.parent().unwrap().join("escape").exists());
        block_on(t.write(&"x".repeat(255), Bytes::new())).expect("255 bytes is allowed");
    }

    #[test]
    fn io_errors_map_onto_disk_errors() {
        const ENOSPC: i32 = 28; // Linux and macOS
        assert_eq!(
            io_err(io::Error::from_raw_os_error(ENOSPC)),
            DiskError::NoSpace
        );
        assert_eq!(io_err(ErrorKind::StorageFull.into()), DiskError::NoSpace);
        assert_eq!(
            io_err(io::Error::from(ErrorKind::NotFound)),
            DiskError::NotFound
        );
        assert!(matches!(
            io_err(io::Error::from(ErrorKind::PermissionDenied)),
            DiskError::Io(_)
        ));
    }

    #[test]
    fn removing_something_that_is_not_a_file_is_an_error() {
        let t = temp_disk();
        fs::create_dir(t.dir.join("entries").join("adir")).unwrap();
        assert!(matches!(block_on(t.remove("adir")), Err(DiskError::Io(_))));
        assert_eq!(
            block_on(t.list()).unwrap(),
            vec![],
            "directories aren't listed"
        );
    }

    /// The directory fsync really opens the directory (its durability effect
    /// is only observable across a power cut).
    #[test]
    fn fsync_dir_reports_a_missing_directory() {
        let t = temp_disk();
        assert!(fsync_dir(&t.dir.join("entries")).is_ok());
        assert!(fsync_dir(&t.dir.join("no-such-dir")).is_err());
    }

    /// `list` racing removes never fails: entries that vanish mid-listing are
    /// just left out.
    #[test]
    fn list_racing_removes_never_fails() {
        let t = temp_disk();
        let names: Vec<String> = (0..32).map(|i| format!("f{i}")).collect();
        for _ in 0..5 {
            for n in &names {
                block_on(t.write(n, Bytes::from_static(b"x"))).unwrap();
            }
            std::thread::scope(|s| {
                s.spawn(|| {
                    for n in &names {
                        block_on(t.remove(n)).unwrap();
                    }
                });
                for _ in 0..20 {
                    let listed = block_on(t.list()).unwrap();
                    assert!(listed.iter().all(|(_, size)| *size == 1));
                }
            });
        }
    }

    /// Real threads: concurrent writers (same and different names), readers
    /// and removers. A reader sees a whole file written by some writer, or
    /// NotFound; never a torn or mixed file.
    #[test]
    fn concurrent_readers_writers_and_removers_never_see_partial_files() {
        let t = temp_disk();
        let disk: &LocalDisk = &t;
        const THREADS: u8 = 8;
        const NAMES: [&str; 3] = ["n0", "n1", "n2"];
        // Writer w writes `len(w)` copies of the byte `w`.
        let len = |w: u8| 1000 + 997 * w as usize;
        let barrier = Arc::new(Barrier::new(THREADS as usize));
        std::thread::scope(|s| {
            for w in 0..THREADS {
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..300usize {
                        let name = NAMES[(i + w as usize) % NAMES.len()];
                        match (i + w as usize) % 5 {
                            0 => block_on(disk.remove(name)).expect("remove"),
                            1 | 2 => block_on(disk.write(name, Bytes::from(vec![w; len(w)])))
                                .expect("write"),
                            _ => match block_on(disk.read(name)) {
                                Err(DiskError::NotFound) => {}
                                Ok(b) => {
                                    let v = b[0];
                                    assert!(v < THREADS, "unknown writer {v}");
                                    assert_eq!(b.len(), len(v), "torn file");
                                    assert!(b.iter().all(|&x| x == v), "mixed file");
                                }
                                Err(e) => unreachable!("read failed: {e}"),
                            },
                        }
                    }
                });
            }
        });
        assert_eq!(fs::read_dir(t.dir.join("tmp")).unwrap().count(), 0);
    }

    /// `BlockCache` over a real `LocalDisk`: restarts, limits, and B-8's
    /// multi-thread single-flight window (docs/bugs.md B-8).
    mod with_block_cache {
        use std::collections::BTreeMap;
        use std::sync::Mutex;
        use std::time::Duration;

        use cirrus_cache::{BlockCache, BlockCacheOptions, BlockKey, ENTRY_OVERHEAD};
        use cirrus_runtime::{BoxFuture, ReadAt, ReadError, Tail};

        use super::*;

        const SST: u128 = 0x5eed;
        const BLOCK: u64 = 1000;

        /// A counting object: offset `o` holds bytes `(o / BLOCK) as u8`.
        struct Source {
            data: Bytes,
            fetches: Mutex<BTreeMap<u64, u64>>,
            delay: Mutex<Option<Duration>>,
        }

        impl Source {
            fn new(blocks: u64) -> Self {
                let data: Vec<u8> = (0..blocks * BLOCK).map(|i| (i / BLOCK) as u8).collect();
                Source {
                    data: Bytes::from(data),
                    fetches: Mutex::default(),
                    delay: Mutex::default(),
                }
            }
            fn total(&self) -> u64 {
                self.fetches.lock().expect("lock").values().sum()
            }
        }

        impl ReadAt for Source {
            fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
                *self
                    .fetches
                    .lock()
                    .expect("lock")
                    .entry(offset)
                    .or_default() += 1;
                if let Some(d) = *self.delay.lock().expect("lock") {
                    std::thread::sleep(d);
                }
                self.data.read_range(offset, len)
            }
            fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
                self.data.read_tail(len)
            }
        }

        fn key(i: u64) -> BlockKey {
            BlockKey {
                sst: SST,
                offset: i * BLOCK,
            }
        }

        fn read(c: &BlockCache, src: &Source, i: u64) -> Bytes {
            let b = block_on(c.read(key(i), BLOCK, src)).expect("cache read");
            assert_eq!(
                b,
                src.data
                    .slice((i * BLOCK) as usize..((i + 1) * BLOCK) as usize)
            );
            b
        }

        fn cache(t: &TempDisk, disk_bytes: u64) -> (Arc<LocalDisk>, BlockCache) {
            let d = Arc::new(LocalDisk::open(&t.dir).expect("open"));
            let opts = BlockCacheOptions {
                memory_bytes: 1 << 20,
                disk_bytes,
            };
            let c = block_on(BlockCache::with_disk(
                &opts,
                Arc::clone(&d) as Arc<dyn DiskStore>,
            ));
            (d, c)
        }

        /// A TempDisk whose own handle is closed, so caches can open the dir.
        fn empty_dir() -> TempDisk {
            let mut t = temp_disk();
            t.disk = None;
            t
        }

        fn entry_bytes_on_disk(t: &TempDisk) -> (usize, u64) {
            let files: Vec<u64> = fs::read_dir(t.dir.join("entries"))
                .expect("entries dir")
                .map(|e| e.expect("entry").metadata().expect("metadata").len())
                .collect();
            (files.len(), files.iter().sum())
        }

        #[test]
        fn a_restarted_cache_serves_its_entries_from_disk() {
            let t = empty_dir();
            let src = Source::new(4);
            {
                let (_d, c) = cache(&t, 1 << 20);
                (0..4).for_each(|i| drop(read(&c, &src, i)));
                assert_eq!(c.stats().store_fetches, 4);
            } // process "exits": memory tier gone, lock released
            let (_d, c) = cache(&t, 1 << 20);
            (0..4).for_each(|i| drop(read(&c, &src, i)));
            let s = c.stats();
            assert_eq!((s.disk_hits, s.store_fetches), (4, 0));
            assert_eq!(src.total(), 4, "no block fetched twice across the restart");
        }

        #[test]
        fn reopening_with_a_lower_limit_deletes_down_to_it() {
            let t = empty_dir();
            let src = Source::new(8);
            let entry = BLOCK + ENTRY_OVERHEAD;
            {
                let (_d, c) = cache(&t, 8 * entry);
                (0..8).for_each(|i| drop(read(&c, &src, i)));
                assert_eq!(entry_bytes_on_disk(&t), (8, 8 * entry));
            }
            let limit = 3 * entry + entry / 2;
            let (_d, c) = cache(&t, limit);
            assert_eq!(c.stats().disk_evictions, 5);
            assert_eq!(c.disk_used(), 3 * entry);
            let (files, bytes) = entry_bytes_on_disk(&t);
            assert_eq!(files, 3);
            assert!(bytes <= limit, "{bytes} bytes on disk > limit {limit}");
            // The survivors are the newest in the reopen order (sorted names):
            // blocks 5..8, intact and served from disk. Read them before any
            // miss stores a new entry and evicts them.
            (5..8).for_each(|i| drop(read(&c, &src, i)));
            let s = c.stats();
            assert_eq!((s.disk_hits, s.store_fetches), (3, 0));
        }

        #[test]
        fn a_restart_after_a_crash_mid_write_ignores_the_half_written_file() {
            let t = empty_dir();
            let src = Source::new(1);
            fs::create_dir_all(t.dir.join("tmp")).expect("tmp dir");
            fs::write(t.dir.join("tmp").join("0000000000000000.tmp"), b"CBLK half")
                .expect("plant temp file");
            let (_d, c) = cache(&t, 1 << 20);
            assert_eq!(c.disk_used(), 0);
            drop(read(&c, &src, 0));
            assert_eq!(c.stats().store_fetches, 1);
        }

        /// B-8: many threads miss on the same fresh block at once. The
        /// single-flight decision (memory hit, join, or lead) is made under
        /// one lock, so exactly one of them fetches. The window B-8 was about
        /// (a leader between filling memory and removing its flight) has no
        /// `.await` in it, so only real threads can land in it; no
        /// single-threaded schedule, the M4 simulator's included, can.
        fn concurrent_misses_cost_one_fetch_each(disk: Option<&TempDisk>) {
            const ROUNDS: u64 = 200;
            const THREADS: usize = 8;
            let src = Source::new(ROUNDS);
            let (_d, c) = match disk {
                Some(t) => {
                    let (d, c) = cache(t, 1 << 30);
                    (Some(d), c)
                }
                None => (None, BlockCache::memory_only(1 << 30)),
            };
            let barrier = Barrier::new(THREADS);
            for round in 0..ROUNDS {
                // Alternate: slow fetches (waiters pile up on the flight) and
                // instant ones (threads arrive while the leader finishes).
                *src.delay.lock().expect("lock") =
                    (round % 2 == 0).then_some(Duration::from_millis(2));
                std::thread::scope(|s| {
                    for _ in 0..THREADS {
                        s.spawn(|| {
                            barrier.wait();
                            drop(read(&c, &src, round));
                        });
                    }
                });
            }
            let fetches = src.fetches.lock().expect("lock").clone();
            let twice: Vec<_> = fetches.iter().filter(|&(_, &n)| n != 1).collect();
            assert!(twice.is_empty(), "blocks fetched more than once: {twice:?}");
            assert_eq!(fetches.len() as u64, ROUNDS);
            let s = c.stats();
            assert_eq!(s.store_fetches, ROUNDS);
            assert_eq!(s.memory_hits + s.memory_misses, ROUNDS * THREADS as u64);
            if disk.is_some() {
                // Every block is fresh, so exactly one leader per block looks
                // at disk and misses. A second leader would find the first
                // one's entry: a duplicate read even if not a store fetch.
                assert_eq!((s.disk_hits, s.disk_misses), (0, ROUNDS));
            }
        }

        #[test]
        fn b8_concurrent_misses_on_one_block_cost_one_fetch_memory_only() {
            concurrent_misses_cost_one_fetch_each(None);
        }

        #[test]
        fn b8_concurrent_misses_on_one_block_cost_one_fetch_with_local_disk() {
            let t = empty_dir();
            concurrent_misses_cost_one_fetch_each(Some(&t));
        }
    }
}
