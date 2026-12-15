//! `LocalFs`: an [`ObjectStore`] on a local directory, for development.
//! It must pass the shared contract suite (docs/design.md §3).
//!
//! Real filesystem I/O and the system clock (for `LastModified`), so this
//! module is exempt from the determinism lint (CLAUDE.md §5 exemption table).
//! Its operations are synchronous inside the returned futures; it is a dev
//! store, not a production adapter.
//!
//! Atomicity (the point of this module):
//! - Every write goes to a temp file, is fsynced, and is then put in place
//!   atomically, so readers never see partial objects.
//! - `Create` (`If-None-Match: *`): `link(temp, dest)`, which fails atomically
//!   if `dest` exists. Never "check, then rename".
//! - `IfMatch`, `Overwrite` and `delete` hold an exclusive `flock` on a
//!   per-key lock file for their whole read-compare-replace. All three must
//!   lock: an unlocked overwrite or delete landing between an `IfMatch`'s
//!   etag check and its rename would let the CAS succeed against a changed
//!   object. `flock` is released by the OS if the process dies, so a crash
//!   can't leave a stale lock.
//! - Keys are percent-encoded into one flat directory, so `a` and `a/b` can
//!   coexist (on a filesystem they would be a file and a directory).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)] // real-I/O adapter (CLAUDE.md §5)

use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Tail, Timestamp};
use fs4::fs_std::FileExt;

use crate::sim_store::content_etag;
use crate::store::validate_key;
use crate::{GetResult, ObjectMeta, ObjectStore, PutMode, PutResult, StoreError};

/// Longest file name most filesystems accept.
const MAX_NAME_LEN: usize = 255;

#[derive(Debug)]
pub struct LocalFs {
    objects: PathBuf,
    tmp: PathBuf,
    locks: PathBuf,
    temp_counter: AtomicU64,
}

fn io_err(e: io::Error) -> StoreError {
    match e.kind() {
        ErrorKind::NotFound => StoreError::NotFound,
        _ => StoreError::Other(e.to_string()),
    }
}

/// Percent-encodes every byte outside `[A-Za-z0-9_-]`.
fn encode_key(key: &str) -> Result<String, StoreError> {
    validate_key(key)?;
    let mut out = String::with_capacity(key.len());
    for &b in key.as_bytes() {
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.len() > MAX_NAME_LEN {
        return Err(StoreError::InvalidKey(
            "too long for a LocalFs file name once encoded",
        ));
    }
    Ok(out)
}

fn decode_name(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn fsync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

impl LocalFs {
    /// Opens (creating if needed) a store rooted at `root`.
    pub fn new(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        let root = root.as_ref();
        let fs = LocalFs {
            objects: root.join("objects"),
            tmp: root.join("tmp"),
            locks: root.join("locks"),
            temp_counter: AtomicU64::new(0),
        };
        for d in [&fs.objects, &fs.tmp, &fs.locks] {
            fs::create_dir_all(d).map_err(io_err)?;
        }
        Ok(fs)
    }

    fn path(&self, key: &str) -> Result<PathBuf, StoreError> {
        Ok(self.objects.join(encode_key(key)?))
    }

    /// Writes `data` to a fresh, fsynced temp file and returns its path.
    fn write_temp(&self, data: &[u8]) -> Result<PathBuf, StoreError> {
        let n = self.temp_counter.fetch_add(1, Ordering::Relaxed);
        let path = self.tmp.join(format!("{}-{n}", std::process::id()));
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(io_err)?;
        f.write_all(data).map_err(io_err)?;
        f.sync_all().map_err(io_err)?;
        Ok(path)
    }

    /// Exclusive per-key lock, released when the returned file is dropped.
    fn lock_key(&self, key: &str) -> Result<File, StoreError> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.locks.join(encode_key(key)?))
            .map_err(io_err)?;
        f.lock_exclusive().map_err(io_err)?;
        Ok(f)
    }

    fn meta_of(key: &str, path: &Path) -> Result<ObjectMeta, StoreError> {
        Self::read_object(key, path).map(|(_, meta)| meta)
    }

    /// Reads one version of an object: its bytes, and metadata (etag, size,
    /// `LastModified`) of **those same bytes**. Everything comes from one open
    /// file. Writers never modify a file in place, they rename a new one over
    /// it, so an open file is one immutable version. Reading by path twice
    /// (once for the data, once for the etag) could pair version n's data with
    /// version n+1's etag, and an `IfMatch` based on that pair would then
    /// overwrite n+1 unseen: a lost update (B-16, docs/bugs.md).
    fn read_object(key: &str, path: &Path) -> Result<(Vec<u8>, ObjectMeta), StoreError> {
        let mut f = File::open(path).map_err(io_err)?;
        let mut data = Vec::new();
        f.read_to_end(&mut data).map_err(io_err)?;
        let md = f.metadata().map_err(io_err)?;
        let secs = md
            .modified()
            .map_err(io_err)?
            .duration_since(UNIX_EPOCH)
            .map_err(|e| StoreError::Other(e.to_string()))?
            .as_secs();
        let meta = ObjectMeta {
            key: key.to_owned(),
            size: data.len() as u64,
            etag: content_etag(&data),
            // S3 `LastModified` has whole-second resolution (docs/design.md §3).
            last_modified: Timestamp::from_millis(secs.saturating_mul(1000)),
        };
        Ok((data, meta))
    }

    /// Replaces `dest` with `temp` atomically and makes it durable.
    fn install(&self, temp: &Path, dest: &Path) -> Result<(), StoreError> {
        fs::rename(temp, dest).map_err(io_err)?;
        fsync_dir(&self.objects).map_err(io_err)
    }

    fn put_now(&self, key: &str, data: &[u8], mode: &PutMode) -> Result<PutResult, StoreError> {
        let dest = self.path(key)?;
        let etag = content_etag(data);
        match mode {
            PutMode::Create => {
                let temp = self.write_temp(data)?;
                // link(2) is atomic and fails with EEXIST if dest exists.
                let linked = fs::hard_link(&temp, &dest);
                let _ = fs::remove_file(&temp);
                match linked {
                    Ok(()) => fsync_dir(&self.objects).map_err(io_err)?,
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                        return Err(StoreError::PreconditionFailed);
                    }
                    Err(e) => return Err(io_err(e)),
                }
            }
            PutMode::Overwrite => {
                let _lock = self.lock_key(key)?;
                let temp = self.write_temp(data)?;
                self.install(&temp, &dest)?;
            }
            PutMode::IfMatch(want) => {
                let _lock = self.lock_key(key)?;
                let current = match fs::read(&dest) {
                    Ok(d) => d,
                    Err(e) if e.kind() == ErrorKind::NotFound => return Err(StoreError::NotFound),
                    Err(e) => return Err(io_err(e)),
                };
                if &content_etag(&current) != want {
                    return Err(StoreError::PreconditionFailed);
                }
                let temp = self.write_temp(data)?;
                self.install(&temp, &dest)?;
            }
        }
        Ok(PutResult { etag })
    }

    fn read_all(&self, key: &str) -> Result<(Bytes, ObjectMeta), StoreError> {
        let (data, meta) = Self::read_object(key, &self.path(key)?)?;
        Ok((Bytes::from(data), meta))
    }

    fn get_range_now(&self, key: &str, offset: u64, len: u64) -> Result<Bytes, StoreError> {
        let mut f = File::open(self.path(key)?).map_err(io_err)?;
        let size = f.metadata().map_err(io_err)?.len();
        let oob = StoreError::OutOfRange { offset, len, size };
        let end = offset.checked_add(len).ok_or(oob.clone())?;
        if end > size {
            return Err(oob);
        }
        let mut buf = vec![0u8; usize::try_from(len).map_err(|_| oob.clone())?];
        f.seek(SeekFrom::Start(offset)).map_err(io_err)?;
        f.read_exact(&mut buf).map_err(io_err)?;
        Ok(Bytes::from(buf))
    }

    fn get_suffix_now(&self, key: &str, len: u64) -> Result<Tail, StoreError> {
        let mut f = File::open(self.path(key)?).map_err(io_err)?;
        let size = f.metadata().map_err(io_err)?.len();
        let start = size.saturating_sub(len);
        let mut buf = Vec::new();
        f.seek(SeekFrom::Start(start)).map_err(io_err)?;
        f.read_to_end(&mut buf).map_err(io_err)?;
        Ok(Tail {
            bytes: Bytes::from(buf),
            object_size: size,
        })
    }

    fn list_now(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let mut keys = Vec::new();
        for entry in fs::read_dir(&self.objects).map_err(io_err)? {
            let entry = entry.map_err(io_err)?;
            let Some(key) = entry.file_name().to_str().and_then(decode_name) else {
                continue;
            };
            if key.starts_with(prefix) && start_after.is_none_or(|s| key.as_str() > s) {
                keys.push(key);
            }
        }
        keys.sort();
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            match Self::meta_of(&key, &self.path(&key)?) {
                Ok(m) => out.push(m),
                Err(StoreError::NotFound) => {} // deleted while listing
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    fn delete_now(&self, key: &str) -> Result<(), StoreError> {
        let path = self.path(key)?;
        let _lock = self.lock_key(key)?;
        match fs::remove_file(&path) {
            Ok(()) => fsync_dir(&self.objects).map_err(io_err),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()), // idempotent
            Err(e) => Err(io_err(e)),
        }
    }
}

impl ObjectStore for LocalFs {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        Box::pin(async move { self.put_now(key, &data, &mode) })
    }
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        Box::pin(async move {
            self.read_all(key)
                .map(|(data, meta)| GetResult { data, meta })
        })
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        Box::pin(async move { self.get_range_now(key, offset, len) })
    }
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        Box::pin(async move { self.get_suffix_now(key, len) })
    }
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        Box::pin(async move { Self::meta_of(key, &self.path(key)?) })
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        Box::pin(async move { self.list_now(prefix, start_after) })
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move { self.delete_now(key) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;

    use cirrus_runtime::block_on;

    /// A LocalFs in a fresh temp directory, removed on drop.
    pub(crate) struct TempLocalFs {
        fs: LocalFs,
        dir: PathBuf,
    }

    impl std::ops::Deref for TempLocalFs {
        type Target = LocalFs;
        fn deref(&self) -> &LocalFs {
            &self.fs
        }
    }

    impl Drop for TempLocalFs {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn temp_fs() -> TempLocalFs {
        let n = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("cirrus-localfs-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        TempLocalFs {
            fs: LocalFs::new(&dir).expect("temp store"),
            dir,
        }
    }

    mod contract {
        fn make() -> (super::TempLocalFs, String) {
            (super::temp_fs(), "contract/".to_owned())
        }
        crate::object_store_contract_tests!(make = make, block_on = cirrus_runtime::block_on);
    }

    #[test]
    fn key_encoding_roundtrips_and_keeps_file_and_dir_keys_apart() {
        for k in [
            "a",
            "a/b",
            "db/wal/00000000000000000001.wal",
            "spaces and %percent",
            "ünïcode",
        ] {
            assert_eq!(
                decode_name(&encode_key(k).expect("valid")).as_deref(),
                Some(k)
            );
        }
        let s = temp_fs();
        block_on(s.put("a", Bytes::from_static(b"file"), PutMode::Create)).expect("a");
        block_on(s.put("a/b", Bytes::from_static(b"nested"), PutMode::Create)).expect("a/b");
        assert_eq!(
            block_on(s.get("a")).expect("a").data,
            Bytes::from_static(b"file")
        );
        assert!(matches!(
            encode_key(&"x".repeat(300)),
            Err(StoreError::InvalidKey(_))
        ));
    }

    /// Two real threads race `Create` on the same fresh key, many times:
    /// exactly one wins each round, and the stored bytes are the winner's.
    #[test]
    fn racing_creates_on_real_threads_have_exactly_one_winner() {
        let s = Arc::new(temp_fs());
        for round in 0..200 {
            let key = format!("race/{round}");
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let handles: Vec<_> = (0..2)
                .map(|t| {
                    let (s, key, barrier) = (Arc::clone(&s), key.clone(), Arc::clone(&barrier));
                    std::thread::spawn(move || {
                        barrier.wait();
                        let body = Bytes::from(format!("thread-{t}"));
                        (t, block_on(s.put(&key, body, PutMode::Create)))
                    })
                })
                .collect();
            let results: Vec<_> = handles
                .into_iter()
                .map(|h| h.join().expect("thread"))
                .collect();
            let winners: Vec<_> = results
                .iter()
                .filter(|(_, r)| r.is_ok())
                .map(|(t, _)| *t)
                .collect();
            assert_eq!(winners.len(), 1, "round {round}: {results:?}");
            for (_, r) in &results {
                assert!(
                    matches!(r, Ok(_) | Err(StoreError::PreconditionFailed)),
                    "{r:?}"
                );
            }
            let stored = block_on(s.get(&key)).expect("winner's object").data;
            assert_eq!(stored, Bytes::from(format!("thread-{}", winners[0])));
        }
    }

    /// Lost-update test for `IfMatch`: real threads each increment a counter
    /// N times with read → compare-and-swap → retry on 412. If the CAS were
    /// not atomic, increments would be lost and the total would fall short.
    #[test]
    fn if_match_counter_on_real_threads_loses_no_increments() {
        const THREADS: u64 = 4;
        const INCREMENTS: u64 = 50;
        let s = Arc::new(temp_fs());
        block_on(s.put("counter", Bytes::from_static(b"0"), PutMode::Create)).expect("init");
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let s = Arc::clone(&s);
                std::thread::spawn(move || {
                    let mut conflicts = 0u64;
                    for _ in 0..INCREMENTS {
                        loop {
                            let cur = block_on(s.get("counter")).expect("exists");
                            let n: u64 = std::str::from_utf8(&cur.data)
                                .expect("utf8")
                                .parse()
                                .expect("number");
                            let next = Bytes::from((n + 1).to_string());
                            match block_on(s.put("counter", next, PutMode::IfMatch(cur.meta.etag)))
                            {
                                Ok(_) => break,
                                Err(StoreError::PreconditionFailed) => conflicts += 1,
                                Err(e) => panic!("unexpected {e:?}"),
                            }
                        }
                    }
                    conflicts
                })
            })
            .collect();
        let conflicts: u64 = handles.into_iter().map(|h| h.join().expect("thread")).sum();
        let total = block_on(s.get("counter")).expect("exists").data;
        assert_eq!(
            total,
            Bytes::from((THREADS * INCREMENTS).to_string()),
            "lost updates"
        );
        // Not asserted (scheduling-dependent), but printed so a run shows the
        // CAS was actually contended rather than accidentally serial.
        eprintln!("if_match counter: {conflicts} CAS conflicts retried");
    }

    /// B-16 (docs/bugs.md): a GET racing overwrites must return the etag and
    /// size of the bytes it returned, never of a newer version. `get` used to
    /// read the file twice by path, so a rename in between paired one version's
    /// data with the next one's etag; an `IfMatch` built on that pair lost an
    /// update (seen once in CI as 199 instead of 200 in the counter test above).
    #[test]
    fn get_returns_the_etag_of_the_bytes_it_returns_under_overwrites() {
        const VERSIONS: u64 = 500;
        let s = Arc::new(temp_fs());
        block_on(s.put("k", Bytes::from_static(b"v0"), PutMode::Overwrite)).expect("init");
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let (s, done) = (Arc::clone(&s), Arc::clone(&done));
            std::thread::spawn(move || {
                // Lengths vary too, so a torn size is caught as well as a torn etag.
                for i in 1..=VERSIONS {
                    let body = Bytes::from(format!("v{i}-{}", "x".repeat((i % 7) as usize)));
                    block_on(s.put("k", body, PutMode::Overwrite)).expect("overwrite");
                }
                done.store(true, Ordering::SeqCst);
            })
        };
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let (s, done) = (Arc::clone(&s), Arc::clone(&done));
                std::thread::spawn(move || {
                    let mut reads = 0u64;
                    while !done.load(Ordering::SeqCst) {
                        let got = block_on(s.get("k")).expect("exists");
                        assert_eq!(got.meta.etag, content_etag(&got.data), "torn get: etag");
                        assert_eq!(got.meta.size, got.data.len() as u64, "torn get: size");
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();
        writer.join().expect("writer");
        let reads: u64 = readers.into_iter().map(|h| h.join().expect("reader")).sum();
        eprintln!("torn-get check: {reads} GETs against {VERSIONS} overwrites");
    }

    /// An `Overwrite` racing an `IfMatch` must not let the CAS succeed against
    /// the overwritten content (why Overwrite takes the key lock too).
    #[test]
    fn overwrite_and_if_match_on_real_threads_serialize() {
        let s = Arc::new(temp_fs());
        for round in 0..100 {
            let key = format!("ow/{round}");
            let e0 = block_on(s.put(&key, Bytes::from_static(b"base"), PutMode::Overwrite))
                .expect("base")
                .etag;
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let (s1, k1, b1) = (Arc::clone(&s), key.clone(), Arc::clone(&barrier));
            let cas = std::thread::spawn(move || {
                b1.wait();
                block_on(s1.put(&k1, Bytes::from_static(b"cas"), PutMode::IfMatch(e0)))
            });
            let (s2, k2, b2) = (Arc::clone(&s), key.clone(), Arc::clone(&barrier));
            let ow = std::thread::spawn(move || {
                b2.wait();
                block_on(s2.put(&k2, Bytes::from_static(b"overwrite"), PutMode::Overwrite))
            });
            let cas = cas.join().expect("cas thread");
            ow.join()
                .expect("overwrite thread")
                .expect("overwrite always succeeds");
            let stored = block_on(s.get(&key)).expect("exists").data;
            match cas {
                // CAS first, then overwrite: the overwrite is last.
                Ok(_) => assert_eq!(stored, Bytes::from_static(b"overwrite"), "round {round}"),
                // Overwrite first: the CAS saw a stale etag.
                Err(StoreError::PreconditionFailed) => {
                    assert_eq!(stored, Bytes::from_static(b"overwrite"))
                }
                Err(e) => panic!("round {round}: {e:?}"),
            }
        }
    }

    #[test]
    fn objects_survive_reopening_the_store() {
        let s = temp_fs();
        block_on(s.put("k", Bytes::from_static(b"v"), PutMode::Create)).expect("put");
        let again = LocalFs::new(s.dir.clone()).expect("reopen");
        assert_eq!(
            block_on(again.get("k")).expect("get").data,
            Bytes::from_static(b"v")
        );
        assert_eq!(
            block_on(again.put("k", Bytes::from_static(b"w"), PutMode::Create)),
            Err(StoreError::PreconditionFailed)
        );
    }
}
