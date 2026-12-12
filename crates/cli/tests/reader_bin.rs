//! End to end: build a database with the engine on a real directory
//! (`LocalFs`), then read it with the `cirrus-reader` binary.

// cirrus-cli is unrestricted (CLAUDE.md §5): this test uses a real temp dir,
// spawns the binary and reads its output from a thread.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use cirrus_engine::wal::WalOptions;
use cirrus_engine::{Db, DbOptions, Env};
use cirrus_runtime::{BoxFuture, ManualClock, SeededRng, Sleep, Timestamp, block_on};
use cirrus_storage::LocalFs;

struct NoSleep;
impl Sleep for NoSleep {
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(name: &str) -> TempDir {
    let d = std::env::temp_dir().join(format!("cirrus-cli-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("temp dir");
    TempDir(d)
}

fn open_db(dir: &TempDir) -> Db {
    let env = Env {
        store: Arc::new(LocalFs::new(&dir.0).expect("local fs")),
        clock: Arc::new(ManualClock::new(Timestamp::from_millis(1_000))),
        rng: Arc::new(SeededRng::new(7)),
        sleep: Arc::new(NoSleep),
    };
    let opts = DbOptions {
        root: "db/".to_owned(),
        // Every write flushes its own WAL batch, so `put` completes in place.
        wal: WalOptions {
            flush_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    block_on(Db::open(env, opts)).expect("open").0
}

fn reader(dir: &TempDir, extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_cirrus-reader"))
        .arg("--store")
        .arg(format!("local:{}", dir.0.display()))
        .args(["--root", "db/"])
        .args(extra)
        .output()
        .expect("run cirrus-reader")
}

/// Kills and reaps the child on every path, panics included.
struct Reaped(std::process::Child);
impl Drop for Reaped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Every file under `dir` with its length and modification time.
fn snapshot(dir: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).expect("read_dir") {
            let e = e.expect("entry");
            let md = e.metadata().expect("metadata");
            if md.is_dir() {
                stack.push(e.path());
            } else {
                out.push((e.path(), md.len(), md.modified().expect("mtime")));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn get_and_scan_read_flushed_data_and_change_nothing() {
    let dir = temp_dir("reader");
    let db = open_db(&dir);
    for (k, v) in [("a", "1"), ("b", "2"), ("t", "x\ty\n")] {
        block_on(db.put(k, v)).expect("put");
    }
    block_on(db.flush_memtable()).expect("flush");
    block_on(db.put("a", "3")).expect("put");
    block_on(db.flush_memtable()).expect("flush");
    // Acknowledged (in the WAL) but not flushed: a replica can't see it yet.
    block_on(db.put("c", "4")).expect("put");
    let before = snapshot(&dir.0);

    let o = reader(&dir, &["--get", "a"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(o.stdout, b"3\n");

    let o = reader(&dir, &["--get", "c"]);
    assert_eq!(o.status.code(), Some(1), "unflushed writes are invisible");
    assert!(o.stdout.is_empty() && o.stderr.is_empty());

    let o = reader(&dir, &["--scan"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(
        String::from_utf8_lossy(&o.stdout),
        "a\t3\nb\t2\nt\tx\\ty\\n\n",
        "one line per entry; tabs and newlines escaped"
    );
    let o = reader(&dir, &["--scan", "--start", "b", "--end", "t"]);
    assert_eq!(String::from_utf8_lossy(&o.stdout), "b\t2\n");

    assert_eq!(snapshot(&dir.0), before, "a replica never writes");
}

#[test]
fn follow_prints_each_manifest_it_advances_to() {
    let dir = temp_dir("follow");
    let db = open_db(&dir);
    block_on(db.put("a", "1")).expect("put");
    block_on(db.flush_memtable()).expect("flush");
    let v0 = db.manifest().version;

    let mut child = Reaped(
        Command::new(env!("CARGO_BIN_EXE_cirrus-reader"))
            .arg("--store")
            .arg(format!("local:{}", dir.0.display()))
            .args(["--root", "db/", "--follow", "--poll-ms", "20"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn cirrus-reader"),
    );
    let stdout = child.0.stdout.take().expect("stdout");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if tx.send(line.expect("line")).is_err() {
                return;
            }
        }
    });
    let next = |what: &str| {
        rx.recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|e| panic!("no line for {what}: {e}"))
    };
    let first = next("the opening manifest");
    block_on(db.put("b", "2")).expect("put");
    block_on(db.flush_memtable()).expect("flush");
    let second = next("the flush");
    let v1 = db.manifest().version;
    drop(child);

    assert_eq!(first, format!("manifest {v0}"));
    assert_eq!(second, format!("manifest {v1}"));
    assert!(v1 > v0);
}

#[test]
fn bad_usage_exits_64_and_a_bad_store_exits_1() {
    let dir = temp_dir("reader-usage");
    for args in [
        &[][..],
        &["--get", "k"],
        &["--store", "local:x"],
        &["--store", "local:x", "--get", "k", "--follow"],
        &["--store", "local:x", "--scan", "--bogus", "1"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_cirrus-reader"))
            .args(args)
            .output()
            .expect("run");
        assert_eq!(out.status.code(), Some(64), "{args:?}");
    }
    let out = reader(&dir, &["--follow", "--poll-ms", "soon"]);
    assert_eq!(out.status.code(), Some(64));
    let out = Command::new(env!("CARGO_BIN_EXE_cirrus-reader"))
        .args(["--store", "gcs:nope", "--scan"])
        .output()
        .expect("run");
    assert_eq!(out.status.code(), Some(1));
}

/// The same reads against a live S3 endpoint (the pinned MinIO, CLAUDE.md
/// §8). `#[ignore]`d like the S3 contract cases: run with
/// `CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 cargo nextest run -p cirrus-cli --features s3 --run-ignored only`.
/// Fails (never skips) without the endpoint.
#[cfg(feature = "s3")]
#[test]
#[ignore = "needs a live S3 endpoint (CIRRUS_TEST_S3_ENDPOINT)"]
fn the_binary_reads_an_s3_database() {
    use cirrus_runtime::Clock;
    use cirrus_storage::{S3Config, S3Store};
    let endpoint = std::env::var("CIRRUS_TEST_S3_ENDPOINT")
        .expect("CIRRUS_TEST_S3_ENDPOINT is not set: start scripts/s3-test-server.sh");
    let (key, secret, bucket) = ("minioadmin", "minioadmin", "cirrus-test");
    let store = Arc::new(S3Store::new(&S3Config {
        endpoint: Some(endpoint.clone()),
        region: "us-east-1".to_owned(),
        bucket: bucket.to_owned(),
        access_key: key.to_owned(),
        secret_key: secret.to_owned(),
        force_path_style: true,
    }));
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    rt.block_on(store.ensure_bucket()).expect("bucket");
    // A fresh prefix per run, so reruns never see an older database.
    let root = format!(
        "cli-reader-{}-{}/",
        std::process::id(),
        cirrus_cli::SystemClock.now().as_millis()
    );
    let env = Env {
        store: store.clone(),
        clock: Arc::new(ManualClock::new(Timestamp::from_millis(1_000))),
        rng: Arc::new(SeededRng::new(1)),
        sleep: Arc::new(NoSleep),
    };
    let opts = DbOptions {
        root: root.clone(),
        wal: WalOptions {
            flush_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = rt.block_on(Db::open(env, opts)).expect("open").0;
    for (k, v) in [("a", "1"), ("b", "2")] {
        rt.block_on(db.put(k, v)).expect("put");
    }
    rt.block_on(db.flush_memtable()).expect("flush");
    let run = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_cirrus-reader"))
            .args(["--store", &format!("s3:{bucket}"), "--root", &root])
            .args(extra)
            .env("CIRRUS_S3_ENDPOINT", &endpoint)
            .env("AWS_ACCESS_KEY_ID", key)
            .env("AWS_SECRET_ACCESS_KEY", secret)
            .output()
            .expect("run cirrus-reader")
    };
    let o = run(&["--get", "b"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(o.stdout, b"2\n");
    let o = run(&["--scan"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(String::from_utf8_lossy(&o.stdout), "a\t1\nb\t2\n");
}
