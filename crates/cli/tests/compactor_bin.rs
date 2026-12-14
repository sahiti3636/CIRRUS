//! End to end: build a database with the engine on a real directory
//! (`LocalFs`), run the `cirrus-compactor` binary against it, and read the
//! compacted data back.

// cirrus-cli is unrestricted (CLAUDE.md §5): this test uses a real temp dir
// and spawns the binary.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use cirrus_engine::wal::WalOptions;
use cirrus_engine::{Db, DbOptions, Env};
#[cfg(feature = "s3")]
use cirrus_runtime::Clock;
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

fn open_db(dir: &TempDir, seed: u64) -> Db {
    let env = Env {
        store: Arc::new(LocalFs::new(&dir.0).expect("local fs")),
        clock: Arc::new(ManualClock::new(Timestamp::from_millis(1_000 + seed))),
        rng: Arc::new(SeededRng::new(seed)),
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

fn compactor(dir: &TempDir, extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_cirrus-compactor"))
        .arg("--store")
        .arg(format!("local:{}", dir.0.display()))
        .args(extra)
        .output()
        .expect("run cirrus-compactor")
}

#[test]
fn the_binary_compacts_a_local_database() {
    let dir = temp_dir("compact");
    let db = open_db(&dir, 1);
    for (k, v) in [("a", "1"), ("b", "1"), ("a", "2")] {
        block_on(db.put(k, v)).expect("put");
        block_on(db.flush_memtable()).expect("flush");
    }
    block_on(db.delete("b")).expect("delete");
    block_on(db.flush_memtable()).expect("flush");
    assert_eq!(db.manifest().l0.len(), 4);

    let out = compactor(&dir, &["--root", "db/", "--once", "--l0-trigger", "2"]);
    let log = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{log}");
    assert!(log.contains("compactor epoch 1"), "{log}");
    assert!(log.contains("job 1: 4 SSTs -> 1"), "{log}");

    block_on(db.refresh_manifest()).expect("refresh");
    let m = db.manifest();
    assert!(m.l0.is_empty());
    assert_eq!((m.sorted_runs.len(), m.last_compaction_id), (1, 1));
    assert_eq!(
        block_on(db.get(b"a")).expect("get").as_deref(),
        Some(&b"2"[..])
    );
    assert_eq!(block_on(db.get(b"b")).expect("get"), None);
    drop(db);
    let db = open_db(&dir, 2);
    assert_eq!(block_on(db.scan(b"", None)).expect("scan").len(), 1);

    // A second run takes over (epoch 2) and finds nothing to do.
    let out = compactor(&dir, &["--root", "db/", "--once"]);
    let log = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{log}");
    assert!(log.contains("compactor epoch 2"), "{log}");
    assert!(!log.contains("job"), "{log}");
}

#[test]
fn bad_usage_exits_64_and_a_bad_store_exits_1() {
    let dir = temp_dir("usage");
    for args in [
        &[][..],
        &["--once"],
        &["--store", "local:x", "--bogus", "1"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_cirrus-compactor"))
            .args(args)
            .output()
            .expect("run");
        assert_eq!(out.status.code(), Some(64), "{args:?}");
    }
    let out = compactor(&dir, &["--l0-trigger", "x"]);
    assert_eq!(out.status.code(), Some(64));
    let out = Command::new(env!("CARGO_BIN_EXE_cirrus-compactor"))
        .args(["--store", "gcs:nope", "--once"])
        .output()
        .expect("run");
    assert_eq!(out.status.code(), Some(1));
}

/// `--gc` collects the compaction's inputs once they are older than the
/// grace period, and the data still reads back. Uses a 2 s grace period, so
/// it sleeps a few seconds (LocalFs stamps `LastModified` with real time).
#[test]
fn the_binary_runs_gc_with_the_gc_flag() {
    let dir = temp_dir("gc");
    let db = open_db(&dir, 1);
    for (k, v) in [("a", "1"), ("b", "2"), ("a", "3")] {
        block_on(db.put(k, v)).expect("put");
        block_on(db.flush_memtable()).expect("flush");
    }
    let ssts = |dir: &TempDir| {
        use cirrus_storage::ObjectStore;
        let fs = LocalFs::new(&dir.0).expect("local fs");
        block_on(fs.list("db/sst/", None)).expect("list").len()
    };
    assert_eq!(ssts(&dir), 3);
    let out = compactor(&dir, &["--root", "db/", "--once", "--l0-trigger", "2"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(ssts(&dir), 4, "inputs are kept until GC");

    std::thread::sleep(Duration::from_millis(4_500));
    let gc_flags = [
        "--root",
        "db/",
        "--once",
        "--gc",
        "--gc-grace-secs",
        "2",
        "--commit-deadline-secs",
        "1",
        "--gc-retention",
        "1",
    ];
    let out = compactor(&dir, &gc_flags);
    let log = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{log}");
    assert!(log.contains("gc: manifest"), "{log}");
    assert!(log.contains("deleted 3 SSTs"), "{log}");
    assert_eq!(ssts(&dir), 1);
    drop(db);
    let db = open_db(&dir, 2);
    assert_eq!(
        block_on(db.get(b"a")).expect("get").as_deref(),
        Some(&b"3"[..])
    );
    assert_eq!(
        block_on(db.get(b"b")).expect("get").as_deref(),
        Some(&b"2"[..])
    );

    // Bad combinations are usage errors.
    for bad in [
        &[
            "--gc",
            "--gc-grace-secs",
            "60",
            "--commit-deadline-secs",
            "60",
        ][..],
        &["--gc", "--gc-retention", "0"],
        &["--gc-grace-secs", "600"],
    ] {
        assert_eq!(compactor(&dir, bad).status.code(), Some(64), "{bad:?}");
    }
}

/// The same, against a live S3 endpoint (the pinned MinIO, CLAUDE.md §8).
/// `#[ignore]`d like the S3 contract cases: run with
/// `CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 cargo nextest run -p cirrus-cli --features s3 --run-ignored only`.
/// Fails (never skips) without the endpoint.
#[cfg(feature = "s3")]
#[test]
#[ignore = "needs a live S3 endpoint (CIRRUS_TEST_S3_ENDPOINT)"]
fn the_binary_compacts_an_s3_database() {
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
        "cli-e2e-{}-{}/",
        std::process::id(),
        cirrus_cli::SystemClock.now().as_millis()
    );
    let open = |seed: u64| {
        let env = Env {
            store: store.clone(),
            clock: Arc::new(ManualClock::new(Timestamp::from_millis(1_000 + seed))),
            rng: Arc::new(SeededRng::new(seed)),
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
        rt.block_on(Db::open(env, opts)).expect("open").0
    };
    let db = open(1);
    for (k, v) in [("a", "1"), ("b", "1"), ("a", "2")] {
        rt.block_on(db.put(k, v)).expect("put");
        rt.block_on(db.flush_memtable()).expect("flush");
    }
    let out = Command::new(env!("CARGO_BIN_EXE_cirrus-compactor"))
        .args([
            "--store",
            &format!("s3:{bucket}"),
            "--root",
            &root,
            "--once",
            "--l0-trigger",
            "2",
        ])
        .env("CIRRUS_S3_ENDPOINT", &endpoint)
        .env("AWS_ACCESS_KEY_ID", key)
        .env("AWS_SECRET_ACCESS_KEY", secret)
        .output()
        .expect("run cirrus-compactor");
    let log = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{log}");
    assert!(log.contains("job 1: 3 SSTs -> 1"), "{log}");
    rt.block_on(db.refresh_manifest()).expect("refresh");
    let m = db.manifest();
    assert_eq!((m.l0.len(), m.sorted_runs.len()), (0, 1));
    drop(db);
    let db = open(2);
    let all = rt.block_on(db.scan(b"", None)).expect("scan");
    assert_eq!(all.len(), 2);
    assert_eq!(
        rt.block_on(db.get(b"a")).expect("get").as_deref(),
        Some(&b"2"[..])
    );
}
