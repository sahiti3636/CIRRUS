//! The real-world implementations of the engine's injected traits, and
//! store selection. (A copy of the few lines `cirrus-cli` has for the same
//! purpose: `cirrus-cli` depends on this crate, not the other way round.)

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cirrus_engine::Env;
use cirrus_runtime::{BoxFuture, Clock, SeededRng, Sleep, Timestamp};
use cirrus_storage::{LocalFs, ObjectStore, SimObjectStore};

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO);
        Timestamp::from_nanos(u64::try_from(since.as_nanos()).unwrap_or(u64::MAX))
    }
}

pub struct TokioSleep;

impl Sleep for TokioSleep {
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
}

/// A seed from the system clock's nanoseconds and the process id: distinct
/// per process, which is all write tokens and SST ids need here.
pub fn seed() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    nanos ^ (u64::from(std::process::id()) << 32)
}

/// - `mem`: the in-memory `SimObjectStore` (no faults), to measure the engine
///   without a network;
/// - `local:PATH`: `LocalFs`;
/// - `minio` (feature `s3`): the local test server from
///   `scripts/s3-test-server.sh`, bucket `cirrus-bench`, created if missing;
/// - `s3:BUCKET` (feature `s3`): `CIRRUS_S3_ENDPOINT` (unset: AWS),
///   `CIRRUS_S3_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`.
pub async fn open_store(spec: &str) -> Result<Arc<dyn ObjectStore>, String> {
    if spec == "mem" {
        return Ok(Arc::new(SimObjectStore::new(
            Arc::new(SystemClock),
            Arc::new(SeededRng::new(seed())),
        )));
    }
    if let Some(path) = spec.strip_prefix("local:") {
        std::fs::create_dir_all(path).map_err(|e| format!("{path}: {e}"))?;
        let fs = LocalFs::new(path).map_err(|e| format!("local store {path}: {e}"))?;
        return Ok(Arc::new(fs));
    }
    if spec == "minio" {
        return open_s3("cirrus-bench", true).await;
    }
    if let Some(bucket) = spec.strip_prefix("s3:") {
        return open_s3(bucket, false).await;
    }
    Err(format!(
        "unknown store {spec:?}: expected mem, local:PATH, minio or s3:BUCKET"
    ))
}

#[cfg(feature = "s3")]
async fn open_s3(bucket: &str, minio: bool) -> Result<Arc<dyn ObjectStore>, String> {
    use cirrus_storage::{S3Config, S3Store};
    let var = |k: &str| std::env::var(k).ok();
    let endpoint = var("CIRRUS_S3_ENDPOINT").or(minio.then(|| "http://127.0.0.1:9000".to_owned()));
    let key = |k: &str| {
        var(k)
            .or(minio.then(|| "minioadmin".to_owned()))
            .ok_or(format!("{k} is not set"))
    };
    let cfg = S3Config {
        force_path_style: endpoint.is_some(),
        endpoint,
        region: var("CIRRUS_S3_REGION").unwrap_or_else(|| "us-east-1".to_owned()),
        bucket: bucket.to_owned(),
        access_key: key("AWS_ACCESS_KEY_ID")?,
        secret_key: key("AWS_SECRET_ACCESS_KEY")?,
    };
    let store = S3Store::new(&cfg);
    if minio {
        store
            .ensure_bucket()
            .await
            .map_err(|e| format!("creating bucket {bucket}: {e}"))?;
    }
    Ok(Arc::new(store))
}

#[cfg(not(feature = "s3"))]
async fn open_s3(_bucket: &str, _minio: bool) -> Result<Arc<dyn ObjectStore>, String> {
    Err(
        "built without S3 support: use `cargo ycsb --features s3`… see docs/benchmarks.md"
            .to_owned(),
    )
}

/// The engine's `Env` over `store`.
pub fn real_env(store: Arc<dyn ObjectStore>) -> Env {
    Env {
        store,
        clock: Arc::new(SystemClock),
        rng: Arc::new(SeededRng::new(seed())),
        sleep: Arc::new(TokioSleep),
    }
}
