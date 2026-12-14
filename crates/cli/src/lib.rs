//! Shared code for the Cirrus binaries (`src/bin/*`): the real-world
//! implementations of the engine's injected traits (CLAUDE.md §5: the engine
//! never touches time, randomness or I/O directly), and store selection.

// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cirrus_engine::Env;
use cirrus_runtime::{BoxFuture, Clock, SeededRng, Sleep, Timestamp};
use cirrus_storage::{LocalFs, ObjectStore};

/// Wall-clock time. The engine uses it only for SST id prefixes, timeouts
/// and pacing, never for safety decisions (CLAUDE.md §4.9).
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO);
        Timestamp::from_nanos(u64::try_from(since.as_nanos()).unwrap_or(u64::MAX))
    }
}

/// Real timers; must be polled inside a tokio runtime.
pub struct TokioSleep;

impl Sleep for TokioSleep {
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
}

/// A `SeededRng` seeded from the OS, so write tokens and SST ids differ
/// across processes (they must: tokens resolve ambiguous PUTs, CLAUDE.md §4.4).
pub fn os_rng() -> std::io::Result<SeededRng> {
    let mut seed = [0u8; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut seed)?;
    Ok(SeededRng::new(u64::from_le_bytes(seed)))
}

/// Opens the store named by `spec`:
/// - `local:PATH`: [`LocalFs`] rooted at `PATH` (dev);
/// - `s3:BUCKET` (feature `s3`): S3 or MinIO. Endpoint and credentials come
///   from `CIRRUS_S3_ENDPOINT` (unset: AWS), `CIRRUS_S3_REGION` (default
///   `us-east-1`), `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
pub fn open_store(spec: &str) -> Result<Arc<dyn ObjectStore>, String> {
    if let Some(path) = spec.strip_prefix("local:") {
        let fs = LocalFs::new(path).map_err(|e| format!("local store {path}: {e}"))?;
        return Ok(Arc::new(fs));
    }
    if let Some(bucket) = spec.strip_prefix("s3:") {
        return open_s3(bucket);
    }
    Err(format!(
        "unknown store {spec:?}: expected local:PATH or s3:BUCKET"
    ))
}

#[cfg(feature = "s3")]
fn s3_config(bucket: &str) -> Result<cirrus_storage::S3Config, String> {
    let var = |k: &str| std::env::var(k).ok();
    let need = |k: &str| var(k).ok_or(format!("{k} is not set"));
    let endpoint = var("CIRRUS_S3_ENDPOINT");
    Ok(cirrus_storage::S3Config {
        force_path_style: endpoint.is_some(),
        endpoint,
        region: var("CIRRUS_S3_REGION").unwrap_or_else(|| "us-east-1".to_owned()),
        bucket: bucket.to_owned(),
        access_key: need("AWS_ACCESS_KEY_ID")?,
        secret_key: need("AWS_SECRET_ACCESS_KEY")?,
    })
}

#[cfg(feature = "s3")]
fn open_s3(bucket: &str) -> Result<Arc<dyn ObjectStore>, String> {
    Ok(Arc::new(cirrus_storage::S3Store::new(&s3_config(bucket)?)))
}

#[cfg(not(feature = "s3"))]
fn open_s3(_bucket: &str) -> Result<Arc<dyn ObjectStore>, String> {
    Err("this binary was built without S3 support: rebuild with --features s3".to_owned())
}

/// Creates the bucket of an `s3:BUCKET` store if it doesn't exist (for a
/// fresh local MinIO). A no-op for `local:` stores, whose directory
/// [`open_store`] creates.
pub async fn create_bucket(spec: &str) -> Result<(), String> {
    match spec.strip_prefix("s3:") {
        Some(bucket) => create_s3_bucket(bucket).await,
        None => Ok(()),
    }
}

#[cfg(feature = "s3")]
async fn create_s3_bucket(bucket: &str) -> Result<(), String> {
    cirrus_storage::S3Store::new(&s3_config(bucket)?)
        .ensure_bucket()
        .await
        .map_err(|e| format!("create bucket {bucket}: {e}"))
}

#[cfg(not(feature = "s3"))]
async fn create_s3_bucket(bucket: &str) -> Result<(), String> {
    open_s3(bucket).map(|_| ())
}

/// The engine's `Env` over a real store, clock, timers and randomness.
pub fn real_env(store: Arc<dyn ObjectStore>) -> std::io::Result<Env> {
    Ok(Env {
        store,
        clock: Arc::new(SystemClock),
        rng: Arc::new(os_rng()?),
        sleep: Arc::new(TokioSleep),
    })
}

/// A minimal `--flag value` parser: every flag takes one value, except the
/// boolean ones listed in `switches`.
pub fn parse_flags(
    args: impl IntoIterator<Item = String>,
    switches: &[&str],
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let mut out = std::collections::BTreeMap::new();
    let mut it = args.into_iter();
    while let Some(a) = it.next() {
        let Some(name) = a.strip_prefix("--") else {
            return Err(format!("unexpected argument {a:?}"));
        };
        let value = if switches.contains(&name) {
            "true".to_owned()
        } else {
            it.next().ok_or(format!("--{name} needs a value"))?
        };
        if out.insert(name.to_owned(), value).is_some() {
            return Err(format!("--{name} given twice"));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn flags_parse_values_and_switches() {
        let f = parse_flags(args(&["--store", "local:/x", "--once"]), &["once"]).expect("ok");
        assert_eq!(f.get("store").map(String::as_str), Some("local:/x"));
        assert_eq!(f.get("once").map(String::as_str), Some("true"));
        assert!(parse_flags(args(&["store"]), &[]).is_err());
        assert!(parse_flags(args(&["--store"]), &[]).is_err());
        assert!(parse_flags(args(&["--a", "1", "--a", "2"]), &[]).is_err());
    }

    #[test]
    fn unknown_stores_are_rejected() {
        assert!(open_store("gcs:bucket").is_err());
        #[cfg(not(feature = "s3"))]
        assert!(open_store("s3:bucket").is_err_and(|e| e.contains("--features s3")));
    }

    #[test]
    fn os_rngs_differ() {
        use cirrus_runtime::Rng;
        let (a, b) = (os_rng().expect("rng"), os_rng().expect("rng"));
        assert_ne!(a.next_u64(), b.next_u64());
    }

    #[test]
    fn system_clock_is_after_2020() {
        assert!(SystemClock.now() > Timestamp::from_millis(1_577_836_800_000));
    }
}
