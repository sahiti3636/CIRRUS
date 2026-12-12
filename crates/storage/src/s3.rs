//! S3 / MinIO adapter (feature `s3`). It must pass the shared contract suite
//! (docs/design.md §3). The live cases are `#[ignore]`d: run them with
//! `CIRRUS_TEST_S3_ENDPOINT` set and `--run-ignored only` (CLAUDE.md §8).
//!
//! Real network I/O and tokio, so this module is exempt from the determinism
//! lint (CLAUDE.md §5 exemption table). Never used by the simulator.
//!
//! Where S3's raw behavior differs from the contract, this adapter translates:
//! - `Range: bytes=-N` on a 0-byte object answers **416**: translated to an
//!   empty tail with size 0.
//! - A range past the end yields a *short* body (or 416): translated to
//!   `OutOfRange`. A zero-length range can't be expressed in HTTP: answered
//!   from HEAD.
//! - `If-Match` on a missing key is 404 → `NotFound`; on a stale etag, 412 →
//!   `PreconditionFailed`; a concurrent conditional write, 409 → `Conflict`.
//! - No response (timeout, connection reset) or 500/502/504 on a write →
//!   `Ambiguous`: the request may have been applied.
//! - `LastModified` is truncated to whole seconds (LIST reports milliseconds).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)] // real-I/O adapter (CLAUDE.md §5)

use aws_credential_types::Credentials;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_smithy_runtime_api::http::Response as HttpResponse;
use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Tail, Timestamp};

use crate::store::validate_key;
use crate::{ETag, GetResult, ObjectMeta, ObjectStore, PutMode, PutResult, StoreError};

#[derive(Clone, Debug)]
pub struct S3Config {
    /// e.g. `http://127.0.0.1:9000` for MinIO; `None` for AWS.
    pub endpoint: Option<String>,
    pub region: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    /// MinIO needs path-style addressing.
    pub force_path_style: bool,
}

#[derive(Clone, Debug)]
pub struct S3Store {
    client: aws_sdk_s3::Client,
    bucket: String,
}

/// Does a failed request leave the outcome unknown?
#[derive(Clone, Copy)]
enum Kind {
    Read,
    Write,
}

fn status<E>(e: &SdkError<E, HttpResponse>) -> Option<u16> {
    e.raw_response().map(|r| r.status().as_u16())
}

fn map_err<E: std::fmt::Debug>(e: SdkError<E, HttpResponse>, kind: Kind) -> StoreError {
    let no_response = || match kind {
        Kind::Write => StoreError::Ambiguous(format!("{e:?}")),
        Kind::Read => StoreError::Unavailable(format!("{e:?}")),
    };
    match status(&e) {
        Some(404) => StoreError::NotFound,
        Some(412) => StoreError::PreconditionFailed,
        Some(409) => StoreError::Conflict,
        Some(503) => StoreError::Unavailable("503 SlowDown".into()),
        Some(500 | 502 | 504) => no_response(),
        Some(code) => StoreError::Other(format!("HTTP {code}: {e:?}")),
        None => match &e {
            SdkError::ConstructionFailure(_) => StoreError::Other(format!("{e:?}")),
            // Timeouts, dispatch/IO failures, unparseable responses: the
            // request may or may not have reached the store.
            _ => no_response(),
        },
    }
}

fn to_ts(t: Option<&DateTime>) -> Timestamp {
    // Whole seconds, like S3's HTTP Last-Modified (docs/design.md §3).
    let secs = t.map_or(0, |t| t.secs().max(0) as u64);
    Timestamp::from_millis(secs.saturating_mul(1000))
}

fn etag(e: Option<&str>) -> Result<ETag, StoreError> {
    e.map(ETag::new)
        .ok_or_else(|| StoreError::Other("response without an ETag".into()))
}

/// Total size from `Content-Range: bytes a-b/total`.
fn total_from_content_range(cr: Option<&str>) -> Option<u64> {
    cr?.rsplit('/').next()?.parse().ok()
}

fn len_of(n: Option<i64>) -> u64 {
    n.unwrap_or(0).max(0) as u64
}

impl S3Store {
    pub fn new(cfg: &S3Config) -> Self {
        Self::from_conf(cfg, Self::config(cfg).build())
    }

    /// Production config with a canned-response HTTP client, so unit tests
    /// can drive status codes a live store never returns (MinIO never sends
    /// 409; design.md §3.1). Everything else, retries included, is as in `new`.
    #[cfg(test)]
    fn with_http_client(
        cfg: &S3Config,
        http: aws_smithy_runtime_api::client::http::SharedHttpClient,
    ) -> Self {
        Self::from_conf(cfg, Self::config(cfg).http_client(http).build())
    }

    fn from_conf(cfg: &S3Config, conf: aws_sdk_s3::Config) -> Self {
        S3Store {
            client: aws_sdk_s3::Client::from_conf(conf),
            bucket: cfg.bucket.clone(),
        }
    }

    fn config(cfg: &S3Config) -> aws_sdk_s3::config::Builder {
        let creds = Credentials::new(
            &cfg.access_key,
            &cfg.secret_key,
            None,
            None,
            "cirrus-static",
        );
        let mut b = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(cfg.region.clone()))
            .credentials_provider(creds)
            .force_path_style(cfg.force_path_style);
        if let Some(ep) = &cfg.endpoint {
            b = b.endpoint_url(ep);
        }
        b
    }

    /// Creates the bucket if it doesn't exist (tests and local MinIO).
    pub async fn ensure_bucket(&self) -> Result<(), StoreError> {
        match self
            .client
            .create_bucket()
            .bucket(&self.bucket)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if status(&e) == Some(409) => Ok(()), // already exists / owned by you
            Err(e) => Err(map_err(e, Kind::Write)),
        }
    }

    async fn put_now(
        &self,
        key: &str,
        data: Bytes,
        mode: PutMode,
    ) -> Result<PutResult, StoreError> {
        validate_key(key)?;
        let mut req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(data));
        req = match &mode {
            PutMode::Overwrite => req,
            PutMode::Create => req.if_none_match("*"),
            PutMode::IfMatch(e) => req.if_match(e.as_str()),
        };
        let out = req.send().await.map_err(|e| map_err(e, Kind::Write))?;
        Ok(PutResult {
            etag: etag(out.e_tag())?,
        })
    }

    async fn head_now(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        validate_key(key)?;
        let out = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| map_err(e, Kind::Read))?;
        Ok(ObjectMeta {
            key: key.to_owned(),
            size: len_of(out.content_length()),
            etag: etag(out.e_tag())?,
            last_modified: to_ts(out.last_modified()),
        })
    }

    async fn get_now(&self, key: &str) -> Result<GetResult, StoreError> {
        validate_key(key)?;
        let out = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| map_err(e, Kind::Read))?;
        let meta = ObjectMeta {
            key: key.to_owned(),
            size: len_of(out.content_length()),
            etag: etag(out.e_tag())?,
            last_modified: to_ts(out.last_modified()),
        };
        let data = out
            .body
            .collect()
            .await
            .map_err(|e| StoreError::Unavailable(format!("body: {e}")))?
            .into_bytes();
        Ok(GetResult { data, meta })
    }

    /// Ranged GET; returns `(body, total size)`. 416 → `Ok(None)`.
    async fn ranged(
        &self,
        key: &str,
        range: String,
    ) -> Result<Option<(Bytes, Option<u64>)>, StoreError> {
        let r = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(range)
            .send()
            .await;
        let out = match r {
            Ok(out) => out,
            Err(e) if status(&e) == Some(416) => return Ok(None),
            Err(e) => return Err(map_err(e, Kind::Read)),
        };
        let total = total_from_content_range(out.content_range())
            .or_else(|| out.content_length().map(|l| l.max(0) as u64));
        let body = out
            .body
            .collect()
            .await
            .map_err(|e| StoreError::Unavailable(format!("body: {e}")))?
            .into_bytes();
        Ok(Some((body, total)))
    }

    async fn get_range_now(&self, key: &str, offset: u64, len: u64) -> Result<Bytes, StoreError> {
        validate_key(key)?;
        let oob = |size| StoreError::OutOfRange { offset, len, size };
        // len == 0 must be tested on its own: `offset + 0 - 1` only underflows
        // at offset 0, and elsewhere it would send `bytes=10-9`, an invalid
        // range. MinIO answers that with 416 (observed; RFC 9110 §14.2 lets a
        // server ignore it and send the whole object instead). Either way it is
        // not an empty body. HTTP can't express an empty range: use HEAD.
        if len == 0 {
            let size = self.head_now(key).await?.size;
            return if offset <= size {
                Ok(Bytes::new())
            } else {
                Err(oob(size))
            };
        }
        let Some(last) = offset.checked_add(len - 1) else {
            // Range end overflows u64: necessarily past the end.
            return Err(oob(self.head_now(key).await?.size));
        };
        match self.ranged(key, format!("bytes={offset}-{last}")).await? {
            Some((body, _)) if body.len() as u64 == len => Ok(body),
            Some((_, total)) => Err(oob(total.unwrap_or(0))), // short read past the end
            None => Err(oob(self.head_now(key).await?.size)),
        }
    }

    async fn get_suffix_now(&self, key: &str, len: u64) -> Result<Tail, StoreError> {
        validate_key(key)?;
        if len == 0 {
            let size = self.head_now(key).await?.size;
            return Ok(Tail {
                bytes: Bytes::new(),
                object_size: size,
            });
        }
        match self.ranged(key, format!("bytes=-{len}")).await? {
            Some((bytes, total)) => {
                let object_size = total.unwrap_or(bytes.len() as u64);
                Ok(Tail { bytes, object_size })
            }
            // 416: S3 rejects a suffix range on an empty object. Confirm it is
            // empty, then answer with the contract's empty tail.
            None => {
                let size = self.head_now(key).await?.size;
                if size == 0 {
                    Ok(Tail {
                        bytes: Bytes::new(),
                        object_size: 0,
                    })
                } else {
                    Err(StoreError::Other(format!(
                        "416 on a suffix read of a {size}-byte object"
                    )))
                }
            }
        }
    }

    async fn list_now(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix);
            if let Some(s) = start_after {
                req = req.start_after(s);
            }
            if let Some(t) = &token {
                req = req.continuation_token(t);
            }
            let page = req.send().await.map_err(|e| map_err(e, Kind::Read))?;
            for o in page.contents() {
                let Some(key) = o.key() else { continue };
                out.push(ObjectMeta {
                    key: key.to_owned(),
                    size: len_of(o.size()),
                    etag: etag(o.e_tag())?,
                    last_modified: to_ts(o.last_modified()),
                });
            }
            match page.next_continuation_token() {
                Some(t) if page.is_truncated() == Some(true) => token = Some(t.to_owned()),
                _ => break,
            }
        }
        // S3 lists in UTF-8 binary order already; sort defensively (contract).
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    async fn delete_now(&self, key: &str) -> Result<(), StoreError> {
        validate_key(key)?;
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| map_err(e, Kind::Write))
    }
}

impl ObjectStore for S3Store {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        Box::pin(self.put_now(key, data, mode))
    }
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        Box::pin(self.get_now(key))
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        Box::pin(self.get_range_now(key, offset, len))
    }
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        Box::pin(self.get_suffix_now(key, len))
    }
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        Box::pin(self.head_now(key))
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        Box::pin(self.list_now(prefix, start_after))
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.delete_now(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, OnceLock};

    fn runtime() -> &'static tokio::runtime::Runtime {
        static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
        RT.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("tokio runtime")
        })
    }

    pub(crate) fn rt_block_on<F: Future>(f: F) -> F::Output {
        runtime().block_on(f)
    }

    /// The live store under test. **Fails** (never skips) without
    /// `CIRRUS_TEST_S3_ENDPOINT`: the cases using it are `#[ignore]`d, so they
    /// only run when asked for, and a run that asked for them but has no
    /// endpoint must not pass. Optional: `CIRRUS_TEST_S3_BUCKET` (default
    /// `cirrus-test`), `CIRRUS_TEST_S3_ACCESS_KEY` / `_SECRET_KEY` (default
    /// MinIO's `minioadmin`), `CIRRUS_TEST_S3_REGION` (default `us-east-1`).
    pub(crate) fn configured() -> Arc<S3Store> {
        let endpoint = std::env::var("CIRRUS_TEST_S3_ENDPOINT").expect(
            "CIRRUS_TEST_S3_ENDPOINT is not set: start scripts/s3-test-server.sh and \
             export CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 (CLAUDE.md §8)",
        );
        let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_owned());
        let cfg = S3Config {
            endpoint: Some(endpoint),
            region: env("CIRRUS_TEST_S3_REGION", "us-east-1"),
            bucket: env("CIRRUS_TEST_S3_BUCKET", "cirrus-test"),
            access_key: env("CIRRUS_TEST_S3_ACCESS_KEY", "minioadmin"),
            secret_key: env("CIRRUS_TEST_S3_SECRET_KEY", "minioadmin"),
            force_path_style: true,
        };
        let s = Arc::new(S3Store::new(&cfg));
        rt_block_on(s.ensure_bucket()).expect("bucket");
        s
    }

    static RUN: AtomicU64 = AtomicU64::new(0);

    mod contract {
        fn make() -> (std::sync::Arc<super::S3Store>, String) {
            let s = super::configured();
            // A fresh prefix per case so cases sharing one bucket don't collide.
            let n = super::RUN.fetch_add(1, super::Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            (s, format!("contract-{}-{nanos}-{n}/", std::process::id()))
        }
        crate::object_store_contract_tests!(
            #[ignore = "live S3/MinIO: set CIRRUS_TEST_S3_ENDPOINT and run with --run-ignored only (CLAUDE.md §8)"]
            make = make,
            block_on = super::rt_block_on,
        );
    }

    /// What the mock saw: method, `If-None-Match`, `If-Match`.
    type Seen = Arc<std::sync::Mutex<Vec<(String, Option<String>, Option<String>)>>>;

    /// An `S3Store` whose every request gets HTTP `code` with an S3 error
    /// body `err`, recording each request it receives.
    fn mocked(code: u16, err: &'static str) -> (S3Store, Seen) {
        let seen: Seen = Arc::default();
        let log = Arc::clone(&seen);
        let http = aws_smithy_http_client::test_util::infallible_client_fn(move |req| {
            let h = |n: &str| {
                req.headers()
                    .get(n)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned)
            };
            log.lock().expect("mock log").push((
                req.method().to_string(),
                h("if-none-match"),
                h("if-match"),
            ));
            http::Response::builder()
                .status(code)
                .header("content-type", "application/xml")
                .body(format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <Error><Code>{err}</Code><Message>mock</Message></Error>"
                ))
                .expect("mock response")
        });
        let cfg = S3Config {
            endpoint: Some("http://mock.invalid".into()),
            region: "us-east-1".into(),
            bucket: "b".into(),
            access_key: "k".into(),
            secret_key: "s".into(),
            force_path_style: true,
        };
        (S3Store::with_http_client(&cfg, http), seen)
    }

    /// AWS S3 answers a conditional write that races another with 409
    /// `ConditionalRequestConflict`; MinIO never does (design.md §3.1, Q3),
    /// so only a mock reaches this branch. 409 means "not applied, retry":
    /// it must be `Conflict`, never `Ambiguous` or `PreconditionFailed`, and
    /// the request must carry its condition header.
    #[test]
    fn http_409_on_conditional_put_is_conflict_not_applied() {
        let (store, seen) = mocked(409, "ConditionalRequestConflict");
        let etag = ETag::new("\"0123456789abcdef0123456789abcdef\"");
        for mode in [PutMode::Create, PutMode::IfMatch(etag)] {
            assert_eq!(
                rt_block_on(store.put("k", Bytes::from_static(b"v"), mode)),
                Err(StoreError::Conflict)
            );
        }
        let seen = seen.lock().expect("mock log").clone();
        assert_eq!(
            seen,
            vec![
                ("PUT".into(), Some("*".into()), None),
                (
                    "PUT".into(),
                    None,
                    Some("\"0123456789abcdef0123456789abcdef\"".into())
                ),
            ],
            "one request per put (the SDK doesn't retry 409), each with its condition"
        );
    }

    /// The neighbouring status codes of the write path, through the same mock,
    /// so a mis-ordered match arm in `map_err` can't hide behind 409's test.
    #[test]
    fn conditional_put_status_translation() {
        let etag = || PutMode::IfMatch(ETag::new("\"e\""));
        for (code, err, mode, want) in [
            (
                412,
                "PreconditionFailed",
                PutMode::Create,
                StoreError::PreconditionFailed,
            ),
            (
                412,
                "PreconditionFailed",
                etag(),
                StoreError::PreconditionFailed,
            ),
            (404, "NoSuchKey", etag(), StoreError::NotFound),
        ] {
            let (store, _) = mocked(code, err);
            assert_eq!(
                rt_block_on(store.put("k", Bytes::from_static(b"v"), mode)),
                Err(want),
                "HTTP {code}"
            );
        }
    }

    #[test]
    fn content_range_parsing() {
        assert_eq!(total_from_content_range(Some("bytes 0-9/10")), Some(10));
        assert_eq!(total_from_content_range(Some("bytes 6-9/10")), Some(10));
        // Observed from MinIO RELEASE.2025-10-15 for `bytes=-8` on an empty
        // object: a 206 with this malformed header. Only the total is used.
        assert_eq!(total_from_content_range(Some("bytes 0--1/0")), Some(0));
        assert_eq!(total_from_content_range(Some("garbage")), None);
        assert_eq!(total_from_content_range(None), None);
    }
}
