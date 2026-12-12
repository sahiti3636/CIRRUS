//! Retry and conditional-create machinery shared by the WAL and the manifest.

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use cirrus_format::WriteToken;
use cirrus_format::object::{HEADER_LEN, ObjectKind, decode_header};
use cirrus_runtime::Sleep;
use cirrus_storage::{ObjectStore, PutMode, StoreError};

use crate::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts per request on retryable errors before giving up for now.
    pub max_attempts: u32,
    /// Backoff before the first retry; doubles per attempt.
    pub backoff: Duration,
}

/// Result of a create-only PUT once ambiguity is resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Claim {
    /// The object at the key is the one we wrote (possibly by an earlier,
    /// ambiguous attempt).
    Ours,
    /// Someone else's object is there.
    Theirs,
}

pub(crate) struct Io<'a> {
    pub store: &'a dyn ObjectStore,
    sleep: &'a dyn Sleep,
    policy: RetryPolicy,
}

impl<'a> Io<'a> {
    pub fn new(store: &'a dyn ObjectStore, sleep: &'a dyn Sleep, policy: RetryPolicy) -> Self {
        Io {
            store,
            sleep,
            policy,
        }
    }

    async fn backoff(&self, attempt: u32) {
        let d = self.policy.backoff.saturating_mul(1u32 << attempt.min(16));
        self.sleep.sleep(d).await;
    }

    /// Retries `f` on retryable errors, up to `max_attempts`.
    pub async fn retry<T, F, Fut>(&self, mut f: F) -> Result<T, StoreError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, StoreError>>,
    {
        let mut attempt = 0;
        loop {
            match f().await {
                Err(e) if e.is_retryable() && attempt + 1 < self.policy.max_attempts.max(1) => {
                    self.backoff(attempt).await;
                    attempt += 1;
                }
                r => return r,
            }
        }
    }

    /// Creates `key` (`If-None-Match: *`), resolving ambiguity by write token
    /// (CLAUDE.md §4.4, docs/design.md §4.1 I3). Transient failures that
    /// exhaust retries return `Err`; the caller decides whether to resend the
    /// *same* bytes later.
    pub async fn create(
        &self,
        key: &str,
        bytes: &Bytes,
        token: WriteToken,
        kind: ObjectKind,
    ) -> Result<Claim, Error> {
        let r = self
            .retry(|| self.store.put(key, bytes.clone(), PutMode::Create))
            .await;
        match r {
            Ok(_) => Ok(Claim::Ours),
            Err(StoreError::PreconditionFailed) => self.whose(key, token, kind).await,
            Err(e) => Err(e.into()),
        }
    }

    /// Reads the existing object's header and compares tokens.
    async fn whose(&self, key: &str, token: WriteToken, kind: ObjectKind) -> Result<Claim, Error> {
        let head = self
            .retry(|| self.store.get_range(key, 0, HEADER_LEN as u64))
            .await;
        match head {
            Ok(h) => match decode_header(&h, kind) {
                Ok(d) if d.header.token() == token => Ok(Claim::Ours),
                // Someone else's object, or bytes we'd never write: not ours.
                _ => Ok(Claim::Theirs),
            },
            // Shorter than a header: not something we wrote.
            Err(StoreError::OutOfRange { .. }) => Ok(Claim::Theirs),
            // Gone between our PUT and this read. We can't prove it was ours,
            // and stopping is always safe (docs/design.md §4.1 I3).
            Err(StoreError::NotFound) => Ok(Claim::Theirs),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use cirrus_runtime::{BoxFuture, ManualClock, SeededRng, block_on};
    use cirrus_storage::{Fault, Op, SimObjectStore};

    #[derive(Default)]
    struct RecordingSleep(Mutex<Vec<Duration>>);
    impl Sleep for RecordingSleep {
        fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
            self.0.lock().expect("lock").push(d);
            Box::pin(std::future::ready(()))
        }
    }

    #[test]
    fn retry_backs_off_exponentially_then_gives_up() {
        let store = SimObjectStore::new(
            Arc::new(ManualClock::default()),
            Arc::new(SeededRng::new(1)),
        );
        for _ in 0..10 {
            store.inject(Op::Put, "k", Fault::Unavailable);
        }
        let sleep = RecordingSleep::default();
        let policy = RetryPolicy {
            max_attempts: 4,
            backoff: Duration::from_millis(10),
        };
        let io = Io::new(&store, &sleep, policy);
        let r = block_on(io.retry(|| store.put("k", Bytes::from_static(b"v"), PutMode::Create)));
        assert!(matches!(r, Err(StoreError::Unavailable(_))));
        let ms: Vec<u128> = sleep
            .0
            .lock()
            .expect("lock")
            .iter()
            .map(Duration::as_millis)
            .collect();
        assert_eq!(ms, [10, 20, 40], "3 backoffs between 4 attempts, doubling");
        assert_eq!(store.stats().put, 4);
    }

    #[test]
    fn non_retryable_errors_are_not_retried() {
        let store = SimObjectStore::new(
            Arc::new(ManualClock::default()),
            Arc::new(SeededRng::new(1)),
        );
        let sleep = RecordingSleep::default();
        let io = Io::new(
            &store,
            &sleep,
            RetryPolicy {
                max_attempts: 5,
                backoff: Duration::from_millis(1),
            },
        );
        let r = block_on(io.retry(|| store.get("missing")));
        assert_eq!(r.map(|_| ()), Err(StoreError::NotFound));
        assert!(sleep.0.lock().expect("lock").is_empty());
        assert_eq!(store.stats().get, 1);
    }
}
