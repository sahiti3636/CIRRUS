/// Object-store errors. Each variant states whether the request was applied;
/// see the table in `docs/design.md` §3.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// The key does not exist (GET/HEAD/range, or `PutMode::IfMatch` on a
    /// missing key). Not applied.
    #[error("object not found")]
    NotFound,
    /// A conditional PUT's condition was false (412). Not applied.
    #[error("precondition failed")]
    PreconditionFailed,
    /// A concurrent conditional request on the same key was in progress
    /// (S3 409 `ConditionalRequestConflict`). Not applied; retry.
    #[error("conditional request conflict")]
    Conflict,
    /// Throttled / unavailable (S3 503 `SlowDown`). Not applied; retry.
    #[error("store unavailable: {0}")]
    Unavailable(String),
    /// No usable response (timeout, connection reset, 5xx other than 503).
    /// **The request may or may not have been applied.** Callers must resolve
    /// this before treating a write as failed (CLAUDE.md §4.4).
    #[error("outcome unknown: {0}")]
    Ambiguous(String),
    /// The requested byte range extends past the end of the object.
    #[error("range {offset}+{len} is out of bounds for an object of {size} bytes")]
    OutOfRange { offset: u64, len: u64, size: u64 },
    #[error("invalid object key: {0}")]
    InvalidKey(&'static str),
    #[error("store error: {0}")]
    Other(String),
}

impl StoreError {
    /// True if the request may have been applied despite the error.
    pub fn outcome_unknown(&self) -> bool {
        matches!(self, StoreError::Ambiguous(_))
    }

    /// True if retrying the same request can succeed. Retrying after
    /// [`StoreError::Ambiguous`] is only safe if the retry is idempotent or
    /// the caller handles "my earlier attempt already succeeded".
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            StoreError::Conflict | StoreError::Unavailable(_) | StoreError::Ambiguous(_)
        )
    }
}
