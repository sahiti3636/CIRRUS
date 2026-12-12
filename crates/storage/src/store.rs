use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use cirrus_runtime::{BoxFuture, Tail, Timestamp};

use crate::StoreError;

/// Opaque entity tag. Compare only for equality.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ETag(String);

impl ETag {
    pub fn new(s: impl Into<String>) -> Self {
        ETag(s.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ETag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// How a PUT treats an existing object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutMode {
    /// Unconditional write.
    Overwrite,
    /// `If-None-Match: *`: create only. Fails with `PreconditionFailed` if the
    /// key exists. Used for WAL objects and manifest versions (CLAUDE.md §4.4).
    Create,
    /// `If-Match: <etag>`: replace only if the current etag matches. Fails with
    /// `PreconditionFailed` on mismatch and `NotFound` if the key is absent.
    IfMatch(ETag),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub size: u64,
    pub etag: ETag,
    /// Set by the **store's** clock, whole seconds (docs/design.md §3).
    pub last_modified: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutResult {
    pub etag: ETag,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetResult {
    pub data: Bytes,
    pub meta: ObjectMeta,
}

/// The object store. Contract: `docs/design.md` §3.
pub trait ObjectStore: Send + Sync {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>>;

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>>;

    /// Exactly `len` bytes at `offset`, or `OutOfRange`. `len == 0` with
    /// `offset <= size` returns empty bytes. (S3 cannot express an empty
    /// range and returns a short body for ranges past the end; the S3 adapter
    /// must enforce this contract itself.)
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>>;

    /// The last `min(len, size)` bytes and the object size, in one request
    /// (`Range: bytes=-len`). An empty object yields empty bytes and size 0
    /// (S3 answers 416 there; the adapter must map it).
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>>;

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>>;

    /// Every object whose key starts with `prefix` and is `> start_after`, in
    /// bytewise key order. Implementations paginate internally.
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>>;

    /// Idempotent: deleting a missing key succeeds.
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>>;
}

impl<T: ObjectStore + ?Sized> ObjectStore for Arc<T> {
    fn put<'a>(
        &'a self,
        key: &'a str,
        data: Bytes,
        mode: PutMode,
    ) -> BoxFuture<'a, Result<PutResult, StoreError>> {
        (**self).put(key, data, mode)
    }
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<GetResult, StoreError>> {
        (**self).get(key)
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        (**self).get_range(key, offset, len)
    }
    fn get_suffix<'a>(&'a self, key: &'a str, len: u64) -> BoxFuture<'a, Result<Tail, StoreError>> {
        (**self).get_suffix(key, len)
    }
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectMeta, StoreError>> {
        (**self).head(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<ObjectMeta>, StoreError>> {
        (**self).list(prefix, start_after)
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        (**self).delete(key)
    }
}

/// S3's limit on key length, in bytes.
pub const MAX_KEY_LEN: usize = 1024;

/// Keys must be non-empty and at most [`MAX_KEY_LEN`] bytes (S3's limits).
pub fn validate_key(key: &str) -> Result<(), StoreError> {
    if key.is_empty() {
        return Err(StoreError::InvalidKey("empty"));
    }
    if key.len() > MAX_KEY_LEN {
        return Err(StoreError::InvalidKey("longer than 1024 bytes"));
    }
    Ok(())
}
