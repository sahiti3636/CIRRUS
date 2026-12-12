use bytes::Bytes;
use cirrus_runtime::{BoxFuture, ReadAt, ReadError, Tail};

use crate::{ObjectStore, StoreError};

/// One object viewed as a [`ReadAt`], so `cirrus-format` can read SSTs from
/// any [`ObjectStore`] without depending on this crate (CLAUDE.md §3).
#[derive(Debug, Clone)]
pub struct ObjectReader<S> {
    store: S,
    key: String,
}

impl<S: ObjectStore> ObjectReader<S> {
    pub fn new(store: S, key: impl Into<String>) -> Self {
        ObjectReader {
            store,
            key: key.into(),
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

fn to_read_error(e: StoreError) -> ReadError {
    match e {
        StoreError::NotFound => ReadError::NotFound,
        StoreError::OutOfRange { offset, len, size } => ReadError::OutOfRange { offset, len, size },
        e @ (StoreError::Conflict | StoreError::Unavailable(_) | StoreError::Ambiguous(_)) => {
            ReadError::Transient(e.to_string())
        }
        e @ (StoreError::PreconditionFailed | StoreError::InvalidKey(_) | StoreError::Other(_)) => {
            ReadError::Other(e.to_string())
        }
    }
}

impl<S: ObjectStore> ReadAt for ObjectReader<S> {
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
        Box::pin(async move {
            self.store
                .get_range(&self.key, offset, len)
                .await
                .map_err(to_read_error)
        })
    }

    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
        Box::pin(async move {
            self.store
                .get_suffix(&self.key, len)
                .await
                .map_err(to_read_error)
        })
    }
}
