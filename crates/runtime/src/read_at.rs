use std::future;
use std::sync::Arc;

use bytes::Bytes;

use crate::BoxFuture;

/// Errors from a [`ReadAt`] source.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadError {
    #[error("object not found")]
    NotFound,
    #[error("range {offset}+{len} is out of bounds for an object of {size} bytes")]
    OutOfRange { offset: u64, len: u64, size: u64 },
    /// Retryable (e.g. S3 503 / throttling / timeout).
    #[error("transient read error: {0}")]
    Transient(String),
    #[error("read error: {0}")]
    Other(String),
}

/// The tail of an object, as returned by [`ReadAt::read_tail`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tail {
    /// The last `min(requested, object_size)` bytes of the object.
    pub bytes: Bytes,
    /// Total size of the object.
    pub object_size: u64,
}

/// Ranged reads from an immutable object. I/O-free trait: `cirrus-format`
/// reads SSTs through it, and `cirrus-storage` implements it for object-store
/// byte ranges (CLAUDE.md §3).
pub trait ReadAt: Send + Sync {
    /// Reads exactly `len` bytes starting at `offset`. Fails with
    /// [`ReadError::OutOfRange`] if the range extends past the end.
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>>;

    /// Reads the last `min(len, size)` bytes and reports the object size, in
    /// one request (an S3 suffix-range GET, `Range: bytes=-len`).
    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>>;
}

impl<T: ReadAt + ?Sized> ReadAt for Arc<T> {
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
        (**self).read_range(offset, len)
    }

    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
        (**self).read_tail(len)
    }
}

impl<T: ReadAt + ?Sized> ReadAt for &T {
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
        (**self).read_range(offset, len)
    }

    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
        (**self).read_tail(len)
    }
}

fn bytes_range(b: &Bytes, offset: u64, len: u64) -> Result<Bytes, ReadError> {
    let size = b.len() as u64;
    let oob = ReadError::OutOfRange { offset, len, size };
    let end = offset.checked_add(len).ok_or_else(|| oob.clone())?;
    if end > size {
        return Err(oob);
    }
    // Both bounds are <= b.len(), which is a usize, so the casts are lossless.
    Ok(b.slice(offset as usize..end as usize))
}

fn bytes_tail(b: &Bytes, len: u64) -> Tail {
    let size = b.len() as u64;
    let start = size.saturating_sub(len);
    Tail {
        bytes: b.slice(start as usize..),
        object_size: size,
    }
}

/// An in-memory object. Zero-copy: returned ranges share the buffer.
impl ReadAt for Bytes {
    fn read_range(&self, offset: u64, len: u64) -> BoxFuture<'_, Result<Bytes, ReadError>> {
        Box::pin(future::ready(bytes_range(self, offset, len)))
    }

    fn read_tail(&self, len: u64) -> BoxFuture<'_, Result<Tail, ReadError>> {
        Box::pin(future::ready(Ok(bytes_tail(self, len))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_on;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn in_memory_range(data in proptest::collection::vec(any::<u8>(), 0..64),
                           offset in 0u64..80, len in 0u64..80) {
            let b = Bytes::from(data.clone());
            let got = block_on(b.read_range(offset, len));
            let end = offset + len;
            if end as usize <= data.len() {
                prop_assert_eq!(got, Ok(Bytes::from(data[offset as usize..end as usize].to_vec())));
            } else {
                let is_oob = matches!(got, Err(ReadError::OutOfRange { .. }));
                prop_assert!(is_oob);
            }
        }

        #[test]
        fn in_memory_tail(data in proptest::collection::vec(any::<u8>(), 0..64), len in 0u64..80) {
            let b = Bytes::from(data.clone());
            let tail = block_on(b.read_tail(len)).expect("in-memory tail never fails");
            let start = data.len().saturating_sub(len as usize);
            prop_assert_eq!(tail.object_size, data.len() as u64);
            prop_assert_eq!(&tail.bytes[..], &data[start..]);
        }
    }

    #[test]
    fn overflowing_range_is_out_of_range() {
        let b = Bytes::from_static(b"abc");
        assert!(matches!(
            block_on(b.read_range(u64::MAX, 2)),
            Err(ReadError::OutOfRange { .. })
        ));
    }
}
