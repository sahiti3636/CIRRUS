//! On-"disk" byte formats. No I/O and no `ObjectStore`: readers take a
//! [`cirrus_runtime::ReadAt`] (CLAUDE.md §3). The byte layouts are specified
//! in `docs/format.md`; keep the two in sync and bump [`FORMAT_VERSION`] on
//! any change (CLAUDE.md §7.2).
//!
//! Every decoder in this crate must return an error, never panic, on
//! arbitrary input. The proptests check this.

pub mod block;
pub mod bloom;
mod error;
pub mod footer;
pub mod handle;
pub mod key;
pub mod manifest;
pub mod object;
pub mod sst;
mod varint;
pub mod wal;

pub use error::FormatError;
pub use footer::FORMAT_VERSION;
pub use handle::BlockHandle;
pub use key::{InternalKey, ValueKind};
pub use manifest::{Manifest, SortedRun, SstId, SstInfo};
pub use object::{ObjectHeader, ObjectKind, Role, WriteToken};
pub use sst::{SstIter, SstMeta, SstReader, SstReaderOptions, SstWriter, SstWriterOptions};
pub use wal::{WalRecord, decode_wal_object, encode_wal_object};

/// Appends `payload ‖ crc32c(payload)` (u32 LE) to `out`.
pub(crate) fn put_checksummed(out: &mut Vec<u8>, payload: &[u8]) {
    out.extend_from_slice(payload);
    out.extend_from_slice(&crc32c::crc32c(payload).to_le_bytes());
}

/// Splits `framed = payload ‖ crc32c(payload)` and verifies the checksum.
pub(crate) fn split_checksummed<'a>(
    framed: &'a [u8],
    what: &'static str,
) -> Result<(&'a [u8], usize), FormatError> {
    let payload_len = framed
        .len()
        .checked_sub(4)
        .ok_or(FormatError::corrupt(what, "shorter than its checksum"))?;
    let (payload, crc) = framed.split_at(payload_len);
    let expected = read_u32_le(crc).ok_or(FormatError::corrupt(what, "missing checksum"))?;
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(FormatError::Checksum {
            what,
            expected,
            actual,
        });
    }
    Ok((payload, payload_len))
}

pub(crate) fn read_u32_le(b: &[u8]) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(..4)?.try_into().ok()?))
}

pub(crate) fn read_u64_le(b: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(b.get(..8)?.try_into().ok()?))
}
