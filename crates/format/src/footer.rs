//! Fixed-size SST footer, the last [`FOOTER_LEN`] bytes of every SST.
//! Layout in `docs/format.md` §Footer.

use crate::{BlockHandle, FormatError, read_u32_le, read_u64_le};

/// Current on-"disk" format version. Bump on any byte-layout change
/// (CLAUDE.md §7.2) and update `docs/format.md`.
pub const FORMAT_VERSION: u32 = 1;

/// `b"CIRRUSST"` read as a little-endian u64.
pub const SST_MAGIC: u64 = u64::from_le_bytes(*b"CIRRUSST");

pub const FOOTER_LEN: usize = 48;

/// Bytes covered by the footer checksum: the four handle fields + version.
const CHECKSUMMED_LEN: usize = 36;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Footer {
    pub index: BlockHandle,
    pub filter: BlockHandle,
    pub format_version: u32,
}

impl Footer {
    pub fn new(index: BlockHandle, filter: BlockHandle) -> Self {
        Footer {
            index,
            filter,
            format_version: FORMAT_VERSION,
        }
    }

    pub fn encode(&self) -> [u8; FOOTER_LEN] {
        let mut out = [0u8; FOOTER_LEN];
        let fields = [
            self.index.offset,
            self.index.len,
            self.filter.offset,
            self.filter.len,
        ];
        for (chunk, v) in out.chunks_exact_mut(8).zip(fields) {
            chunk.copy_from_slice(&v.to_le_bytes());
        }
        out[32..36].copy_from_slice(&self.format_version.to_le_bytes());
        let crc = crc32c::crc32c(&out[..CHECKSUMMED_LEN]);
        out[36..40].copy_from_slice(&crc.to_le_bytes());
        out[40..48].copy_from_slice(&SST_MAGIC.to_le_bytes());
        out
    }

    /// Checks, in order: length, magic, checksum, version.
    pub fn decode(b: &[u8]) -> Result<Self, FormatError> {
        const WHAT: &str = "footer";
        if b.len() != FOOTER_LEN {
            return Err(FormatError::corrupt(WHAT, "wrong length"));
        }
        let field = |off: usize| -> Result<u64, FormatError> {
            b.get(off..)
                .and_then(read_u64_le)
                .ok_or(FormatError::corrupt(WHAT, "truncated"))
        };
        let magic = field(40)?;
        if magic != SST_MAGIC {
            return Err(FormatError::BadMagic(magic));
        }
        let stored = b
            .get(36..)
            .and_then(read_u32_le)
            .ok_or(FormatError::corrupt(WHAT, "truncated"))?;
        let computed = crc32c::crc32c(b.get(..CHECKSUMMED_LEN).unwrap_or(&[]));
        if stored != computed {
            return Err(FormatError::Checksum {
                what: WHAT,
                expected: stored,
                actual: computed,
            });
        }
        let format_version = b
            .get(32..)
            .and_then(read_u32_le)
            .ok_or(FormatError::corrupt(WHAT, "truncated"))?;
        if format_version != FORMAT_VERSION {
            return Err(FormatError::UnsupportedVersion(format_version));
        }
        Ok(Footer {
            index: BlockHandle::new(field(0)?, field(8)?),
            filter: BlockHandle::new(field(16)?, field(24)?),
            format_version,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn roundtrip(a: u64, b: u64, c: u64, d: u64) {
            let f = Footer::new(BlockHandle::new(a, b), BlockHandle::new(c, d));
            prop_assert_eq!(Footer::decode(&f.encode()), Ok(f));
        }

        #[test]
        fn any_single_bit_flip_is_detected(a: u64, b: u64, bit in 0usize..FOOTER_LEN * 8) {
            let mut enc = Footer::new(BlockHandle::new(a, b), BlockHandle::new(b, a)).encode();
            enc[bit / 8] ^= 1 << (bit % 8);
            prop_assert!(Footer::decode(&enc).is_err());
        }
    }

    #[test]
    fn magic_matches_docs() {
        assert_eq!(SST_MAGIC, 0x5453_5355_5252_4943);
    }

    #[test]
    fn rejects_other_versions() {
        let mut f = Footer::new(BlockHandle::default(), BlockHandle::default());
        f.format_version = 2;
        assert_eq!(
            Footer::decode(&f.encode()),
            Err(FormatError::UnsupportedVersion(2))
        );
    }
}
