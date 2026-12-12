//! On-disk cache entry (docs/format.md §Disk cache entry):
//!
//! ```text
//! magic "CBLK" (4) | version u8 = 1 | sst_id u128 LE | offset u64 LE
//! | len u64 LE | data (len) | crc32c u32 LE over every preceding byte
//! ```
//!
//! The header repeats the key, so a file read under the wrong name (a
//! misdirected write, a renamed file) is rejected, and the length is checked
//! against the file size, so a torn (truncated) entry is rejected even if its
//! prefix happens to checksum.

use bytes::{BufMut, Bytes, BytesMut};

use crate::BlockKey;

const MAGIC: [u8; 4] = *b"CBLK";
const VERSION: u8 = 1;
const HEADER_LEN: usize = 4 + 1 + 16 + 8 + 8;
/// Bytes an entry adds on top of the block itself.
pub const ENTRY_OVERHEAD: u64 = HEADER_LEN as u64 + 4;

pub(crate) fn encode(key: BlockKey, data: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(HEADER_LEN + data.len() + 4);
    b.put_slice(&MAGIC);
    b.put_u8(VERSION);
    b.put_u128_le(key.sst);
    b.put_u64_le(key.offset);
    b.put_u64_le(data.len() as u64);
    b.put_slice(data);
    let crc = crc32c::crc32c(&b);
    b.put_u32_le(crc);
    b.freeze()
}

/// The block stored in `raw`, if `raw` is an intact entry for `key`.
pub(crate) fn decode(key: BlockKey, raw: &Bytes) -> Result<Bytes, &'static str> {
    if raw.len() < HEADER_LEN + 4 {
        return Err("shorter than an entry header");
    }
    let (body, crc) = raw.split_at(raw.len() - 4);
    let crc = u32::from_le_bytes(crc.try_into().map_err(|_| "crc field")?);
    if crc32c::crc32c(body) != crc {
        return Err("checksum mismatch");
    }
    if body[..4] != MAGIC {
        return Err("bad magic");
    }
    if body[4] != VERSION {
        return Err("unknown version");
    }
    let field = |at: usize, n: usize| &body[at..at + n];
    let sst = u128::from_le_bytes(field(5, 16).try_into().map_err(|_| "sst field")?);
    let offset = u64::from_le_bytes(field(21, 8).try_into().map_err(|_| "offset field")?);
    let len = u64::from_le_bytes(field(29, 8).try_into().map_err(|_| "len field")?);
    if (BlockKey { sst, offset }) != key {
        return Err("entry is for a different block");
    }
    if len != (body.len() - HEADER_LEN) as u64 {
        return Err("length does not match the file size");
    }
    Ok(raw.slice(HEADER_LEN..body.len()))
}

pub(crate) fn file_name(key: BlockKey) -> String {
    format!("{:032x}-{:016x}.blk", key.sst, key.offset)
}

/// Inverse of [`file_name`]; `None` for files the cache didn't create.
pub(crate) fn parse_name(name: &str) -> Option<BlockKey> {
    let stem = name.strip_suffix(".blk")?;
    let (sst, offset) = stem.split_once('-')?;
    if sst.len() != 32 || offset.len() != 16 {
        return None;
    }
    Some(BlockKey {
        sst: u128::from_str_radix(sst, 16).ok()?,
        offset: u64::from_str_radix(offset, 16).ok()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const K: BlockKey = BlockKey {
        sst: 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210,
        offset: 4096,
    };

    #[test]
    fn roundtrip_and_overhead() {
        let e = encode(K, b"block");
        assert_eq!(e.len() as u64, 5 + ENTRY_OVERHEAD);
        assert_eq!(decode(K, &e), Ok(Bytes::from_static(b"block")));
        assert_eq!(decode(K, &encode(K, b"")), Ok(Bytes::new()));
    }

    #[test]
    fn rejects_wrong_key_truncation_and_garbage() {
        let e = encode(K, b"block");
        let other = BlockKey { offset: 0, ..K };
        assert_eq!(decode(other, &e), Err("entry is for a different block"));
        for cut in 0..e.len() {
            assert!(decode(K, &e.slice(..cut)).is_err(), "torn at {cut}");
        }
        assert!(decode(K, &Bytes::from_static(&[0; 64])).is_err());
    }

    #[test]
    fn names_roundtrip_and_foreign_names_are_ignored() {
        assert_eq!(parse_name(&file_name(K)), Some(K));
        assert_eq!(file_name(K).len(), 32 + 1 + 16 + 4);
        // Exactly one field the wrong length (each must be rejected alone).
        let offset_short = format!("{:032x}-{:015x}.blk", K.sst, K.offset);
        let sst_short = format!("{:031x}-{:016x}.blk", K.sst >> 4, K.offset);
        for n in [
            "x.blk",
            "abc-def.blk",
            "lost+found",
            &file_name(K).replace(".blk", ".tmp"),
            &offset_short,
            &sst_short,
        ] {
            assert_eq!(parse_name(n), None, "{n}");
        }
    }

    /// Inputs no longer than a header, even with a valid crc, are rejected
    /// (and never sliced out of bounds).
    #[test]
    fn short_inputs_with_a_valid_crc_are_rejected() {
        for n in 4..(HEADER_LEN + 4) {
            let mut v: Vec<u8> = b"CBLK\x01"
                .iter()
                .copied()
                .chain(std::iter::repeat(0))
                .take(n - 4)
                .collect();
            let crc = crc32c::crc32c(&v);
            v.extend_from_slice(&crc.to_le_bytes());
            assert!(decode(K, &Bytes::from(v)).is_err(), "len {n}");
        }
    }

    /// An entry written by another format version, even an intact one, is
    /// rejected; the cache then treats it as a miss (docs/format.md).
    #[test]
    fn other_versions_are_rejected_even_with_a_valid_crc() {
        for version in [0u8, 2, 0xff] {
            let mut v = encode(K, b"block").to_vec();
            v.truncate(v.len() - 4);
            v[4] = version;
            let crc = crc32c::crc32c(&v);
            v.extend_from_slice(&crc.to_le_bytes());
            assert_eq!(
                decode(K, &Bytes::from(v)),
                Err("unknown version"),
                "{version}"
            );
        }
    }

    proptest! {
        /// Every single-bit flip anywhere in an entry is detected.
        #[test]
        fn any_bit_flip_is_detected(data in proptest::collection::vec(any::<u8>(), 0..200),
                                    bit in any::<prop::sample::Index>()) {
            let e = encode(K, &data);
            let mut v = e.to_vec();
            let i = bit.index(v.len() * 8);
            v[i / 8] ^= 1 << (i % 8);
            prop_assert!(decode(K, &Bytes::from(v)).is_err());
        }
    }
}
