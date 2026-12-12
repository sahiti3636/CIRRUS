//! The fixed header at the start of every WAL object and manifest version
//! (docs/format.md §Object header).
//!
//! It carries `(role, epoch, write_token)`. Conditional-write retries resolve
//! "precondition failed on retry of my own write" by reading the header back
//! and comparing the token (CLAUDE.md §4.4). Etags can't do this: they are
//! content-derived, so two writers with identical bytes are indistinguishable.
//!
//! **A header cannot be built without a token**, and a [`WriteToken`] can only
//! come from [`WriteToken::generate`] (the injected `Rng`) or from decoding
//! stored bytes. One token per *logical* write: retries of the same write
//! reuse the same bytes, hence the same token.

use std::fmt;

use bytes::Bytes;
use cirrus_runtime::Rng;

use crate::{FormatError, read_u32_le, read_u64_le};

pub const HEADER_LEN: usize = 56;
const WHAT: &str = "object header";

/// A 128-bit random token identifying one logical write. Never all-zero.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WriteToken([u8; 16]);

impl WriteToken {
    /// Draws a fresh token from the injected `Rng` (deterministic in sim).
    pub fn generate(rng: &dyn Rng) -> Self {
        loop {
            let mut t = [0u8; 16];
            rng.fill_bytes(&mut t);
            if t != [0u8; 16] {
                return WriteToken(t);
            }
        }
    }
}

impl fmt::Debug for WriteToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WriteToken(")?;
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        write!(f, ")")
    }
}

/// What kind of object a header starts. Each kind has its own magic, so a
/// manifest can never be misread as a WAL object or vice versa.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ObjectKind {
    Wal,
    Manifest,
}

impl ObjectKind {
    pub const fn magic(self) -> u64 {
        match self {
            ObjectKind::Wal => u64::from_le_bytes(*b"CIRRUSWL"),
            ObjectKind::Manifest => u64::from_le_bytes(*b"CIRRUSMF"),
        }
    }

    /// The `format_version` this build writes in the header of this kind
    /// (docs/format.md §Object header). Versioned per kind, so a change to
    /// one kind's body doesn't strand the others:
    /// - WAL: 1.
    /// - Manifest: 2, which adds `last_compaction_id` (tag 10). Older
    ///   binaries reject v2 manifests: one that decoded a v2 manifest would
    ///   drop the field when re-encoding it on its next commit, moving the
    ///   compactor's "already applied" marker backwards (docs/design.md §6).
    pub const fn format_version(self) -> u32 {
        match self {
            ObjectKind::Wal => 1,
            ObjectKind::Manifest => 2,
        }
    }

    /// Oldest `format_version` still readable. A v1 manifest decodes as
    /// v2 with `last_compaction_id = 0`, which is exact: no v1 binary had a
    /// compactor.
    pub const fn min_readable_version(self) -> u32 {
        1
    }
}

/// Which process role wrote the object; `epoch` is that role's epoch
/// (`writer_epoch` or `compactor_epoch`, CLAUDE.md §4.5). WAL objects are
/// always written by the writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Role {
    Writer = 1,
    Compactor = 2,
}

impl Role {
    fn from_u8(b: u8) -> Option<Self> {
        match b {
            1 => Some(Role::Writer),
            2 => Some(Role::Compactor),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectHeader {
    kind: ObjectKind,
    role: Role,
    epoch: u64,
    token: WriteToken,
}

impl ObjectHeader {
    /// The only constructor. Requires a token; there is no `Default`.
    pub fn new(kind: ObjectKind, role: Role, epoch: u64, token: WriteToken) -> Self {
        ObjectHeader {
            kind,
            role,
            epoch,
            token,
        }
    }

    pub fn kind(&self) -> ObjectKind {
        self.kind
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn token(&self) -> WriteToken {
        self.token
    }

    /// `header ‖ body`, with the body's length and crc32c in the header.
    pub fn encode_object(&self, body: &[u8]) -> Bytes {
        let mut out = Vec::with_capacity(HEADER_LEN + body.len());
        out.extend_from_slice(&self.kind.magic().to_le_bytes());
        out.extend_from_slice(&self.kind.format_version().to_le_bytes());
        out.push(self.role as u8);
        out.extend_from_slice(&[0u8; 3]);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.token.0);
        out.extend_from_slice(&(body.len() as u64).to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(body).to_le_bytes());
        let hcrc = crc32c::crc32c(&out);
        out.extend_from_slice(&hcrc.to_le_bytes());
        out.extend_from_slice(body);
        Bytes::from(out)
    }
}

/// A decoded header plus what it says about the body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedHeader {
    pub header: ObjectHeader,
    pub body_len: u64,
    pub body_crc: u32,
}

/// Decodes and verifies just the header: enough to compare write tokens with
/// a single `get_range(key, 0, HEADER_LEN)`. Checks, in order: length, magic
/// (must be `expected`'s), header checksum, version, role, reserved bytes, token.
pub fn decode_header(b: &[u8], expected: ObjectKind) -> Result<DecodedHeader, FormatError> {
    let h = b
        .get(..HEADER_LEN)
        .ok_or(FormatError::corrupt(WHAT, "shorter than the header"))?;
    let u64_at = |o: usize| {
        h.get(o..)
            .and_then(read_u64_le)
            .ok_or(FormatError::corrupt(WHAT, "truncated"))
    };
    let u32_at = |o: usize| {
        h.get(o..)
            .and_then(read_u32_le)
            .ok_or(FormatError::corrupt(WHAT, "truncated"))
    };

    let magic = u64_at(0)?;
    if magic != expected.magic() {
        return Err(FormatError::BadMagic(magic));
    }
    let stored = u32_at(52)?;
    let computed = crc32c::crc32c(&h[..52]);
    if stored != computed {
        return Err(FormatError::Checksum {
            what: WHAT,
            expected: stored,
            actual: computed,
        });
    }
    let version = u32_at(8)?;
    if !(expected.min_readable_version()..=expected.format_version()).contains(&version) {
        return Err(FormatError::UnsupportedVersion(version));
    }
    let role = Role::from_u8(h[12]).ok_or(FormatError::corrupt(WHAT, "unknown role"))?;
    if h[13..16] != [0, 0, 0] {
        return Err(FormatError::corrupt(WHAT, "reserved bytes are not zero"));
    }
    let mut token = [0u8; 16];
    token.copy_from_slice(&h[24..40]);
    if token == [0u8; 16] {
        return Err(FormatError::corrupt(WHAT, "all-zero write token"));
    }
    Ok(DecodedHeader {
        header: ObjectHeader::new(expected, role, u64_at(16)?, WriteToken(token)),
        body_len: u64_at(40)?,
        body_crc: u32_at(48)?,
    })
}

/// Decodes a whole object: header plus checksum-verified body.
pub fn decode_object(
    b: &Bytes,
    expected: ObjectKind,
) -> Result<(ObjectHeader, Bytes), FormatError> {
    let d = decode_header(b, expected)?;
    let body = b.slice(HEADER_LEN..);
    if body.len() as u64 != d.body_len {
        return Err(FormatError::corrupt(WHAT, "body length mismatch"));
    }
    let actual = crc32c::crc32c(&body);
    if actual != d.body_crc {
        return Err(FormatError::Checksum {
            what: "object body",
            expected: d.body_crc,
            actual,
        });
    }
    Ok((d.header, body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cirrus_runtime::SeededRng;
    use proptest::prelude::*;

    fn arb_header() -> impl Strategy<Value = ObjectHeader> {
        (
            prop_oneof![Just(ObjectKind::Wal), Just(ObjectKind::Manifest)],
            prop_oneof![Just(Role::Writer), Just(Role::Compactor)],
            any::<u64>(),
            any::<u64>(),
        )
            .prop_map(|(k, r, e, seed)| {
                ObjectHeader::new(k, r, e, WriteToken::generate(&SeededRng::new(seed)))
            })
    }

    proptest! {
        #[test]
        fn roundtrip(h in arb_header(), body in proptest::collection::vec(any::<u8>(), 0..200)) {
            let obj = h.encode_object(&body);
            prop_assert_eq!(obj.len(), HEADER_LEN + body.len());
            let (got, got_body) = decode_object(&obj, h.kind()).expect("fresh object decodes");
            prop_assert_eq!(got, h);
            prop_assert_eq!(&got_body[..], &body[..]);
            // The header alone (one small ranged read) is enough for the token.
            prop_assert_eq!(decode_header(&obj[..HEADER_LEN], h.kind()).expect("header").header.token(), h.token());
        }

        #[test]
        fn any_single_bit_flip_is_detected(h in arb_header(), body in proptest::collection::vec(any::<u8>(), 0..64),
                                           bit in any::<prop::sample::Index>()) {
            let mut raw = h.encode_object(&body).to_vec();
            let i = bit.index(raw.len() * 8);
            raw[i / 8] ^= 1 << (i % 8);
            prop_assert!(decode_object(&Bytes::from(raw), h.kind()).is_err());
        }

        #[test]
        fn arbitrary_bytes_never_panic(raw in proptest::collection::vec(any::<u8>(), 0..120)) {
            let b = Bytes::from(raw);
            let _ = decode_object(&b, ObjectKind::Wal);
            let _ = decode_header(&b, ObjectKind::Manifest);
        }
    }

    #[test]
    fn write_token_debug_is_full_hex() {
        // Tokens appear in simulator traces; they must print in full.
        let t = WriteToken([0xab; 16]);
        assert_eq!(format!("{t:?}"), format!("WriteToken({})", "ab".repeat(16)));
        let t = WriteToken([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
        assert_eq!(
            format!("{t:?}"),
            "WriteToken(000102030405060708090a0b0c0d0e0f)"
        );
    }

    /// Re-stamps `raw`'s header version and fixes the header crc.
    fn with_version(raw: &[u8], version: u32) -> Vec<u8> {
        let mut raw = raw.to_vec();
        raw[8..12].copy_from_slice(&version.to_le_bytes());
        let crc = crc32c::crc32c(&raw[..52]);
        raw[52..56].copy_from_slice(&crc.to_le_bytes());
        raw
    }

    #[test]
    fn versions_are_per_kind_and_newer_ones_are_rejected() {
        let tok = WriteToken::generate(&SeededRng::new(3));
        for kind in [ObjectKind::Wal, ObjectKind::Manifest] {
            let raw = ObjectHeader::new(kind, Role::Writer, 1, tok).encode_object(b"x");
            let written = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
            assert_eq!(written, kind.format_version(), "{kind:?}");
            for v in kind.min_readable_version()..=kind.format_version() {
                let ok = Bytes::from(with_version(&raw, v));
                assert!(decode_object(&ok, kind).is_ok(), "{kind:?} v{v}");
            }
            for v in [0, kind.format_version() + 1, u32::MAX] {
                let bad = Bytes::from(with_version(&raw, v));
                assert_eq!(
                    decode_object(&bad, kind).map(|_| ()),
                    Err(FormatError::UnsupportedVersion(v)),
                    "{kind:?} v{v}"
                );
            }
        }
        assert_eq!(ObjectKind::Wal.format_version(), 1);
        assert_eq!(ObjectKind::Manifest.format_version(), 2);
    }

    #[test]
    fn kinds_cannot_be_confused() {
        let h = ObjectHeader::new(
            ObjectKind::Wal,
            Role::Writer,
            1,
            WriteToken::generate(&SeededRng::new(1)),
        );
        let obj = h.encode_object(b"x");
        assert!(matches!(
            decode_object(&obj, ObjectKind::Manifest),
            Err(FormatError::BadMagic(_))
        ));
    }

    #[test]
    fn tokens_are_distinct_and_deterministic_per_seed() {
        let a = SeededRng::new(5);
        let t1 = WriteToken::generate(&a);
        let t2 = WriteToken::generate(&a);
        assert_ne!(t1, t2, "consecutive tokens differ");
        assert_eq!(
            t1,
            WriteToken::generate(&SeededRng::new(5)),
            "same seed, same first token"
        );
    }

    #[test]
    fn identical_bodies_from_different_writes_are_distinguishable() {
        // The point of the token: same bytes, different logical writes.
        let rng = SeededRng::new(9);
        let a = ObjectHeader::new(ObjectKind::Wal, Role::Writer, 3, WriteToken::generate(&rng))
            .encode_object(b"same");
        let b = ObjectHeader::new(ObjectKind::Wal, Role::Writer, 3, WriteToken::generate(&rng))
            .encode_object(b"same");
        assert_ne!(a, b);
    }

    #[test]
    fn all_zero_token_is_rejected() {
        // Build a valid header, then zero the token and fix the header crc:
        // decode must still reject it (a zero token never comes from generate).
        let h = ObjectHeader::new(
            ObjectKind::Wal,
            Role::Writer,
            1,
            WriteToken::generate(&SeededRng::new(2)),
        );
        let mut raw = h.encode_object(b"").to_vec();
        raw[24..40].fill(0);
        let crc = crc32c::crc32c(&raw[..52]);
        raw[52..56].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_header(&raw, ObjectKind::Wal).is_err_and(|e| e.is_corruption()));
    }
}
