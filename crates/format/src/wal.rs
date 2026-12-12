//! WAL objects (CLAUDE.md §4.3): an object header (role = writer) followed by
//! a body of records. Layout in docs/format.md §WAL object. A fencing object
//! (CLAUDE.md §4.4) is a WAL object with zero records.

use bytes::Bytes;

use crate::object::{ObjectHeader, ObjectKind, Role, decode_object};
use crate::{FormatError, InternalKey, ValueKind, WriteToken, read_u64_le, varint};

const WHAT: &str = "wal body";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalRecord {
    pub key: InternalKey,
    /// Empty for deletes.
    pub value: Bytes,
}

/// Encodes a WAL object. The token is mandatory (docs/format.md §Object header).
pub fn encode_wal_object(writer_epoch: u64, token: WriteToken, records: &[WalRecord]) -> Bytes {
    let mut body = Vec::new();
    varint::put_u64(&mut body, records.len() as u64);
    for r in records {
        varint::put_u64(&mut body, r.key.user_key.len() as u64);
        body.extend_from_slice(&r.key.user_key);
        body.extend_from_slice(&r.key.seq.to_le_bytes());
        body.push(r.key.kind.as_u8());
        varint::put_u64(&mut body, r.value.len() as u64);
        body.extend_from_slice(&r.value);
    }
    ObjectHeader::new(ObjectKind::Wal, Role::Writer, writer_epoch, token).encode_object(&body)
}

/// Decodes and verifies a whole WAL object.
pub fn decode_wal_object(obj: &Bytes) -> Result<(ObjectHeader, Vec<WalRecord>), FormatError> {
    let (header, body) = decode_object(obj, ObjectKind::Wal)?;
    if header.role() != Role::Writer {
        return Err(FormatError::corrupt(
            WHAT,
            "WAL object not written by a writer",
        ));
    }
    let bad = || FormatError::corrupt(WHAT, "truncated record");
    let mut pos = 0usize;
    let take_varint = |pos: &mut usize| -> Result<usize, FormatError> {
        let (v, n) = varint::get_usize(body.get(*pos..).ok_or_else(bad)?).ok_or_else(bad)?;
        *pos += n;
        Ok(v)
    };
    let count = take_varint(&mut pos)?;
    // Each record is at least 11 bytes; reject absurd counts before allocating.
    if count > body.len() / 11 + 1 {
        return Err(FormatError::corrupt(WHAT, "record count exceeds body size"));
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let klen = take_varint(&mut pos)?;
        let kend = pos.checked_add(klen).ok_or_else(bad)?;
        let user_key = body.get(pos..kend).ok_or_else(bad)?;
        let user_key = body.slice_ref(user_key);
        let seq = body.get(kend..).and_then(read_u64_le).ok_or_else(bad)?;
        let kind = body
            .get(kend + 8)
            .copied()
            .and_then(ValueKind::from_u8)
            .ok_or(FormatError::corrupt(WHAT, "unknown value kind"))?;
        pos = kend + 9;
        let vlen = take_varint(&mut pos)?;
        let vend = pos.checked_add(vlen).ok_or_else(bad)?;
        let value = body.get(pos..vend).ok_or_else(bad)?;
        let value = body.slice_ref(value);
        pos = vend;
        records.push(WalRecord {
            key: InternalKey {
                user_key,
                seq,
                kind,
            },
            value,
        });
    }
    if pos != body.len() {
        return Err(FormatError::corrupt(WHAT, "trailing bytes after records"));
    }
    Ok((header, records))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::tests::arb_internal_key;
    use cirrus_runtime::SeededRng;
    use proptest::prelude::*;

    fn arb_records() -> impl Strategy<Value = Vec<WalRecord>> {
        proptest::collection::vec(
            (
                arb_internal_key(),
                proptest::collection::vec(any::<u8>(), 0..16),
            )
                .prop_map(|(key, v)| WalRecord {
                    key,
                    value: Bytes::from(v),
                }),
            0..40,
        )
    }

    proptest! {
        #[test]
        fn roundtrip(records in arb_records(), epoch: u64, seed: u64) {
            let token = WriteToken::generate(&SeededRng::new(seed));
            let obj = encode_wal_object(epoch, token, &records);
            let (h, got) = decode_wal_object(&obj).expect("fresh object decodes");
            prop_assert_eq!((h.epoch(), h.token(), h.role()), (epoch, token, Role::Writer));
            prop_assert_eq!(got, records);
        }

        #[test]
        fn any_single_bit_flip_is_detected(records in arb_records(), bit in any::<prop::sample::Index>()) {
            let obj = encode_wal_object(1, WriteToken::generate(&SeededRng::new(1)), &records);
            let mut raw = obj.to_vec();
            let i = bit.index(raw.len() * 8);
            raw[i / 8] ^= 1 << (i % 8);
            prop_assert!(decode_wal_object(&Bytes::from(raw)).is_err());
        }

        /// Arbitrary bodies under a valid header exercise the record parser.
        #[test]
        fn arbitrary_body_never_panics(body in proptest::collection::vec(any::<u8>(), 0..120)) {
            let h = ObjectHeader::new(ObjectKind::Wal, Role::Writer, 1, WriteToken::generate(&SeededRng::new(3)));
            let _ = decode_wal_object(&h.encode_object(&body));
        }
    }

    /// Must match `wal_fixture()` in tests/fixtures/gen_fixtures.py.
    fn golden_records() -> Vec<WalRecord> {
        vec![
            WalRecord {
                key: InternalKey::new(&b"k1"[..], 1, ValueKind::Put),
                value: Bytes::from_static(b"v1"),
            },
            WalRecord {
                key: InternalKey::new(&b"k2"[..], 2, ValueKind::Delete),
                value: Bytes::new(),
            },
        ]
    }

    const WAL_V1: &[u8] = include_bytes!("../tests/fixtures/wal_v1.bin");

    #[test]
    fn golden_wal_encoding_is_frozen() {
        // Independent Python encoder; see manifest::tests::golden_* for the rule.
        let enc = encode_wal_object(
            3,
            WriteToken::generate(&SeededRng::new(43)),
            &golden_records(),
        );
        assert_eq!(
            &enc[..],
            WAL_V1,
            "WAL bytes differ from the frozen v1 fixture"
        );
        let (h, recs) = decode_wal_object(&Bytes::from_static(WAL_V1)).expect("v1 fixture decodes");
        assert_eq!((h.epoch(), recs), (3, golden_records()));
    }

    #[test]
    fn fencing_object_is_an_empty_wal_object() {
        let obj = encode_wal_object(7, WriteToken::generate(&SeededRng::new(4)), &[]);
        assert_eq!(obj.len(), crate::object::HEADER_LEN + 1);
        let (h, recs) = decode_wal_object(&obj).expect("decodes");
        assert_eq!((h.epoch(), recs.len()), (7, 0));
    }

    #[test]
    fn compactor_role_is_rejected_for_wal() {
        let h = ObjectHeader::new(
            ObjectKind::Wal,
            Role::Compactor,
            1,
            WriteToken::generate(&SeededRng::new(5)),
        );
        assert!(decode_wal_object(&h.encode_object(&[0])).is_err());
    }
}
