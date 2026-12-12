//! Internal keys (CLAUDE.md §4.2):
//! `user_key ‖ !seq (u64 big-endian) ‖ kind (u8)`.
//!
//! Ordering: user key ascending, then seq descending, then kind ascending.
//! Because seq is stored inverted and big-endian, comparing the 9-byte trailers
//! bytewise gives exactly "seq descending, then kind ascending", so
//! [`compare_encoded`] and `Ord for InternalKey` agree (checked by proptest).

use std::cmp::Ordering;

use bytes::Bytes;

use crate::FormatError;

/// Length of the `seq ‖ kind` trailer.
pub const TRAILER_LEN: usize = 9;

/// Largest sequence number; a snapshot at `MAX_SEQ` sees every write.
pub const MAX_SEQ: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum ValueKind {
    /// A tombstone.
    Delete = 0,
    Put = 1,
}

impl ValueKind {
    pub fn from_u8(b: u8) -> Option<Self> {
        match b {
            0 => Some(ValueKind::Delete),
            1 => Some(ValueKind::Put),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct InternalKey {
    pub user_key: Bytes,
    pub seq: u64,
    pub kind: ValueKind,
}

impl InternalKey {
    pub fn new(user_key: impl Into<Bytes>, seq: u64, kind: ValueKind) -> Self {
        InternalKey {
            user_key: user_key.into(),
            seq,
            kind,
        }
    }

    /// The smallest internal key for `user_key` that is visible at
    /// `snapshot_seq`: seeking to it lands on the newest version of `user_key`
    /// with `seq <= snapshot_seq` (or on a later user key if there is none).
    pub fn seek(user_key: impl Into<Bytes>, snapshot_seq: u64) -> Self {
        // kind Delete (0) is the minimum kind byte, so this key sorts at or
        // before every real entry with this (user_key, seq).
        InternalKey::new(user_key, snapshot_seq, ValueKind::Delete)
    }

    pub fn encoded_len(&self) -> usize {
        self.user_key.len() + TRAILER_LEN
    }

    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.user_key);
        buf.extend_from_slice(&(!self.seq).to_be_bytes());
        buf.push(self.kind.as_u8());
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.encoded_len());
        self.encode_into(&mut buf);
        buf
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, FormatError> {
        const WHAT: &str = "internal key";
        let split = encoded
            .len()
            .checked_sub(TRAILER_LEN)
            .ok_or(FormatError::corrupt(WHAT, "shorter than the trailer"))?;
        let (user_key, trailer) = encoded.split_at(split);
        let seq_bytes: [u8; 8] = trailer
            .get(..8)
            .and_then(|s| s.try_into().ok())
            .ok_or(FormatError::corrupt(WHAT, "bad trailer"))?;
        let kind = trailer
            .get(8)
            .copied()
            .and_then(ValueKind::from_u8)
            .ok_or(FormatError::corrupt(WHAT, "unknown value kind"))?;
        Ok(InternalKey {
            user_key: Bytes::copy_from_slice(user_key),
            seq: !u64::from_be_bytes(seq_bytes),
            kind,
        })
    }
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.user_key
            .cmp(&other.user_key)
            .then_with(|| other.seq.cmp(&self.seq))
            .then_with(|| self.kind.cmp(&other.kind))
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Compares two encoded internal keys with the same order as
/// `Ord for InternalKey`. Inputs shorter than the trailer (which a valid
/// encoding never is) fall back to bytewise comparison so the function is total.
pub fn compare_encoded(a: &[u8], b: &[u8]) -> Ordering {
    match (
        a.len().checked_sub(TRAILER_LEN),
        b.len().checked_sub(TRAILER_LEN),
    ) {
        (Some(sa), Some(sb)) => {
            let (ua, ta) = a.split_at(sa);
            let (ub, tb) = b.split_at(sb);
            ua.cmp(ub).then_with(|| ta.cmp(tb))
        }
        _ => a.cmp(b),
    }
}

/// The user-key part of an encoded internal key (empty if malformed).
pub fn user_key_of(encoded: &[u8]) -> &[u8] {
    encoded
        .len()
        .checked_sub(TRAILER_LEN)
        .and_then(|n| encoded.get(..n))
        .unwrap_or(&[])
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use proptest::prelude::*;

    pub(crate) fn arb_kind() -> impl Strategy<Value = ValueKind> {
        prop_oneof![Just(ValueKind::Put), Just(ValueKind::Delete)]
    }

    /// Small alphabet and lengths so keys collide and share prefixes often.
    pub(crate) fn arb_user_key() -> impl Strategy<Value = Vec<u8>> {
        proptest::collection::vec(0u8..4, 0..5)
    }

    pub(crate) fn arb_internal_key() -> impl Strategy<Value = InternalKey> {
        (
            arb_user_key(),
            prop_oneof![0u64..8, any::<u64>()],
            arb_kind(),
        )
            .prop_map(|(k, s, kind)| InternalKey::new(k, s, kind))
    }

    proptest! {
        #[test]
        fn roundtrip(k in arb_internal_key()) {
            let enc = k.encode();
            prop_assert_eq!(enc.len(), k.encoded_len());
            prop_assert_eq!(user_key_of(&enc), &k.user_key[..]);
            prop_assert_eq!(InternalKey::decode(&enc), Ok(k));
        }

        #[test]
        fn encoded_order_matches_struct_order(a in arb_internal_key(), b in arb_internal_key()) {
            prop_assert_eq!(compare_encoded(&a.encode(), &b.encode()), a.cmp(&b));
        }

        #[test]
        fn seek_key_is_lower_bound_of_visible_versions(
            k in arb_internal_key(), snapshot in prop_oneof![0u64..8, any::<u64>()]
        ) {
            let seek = InternalKey::seek(k.user_key.clone(), snapshot);
            if k.seq <= snapshot {
                prop_assert!(seek <= k);
            } else {
                prop_assert!(k < seek);
            }
        }

        #[test]
        fn decode_arbitrary_never_panics(b in proptest::collection::vec(any::<u8>(), 0..20)) {
            let _ = InternalKey::decode(&b);
            let _ = compare_encoded(&b, &b);
        }
    }

    #[test]
    fn ordering_examples() {
        let k = |u: &'static [u8], s, kind| InternalKey::new(u, s, kind);
        // user key ascending, even when one is a prefix of the other
        assert!(k(b"a", 1, ValueKind::Put) < k(b"ab", 9, ValueKind::Put));
        // seq descending
        assert!(k(b"a", 9, ValueKind::Put) < k(b"a", 1, ValueKind::Put));
        // kind ascending at equal seq
        assert!(k(b"a", 5, ValueKind::Delete) < k(b"a", 5, ValueKind::Put));
        assert!(InternalKey::decode(&[0u8; 8]).is_err());
        let mut bad_kind = k(b"x", 1, ValueKind::Put).encode();
        *bad_kind.last_mut().expect("non-empty") = 7;
        assert!(InternalKey::decode(&bad_kind).is_err());
    }
}
