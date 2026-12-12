//! Per-SST bloom filter over **user keys** (CLAUDE.md §4.6). Byte layout and
//! the hash function are part of the format (`docs/format.md` §Bloom filter);
//! changing either requires a format-version bump.

use bytes::Bytes;

use crate::FormatError;

pub const DEFAULT_BITS_PER_KEY: u32 = 10;
const MAX_PROBES: u32 = 30;
const WHAT: &str = "bloom filter";

/// `fmix64(fnv1a64(key))`. Frozen: part of format version 1.
///
/// The composition is ours (no external test vectors exist for it); each part
/// is a standard function checked against its reference in the tests.
pub fn bloom_hash(key: &[u8]) -> u64 {
    fmix64(fnv1a64(key))
}

/// FNV-1a, 64-bit (draft-eastlake-fnv-17 §2: basis 0xCBF29CE484222325,
/// prime 0x00000100000001B3).
fn fnv1a64(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// The MurmurHash3 64-bit finalizer (smhasher `MurmurHash3.cpp`, `fmix64`).
/// FNV-1a mixes its high bits poorly; this spreads them before probing.
fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^ (k >> 33)
}

/// Number of probes for a given bits-per-key: `floor(bpk * 0.69)`, in `1..=30`.
fn num_probes(bits_per_key: u32) -> u32 {
    (bits_per_key.saturating_mul(69) / 100).clamp(1, MAX_PROBES)
}

/// Double hashing: probe i is `(h + i * delta) mod num_bits`.
fn probes(hash: u64, k: u32, num_bits: u64) -> impl Iterator<Item = u64> {
    let delta = hash.rotate_left(32) | 1;
    (0..u64::from(k)).map(move |i| hash.wrapping_add(i.wrapping_mul(delta)) % num_bits)
}

#[derive(Debug, Clone)]
pub struct BloomBuilder {
    bits_per_key: u32,
    hashes: Vec<u64>,
}

impl BloomBuilder {
    pub fn new(bits_per_key: u32) -> Self {
        BloomBuilder {
            bits_per_key: bits_per_key.max(1),
            hashes: Vec::new(),
        }
    }

    /// Adds a user key. Add each distinct user key once (the SST writer skips
    /// repeated versions) so the filter is sized by distinct keys.
    pub fn add_key(&mut self, user_key: &[u8]) {
        self.hashes.push(bloom_hash(user_key));
    }

    /// `bit array ‖ k (u8)`. The bit array is at least 64 bits and a whole
    /// number of bytes.
    pub fn finish(&self) -> Vec<u8> {
        let n = self.hashes.len() as u64;
        let num_bytes = n
            .saturating_mul(u64::from(self.bits_per_key))
            .max(64)
            .div_ceil(8);
        let num_bits = num_bytes * 8;
        let k = num_probes(self.bits_per_key);
        let mut out = vec![0u8; num_bytes as usize + 1];
        for &h in &self.hashes {
            for bit in probes(h, k, num_bits) {
                if let Some(byte) = out.get_mut((bit / 8) as usize) {
                    *byte |= 1 << (bit % 8);
                }
            }
        }
        if let Some(last) = out.last_mut() {
            *last = k as u8; // k <= 30
        }
        out
    }
}

#[derive(Debug, Clone)]
pub struct BloomFilter {
    bits: Bytes,
    k: u32,
}

impl BloomFilter {
    pub fn decode(raw: Bytes) -> Result<Self, FormatError> {
        let (&k, _) = raw
            .split_last()
            .ok_or(FormatError::corrupt(WHAT, "empty"))?;
        let k = u32::from(k);
        if k == 0 || k > MAX_PROBES {
            return Err(FormatError::corrupt(WHAT, "probe count out of range"));
        }
        if raw.len() < 2 {
            return Err(FormatError::corrupt(WHAT, "no bits"));
        }
        Ok(BloomFilter {
            bits: raw.slice(..raw.len() - 1),
            k,
        })
    }

    /// `false` means the key is definitely absent.
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        let num_bits = self.bits.len() as u64 * 8;
        probes(bloom_hash(user_key), self.k, num_bits).all(|bit| {
            self.bits
                .get((bit / 8) as usize)
                .is_some_and(|byte| byte & (1 << (bit % 8)) != 0)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn filter_of(keys: &[Vec<u8>], bpk: u32) -> BloomFilter {
        let mut b = BloomBuilder::new(bpk);
        for k in keys {
            b.add_key(k);
        }
        BloomFilter::decode(Bytes::from(b.finish())).expect("fresh filter decodes")
    }

    proptest! {
        #[test]
        fn no_false_negatives(
            keys in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..12), 0..200),
            bpk in 1u32..20,
        ) {
            let f = filter_of(&keys, bpk);
            for k in &keys {
                prop_assert!(f.may_contain(k));
            }
        }

        #[test]
        fn decode_arbitrary_never_panics(raw in proptest::collection::vec(any::<u8>(), 0..40),
                                         probe in proptest::collection::vec(any::<u8>(), 0..8)) {
            if let Ok(f) = BloomFilter::decode(Bytes::from(raw)) {
                let _ = f.may_contain(&probe);
            }
        }
    }

    #[test]
    fn false_positive_rate_at_default_bits() {
        // Theory for 10 bits/key and k = 6: ~0.84%. Deterministic inputs, so
        // this can't flake.
        let present: Vec<Vec<u8>> = (0..10_000u32)
            .map(|i| format!("key{i}").into_bytes())
            .collect();
        let f = filter_of(&present, DEFAULT_BITS_PER_KEY);
        let fp = (0..10_000u32)
            .filter(|i| f.may_contain(format!("absent{i}").as_bytes()))
            .count();
        assert!(fp < 200, "false positive rate {fp}/10000 is above 2%");
    }

    #[test]
    fn hash_is_frozen() {
        // Changing bloom_hash silently breaks every existing SST's filter.
        // Reference values computed independently from the spec in
        // docs/format.md (FNV-1a 64 + MurmurHash3 fmix64), not from this code.
        assert_eq!(bloom_hash(b""), 0xefd0_1f60_ba99_2926);
        assert_eq!(bloom_hash(b"cirrus"), 0xfb9b_666a_65b2_1472);
    }

    fn hex(b: &[u8]) -> String {
        use std::fmt::Write as _;
        b.iter().fold(String::new(), |mut s, x| {
            let _ = write!(s, "{x:02x}");
            s
        })
    }

    #[test]
    fn filter_bytes_are_frozen() {
        // Golden vectors computed independently (Python) from the spec in
        // docs/format.md §Bloom filter: sizing, k, hash, and probe sequence.
        // Changing any of them silently breaks every existing SST's filter.
        let build = |keys: Vec<Vec<u8>>| {
            let mut b = BloomBuilder::new(10);
            for k in &keys {
                b.add_key(k);
            }
            hex(&b.finish())
        };
        assert_eq!(
            build(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]),
            "0860810b442810a106"
        );
        assert_eq!(
            build((0..20).map(|i| format!("key{i}").into_bytes()).collect()),
            "4f901299f364a8f3126d4c60ec91c03670080eea202d771b1306"
        );
    }

    #[test]
    fn decode_validates_probe_count_and_length() {
        let dec = |b: &[u8]| BloomFilter::decode(Bytes::copy_from_slice(b));
        assert!(dec(&[0xff, 1]).is_ok(), "k = 1, one byte of bits");
        assert!(dec(&[0xff, 30]).is_ok(), "k = 30 is the maximum");
        assert!(dec(&[0xff, 31]).is_err(), "k = 31");
        assert!(dec(&[0xff, 0]).is_err(), "k = 0");
        assert!(dec(&[1]).is_err(), "no bit bytes");
        assert!(dec(&[]).is_err(), "empty");
    }

    #[test]
    fn fnv1a64_matches_official_vectors() {
        // draft-eastlake-fnv-17, Appendix C (FNV-1a, 64-bit column), both the
        // "without null termination" and "including null termination" tables.
        let vectors: [(&[u8], u64); 6] = [
            (b"", 0xcbf2_9ce4_8422_2325),
            (b"a", 0xaf63_dc4c_8601_ec8c),
            (b"foobar", 0x8594_4171_f739_67e8),
            (b"\0", 0xaf63_bd4c_8601_b7df),
            (b"a\0", 0x089b_e207_b544_f1e4),
            (b"foobar\0", 0x3453_1ca7_168b_8f38),
        ];
        for (input, want) in vectors {
            assert_eq!(fnv1a64(input), want, "input {input:?}");
        }
    }

    #[test]
    fn fmix64_properties() {
        // smhasher publishes no standalone fmix64 vectors; its constants are
        // checked against MurmurHash3.cpp by review. These pin its behavior:
        // 0 is a fixed point, and it is a bijection (spot-check: no collisions
        // among consecutive inputs, which a broken shift/multiply would cause).
        assert_eq!(fmix64(0), 0);
        let outs: std::collections::BTreeSet<u64> = (0..10_000u64).map(fmix64).collect();
        assert_eq!(outs.len(), 10_000);
    }
}
