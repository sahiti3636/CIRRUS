//! Data and index blocks: prefix-compressed sorted entries with restart points
//! and a crc32c checksum. Byte layout in `docs/format.md` §Block.
//!
//! Keys are encoded internal keys and are ordered with
//! [`crate::key::compare_encoded`].

use std::cmp::Ordering;

use bytes::Bytes;

use crate::key::compare_encoded;
use crate::{FormatError, put_checksummed, read_u32_le, split_checksummed, varint};

/// Default number of entries between restart points (CLAUDE.md §4.6).
pub const DEFAULT_RESTART_INTERVAL: usize = 16;

/// Bytes after the restart array: `num_restarts` (u32 LE) + crc32c (u32 LE).
pub const BLOCK_TRAILER_LEN: usize = 8;

const WHAT: &str = "block";

/// Builds one block. Callers must add keys in strictly increasing order;
/// [`crate::SstWriter`] enforces this.
#[derive(Debug)]
pub struct BlockBuilder {
    buf: Vec<u8>,
    restarts: Vec<u32>,
    restart_interval: usize,
    last_key: Vec<u8>,
    num_entries: usize,
}

impl BlockBuilder {
    pub fn new(restart_interval: usize) -> Self {
        BlockBuilder {
            buf: Vec::new(),
            restarts: Vec::new(),
            restart_interval: restart_interval.max(1),
            last_key: Vec::new(),
            num_entries: 0,
        }
    }

    pub fn add(&mut self, key: &[u8], value: &[u8]) -> Result<(), FormatError> {
        let offset = u32::try_from(self.buf.len()).map_err(|_| FormatError::TooLarge("block"))?;
        let shared = if self.num_entries % self.restart_interval == 0 {
            self.restarts.push(offset);
            0
        } else {
            common_prefix_len(&self.last_key, key)
        };
        let unshared = key.get(shared..).unwrap_or(&[]);
        varint::put_u64(&mut self.buf, shared as u64);
        varint::put_u64(&mut self.buf, unshared.len() as u64);
        varint::put_u64(&mut self.buf, value.len() as u64);
        self.buf.extend_from_slice(unshared);
        self.buf.extend_from_slice(value);
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.num_entries += 1;
        Ok(())
    }

    /// Size of the block if it were finished now.
    pub fn estimated_size(&self) -> usize {
        self.buf.len() + 4 * self.restarts.len() + BLOCK_TRAILER_LEN
    }

    pub fn is_empty(&self) -> bool {
        self.num_entries == 0
    }

    /// The last key added (empty if none).
    pub fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    /// Finishes the block: `entries ‖ restarts ‖ num_restarts ‖ crc32c`.
    pub fn finish(self) -> Result<Vec<u8>, FormatError> {
        let mut body = self.buf;
        for r in &self.restarts {
            body.extend_from_slice(&r.to_le_bytes());
        }
        let n = u32::try_from(self.restarts.len()).map_err(|_| FormatError::TooLarge("block"))?;
        body.extend_from_slice(&n.to_le_bytes());
        let mut out = Vec::with_capacity(body.len() + 4);
        put_checksummed(&mut out, &body);
        Ok(out)
    }
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// A decoded, checksum-verified block. Cheap to clone (shares the buffer).
#[derive(Clone, Debug)]
pub struct Block {
    /// The entries region only.
    data: Bytes,
    restarts: Vec<u32>,
}

impl Block {
    /// Verifies the checksum and the restart array. Never panics.
    pub fn decode(raw: Bytes) -> Result<Self, FormatError> {
        if raw.len() < BLOCK_TRAILER_LEN {
            return Err(FormatError::corrupt(WHAT, "shorter than the trailer"));
        }
        let (body, body_len) = split_checksummed(&raw, WHAT)?;
        let count_off = body_len - 4; // body_len >= 4 since raw.len() >= 8
        let num_restarts =
            body.get(count_off..)
                .and_then(read_u32_le)
                .ok_or(FormatError::corrupt(WHAT, "missing restart count"))? as usize;
        let restarts_len = num_restarts
            .checked_mul(4)
            .ok_or(FormatError::corrupt(WHAT, "restart count overflows"))?;
        let entries_end = count_off
            .checked_sub(restarts_len)
            .ok_or(FormatError::corrupt(WHAT, "restart array overruns block"))?;

        let mut restarts = Vec::with_capacity(num_restarts);
        for chunk in body
            .get(entries_end..count_off)
            .unwrap_or(&[])
            .chunks_exact(4)
        {
            let r = read_u32_le(chunk).ok_or(FormatError::corrupt(WHAT, "bad restart"))?;
            restarts.push(r);
        }
        // Entries exist iff restarts exist; restart 0 is at offset 0; restarts
        // are strictly increasing and inside the entries region.
        if (entries_end == 0) != restarts.is_empty() {
            return Err(FormatError::corrupt(WHAT, "restart array inconsistent"));
        }
        if restarts.first().is_some_and(|&r| r != 0) {
            return Err(FormatError::corrupt(WHAT, "first restart is not 0"));
        }
        let increasing = restarts.windows(2).all(|w| w[0] < w[1]);
        let in_bounds = restarts.last().is_none_or(|&r| (r as usize) < entries_end);
        if !increasing || !in_bounds {
            return Err(FormatError::corrupt(WHAT, "bad restart offsets"));
        }
        Ok(Block {
            data: raw.slice(..entries_end),
            restarts,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn iter(&self) -> BlockIter {
        BlockIter {
            block: self.clone(),
            next_offset: 0,
            key: Vec::new(),
            value: Bytes::new(),
            valid: false,
        }
    }
}

struct Entry {
    shared: usize,
    key_start: usize,
    key_end: usize,
    value_end: usize,
}

fn decode_entry(data: &[u8], offset: usize) -> Result<Entry, FormatError> {
    let bad = || FormatError::corrupt(WHAT, "bad entry header");
    let mut pos = offset;
    let mut next = || -> Result<usize, FormatError> {
        let (v, n) = varint::get_usize(data.get(pos..).ok_or_else(bad)?).ok_or_else(bad)?;
        pos += n;
        Ok(v)
    };
    let shared = next()?;
    let unshared = next()?;
    let value_len = next()?;
    let key_start = pos;
    let key_end = key_start.checked_add(unshared).ok_or_else(bad)?;
    let value_end = key_end.checked_add(value_len).ok_or_else(bad)?;
    if value_end > data.len() {
        return Err(FormatError::corrupt(WHAT, "entry overruns block"));
    }
    Ok(Entry {
        shared,
        key_start,
        key_end,
        value_end,
    })
}

/// Iterator over a block. LevelDB-style cursor: position it with
/// `seek_to_first` / `seek`, read with `key` / `value`, move with `advance`.
/// After any error the iterator is invalid.
#[derive(Clone, Debug)]
pub struct BlockIter {
    block: Block,
    next_offset: usize,
    key: Vec<u8>,
    value: Bytes,
    valid: bool,
}

impl BlockIter {
    pub fn valid(&self) -> bool {
        self.valid
    }

    /// The current encoded key. Empty if not valid.
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// The current value (zero-copy slice of the block). Empty if not valid.
    pub fn value(&self) -> &Bytes {
        &self.value
    }

    pub fn seek_to_first(&mut self) -> Result<(), FormatError> {
        self.key.clear();
        self.parse_at(0)
    }

    pub fn advance(&mut self) -> Result<(), FormatError> {
        if !self.valid {
            return Ok(());
        }
        self.parse_at(self.next_offset)
    }

    /// Positions at the first key `>= target`.
    pub fn seek(&mut self, target: &[u8]) -> Result<(), FormatError> {
        let n = self.block.restarts.len();
        if n == 0 {
            self.valid = false;
            return Ok(());
        }
        // Find the last restart whose key is < target.
        let (mut left, mut right) = (0usize, n - 1);
        while left < right {
            let mid = left + (right - left).div_ceil(2);
            let less = compare_encoded(self.restart_key(mid)?, target) == Ordering::Less;
            if less {
                left = mid;
            } else {
                right = mid - 1;
            }
        }
        self.key.clear();
        self.parse_at(self.restart_offset(left))?;
        while self.valid && compare_encoded(&self.key, target) == Ordering::Less {
            self.advance()?;
        }
        Ok(())
    }

    fn restart_offset(&self, i: usize) -> usize {
        // i < restarts.len() at every call site; offsets were validated in decode.
        self.block
            .restarts
            .get(i)
            .map_or(usize::MAX, |&r| r as usize)
    }

    fn restart_key(&self, i: usize) -> Result<&[u8], FormatError> {
        let e = decode_entry(&self.block.data, self.restart_offset(i))?;
        if e.shared != 0 {
            return Err(FormatError::corrupt(WHAT, "restart entry shares a prefix"));
        }
        self.block
            .data
            .get(e.key_start..e.key_end)
            .ok_or(FormatError::corrupt(WHAT, "bad restart key"))
    }

    fn parse_at(&mut self, offset: usize) -> Result<(), FormatError> {
        self.valid = false;
        if offset >= self.block.data.len() {
            self.key.clear();
            self.value = Bytes::new();
            return Ok(());
        }
        let e = decode_entry(&self.block.data, offset)?;
        if e.shared > self.key.len() {
            return Err(FormatError::corrupt(WHAT, "shared prefix longer than key"));
        }
        let delta = self
            .block
            .data
            .get(e.key_start..e.key_end)
            .ok_or(FormatError::corrupt(WHAT, "bad key"))?;
        self.key.truncate(e.shared);
        self.key.extend_from_slice(delta);
        self.value = self.block.data.slice(e.key_end..e.value_end);
        self.next_offset = e.value_end;
        self.valid = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::InternalKey;
    use crate::key::tests::arb_internal_key;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    fn build(entries: &BTreeMap<InternalKey, Vec<u8>>, restart_interval: usize) -> Vec<u8> {
        let mut b = BlockBuilder::new(restart_interval);
        for (k, v) in entries {
            b.add(&k.encode(), v).expect("small block");
        }
        b.finish().expect("small block")
    }

    fn collect(block: &Block) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut it = block.iter();
        it.seek_to_first().expect("valid block");
        let mut out = Vec::new();
        while it.valid() {
            out.push((it.key().to_vec(), it.value().to_vec()));
            it.advance().expect("valid block");
        }
        out
    }

    fn arb_entries() -> impl Strategy<Value = BTreeMap<InternalKey, Vec<u8>>> {
        proptest::collection::btree_map(
            arb_internal_key(),
            proptest::collection::vec(any::<u8>(), 0..8),
            0..60,
        )
    }

    proptest! {
        #[test]
        fn roundtrip(entries in arb_entries(), restart_interval in 1usize..20) {
            let raw = build(&entries, restart_interval);
            let block = Block::decode(Bytes::from(raw)).expect("fresh block decodes");
            let expected: Vec<_> = entries.iter().map(|(k, v)| (k.encode(), v.clone())).collect();
            prop_assert_eq!(collect(&block), expected);
        }

        #[test]
        fn seek_finds_first_key_at_or_after_target(
            entries in arb_entries(),
            restart_interval in 1usize..20,
            target in arb_internal_key(),
        ) {
            let block = Block::decode(Bytes::from(build(&entries, restart_interval))).expect("decodes");
            let mut it = block.iter();
            it.seek(&target.encode()).expect("valid block");
            match entries.range(target..).next() {
                Some((k, v)) => {
                    prop_assert!(it.valid());
                    prop_assert_eq!(it.key(), &k.encode()[..]);
                    prop_assert_eq!(&it.value()[..], &v[..]);
                }
                None => prop_assert!(!it.valid()),
            }
        }

        /// The writer cuts data blocks on `estimated_size`, so it must be the
        /// exact size `finish` will produce, not an approximation.
        #[test]
        fn estimated_size_is_exact(entries in arb_entries(), restart_interval in 1usize..20) {
            let mut b = BlockBuilder::new(restart_interval);
            prop_assert_eq!(b.estimated_size(), BlockBuilder::new(restart_interval).finish().expect("ok").len());
            for (k, v) in &entries {
                b.add(&k.encode(), v).expect("small");
            }
            let est = b.estimated_size();
            prop_assert_eq!(est, b.finish().expect("small").len());
        }

        #[test]
        fn any_single_bit_flip_is_detected(entries in arb_entries(), bit in any::<prop::sample::Index>()) {
            let mut raw = build(&entries, 4);
            let i = bit.index(raw.len() * 8);
            raw[i / 8] ^= 1 << (i % 8);
            prop_assert!(Block::decode(Bytes::from(raw)).is_err());
        }

        /// Arbitrary bodies with a *valid* checksum exercise the structural
        /// parser: it may reject them, but must never panic or loop.
        #[test]
        fn arbitrary_checksummed_input_never_panics(
            body in proptest::collection::vec(any::<u8>(), 0..64),
            target in proptest::collection::vec(any::<u8>(), 0..12),
        ) {
            let mut raw = Vec::new();
            put_checksummed(&mut raw, &body);
            if let Ok(block) = Block::decode(Bytes::from(raw)) {
                let mut it = block.iter();
                let mut steps = 0;
                if it.seek_to_first().is_ok() {
                    while it.valid() && it.advance().is_ok() {
                        steps += 1;
                        prop_assert!(steps <= body.len());
                    }
                }
                let _ = it.seek(&target);
            }
        }
    }

    /// `entries ‖ restarts ‖ count ‖ crc` with a valid checksum, so only the
    /// structural checks can reject it.
    fn raw_block(entries: &[u8], restarts: &[u32]) -> Bytes {
        let mut body = entries.to_vec();
        for r in restarts {
            body.extend_from_slice(&r.to_le_bytes());
        }
        body.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
        let mut out = Vec::new();
        put_checksummed(&mut out, &body);
        Bytes::from(out)
    }

    #[test]
    fn restart_array_is_validated() {
        // Two valid entries: [shared=0, unshared=1, vlen=0, b'a'] twice.
        let e = [0u8, 1, 0, b'a', 0, 1, 0, b'b'];
        assert!(
            Block::decode(raw_block(&e, &[0, 4])).is_ok(),
            "control: valid restarts"
        );
        let bad = |r: &[u32]| Block::decode(raw_block(&e, r)).is_err_and(|e| e.is_corruption());
        assert!(
            bad(&[0, 4, 4]),
            "duplicate restart (must be strictly increasing)"
        );
        assert!(bad(&[0, 8]), "restart at the end of the entries region");
        assert!(bad(&[4]), "first restart not 0");
        assert!(bad(&[]), "entries but no restarts");
        assert!(
            Block::decode(raw_block(&[], &[0])).is_err(),
            "restarts but no entries"
        );
        assert!(
            Block::decode(raw_block(&e, &[0, 7])).is_ok(),
            "last restart just inside the region decodes"
        );
    }

    #[test]
    fn empty_block() {
        let raw = BlockBuilder::new(16).finish().expect("empty");
        let block = Block::decode(Bytes::from(raw)).expect("empty block decodes");
        assert!(block.is_empty());
        let mut b = BlockBuilder::new(16);
        b.add(b"k", b"v").expect("ok");
        assert!(
            !Block::decode(Bytes::from(b.finish().expect("ok")))
                .expect("decodes")
                .is_empty()
        );
        let mut it = block.iter();
        it.seek_to_first().expect("ok");
        assert!(!it.valid());
        it.seek(b"anything").expect("ok");
        assert!(!it.valid());
    }

    #[test]
    fn prefix_compression_shrinks_shared_keys() {
        let mut b = BlockBuilder::new(16);
        let keys: Vec<Vec<u8>> = (0..16u64)
            .map(|i| InternalKey::new(format!("user/{i:04}"), 1, crate::ValueKind::Put).encode())
            .collect();
        let raw_len: usize = keys.iter().map(Vec::len).sum();
        for k in &keys {
            b.add(k, b"").expect("ok");
        }
        assert!(b.finish().expect("ok").len() < raw_len);
    }
}
