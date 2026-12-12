//! Sorted string tables (CLAUDE.md §4.6). Layout (`docs/format.md` §SST):
//!
//! ```text
//! [data block 0] … [data block n-1] [filter block] [index block] [footer]
//! ```
//!
//! Every byte of an SST is covered by exactly one checksum, so any corruption
//! is detected on open or on the first read of the damaged block.

use std::sync::Arc;

use bytes::Bytes;
use cirrus_runtime::{ReadAt, Tail};

use crate::block::{Block, BlockBuilder, BlockIter, DEFAULT_RESTART_INTERVAL};
use crate::bloom::{BloomBuilder, BloomFilter, DEFAULT_BITS_PER_KEY};
use crate::footer::{FOOTER_LEN, Footer};
use crate::key::{InternalKey, compare_encoded, user_key_of};
use crate::{BlockHandle, FormatError, put_checksummed, split_checksummed};

const WHAT: &str = "sst";

/// The index block is small and searched by binary search, so it gets a
/// restart at every entry.
const INDEX_RESTART_INTERVAL: usize = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstWriterOptions {
    /// Target size of a data block (CLAUDE.md §4.6: 64 KiB).
    pub block_size: usize,
    pub restart_interval: usize,
    pub bloom_bits_per_key: u32,
}

impl Default for SstWriterOptions {
    fn default() -> Self {
        SstWriterOptions {
            block_size: 64 * 1024,
            restart_interval: DEFAULT_RESTART_INTERVAL,
            bloom_bits_per_key: DEFAULT_BITS_PER_KEY,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstReaderOptions {
    /// How many bytes to fetch from the end of the object on open. If the
    /// index and filter fit in this tail (the common case), opening costs one
    /// ranged read; otherwise exactly one more.
    pub tail_read_bytes: u64,
}

impl Default for SstReaderOptions {
    fn default() -> Self {
        SstReaderOptions {
            tail_read_bytes: 256 * 1024,
        }
    }
}

/// What the writer learned about the SST; the engine turns it into the
/// manifest's `SstInfo` (CLAUDE.md §4.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstMeta {
    pub first_key: InternalKey,
    pub last_key: InternalKey,
    pub min_seq: u64,
    pub max_seq: u64,
    pub num_entries: u64,
    pub size: u64,
}

/// Builds an SST in memory (it is uploaded with a single PUT).
#[derive(Debug)]
pub struct SstWriter {
    opts: SstWriterOptions,
    out: Vec<u8>,
    block: BlockBuilder,
    index: BlockBuilder,
    bloom: BloomBuilder,
    last_key: Vec<u8>,
    first_key: Option<InternalKey>,
    min_seq: u64,
    max_seq: u64,
    num_entries: u64,
}

impl SstWriter {
    pub fn new(opts: SstWriterOptions) -> Self {
        SstWriter {
            block: BlockBuilder::new(opts.restart_interval),
            index: BlockBuilder::new(INDEX_RESTART_INTERVAL),
            bloom: BloomBuilder::new(opts.bloom_bits_per_key),
            opts,
            out: Vec::new(),
            last_key: Vec::new(),
            first_key: None,
            min_seq: u64::MAX,
            max_seq: 0,
            num_entries: 0,
        }
    }

    /// Adds an entry. Keys must be strictly increasing in internal-key order.
    ///
    /// Rejected without changing the writer's state (it stays usable):
    /// - [`FormatError::DuplicateKey`]: `key` equals the previous key;
    /// - [`FormatError::DuplicateSeq`]: same user key and seq as the previous
    ///   key, different kind (two versions with one identity: no defined winner);
    /// - [`FormatError::OutOfOrder`]: `key` sorts before the previous key.
    pub fn add(&mut self, key: &InternalKey, value: &[u8]) -> Result<(), FormatError> {
        let enc = key.encode();
        let same_user_key =
            self.num_entries > 0 && user_key_of(&self.last_key) == &key.user_key[..];
        if self.num_entries > 0 {
            match compare_encoded(&enc, &self.last_key) {
                std::cmp::Ordering::Less => return Err(FormatError::OutOfOrder),
                std::cmp::Ordering::Equal => return Err(FormatError::DuplicateKey),
                std::cmp::Ordering::Greater => {}
            }
            // Strictly greater with the same user key means seq is lower, or
            // seq is equal and kind is higher. Reject the latter.
            if same_user_key && InternalKey::decode(&self.last_key)?.seq == key.seq {
                return Err(FormatError::DuplicateSeq);
            }
        }
        // All checks passed; only fallible step left is the block append,
        // which happens before any other state changes.
        self.block.add(&enc, value)?;
        if !same_user_key {
            self.bloom.add_key(&key.user_key);
        }
        if self.first_key.is_none() {
            self.first_key = Some(key.clone());
        }
        self.last_key = enc;
        self.min_seq = self.min_seq.min(key.seq);
        self.max_seq = self.max_seq.max(key.seq);
        self.num_entries += 1;
        if self.block.estimated_size() >= self.opts.block_size {
            self.flush_block()?;
        }
        Ok(())
    }

    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }

    /// Bytes written so far plus the current (unfinished) data block.
    pub fn estimated_size(&self) -> usize {
        self.out.len() + self.block.estimated_size()
    }

    fn flush_block(&mut self) -> Result<(), FormatError> {
        if self.block.is_empty() {
            return Ok(());
        }
        let block = std::mem::replace(
            &mut self.block,
            BlockBuilder::new(self.opts.restart_interval),
        );
        let last_key = block.last_key().to_vec();
        let handle = self.append(&block.finish()?);
        let mut value = Vec::new();
        handle.encode_varint(&mut value);
        self.index.add(&last_key, &value)
    }

    fn append(&mut self, bytes: &[u8]) -> BlockHandle {
        let handle = BlockHandle::new(self.out.len() as u64, bytes.len() as u64);
        self.out.extend_from_slice(bytes);
        handle
    }

    /// Finishes the SST and returns its bytes and metadata.
    pub fn finish(mut self) -> Result<(Bytes, SstMeta), FormatError> {
        let first_key = self.first_key.take().ok_or(FormatError::EmptySst)?;
        self.flush_block()?;

        let mut filter = Vec::new();
        put_checksummed(&mut filter, &self.bloom.finish());
        let filter_handle = self.append(&filter);

        let index = std::mem::replace(&mut self.index, BlockBuilder::new(INDEX_RESTART_INTERVAL));
        let index_handle = self.append(&index.finish()?);

        self.out
            .extend_from_slice(&Footer::new(index_handle, filter_handle).encode());

        let last_key = InternalKey::decode(&self.last_key)?;
        let meta = SstMeta {
            first_key,
            last_key,
            min_seq: self.min_seq,
            max_seq: self.max_seq,
            num_entries: self.num_entries,
            size: self.out.len() as u64,
        };
        Ok((Bytes::from(self.out), meta))
    }
}

/// An open SST: footer, index and filter are resident; data blocks are read
/// on demand through [`ReadAt`] (via the block cache, from M3).
#[derive(Debug)]
pub struct SstReader<R> {
    source: R,
    index: Block,
    filter: BloomFilter,
    /// Data blocks live in `[0, data_end)`.
    data_end: u64,
    size: u64,
}

/// Returns `region[h.offset - region_start .. h.end - region_start]`, checking bounds.
fn slice_region(region: &Bytes, region_start: u64, h: BlockHandle) -> Result<Bytes, FormatError> {
    let bad = FormatError::corrupt(WHAT, "block handle outside the fetched region");
    let start = h.offset.checked_sub(region_start).ok_or(bad.clone())?;
    let end = h
        .end()
        .and_then(|e| e.checked_sub(region_start))
        .ok_or(bad.clone())?;
    if start > end || end > region.len() as u64 {
        return Err(bad);
    }
    Ok(region.slice(start as usize..end as usize))
}

impl<R: ReadAt> SstReader<R> {
    /// Opens an SST: one tail read (two if the index + filter are larger than
    /// `opts.tail_read_bytes`).
    pub async fn open(source: R, opts: &SstReaderOptions) -> Result<Self, FormatError> {
        let want = opts.tail_read_bytes.max(FOOTER_LEN as u64);
        let Tail {
            bytes: tail,
            object_size,
        } = source.read_tail(want).await?;
        if tail.len() as u64 != want.min(object_size) {
            return Err(FormatError::corrupt(WHAT, "short tail read"));
        }
        let footer_start = tail
            .len()
            .checked_sub(FOOTER_LEN)
            .ok_or(FormatError::corrupt(WHAT, "smaller than the footer"))?;
        let footer = Footer::decode(&tail[footer_start..])?;

        let meta_limit = object_size - FOOTER_LEN as u64; // object_size >= tail.len() >= FOOTER_LEN
        for h in [footer.index, footer.filter] {
            if h.end().is_none_or(|end| end > meta_limit) {
                return Err(FormatError::corrupt(WHAT, "meta block overlaps the footer"));
            }
        }
        let meta_start = footer.index.offset.min(footer.filter.offset);
        let tail_start = object_size - tail.len() as u64;
        let (region, region_start) = if meta_start >= tail_start {
            (tail, tail_start)
        } else {
            let len = meta_limit - meta_start;
            let r = source.read_range(meta_start, len).await?;
            if r.len() as u64 != len {
                return Err(FormatError::corrupt(WHAT, "short meta read"));
            }
            (r, meta_start)
        };

        let index = Block::decode(slice_region(&region, region_start, footer.index)?)?;
        let filter_raw = slice_region(&region, region_start, footer.filter)?;
        let (_, payload_len) = split_checksummed(&filter_raw, "filter block")?;
        let filter = BloomFilter::decode(filter_raw.slice(..payload_len))?;

        Ok(SstReader {
            source,
            index,
            filter,
            data_end: meta_start,
            size: object_size,
        })
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// `false` means the SST definitely has no version of `user_key`.
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        self.filter.may_contain(user_key)
    }

    /// Reads and verifies one data block. The block cache (M3) sits in front
    /// of this, keyed by `(sst_id, handle.offset)`.
    pub async fn read_block(&self, handle: BlockHandle) -> Result<Block, FormatError> {
        if handle.end().is_none_or(|end| end > self.data_end) {
            return Err(FormatError::corrupt(WHAT, "data block handle out of range"));
        }
        let raw = self.source.read_range(handle.offset, handle.len).await?;
        if raw.len() as u64 != handle.len {
            return Err(FormatError::corrupt(WHAT, "short block read"));
        }
        Block::decode(raw)
    }

    /// The newest entry for `user_key` with `seq <= snapshot_seq`, which may be
    /// a tombstone (check `kind`). Skips the data read when the bloom filter
    /// rules the key out.
    pub async fn get(
        &self,
        user_key: &[u8],
        snapshot_seq: u64,
    ) -> Result<Option<(InternalKey, Bytes)>, FormatError> {
        if !self.may_contain(user_key) {
            return Ok(None);
        }
        let target = InternalKey::seek(Bytes::copy_from_slice(user_key), snapshot_seq).encode();
        let mut idx = self.index.iter();
        idx.seek(&target)?;
        if !idx.valid() {
            return Ok(None);
        }
        let block = self
            .read_block(BlockHandle::decode_varint(idx.value())?)
            .await?;
        let mut it = block.iter();
        it.seek(&target)?;
        if !it.valid() || user_key_of(it.key()) != user_key {
            return Ok(None);
        }
        Ok(Some((InternalKey::decode(it.key())?, it.value().clone())))
    }

    /// An iterator over every entry (all versions) in internal-key order.
    pub fn iter(self: &Arc<Self>) -> SstIter<R> {
        SstIter {
            reader: Arc::clone(self),
            index: self.index.iter(),
            block: None,
            current: None,
        }
    }
}

/// Async cursor over an SST. After an error the iterator is invalid.
#[derive(Debug)]
pub struct SstIter<R> {
    reader: Arc<SstReader<R>>,
    index: BlockIter,
    block: Option<BlockIter>,
    current: Option<(InternalKey, Bytes)>,
}

impl<R: ReadAt> SstIter<R> {
    pub fn current(&self) -> Option<(&InternalKey, &Bytes)> {
        self.current.as_ref().map(|(k, v)| (k, v))
    }

    pub async fn seek_to_first(&mut self) -> Result<(), FormatError> {
        let r = self.seek_inner(None).await;
        self.invalidate_on_err(r)
    }

    /// Positions at the first entry `>= target`.
    pub async fn seek(&mut self, target: &InternalKey) -> Result<(), FormatError> {
        let enc = target.encode();
        let r = self.seek_inner(Some(&enc)).await;
        self.invalidate_on_err(r)
    }

    pub async fn advance(&mut self) -> Result<(), FormatError> {
        let r = async {
            if let Some(b) = &mut self.block {
                b.advance()?;
            }
            self.settle().await
        }
        .await;
        self.invalidate_on_err(r)
    }

    fn invalidate_on_err(&mut self, r: Result<(), FormatError>) -> Result<(), FormatError> {
        if r.is_err() {
            self.block = None;
            self.current = None;
        }
        r
    }

    async fn seek_inner(&mut self, target: Option<&[u8]>) -> Result<(), FormatError> {
        match target {
            Some(t) => self.index.seek(t)?,
            None => self.index.seek_to_first()?,
        }
        self.load_block(target).await?;
        self.settle().await
    }

    /// Loads the data block the index iterator points at.
    async fn load_block(&mut self, target: Option<&[u8]>) -> Result<(), FormatError> {
        if !self.index.valid() {
            self.block = None;
            return Ok(());
        }
        let handle = BlockHandle::decode_varint(self.index.value())?;
        let mut it = self.reader.read_block(handle).await?.iter();
        match target {
            Some(t) => it.seek(t)?,
            None => it.seek_to_first()?,
        }
        self.block = Some(it);
        Ok(())
    }

    /// Moves past exhausted blocks and decodes the current entry.
    async fn settle(&mut self) -> Result<(), FormatError> {
        loop {
            match &self.block {
                Some(b) if b.valid() => {
                    self.current = Some((InternalKey::decode(b.key())?, b.value().clone()));
                    return Ok(());
                }
                Some(_) => {
                    self.index.advance()?;
                    self.load_block(None).await?;
                }
                None => {
                    self.current = None;
                    return Ok(());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ValueKind;
    use crate::key::tests::{arb_internal_key, arb_user_key};
    use cirrus_runtime::block_on;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    type Model = BTreeMap<InternalKey, Vec<u8>>;

    fn write(entries: &Model, opts: SstWriterOptions) -> (Bytes, SstMeta) {
        let mut w = SstWriter::new(opts);
        for (k, v) in entries {
            w.add(k, v).expect("sorted input");
        }
        w.finish().expect("non-empty")
    }

    fn open(bytes: Bytes, tail: u64) -> Result<Arc<SstReader<Bytes>>, FormatError> {
        block_on(SstReader::open(
            bytes,
            &SstReaderOptions {
                tail_read_bytes: tail,
            },
        ))
        .map(Arc::new)
    }

    fn scan(r: &Arc<SstReader<Bytes>>) -> Result<Vec<(InternalKey, Bytes)>, FormatError> {
        block_on(async {
            let mut it = r.iter();
            it.seek_to_first().await?;
            let mut out = Vec::new();
            while let Some((k, v)) = it.current() {
                out.push((k.clone(), v.clone()));
                it.advance().await?;
            }
            Ok(out)
        })
    }

    /// The model's answer to `get(user_key, snapshot)`.
    fn model_get<'a>(
        m: &'a Model,
        user_key: &[u8],
        snapshot: u64,
    ) -> Option<(&'a InternalKey, &'a Vec<u8>)> {
        m.range(InternalKey::seek(Bytes::copy_from_slice(user_key), snapshot)..)
            .next()
            .filter(|(k, _)| &k.user_key[..] == user_key)
    }

    /// Valid SST contents: at most one version per (user_key, seq), as the
    /// writer requires.
    fn arb_model() -> impl Strategy<Value = Model> {
        proptest::collection::btree_map(
            (arb_user_key(), prop_oneof![0u64..8, any::<u64>()]),
            (
                crate::key::tests::arb_kind(),
                proptest::collection::vec(any::<u8>(), 0..40),
            ),
            1..150,
        )
        .prop_map(|m| {
            m.into_iter()
                .map(|((uk, seq), (kind, v))| (InternalKey::new(uk, seq, kind), v))
                .collect()
        })
    }

    fn small_opts() -> impl Strategy<Value = SstWriterOptions> {
        (32usize..600, 1usize..20, 1u32..16).prop_map(|(block_size, restart_interval, bpk)| {
            SstWriterOptions {
                block_size,
                restart_interval,
                bloom_bits_per_key: bpk,
            }
        })
    }

    proptest! {
        #[test]
        fn roundtrip_scan_and_meta(m in arb_model(), opts in small_opts(), tail in 0u64..2048) {
            let (bytes, meta) = write(&m, opts);
            prop_assert_eq!(meta.size, bytes.len() as u64);
            prop_assert_eq!(meta.num_entries, m.len() as u64);
            prop_assert_eq!(Some(&meta.first_key), m.keys().next());
            prop_assert_eq!(Some(&meta.last_key), m.keys().next_back());
            prop_assert_eq!(meta.min_seq, m.keys().map(|k| k.seq).min().unwrap_or(0));
            prop_assert_eq!(meta.max_seq, m.keys().map(|k| k.seq).max().unwrap_or(0));

            let r = open(bytes, tail).expect("fresh sst opens");
            let got = scan(&r).expect("fresh sst scans");
            let want: Vec<_> = m.iter().map(|(k, v)| (k.clone(), Bytes::from(v.clone()))).collect();
            prop_assert_eq!(got, want);
        }

        #[test]
        fn get_matches_model(
            m in arb_model(), opts in small_opts(),
            probes in proptest::collection::vec((arb_user_key(), prop_oneof![0u64..10, any::<u64>()]), 1..40),
        ) {
            let (bytes, _) = write(&m, opts);
            let r = open(bytes, 4096).expect("opens");
            for (uk, snap) in probes {
                let got = block_on(r.get(&uk, snap)).expect("get");
                let want = model_get(&m, &uk, snap).map(|(k, v)| (k.clone(), Bytes::from(v.clone())));
                prop_assert_eq!(got, want);
            }
            // Probe every stored version at its own seq. (The generator may
            // produce a Put and a Delete with the same seq, which the engine
            // never does; the model handles that case too.)
            for k in m.keys() {
                let got = block_on(r.get(&k.user_key, k.seq)).expect("get");
                let want = model_get(&m, &k.user_key, k.seq).map(|(k, v)| (k.clone(), Bytes::from(v.clone())));
                prop_assert!(got.is_some());
                prop_assert_eq!(got, want);
            }
        }

        #[test]
        fn seek_matches_model(m in arb_model(), opts in small_opts(), target in arb_internal_key()) {
            let (bytes, _) = write(&m, opts);
            let r = open(bytes, 4096).expect("opens");
            let first = block_on(async {
                let mut it = r.iter();
                it.seek(&target).await?;
                Ok::<_, FormatError>(it.current().map(|(k, v)| (k.clone(), v.clone())))
            }).expect("seek");
            let want = m.range(target..).next().map(|(k, v)| (k.clone(), Bytes::from(v.clone())));
            prop_assert_eq!(first, want);
        }

        /// Every byte is covered by a checksum, so flipping any bit must make
        /// open or a full scan fail; it must never return wrong data.
        #[test]
        fn any_single_bit_flip_is_detected(
            m in arb_model(), opts in small_opts(), tail in 0u64..2048, bit in any::<prop::sample::Index>(),
        ) {
            let (bytes, _) = write(&m, opts);
            let mut raw = bytes.to_vec();
            let i = bit.index(raw.len() * 8);
            raw[i / 8] ^= 1 << (i % 8);
            let res = open(Bytes::from(raw), tail).and_then(|r| scan(&r));
            prop_assert!(res.is_err(), "bit {} flip went undetected", i);
            prop_assert!(res.err().is_some_and(|e| e.is_corruption()));
        }

        #[test]
        fn arbitrary_bytes_never_panic(
            raw in proptest::collection::vec(any::<u8>(), 0..300),
            tail in 0u64..400,
        ) {
            if let Ok(r) = open(Bytes::from(raw), tail) {
                let _ = scan(&r);
                let _ = block_on(r.get(b"k", u64::MAX));
            }
        }
    }

    #[test]
    fn data_blocks_are_cut_at_block_size() {
        // The writer cuts a block as soon as its finished size would reach
        // block_size, so every data block but the last is in
        // [block_size, block_size + one entry). The estimate is exact: a
        // finished block's length equals estimated_size() at the cut.
        const BS: usize = 512;
        let m = many_keys(2000);
        let max_entry = m
            .iter()
            .map(|(k, v)| k.encoded_len() + v.len() + 3 * 10)
            .max()
            .unwrap_or(0);
        let (bytes, _) = write(
            &m,
            SstWriterOptions {
                block_size: BS,
                ..Default::default()
            },
        );
        let r = open(bytes, 1 << 20).expect("opens");
        let mut idx = r.index.iter();
        idx.seek_to_first().expect("index");
        let mut lens = Vec::new();
        while idx.valid() {
            lens.push(BlockHandle::decode_varint(idx.value()).expect("handle").len as usize);
            idx.advance().expect("index");
        }
        assert!(lens.len() > 10, "{} blocks", lens.len());
        let (last, full) = lens.split_last().expect("non-empty");
        for &l in full {
            assert!(
                (BS..BS + max_entry).contains(&l),
                "block of {l} bytes for block_size {BS}"
            );
        }
        assert!(*last > 0 && *last < BS + max_entry);

        // And one huge block size gives one block.
        let (bytes, _) = write(
            &m,
            SstWriterOptions {
                block_size: 1 << 30,
                ..Default::default()
            },
        );
        let r = open(bytes, 1 << 30).expect("opens");
        let mut idx = r.index.iter();
        idx.seek_to_first().expect("index");
        idx.advance().expect("index");
        assert!(!idx.valid(), "exactly one data block");
    }

    #[test]
    fn writer_rejects_misuse() {
        let w = SstWriter::new(SstWriterOptions::default());
        assert_eq!(w.finish().err(), Some(FormatError::EmptySst));

        let ik = |u: &'static [u8], s, kind| InternalKey::new(u, s, kind);
        let mut w = SstWriter::new(SstWriterOptions::default());
        w.add(&ik(b"b", 5, ValueKind::Put), b"1").expect("first");

        // Exact repeat.
        assert_eq!(
            w.add(&ik(b"b", 5, ValueKind::Put), b"again"),
            Err(FormatError::DuplicateKey)
        );
        // Same (user key, seq), other kind: Put(5) then Delete(5) sorts *before*
        // (kind ascending), so it is out of order...
        assert_eq!(
            w.add(&ik(b"b", 5, ValueKind::Delete), b""),
            Err(FormatError::OutOfOrder)
        );
        // ...newer seq of the same user key sorts before older: out of order.
        assert_eq!(
            w.add(&ik(b"b", 9, ValueKind::Put), b"x"),
            Err(FormatError::OutOfOrder)
        );
        // Smaller user key: out of order.
        assert_eq!(
            w.add(&ik(b"a", 1, ValueKind::Put), b"x"),
            Err(FormatError::OutOfOrder)
        );

        // Rejections left no trace: the writer continues from Put(b,5).
        w.add(&ik(b"b", 4, ValueKind::Delete), b"")
            .expect("older version");
        w.add(&ik(b"c", 7, ValueKind::Put), b"2")
            .expect("next user key");
        let (bytes, meta) = w.finish().expect("valid");
        assert_eq!(meta.num_entries, 3);
        assert_eq!((meta.min_seq, meta.max_seq), (4, 7));
        assert_eq!(meta.first_key, ik(b"b", 5, ValueKind::Put));
        assert_eq!(meta.last_key, ik(b"c", 7, ValueKind::Put));
        let r = open(bytes, 4096).expect("opens");
        assert_eq!(scan(&r).expect("scans").len(), 3);
    }

    #[test]
    fn writer_rejects_same_seq_with_higher_kind() {
        // Delete(5) then Put(5) IS strictly increasing in internal-key order
        // (kind ascending), but it is two versions with one identity.
        let mut w = SstWriter::new(SstWriterOptions::default());
        w.add(&InternalKey::new(&b"k"[..], 5, ValueKind::Delete), b"")
            .expect("first");
        assert_eq!(
            w.add(&InternalKey::new(&b"k"[..], 5, ValueKind::Put), b"v"),
            Err(FormatError::DuplicateSeq)
        );
        // The check is per user key: the writer only sees adjacent versions,
        // and all versions of a user key are adjacent, so this suffices to
        // rule out two versions with one (user_key, seq) anywhere in the SST.
        w.add(&InternalKey::new(&b"l"[..], 5, ValueKind::Put), b"v")
            .expect("other key");
    }

    proptest! {
        /// Feeding any sequence of keys: each add succeeds iff the key is
        /// strictly greater than the last *accepted* key and does not share
        /// its (user_key, seq). The accepted subsequence round-trips.
        #[test]
        fn writer_accepts_exactly_the_valid_subsequence(
            keys in proptest::collection::vec(arb_internal_key(), 1..60),
        ) {
            let mut w = SstWriter::new(SstWriterOptions { block_size: 64, ..Default::default() });
            let mut accepted: Vec<InternalKey> = Vec::new();
            for k in &keys {
                let want = match accepted.last() {
                    None => Ok(()),
                    Some(last) if k == last => Err(FormatError::DuplicateKey),
                    Some(last) if k < last => Err(FormatError::OutOfOrder),
                    Some(last) if k.user_key == last.user_key && k.seq == last.seq => Err(FormatError::DuplicateSeq),
                    Some(_) => Ok(()),
                };
                prop_assert_eq!(w.add(k, b"v"), want.clone());
                if want.is_ok() {
                    accepted.push(k.clone());
                }
            }
            let (bytes, meta) = w.finish().expect("at least one accepted");
            prop_assert_eq!(meta.num_entries, accepted.len() as u64);
            let r = open(bytes, 1 << 20).expect("opens");
            let got: Vec<InternalKey> = scan(&r).expect("scans").into_iter().map(|(k, _)| k).collect();
            prop_assert_eq!(got, accepted);
        }
    }

    /// Records every request: `("tail", len)` or `("range", offset, len)`.
    struct Recording {
        data: Bytes,
        log: std::sync::Mutex<Vec<(&'static str, u64, u64)>>,
    }

    impl Recording {
        fn new(data: Bytes) -> Self {
            Recording {
                data,
                log: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn log(&self) -> Vec<(&'static str, u64, u64)> {
            self.log.lock().expect("not poisoned").clone()
        }
    }

    impl ReadAt for Recording {
        fn read_range(
            &self,
            o: u64,
            l: u64,
        ) -> cirrus_runtime::BoxFuture<'_, Result<Bytes, cirrus_runtime::ReadError>> {
            self.log.lock().expect("not poisoned").push(("range", o, l));
            self.data.read_range(o, l)
        }
        fn read_tail(
            &self,
            l: u64,
        ) -> cirrus_runtime::BoxFuture<'_, Result<Tail, cirrus_runtime::ReadError>> {
            self.log.lock().expect("not poisoned").push(("tail", 0, l));
            self.data.read_tail(l)
        }
    }

    fn many_keys(n: u32) -> Model {
        (0..n)
            .map(|i| {
                (
                    InternalKey::new(format!("k{i:05}"), u64::from(i), ValueKind::Put),
                    vec![b'v'; 16],
                )
            })
            .collect()
    }

    #[test]
    fn open_is_one_suffix_read_when_meta_fits_in_tail() {
        let (bytes, _) = write(
            &many_keys(2000),
            SstWriterOptions {
                block_size: 512,
                ..Default::default()
            },
        );
        let src = Recording::new(bytes);
        block_on(SstReader::open(&src, &SstReaderOptions::default())).expect("opens");
        // Exactly one request, a suffix read of tail_read_bytes; the size is
        // learned from its response (no HEAD, no prior knowledge of the size).
        assert_eq!(src.log(), vec![("tail", 0, 256 * 1024)]);
    }

    #[test]
    fn open_takes_exactly_one_more_range_read_when_meta_exceeds_tail() {
        let (bytes, _) = write(
            &many_keys(2000),
            SstWriterOptions {
                block_size: 512,
                ..Default::default()
            },
        );
        let size = bytes.len() as u64;
        let src = Recording::new(bytes);
        let r = block_on(SstReader::open(
            &src,
            &SstReaderOptions {
                tail_read_bytes: 64,
            },
        ))
        .expect("opens");
        let log = src.log();
        assert_eq!(log.len(), 2, "{log:?}");
        assert_eq!(log[0], ("tail", 0, 64));
        // Second read spans [meta_start, size - footer) exactly.
        let (kind, off, len) = log[1];
        assert_eq!(kind, "range");
        assert_eq!(off + len, size - FOOTER_LEN as u64);
        assert_eq!(off, r.data_end);
    }

    #[test]
    fn sst_smaller_than_tail_read_is_fetched_whole_in_one_request() {
        // One entry: the whole SST is ~100 bytes, far below 256 KiB. The
        // suffix read asks for 256 KiB and gets the entire object (S3 does the
        // same for `bytes=-N` with N > size, per RFC 9110 §14.1.2), then the
        // footer, filter and index are all sliced out of that one response.
        let one: Model = [(
            InternalKey::new(&b"only"[..], 1, ValueKind::Put),
            b"v".to_vec(),
        )]
        .into();
        let (bytes, _) = write(&one, SstWriterOptions::default());
        let size = bytes.len() as u64;
        assert!(size < 256);
        let src = Recording::new(bytes);
        let r =
            Arc::new(block_on(SstReader::open(&src, &SstReaderOptions::default())).expect("opens"));
        assert_eq!(src.log(), vec![("tail", 0, 256 * 1024)]);
        assert_eq!(r.size(), size);
        // A tail_read_bytes below the footer size is clamped up to it.
        let src2 = Recording::new(src.data.clone());
        block_on(SstReader::open(
            &src2,
            &SstReaderOptions { tail_read_bytes: 1 },
        ))
        .expect("opens");
        assert_eq!(src2.log()[0], ("tail", 0, FOOTER_LEN as u64));
        // Data reads still work (they are separate range reads).
        let got = block_on(r.get(b"only", 1)).expect("get");
        assert_eq!(got.map(|(_, v)| v), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn objects_too_small_or_misreporting_size_are_rejected() {
        // Smaller than a footer.
        assert!(open(Bytes::from_static(b"tiny"), 1024).is_err_and(|e| e.is_corruption()));
        assert!(open(Bytes::new(), 1024).is_err_and(|e| e.is_corruption()));

        // A source whose tail response disagrees with the size it reports.
        struct Lying(Bytes);
        impl ReadAt for Lying {
            fn read_range(
                &self,
                o: u64,
                l: u64,
            ) -> cirrus_runtime::BoxFuture<'_, Result<Bytes, cirrus_runtime::ReadError>>
            {
                self.0.read_range(o, l)
            }
            fn read_tail(
                &self,
                l: u64,
            ) -> cirrus_runtime::BoxFuture<'_, Result<Tail, cirrus_runtime::ReadError>>
            {
                let t = Tail {
                    bytes: self.0.clone(),
                    object_size: self.0.len() as u64 + 10,
                };
                let _ = l;
                Box::pin(std::future::ready(Ok(t)))
            }
        }
        let one: Model = [(InternalKey::new(&b"k"[..], 1, ValueKind::Put), vec![])].into();
        let (bytes, _) = write(&one, SstWriterOptions::default());
        let res = block_on(SstReader::open(Lying(bytes), &SstReaderOptions::default()));
        assert!(res.is_err_and(|e| e.is_corruption()));
    }

    #[test]
    fn bloom_skips_data_reads_for_absent_keys() {
        let m: Model = (0..500u32)
            .map(|i| {
                (
                    InternalKey::new(format!("present{i}"), 1, ValueKind::Put),
                    vec![],
                )
            })
            .collect();
        let (bytes, _) = write(&m, SstWriterOptions::default());
        let r = open(bytes, 1 << 20).expect("opens");
        let skipped = (0..500u32)
            .filter(|i| !r.may_contain(format!("absent{i}").as_bytes()))
            .count();
        assert!(
            skipped > 480,
            "bloom filter only ruled out {skipped}/500 absent keys"
        );
    }
}
