//! The memtable: an ordered map of internal key → value (CLAUDE.md §4.3).
//!
//! It keeps every version. Visibility at a snapshot is decided by readers
//! ([`Memtable::get`], [`crate::VisibleIter`]), so iterators stay correct
//! while writes keep arriving: a new write always has a seq above any
//! snapshot taken before it.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use bytes::Bytes;
use cirrus_format::{InternalKey, SstMeta, SstWriter, SstWriterOptions, ValueKind};

use crate::Error;

/// Rough per-entry bookkeeping cost, for [`Memtable::approximate_bytes`].
const ENTRY_OVERHEAD: u64 = 48;

/// Result of a point lookup in one layer of the LSM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lookup {
    /// The newest visible version is a put.
    Value { seq: u64, value: Bytes },
    /// The newest visible version is a tombstone. Stop searching older layers.
    Deleted { seq: u64 },
}

#[derive(Debug, Default)]
pub struct Memtable {
    map: RwLock<BTreeMap<InternalKey, Bytes>>,
    approx_bytes: AtomicU64,
}

impl Memtable {
    pub fn new() -> Self {
        Self::default()
    }

    fn read(&self) -> RwLockReadGuard<'_, BTreeMap<InternalKey, Bytes>> {
        // A panic while holding the lock cannot leave the BTreeMap half-updated
        // in a way that matters to us (inserts are single calls), so recover.
        self.map.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Inserts an entry. The engine assigns unique, increasing seqs; inserting
    /// the same `(user_key, seq, kind)` twice replaces the value (this happens
    /// harmlessly when WAL replay re-applies a write).
    pub fn insert(&self, key: InternalKey, value: Bytes) {
        let size = key.user_key.len() as u64 + value.len() as u64 + ENTRY_OVERHEAD;
        let mut map = self.map.write().unwrap_or_else(PoisonError::into_inner);
        if map.insert(key, value).is_none() {
            self.approx_bytes.fetch_add(size, Ordering::Relaxed);
        }
    }

    pub fn put(&self, user_key: impl Into<Bytes>, seq: u64, value: impl Into<Bytes>) {
        self.insert(
            InternalKey::new(user_key, seq, ValueKind::Put),
            value.into(),
        );
    }

    pub fn delete(&self, user_key: impl Into<Bytes>, seq: u64) {
        self.insert(
            InternalKey::new(user_key, seq, ValueKind::Delete),
            Bytes::new(),
        );
    }

    /// The newest version of `user_key` with `seq <= snapshot_seq`, if any.
    pub fn get(&self, user_key: &[u8], snapshot_seq: u64) -> Option<Lookup> {
        let seek = InternalKey::seek(Bytes::copy_from_slice(user_key), snapshot_seq);
        let map = self.read();
        let (k, v) = map.range(seek..).next()?;
        if &k.user_key[..] != user_key {
            return None;
        }
        Some(match k.kind {
            ValueKind::Put => Lookup::Value {
                seq: k.seq,
                value: v.clone(),
            },
            ValueKind::Delete => Lookup::Deleted { seq: k.seq },
        })
    }

    /// Approximate memory use, compared against `memtable_bytes` to decide
    /// when to freeze (CLAUDE.md §4.3).
    pub fn approximate_bytes(&self) -> u64 {
        self.approx_bytes.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.read().is_empty()
    }

    /// The highest seq stored, if any.
    pub fn max_seq(&self) -> Option<u64> {
        self.read().keys().map(|k| k.seq).max()
    }

    /// Writes every entry (all versions) to an SST. Returns `None` for an
    /// empty memtable. Call on a frozen memtable.
    pub fn build_sst(&self, opts: SstWriterOptions) -> Result<Option<(Bytes, SstMeta)>, Error> {
        let map = self.read();
        if map.is_empty() {
            return Ok(None);
        }
        let mut w = SstWriter::new(opts);
        for (k, v) in map.iter() {
            w.add(k, v)?;
        }
        Ok(Some(w.finish()?))
    }

    /// A cursor over all versions in internal-key order.
    pub fn iter(self: &Arc<Self>) -> MemtableIter {
        MemtableIter {
            table: Arc::clone(self),
            current: None,
        }
    }
}

/// Cursor over a memtable. It re-seeks under a short read lock on every step
/// rather than holding the lock, so it never blocks writers and is safe to
/// hold across `.await`.
#[derive(Debug)]
pub struct MemtableIter {
    table: Arc<Memtable>,
    current: Option<(InternalKey, Bytes)>,
}

impl MemtableIter {
    pub fn current(&self) -> Option<(&InternalKey, &Bytes)> {
        self.current.as_ref().map(|(k, v)| (k, v))
    }

    fn first_in(&mut self, lower: Bound<&InternalKey>) {
        let map = self.table.read();
        self.current = map
            .range::<InternalKey, _>((lower, Bound::Unbounded))
            .next()
            .map(|(k, v)| (k.clone(), v.clone()));
    }

    pub fn seek_to_first(&mut self) {
        self.first_in(Bound::Unbounded);
    }

    pub fn seek(&mut self, target: &InternalKey) {
        self.first_in(Bound::Included(target));
    }

    pub fn advance(&mut self) {
        if let Some((k, _)) = self.current.take() {
            self.first_in(Bound::Excluded(&k));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// Version history of one user key: (seq, value or None for a delete).
    type History = Vec<(u64, Option<Vec<u8>>)>;

    #[derive(Clone, Debug)]
    enum Op {
        Put(Vec<u8>, Vec<u8>),
        Delete(Vec<u8>),
    }

    fn arb_op() -> impl Strategy<Value = Op> {
        let key = proptest::collection::vec(0u8..3, 0..3);
        prop_oneof![
            (key.clone(), proptest::collection::vec(any::<u8>(), 0..4))
                .prop_map(|(k, v)| Op::Put(k, v)),
            key.prop_map(Op::Delete),
        ]
    }

    proptest! {
        /// Model: for each user key, the full version history.
        #[test]
        fn get_matches_version_history(ops in proptest::collection::vec(arb_op(), 0..80),
                                       probes in proptest::collection::vec((proptest::collection::vec(0u8..3, 0..3), 0u64..90), 0..30)) {
            let mt = Memtable::new();
            let mut history: BTreeMap<Vec<u8>, History> = BTreeMap::new();
            for (i, op) in ops.iter().enumerate() {
                let seq = i as u64 + 1;
                match op {
                    Op::Put(k, v) => { mt.put(k.clone(), seq, v.clone()); history.entry(k.clone()).or_default().push((seq, Some(v.clone()))); }
                    Op::Delete(k) => { mt.delete(k.clone(), seq); history.entry(k.clone()).or_default().push((seq, None)); }
                }
            }
            prop_assert_eq!(mt.len(), ops.len());
            for (k, snap) in probes {
                let want = history.get(&k).and_then(|h| h.iter().rev().find(|(s, _)| *s <= snap)).map(|(s, v)| match v {
                    Some(v) => Lookup::Value { seq: *s, value: Bytes::from(v.clone()) },
                    None => Lookup::Deleted { seq: *s },
                });
                prop_assert_eq!(mt.get(&k, snap), want);
            }
        }

        #[test]
        fn iter_yields_sorted_entries(ops in proptest::collection::vec(arb_op(), 0..60)) {
            let mt = Arc::new(Memtable::new());
            for (i, op) in ops.iter().enumerate() {
                match op {
                    Op::Put(k, v) => mt.put(k.clone(), i as u64 + 1, v.clone()),
                    Op::Delete(k) => mt.delete(k.clone(), i as u64 + 1),
                }
            }
            let mut it = mt.iter();
            it.seek_to_first();
            let mut keys = Vec::new();
            while let Some((k, _)) = it.current() {
                keys.push(k.clone());
                it.advance();
            }
            prop_assert_eq!(keys.len(), ops.len());
            prop_assert!(keys.windows(2).all(|w| w[0] < w[1]));
        }
    }

    #[test]
    fn iterator_survives_concurrent_inserts() {
        let mt = Arc::new(Memtable::new());
        mt.put(&b"a"[..], 1, &b"1"[..]);
        mt.put(&b"c"[..], 2, &b"2"[..]);
        let mut it = mt.iter();
        it.seek_to_first();
        assert_eq!(
            it.current().map(|(k, _)| k.user_key.clone()),
            Some(Bytes::from_static(b"a"))
        );
        mt.put(&b"b"[..], 3, &b"3"[..]);
        it.advance();
        assert_eq!(
            it.current().map(|(k, _)| k.user_key.clone()),
            Some(Bytes::from_static(b"b"))
        );
    }

    #[test]
    fn build_sst_roundtrips() {
        let mt = Memtable::new();
        assert_eq!(mt.build_sst(SstWriterOptions::default()), Ok(None));
        mt.put(&b"k"[..], 1, &b"v1"[..]);
        mt.delete(&b"k"[..], 2);
        let (bytes, meta) = mt
            .build_sst(SstWriterOptions::default())
            .expect("ok")
            .expect("non-empty");
        assert_eq!(meta.num_entries, 2);
        assert_eq!((meta.min_seq, meta.max_seq), (1, 2));
        let r =
            cirrus_runtime::block_on(cirrus_format::SstReader::open(bytes, &Default::default()))
                .expect("opens");
        let got = cirrus_runtime::block_on(r.get(b"k", 1)).expect("get");
        assert_eq!(got.map(|(_, v)| v), Some(Bytes::from_static(b"v1")));
        let got = cirrus_runtime::block_on(r.get(b"k", 5)).expect("get");
        assert_eq!(got.map(|(k, _)| k.kind), Some(ValueKind::Delete));
    }
}
