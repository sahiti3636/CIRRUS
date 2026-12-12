//! The iterator stack: sources ([`MemtableIter`], [`SstIter`]) →
//! [`MergingIterator`] (all versions, merged, deduplicated) →
//! [`VisibleIter`] (one visible value per user key at a snapshot).

use std::future::Future;

use bytes::Bytes;
use cirrus_format::{InternalKey, SstIter, ValueKind};
use cirrus_runtime::ReadAt;

use crate::{Error, MemtableIter};

/// An async cursor over internal-key/value entries in internal-key order.
/// After an error the iterator is invalid (`current()` is `None`).
pub trait KvIterator: Send {
    /// The current entry, or `None` when exhausted (or not yet positioned).
    fn current(&self) -> Option<(&InternalKey, &Bytes)>;
    fn seek_to_first(&mut self) -> impl Future<Output = Result<(), Error>> + Send;
    /// Positions at the first entry `>= target`.
    fn seek(&mut self, target: &InternalKey) -> impl Future<Output = Result<(), Error>> + Send;
    fn advance(&mut self) -> impl Future<Output = Result<(), Error>> + Send;
}

impl KvIterator for MemtableIter {
    fn current(&self) -> Option<(&InternalKey, &Bytes)> {
        MemtableIter::current(self)
    }

    async fn seek_to_first(&mut self) -> Result<(), Error> {
        MemtableIter::seek_to_first(self);
        Ok(())
    }

    async fn seek(&mut self, target: &InternalKey) -> Result<(), Error> {
        MemtableIter::seek(self, target);
        Ok(())
    }

    async fn advance(&mut self) -> Result<(), Error> {
        MemtableIter::advance(self);
        Ok(())
    }
}

impl<R: ReadAt> KvIterator for SstIter<R> {
    fn current(&self) -> Option<(&InternalKey, &Bytes)> {
        SstIter::current(self)
    }

    async fn seek_to_first(&mut self) -> Result<(), Error> {
        Ok(SstIter::seek_to_first(self).await?)
    }

    async fn seek(&mut self, target: &InternalKey) -> Result<(), Error> {
        Ok(SstIter::seek(self, target).await?)
    }

    async fn advance(&mut self) -> Result<(), Error> {
        Ok(SstIter::advance(self).await?)
    }
}

/// A memtable or SST source, so one [`MergingIterator`] can hold both without
/// boxing.
#[derive(Debug)]
pub enum SourceIter<R> {
    Memtable(MemtableIter),
    Sst(SstIter<R>),
}

impl<R: ReadAt> KvIterator for SourceIter<R> {
    fn current(&self) -> Option<(&InternalKey, &Bytes)> {
        match self {
            SourceIter::Memtable(i) => KvIterator::current(i),
            SourceIter::Sst(i) => KvIterator::current(i),
        }
    }

    async fn seek_to_first(&mut self) -> Result<(), Error> {
        match self {
            SourceIter::Memtable(i) => KvIterator::seek_to_first(i).await,
            SourceIter::Sst(i) => KvIterator::seek_to_first(i).await,
        }
    }

    async fn seek(&mut self, target: &InternalKey) -> Result<(), Error> {
        match self {
            SourceIter::Memtable(i) => KvIterator::seek(i, target).await,
            SourceIter::Sst(i) => KvIterator::seek(i, target).await,
        }
    }

    async fn advance(&mut self) -> Result<(), Error> {
        match self {
            SourceIter::Memtable(i) => KvIterator::advance(i).await,
            SourceIter::Sst(i) => KvIterator::advance(i).await,
        }
    }
}

/// Merges sources into one stream in internal-key order.
///
/// Sources are given **newest first** (memtable, frozen memtables, L0 newest
/// first, then sorted runs). If two sources hold the same internal key (e.g.
/// WAL replay re-inserted a write that is also in an L0 SST), it is yielded
/// once, with the value from the earliest (newest) source.
///
/// Uses a linear scan over children: there are few sources (tens), and it
/// keeps tie-breaking trivially deterministic.
#[derive(Debug)]
pub struct MergingIterator<I> {
    children: Vec<I>,
    current: Option<usize>,
}

impl<I: KvIterator> MergingIterator<I> {
    pub fn new(children: Vec<I>) -> Self {
        MergingIterator {
            children,
            current: None,
        }
    }

    fn pick(&mut self) {
        let mut best: Option<(usize, &InternalKey)> = None;
        for (i, c) in self.children.iter().enumerate() {
            if let Some((k, _)) = c.current() {
                if best.is_none_or(|(_, bk)| k < bk) {
                    best = Some((i, k));
                }
            }
        }
        self.current = best.map(|(i, _)| i);
    }

    async fn run(&mut self, r: Result<(), Error>) -> Result<(), Error> {
        match r {
            Ok(()) => {
                self.pick();
                Ok(())
            }
            Err(e) => {
                self.current = None;
                Err(e)
            }
        }
    }
}

impl<I: KvIterator> KvIterator for MergingIterator<I> {
    fn current(&self) -> Option<(&InternalKey, &Bytes)> {
        self.current
            .and_then(|i| self.children.get(i))
            .and_then(|c| c.current())
    }

    async fn seek_to_first(&mut self) -> Result<(), Error> {
        let mut r = Ok(());
        for c in &mut self.children {
            r = c.seek_to_first().await;
            if r.is_err() {
                break;
            }
        }
        self.run(r).await
    }

    async fn seek(&mut self, target: &InternalKey) -> Result<(), Error> {
        let mut r = Ok(());
        for c in &mut self.children {
            r = c.seek(target).await;
            if r.is_err() {
                break;
            }
        }
        self.run(r).await
    }

    async fn advance(&mut self) -> Result<(), Error> {
        let Some(key) = KvIterator::current(self).map(|(k, _)| k.clone()) else {
            return Ok(());
        };
        let mut r = Ok(());
        for c in &mut self.children {
            if c.current().is_some_and(|(k, _)| *k == key) {
                r = c.advance().await;
                if r.is_err() {
                    break;
                }
            }
        }
        self.run(r).await
    }
}

/// User-level view at a snapshot: for each user key, the newest version with
/// `seq <= snapshot`, skipping tombstones and older versions.
#[derive(Debug)]
pub struct VisibleIter<I> {
    inner: I,
    snapshot_seq: u64,
    current: Option<(Bytes, Bytes)>,
}

impl<I: KvIterator> VisibleIter<I> {
    pub fn new(inner: I, snapshot_seq: u64) -> Self {
        VisibleIter {
            inner,
            snapshot_seq,
            current: None,
        }
    }

    /// `(user_key, value)` of the current visible entry.
    pub fn current(&self) -> Option<(&Bytes, &Bytes)> {
        self.current.as_ref().map(|(k, v)| (k, v))
    }

    pub async fn seek_to_first(&mut self) -> Result<(), Error> {
        let r = self.inner.seek_to_first().await;
        self.settle(r, None).await
    }

    /// Positions at the first visible user key `>= user_key`.
    pub async fn seek(&mut self, user_key: &[u8]) -> Result<(), Error> {
        let target = InternalKey::seek(Bytes::copy_from_slice(user_key), self.snapshot_seq);
        let r = self.inner.seek(&target).await;
        self.settle(r, None).await
    }

    pub async fn advance(&mut self) -> Result<(), Error> {
        let Some((done, _)) = self.current.take() else {
            return Ok(());
        };
        let r = self.inner.advance().await;
        self.settle(r, Some(done)).await
    }

    /// Skips to the next user key that has a visible put. `done` is a user
    /// key whose newest visible version was already handled.
    async fn settle(&mut self, r: Result<(), Error>, mut done: Option<Bytes>) -> Result<(), Error> {
        self.current = None;
        r?;
        while let Some((k, v)) = self.inner.current() {
            let skip = k.seq > self.snapshot_seq || done.as_ref().is_some_and(|d| *d == k.user_key);
            if !skip {
                if k.kind == ValueKind::Put {
                    self.current = Some((k.user_key.clone(), v.clone()));
                    return Ok(());
                }
                // Newest visible version is a tombstone: hide older versions.
                done = Some(k.user_key.clone());
            }
            self.inner.advance().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Memtable;
    use cirrus_format::{SstReader, SstWriter, SstWriterOptions};
    use cirrus_runtime::block_on;
    use proptest::prelude::*;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// One write: user key, value (None = delete). Its seq is its index + 1.
    type Write = (Vec<u8>, Option<Vec<u8>>);

    fn arb_writes() -> impl Strategy<Value = Vec<Write>> {
        proptest::collection::vec(
            (
                proptest::collection::vec(0u8..4, 0..3),
                proptest::option::weighted(0.7, proptest::collection::vec(any::<u8>(), 0..4)),
            ),
            0..80,
        )
    }

    fn entry(i: usize, w: &Write) -> (InternalKey, Bytes) {
        let kind = if w.1.is_some() {
            ValueKind::Put
        } else {
            ValueKind::Delete
        };
        (
            InternalKey::new(w.0.clone(), i as u64 + 1, kind),
            Bytes::from(w.1.clone().unwrap_or_default()),
        )
    }

    /// Builds sources: each write goes to source `placement[i] % n`; writes
    /// with `dup[i]` also go to the next source, to exercise dedup.
    fn build_sources(
        writes: &[Write],
        n: usize,
        placement: &[usize],
        dup: &[bool],
        sst_mask: u8,
    ) -> Vec<SourceIter<Bytes>> {
        let mut per: Vec<BTreeMap<InternalKey, Bytes>> = vec![BTreeMap::new(); n];
        for (i, w) in writes.iter().enumerate() {
            let (k, v) = entry(i, w);
            let p = placement.get(i).copied().unwrap_or(0) % n;
            per[p].insert(k.clone(), v.clone());
            if dup.get(i).copied().unwrap_or(false) {
                per[(p + 1) % n].insert(k, v);
            }
        }
        per.into_iter()
            .enumerate()
            .map(|(s, entries)| {
                if sst_mask & (1 << s) != 0 && !entries.is_empty() {
                    let mut w = SstWriter::new(SstWriterOptions {
                        block_size: 64,
                        ..Default::default()
                    });
                    for (k, v) in &entries {
                        w.add(k, v).expect("sorted");
                    }
                    let (bytes, _) = w.finish().expect("non-empty");
                    let r = Arc::new(
                        block_on(SstReader::open(bytes, &Default::default())).expect("opens"),
                    );
                    SourceIter::Sst(r.iter())
                } else {
                    let mt = Arc::new(Memtable::new());
                    for (k, v) in entries {
                        mt.insert(k, v);
                    }
                    SourceIter::Memtable(mt.iter())
                }
            })
            .collect()
    }

    /// Reference model: user key → value visible at `snap`.
    fn model(writes: &[Write], snap: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut m = BTreeMap::new();
        for (i, (k, v)) in writes.iter().enumerate() {
            if i as u64 + 1 > snap {
                break;
            }
            match v {
                Some(v) => {
                    m.insert(k.clone(), v.clone());
                }
                None => {
                    m.remove(k);
                }
            }
        }
        m
    }

    fn scan_all(
        it: &mut VisibleIter<MergingIterator<SourceIter<Bytes>>>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        block_on(async {
            it.seek_to_first().await.expect("scan");
            let mut out = Vec::new();
            while let Some((k, v)) = it.current() {
                out.push((k.to_vec(), v.to_vec()));
                it.advance().await.expect("scan");
            }
            out
        })
    }

    proptest! {
        #[test]
        fn merged_scan_matches_model(
            writes in arb_writes(),
            n in 1usize..5,
            placement in proptest::collection::vec(any::<usize>(), 80),
            dup in proptest::collection::vec(proptest::bool::weighted(0.15), 80),
            sst_mask: u8,
            snap_frac in 0.0f64..=1.2,
        ) {
            let snap = ((writes.len() as f64) * snap_frac) as u64;
            let sources = build_sources(&writes, n, &placement, &dup, sst_mask);
            let mut it = VisibleIter::new(MergingIterator::new(sources), snap);
            let got = scan_all(&mut it);
            let want: Vec<_> = model(&writes, snap).into_iter().collect();
            prop_assert_eq!(got, want);
        }

        #[test]
        fn merged_iterator_yields_each_internal_key_once_in_order(
            writes in arb_writes(),
            n in 1usize..5,
            placement in proptest::collection::vec(any::<usize>(), 80),
            dup in proptest::collection::vec(proptest::bool::weighted(0.3), 80),
            sst_mask: u8,
        ) {
            let sources = build_sources(&writes, n, &placement, &dup, sst_mask);
            let mut m = MergingIterator::new(sources);
            let keys = block_on(async {
                m.seek_to_first().await.expect("ok");
                let mut keys = Vec::new();
                while let Some((k, _)) = KvIterator::current(&m) {
                    keys.push(k.clone());
                    m.advance().await.expect("ok");
                }
                keys
            });
            prop_assert_eq!(keys.len(), writes.len());
            prop_assert!(keys.windows(2).all(|w| w[0] < w[1]));
        }

        #[test]
        fn visible_seek_matches_model(
            writes in arb_writes(),
            n in 1usize..4,
            placement in proptest::collection::vec(any::<usize>(), 80),
            sst_mask: u8,
            target in proptest::collection::vec(0u8..4, 0..3),
            snap in 0u64..90,
        ) {
            let sources = build_sources(&writes, n, &placement, &[], sst_mask);
            let mut it = VisibleIter::new(MergingIterator::new(sources), snap);
            let got = block_on(async {
                it.seek(&target).await.expect("seek");
                it.current().map(|(k, v)| (k.to_vec(), v.to_vec()))
            });
            let want = model(&writes, snap).range(target..).next().map(|(k, v)| (k.clone(), v.clone()));
            prop_assert_eq!(got, want);
        }
    }
}
