//! The SST half of the read path (CLAUDE.md §4.7), shared by the writer's
//! [`Db`](crate::Db) and read [`Replica`](crate::Replica)s, so both read in
//! exactly the same order: L0 newest first, then sorted runs newest first
//! (within a run, binary search by key range), first match wins
//! (docs/design.md §8.1).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use cirrus_cache::{BlockCache, CachedReader};
use cirrus_core::{MergingIterator, SourceIter, VisibleIter};
use cirrus_format::{Manifest, SstId, SstReader, SstReaderOptions, ValueKind};
use cirrus_storage::{ObjectReader, ObjectStore};

use crate::Error;
use crate::db::sst_key;

pub(crate) type Reader = CachedReader<ObjectReader<Arc<dyn ObjectStore>>>;
pub(crate) type Sst = SstReader<Reader>;
pub(crate) type Source = SourceIter<Reader>;

/// Open SST readers, each opened (footer, index, filter) on first use and
/// kept. Data blocks are read through the block cache.
pub(crate) struct SstSet {
    store: Arc<dyn ObjectStore>,
    root: String,
    opts: SstReaderOptions,
    cache: Arc<BlockCache>,
    open: Mutex<BTreeMap<SstId, Arc<Sst>>>,
}

impl SstSet {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        root: String,
        opts: SstReaderOptions,
        cache: Arc<BlockCache>,
    ) -> Self {
        SstSet {
            store,
            root,
            opts,
            cache,
            open: Mutex::new(BTreeMap::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<SstId, Arc<Sst>>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn cache(&self) -> &Arc<BlockCache> {
        &self.cache
    }

    /// The reader for `id`, opening it on first use.
    pub async fn get(&self, id: SstId) -> Result<Arc<Sst>, Error> {
        if let Some(r) = self.lock().get(&id) {
            return Ok(Arc::clone(r));
        }
        let object = ObjectReader::new(Arc::clone(&self.store), sst_key(&self.root, id));
        let reader = self.cache.reader(id.as_u128(), object);
        let sst = Arc::new(SstReader::open(reader, &self.opts).await?);
        Ok(Arc::clone(self.lock().entry(id).or_insert(sst)))
    }

    /// Opens every SST `m` references (so reads at `m` need no more opens).
    pub async fn open_all(&self, m: &Manifest) -> Result<(), Error> {
        for info in m.all_ssts() {
            self.get(info.id).await?;
        }
        Ok(())
    }

    /// Forgets readers for SSTs `m` doesn't reference. Reads in flight keep
    /// theirs alive (`Arc`).
    pub fn retain_only(&self, m: &Manifest) {
        let keep: Vec<SstId> = m.all_ssts().map(|s| s.id).collect();
        self.lock().retain(|id, _| keep.contains(id));
    }

    pub fn open_count(&self) -> usize {
        self.lock().len()
    }
}

/// The SSTs that may hold `user_key`, in read order.
pub(crate) fn point_candidates(m: &Manifest, user_key: &[u8]) -> Vec<SstId> {
    let l0 = m.l0.iter().map(|i| i.id);
    let runs = m.sorted_runs.iter().filter_map(|r| {
        // SSTs in a run are ascending and non-overlapping: the only
        // candidate is the first whose last key is >= user_key.
        let i = r
            .ssts
            .partition_point(|s| &s.last_key.user_key[..] < user_key);
        r.ssts
            .get(i)
            .filter(|s| &s.first_key.user_key[..] <= user_key)
            .map(|s| s.id)
    });
    l0.chain(runs).collect()
}

/// The first entry for `user_key` among `candidates` (in read order):
/// `Some(Some(v))` a value, `Some(None)` a tombstone, `None` not found.
/// Bloom filters skip SSTs that can't hold the key.
pub(crate) async fn get_in(
    set: &SstSet,
    candidates: &[SstId],
    user_key: &[u8],
) -> Result<Option<Option<Bytes>>, Error> {
    for &id in candidates {
        let sst = set.get(id).await?;
        if let Some((k, v)) = sst.get(user_key, cirrus_format::key::MAX_SEQ).await? {
            return Ok(Some(match k.kind {
                ValueKind::Put => Some(v),
                ValueKind::Delete => None,
            }));
        }
    }
    Ok(None)
}

/// One iterator source per SST `ids` names.
pub(crate) async fn sources(set: &SstSet, ids: &[SstId]) -> Result<Vec<Source>, Error> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(SourceIter::Sst(set.get(id).await?.iter()));
    }
    Ok(out)
}

/// Every visible `(key, value)` with `start <= key < end` over `children`
/// (given newest first), ignoring versions with seq above `snapshot`.
pub(crate) async fn range(
    children: Vec<Source>,
    start: &[u8],
    end: Option<&[u8]>,
    snapshot: u64,
) -> Result<Vec<(Bytes, Bytes)>, Error> {
    let mut it = VisibleIter::new(MergingIterator::new(children), snapshot);
    it.seek(start).await?;
    let mut out = Vec::new();
    while let Some((k, v)) = it.current() {
        if end.is_some_and(|e| &k[..] >= e) {
            break;
        }
        out.push((k.clone(), v.clone()));
        it.advance().await?;
    }
    Ok(out)
}
