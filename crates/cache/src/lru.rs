use std::collections::BTreeMap;

/// A byte-bounded LRU. Deterministic: recency is a counter and both maps are
/// `BTreeMap`s, so eviction order depends only on the sequence of calls.
#[derive(Debug)]
pub(crate) struct Lru<K: Ord + Copy, V> {
    limit: u64,
    used: u64,
    tick: u64,
    /// key → (value, charge in bytes, last-use tick)
    entries: BTreeMap<K, (V, u64, u64)>,
    /// last-use tick → key; the first entry is the least recently used.
    order: BTreeMap<u64, K>,
}

impl<K: Ord + Copy, V> Lru<K, V> {
    pub(crate) fn new(limit: u64) -> Self {
        Lru {
            limit,
            used: 0,
            tick: 0,
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
        }
    }

    pub(crate) fn used(&self) -> u64 {
        self.used
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn contains(&self, k: &K) -> bool {
        self.entries.contains_key(k)
    }

    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    /// Looks up `k` and marks it most recently used.
    pub(crate) fn get(&mut self, k: &K) -> Option<&V> {
        let t = self.next_tick();
        let (_, _, last) = self.entries.get_mut(k)?;
        self.order.remove(last);
        *last = t;
        self.order.insert(t, *k);
        self.entries.get(k).map(|(v, _, _)| v)
    }

    pub(crate) fn remove(&mut self, k: &K) -> Option<V> {
        let (v, charge, last) = self.entries.remove(k)?;
        self.order.remove(&last);
        self.used -= charge;
        Some(v)
    }

    /// Inserts `k` (replacing any old value) as most recently used, evicting
    /// least-recently-used entries until `used <= limit`. Returns the evicted
    /// entries, or `None` (and changes nothing) if `charge` alone exceeds the
    /// limit.
    pub(crate) fn insert(&mut self, k: K, v: V, charge: u64) -> Option<Vec<(K, V)>> {
        if charge > self.limit {
            return None;
        }
        self.remove(&k);
        let mut evicted = Vec::new();
        while self.used + charge > self.limit {
            let Some((_, victim)) = self.order.pop_first() else {
                break;
            };
            if let Some((v, c, _)) = self.entries.remove(&victim) {
                self.used -= c;
                evicted.push((victim, v));
            }
        }
        let t = self.next_tick();
        self.entries.insert(k, (v, charge, t));
        self.order.insert(t, k);
        self.used += charge;
        Some(evicted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_least_recently_used_first() {
        let mut l = Lru::new(30);
        assert_eq!(l.insert(1, 'a', 10), Some(vec![]));
        assert_eq!(l.insert(2, 'b', 10), Some(vec![]));
        assert_eq!(l.insert(3, 'c', 10), Some(vec![]));
        assert_eq!(l.get(&1), Some(&'a')); // 2 is now the LRU
        assert_eq!(l.insert(4, 'd', 10), Some(vec![(2, 'b')]));
        assert_eq!(l.insert(5, 'e', 20), Some(vec![(3, 'c'), (1, 'a')]));
        assert_eq!(l.used(), 30);
        assert_eq!(l.len(), 2);
    }

    #[test]
    fn oversized_insert_changes_nothing() {
        let mut l = Lru::new(10);
        l.insert(1, (), 5);
        assert_eq!(l.insert(2, (), 11), None);
        assert!(l.contains(&1) && !l.contains(&2));
        assert_eq!(l.used(), 5);
    }

    #[test]
    fn an_entry_exactly_the_limit_fits() {
        let mut l = Lru::new(10);
        l.insert(1, (), 4);
        assert_eq!(l.insert(2, (), 10), Some(vec![(1, ())]));
        assert_eq!(l.used(), 10);
    }

    #[test]
    fn reinsert_replaces_charge() {
        let mut l = Lru::new(10);
        l.insert(1, 'a', 8);
        assert_eq!(l.insert(1, 'b', 3), Some(vec![]));
        assert_eq!(l.used(), 3);
        assert_eq!(l.remove(&1), Some('b'));
        assert_eq!(l.used(), 0);
        assert_eq!(l.remove(&1), None);
    }
}
