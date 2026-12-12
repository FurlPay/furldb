//! Result cache with generation-based invalidation.
//!
//! # Why not a plain `HashMap`
//!
//! A cached aggregate becomes wrong the moment its source changes. The naive
//! fix — walk the map and delete every entry on write — costs `O(entries)` per
//! write, which is unacceptable when writes arrive in batches.
//!
//! A generation counter makes invalidation `O(1)`: bump the generation, and
//! every entry stamped with an older generation is treated as absent. Stale
//! entries are reclaimed lazily on lookup or by [`ResultCache::sweep`].
//!
//! # What this cache must not do
//!
//! It must never serve a value computed from a superseded state. That is why
//! `get` compares generations on every access rather than trusting the key.
//! The cost is one `u64` comparison; the alternative is a dashboard showing a
//! total that no longer exists.

use std::collections::HashMap;
use std::hash::Hash;

#[derive(Debug)]
pub struct ResultCache<K, V> {
    map: HashMap<K, (u64, V)>,
    generation: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl<K: Hash + Eq + Clone, V: Clone> Default for ResultCache<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Hash + Eq + Clone, V: Clone> ResultCache<K, V> {
    pub fn new() -> Self {
        Self {
            map: HashMap::new(),
            generation: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Look up a value. Returns `None` if absent **or** stale.
    pub fn get(&mut self, key: &K) -> Option<&V> {
        match self.map.get(key) {
            Some((gen, _)) if *gen == self.generation => {
                self.hits += 1;
                Some(&self.map.get(key).expect("just checked").1)
            }
            Some(_) => {
                self.misses += 1;
                self.evictions += 1;
                self.map.remove(key);
                None
            }
            None => {
                self.misses += 1;
                None
            }
        }
    }

    pub fn insert(&mut self, key: K, value: V) {
        self.map.insert(key, (self.generation, value));
    }

    /// Invalidate everything. `O(1)`; memory is reclaimed lazily.
    pub fn invalidate_all(&mut self) {
        self.generation = self.generation.wrapping_add(1);
    }

    /// Drop stale entries now. Call after a batch of writes settles, not per
    /// write.
    pub fn sweep(&mut self) -> usize {
        let gen = self.generation;
        let before = self.map.len();
        self.map.retain(|_, (g, _)| *g == gen);
        before - self.map.len()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// `(hits, misses, evictions)`.
    pub fn stats(&self) -> (u64, u64, u64) {
        (self.hits, self.misses, self.evictions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hit_after_insert() {
        let mut c: ResultCache<&str, i64> = ResultCache::new();
        c.insert("q4", 42);
        assert_eq!(c.get(&"q4"), Some(&42));
    }

    #[test]
    fn invalidation_makes_entries_invisible() {
        let mut c: ResultCache<&str, i64> = ResultCache::new();
        c.insert("q4", 42);
        c.invalidate_all();
        assert_eq!(c.get(&"q4"), None, "stale value must not be served");
    }

    #[test]
    fn reinsert_after_invalidation_is_visible() {
        let mut c: ResultCache<&str, i64> = ResultCache::new();
        c.insert("q4", 42);
        c.invalidate_all();
        c.insert("q4", 43);
        assert_eq!(c.get(&"q4"), Some(&43));
    }

    #[test]
    fn sweep_reclaims_stale_entries() {
        let mut c: ResultCache<u32, u32> = ResultCache::new();
        for i in 0..100 {
            c.insert(i, i);
        }
        c.invalidate_all();
        assert_eq!(c.len(), 100, "invalidation is O(1), not a walk");
        let removed = c.sweep();
        assert_eq!(removed, 100);
        assert!(c.is_empty());
    }

    #[test]
    fn stats_distinguish_hit_and_miss() {
        let mut c: ResultCache<&str, i64> = ResultCache::new();
        c.insert("a", 1);
        let _ = c.get(&"a");
        let _ = c.get(&"b");
        let (hits, misses, _) = c.stats();
        assert_eq!((hits, misses), (1, 1));
    }
}
