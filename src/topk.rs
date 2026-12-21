//! Incremental top-K with invalidation.
//!
//! # The problem with an append-only heap
//!
//! A leaderboard that only ever receives larger values can be maintained with a
//! bounded min-heap and nothing else. Financial aggregates are not like that:
//! a wallet's total can go *down* (a refund, a reversal, a corrected
//! observation), and a group can be *replaced* wholesale when a bucket is
//! recomputed.
//!
//! An append-only heap handles neither. It will happily report a stale entry
//! whose group has since shrunk, and it cannot express removal at all.
//!
//! # The approach: versioned lazy deletion
//!
//! Each group carries a version counter. Every `set` bumps the version and
//! pushes a new heap entry `(value, key, version)`. An entry is valid only if
//! its version matches the group's current version, so a superseded entry is
//! inert — it is skipped when it reaches the top of the heap and never returned.
//!
//! This gives:
//!
//! * `set` — `O(log n)` push, no search, no removal;
//! * `top(k)` — `O(k log n)` instead of `O(n)` for a full scan and select;
//! * correct handling of decreases, replacements and deletions;
//! * bounded memory in practice, since stale entries are discarded as they
//!   surface.
//!
//! The cost is memory growth when many groups are updated repeatedly without
//! queries. [`IncrementalTopK::compact`] rebuilds the heap from current values
//! and is worth calling when the stale fraction is high; the benchmark reports
//! the ratio so the trade-off is visible.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

#[derive(Debug)]
pub struct IncrementalTopK {
    k: usize,
    /// Max-heap on `(value, key, version)`: the largest value is on top, which
    /// is what both `top()` (return the k largest) and stale purging (discard
    /// superseded high entries first) need.
    heap: BinaryHeap<(i64, Reverse<u32>, u64)>,
    versions: Vec<u64>,
    values: Vec<i64>,
    /// Groups with a non-zero value, for `compact` and for reporting.
    live: usize,
    pushes: u64,
}

impl IncrementalTopK {
    /// `k` is the leaderboard size; `groups` is the maximum key + 1.
    pub fn new(k: usize, groups: usize) -> Self {
        Self {
            k: k.max(1),
            heap: BinaryHeap::with_capacity(k * 4),
            versions: vec![0; groups],
            values: vec![0; groups],
            live: 0,
            pushes: 0,
        }
    }

    #[inline]
    pub fn groups(&self) -> usize {
        self.versions.len()
    }

    /// Set a group's value, inserting or replacing. `O(log n)`.
    ///
    /// A decrease is handled exactly like an increase: the new entry wins and
    /// the old one becomes inert.
    pub fn set(&mut self, key: u32, value: i64) {
        let idx = key as usize;
        if idx >= self.versions.len() {
            let new_len = (idx + 1).next_power_of_two();
            self.versions.resize(new_len, 0);
            self.values.resize(new_len, 0);
        }
        if self.values[idx] == 0 && value != 0 {
            self.live += 1;
        } else if self.values[idx] != 0 && value == 0 {
            self.live -= 1;
        }
        self.values[idx] = value;
        self.versions[idx] += 1;
        self.pushes += 1;
        // Zero means deleted. Bumping the version alone invalidates the old
        // entry; pushing a zero would only add junk to the bottom of the heap.
        if value != 0 {
            self.heap.push((value, Reverse(key), self.versions[idx]));
        }
    }

    /// Current value for a key, or `None` if the group is unknown/zero.
    #[inline]
    pub fn value(&self, key: u32) -> Option<i64> {
        let v = *self.values.get(key as usize)?;
        if v == 0 {
            None
        } else {
            Some(v)
        }
    }

    /// The `k` largest groups, descending.
    ///
    /// Stale entries are discarded as they reach the top, then valid entries
    /// are pushed back so the heap survives the call.
    pub fn top(&mut self) -> Vec<(u32, i64)> {
        let mut out: Vec<(u32, i64)> = Vec::with_capacity(self.k);
        let mut restore: Vec<(i64, Reverse<u32>, u64)> = Vec::with_capacity(self.k);

        while out.len() < self.k {
            // Drop anything superseded sitting on top.
            loop {
                match self.heap.peek() {
                    Some(&(_, Reverse(key), ver)) if self.versions[key as usize] != ver => {
                        self.heap.pop();
                    }
                    _ => break,
                }
            }
            match self.heap.pop() {
                Some((value, Reverse(key), ver)) => {
                    out.push((key, value));
                    restore.push((value, Reverse(key), ver));
                }
                None => break,
            }
        }
        for e in restore {
            self.heap.push(e);
        }
        out
    }

    /// Rebuild the heap from current values, dropping all stale entries.
    pub fn compact(&mut self) {
        // A later decrease can promote any live group, even one outside the
        // current top k. Heapify all of them using the same ordering as top().
        self.heap = self
            .values
            .iter()
            .enumerate()
            .filter(|(_, &v)| v != 0)
            .map(|(key, &value)| (value, Reverse(key as u32), self.versions[key]))
            .collect();
    }

    /// Entries in the heap, including stale ones.
    #[inline]
    pub fn heap_len(&self) -> usize {
        self.heap.len()
    }

    #[inline]
    pub fn live_groups(&self) -> usize {
        self.live
    }

    #[inline]
    pub fn pushes(&self) -> u64 {
        self.pushes
    }

    /// Fraction of heap entries that are stale. High values mean `compact` is
    /// worth calling.
    pub fn stale_ratio(&self) -> f64 {
        if self.heap.is_empty() {
            return 0.0;
        }
        1.0 - (self.live.min(self.heap.len()) as f64 / self.heap.len() as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::top_k_by_sum;

    #[test]
    fn matches_full_scan_after_updates() {
        // Differential: incremental top-K must equal a full scan + select,
        // including after decreases and replacements.
        let groups = 500usize;
        let mut t = IncrementalTopK::new(20, groups);
        let mut values = vec![0i64; groups];
        let mut s = 99u64;
        for round in 0..200 {
            for _ in 0..10 {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
                let key = ((s >> 33) as usize) % groups;
                // Values both rise and fall, so append-only logic would fail.
                let delta = ((s >> 17) as i64 % 2_001) - 1_000;
                values[key] = (values[key] + delta).max(0);
                t.set(key as u32, values[key]);
            }
            if round % 10 == 0 {
                t.compact();
                assert_eq!(t.heap_len(), t.live_groups());
            }
            let got = t.top();
            let mut want: Vec<(u32, i64)> = values
                .iter()
                .enumerate()
                .filter(|(_, &v)| v > 0)
                .map(|(i, &v)| (i as u32, v))
                .collect();
            want.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
            want.truncate(20);
            assert_eq!(got, want, "round {round}");
        }
    }

    #[test]
    fn decrease_removes_from_leaderboard() {
        let mut t = IncrementalTopK::new(3, 10);
        t.set(1, 100);
        t.set(2, 50);
        t.set(3, 10);
        assert_eq!(t.top(), vec![(1, 100), (2, 50), (3, 10)]);
        t.set(1, 5); // big decrease
        assert_eq!(t.top(), vec![(2, 50), (3, 10), (1, 5)]);
        t.set(1, 0); // removed entirely
        assert_eq!(t.top(), vec![(2, 50), (3, 10)]);
    }

    #[test]
    fn agrees_with_top_k_by_sum_on_aggregates() {
        let groups = 1_000usize;
        let mut sums = vec![0i64; groups];
        let mut counts = vec![0u64; groups];
        let mut t = IncrementalTopK::new(10, groups);
        for i in 0..groups {
            sums[i] = (i as i64 * 7919) % 100_000;
            counts[i] = 1;
            t.set(i as u32, sums[i]);
        }
        let reference: Vec<(u32, i64)> = top_k_by_sum(&sums, &counts, 10)
            .into_iter()
            .map(|(k, s, _)| (k, s))
            .collect();
        let mut got = t.top();
        got.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        assert_eq!(got, reference);
    }

    #[test]
    fn compact_preserves_answers() {
        let mut t = IncrementalTopK::new(5, 100);
        for i in 0..100u32 {
            t.set(i, (i as i64 * 37) % 500);
        }
        let before = t.top();
        t.compact();
        let after = t.top();
        assert_eq!(before, after);
    }

    #[test]
    fn compact_preserves_key_order_across_a_tie() {
        let mut t = IncrementalTopK::new(1, 5);
        for key in 0..5 {
            t.set(key, 10);
        }
        t.compact();
        assert_eq!(t.top(), vec![(0, 10)]);
    }

    #[test]
    fn compact_keeps_contenders_for_later_decreases() {
        let mut t = IncrementalTopK::new(1, 5);
        for key in 0..5 {
            t.set(key, 10 - i64::from(key));
        }
        t.compact();
        // The fifth group can win without receiving an update itself.
        for key in 0..3 {
            t.set(key, 0);
        }
        t.set(3, 1);
        assert_eq!(t.top(), vec![(4, 6)]);
    }

    #[test]
    fn empty_is_empty_not_zero() {
        let mut t = IncrementalTopK::new(5, 10);
        assert!(t.top().is_empty());
        assert_eq!(t.value(3), None);
    }
}
