//! Maintained aggregates — the only honest route to sub-millisecond answers.
//!
//! A 10M-row scan cannot complete in 1 ms: the data alone is 120 MB after
//! dictionary encoding, which is ~12 ms at 10 GB/s. So "1 ms" is not a claim
//! about a faster scan. It is a claim about **not scanning**.
//!
//! `SumRollup` keeps the accumulator live. Appending a batch is `O(rows)`;
//! querying it is `O(distinct keys)` — and for FurlPay's data that is 50,000
//! integers, i.e. ~400 KB, which is a single L2-resident pass.
//!
//! # Correctness contract
//!
//! This is a **replacement** rollup, not an incremental delta accumulator.
//! [`SumRollup::recompute_bucket`] rebuilds a closed window from source and
//! swaps it in wholesale. That is idempotent by construction: replaying the
//! same window produces the same state. Delta accumulation would double-count
//! on replay, which is exactly the failure mode this design avoids.
//!
//! The rollup is only valid for aggregates that are a pure function of their
//! own window: `SUM`, `COUNT`, `MIN`, `MAX`. It is **not** valid for running
//! totals or moving windows.

use crate::agg::{group_sum_single, top_k_by_sum, GroupSums};
use crate::column::Dictionary;

/// A live `SUM`/`COUNT` aggregate keyed by dictionary code.
#[derive(Debug, Clone)]
pub struct SumRollup {
    pub dict: Dictionary,
    sums: Vec<i64>,
    counts: Vec<u64>,
    pub rows_absorbed: u64,
    pub batches: u64,
}

impl SumRollup {
    pub fn new() -> Self {
        Self {
            dict: Dictionary::new(),
            sums: Vec::new(),
            counts: Vec::new(),
            rows_absorbed: 0,
            batches: 0,
        }
    }

    /// Absorb a batch of `(key, value)` pairs. `O(rows)`, no allocation once the
    /// dictionary has stabilised.
    pub fn append(&mut self, keys: &[&str], values: &[i64]) {
        assert_eq!(keys.len(), values.len(), "keys and values must align");
        for (k, v) in keys.iter().zip(values) {
            let code = self.dict.encode(k) as usize;
            if code >= self.sums.len() {
                // Dictionary grew: extend the accumulator by doubling so the
                // amortised cost stays O(1) per new key.
                let new_len = (code + 1).next_power_of_two();
                self.sums.resize(new_len, 0);
                self.counts.resize(new_len, 0);
            }
            self.sums[code] = self.sums[code].wrapping_add(*v);
            self.counts[code] += 1;
        }
        self.rows_absorbed += keys.len() as u64;
        self.batches += 1;
    }

    /// Absorb already-encoded codes. This is the fast path: no hashing at all.
    pub fn append_codes(&mut self, codes: &[u32], values: &[i64]) {
        assert_eq!(codes.len(), values.len(), "codes and values must align");
        let max = codes.iter().copied().max().unwrap_or(0) as usize;
        if max >= self.sums.len() {
            let new_len = (max + 1).next_power_of_two();
            self.sums.resize(new_len, 0);
            self.counts.resize(new_len, 0);
        }
        for i in 0..codes.len() {
            let k = codes[i] as usize;
            self.sums[k] = self.sums[k].wrapping_add(values[i]);
            self.counts[k] += 1;
        }
        self.rows_absorbed += codes.len() as u64;
        self.batches += 1;
    }

    /// Attach a pre-populated dictionary.
    ///
    /// Required before [`SumRollup::recompute_bucket`], which receives codes
    /// rather than strings and therefore cannot build the value table itself.
    pub fn with_dictionary(mut self, dict: Dictionary) -> Self {
        let n = dict.len();
        self.dict = dict;
        self.sums = vec![0i64; n];
        self.counts = vec![0u64; n];
        self
    }

    /// Replace the whole rollup by recomputing a closed window from source.
    ///
    /// Idempotent: calling it twice with the same input yields the same state.
    /// This is the operation the refresh job should use.
    ///
    /// # Panics
    /// Panics if a code is outside the attached dictionary. Aggregating a code
    /// the dictionary cannot name would produce a result that cannot be
    /// returned, so this fails loudly rather than silently.
    pub fn recompute_bucket(&mut self, codes: &[u32], values: &[i64]) {
        let max_code = codes.iter().copied().max().map(|m| m as usize + 1).unwrap_or(0);
        assert!(
            max_code <= self.dict.len(),
            "recompute_bucket received code {} but the dictionary has {} entries; \
             attach the dictionary with SumRollup::with_dictionary first",
            max_code.saturating_sub(1),
            self.dict.len()
        );
        let n = self.dict.len();
        let g: GroupSums = group_sum_single(codes, values, n);
        self.sums = g.sums;
        self.counts = g.counts;
        self.rows_absorbed = codes.len() as u64;
        self.batches += 1;
    }

    /// Top `k` keys by summed value. `O(distinct keys)` plus an `O(k log k)`
    /// sort — this is the sub-millisecond query.
    pub fn top_k(&self, k: usize) -> Vec<(String, i64, u64)> {
        top_k_by_sum(&self.sums, &self.counts, k)
            .into_iter()
            .map(|(code, sum, count)| (self.dict.get(code).to_string(), sum, count))
            .collect()
    }

    /// Exact lookup of one key.
    pub fn lookup(&self, key: &str) -> Option<(i64, u64)> {
        let code = self.dict.values().iter().position(|v| v == key)?;
        if self.counts[code] == 0 {
            return None;
        }
        Some((self.sums[code], self.counts[code]))
    }

    #[inline]
    pub fn distinct_keys(&self) -> usize {
        self.counts.iter().filter(|&&c| c > 0).count()
    }

    pub fn heap_bytes(&self) -> usize {
        self.sums.capacity() * 8 + self.counts.capacity() * 8 + self.dict.heap_bytes()
    }
}

impl Default for SumRollup {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_then_top_k() {
        let mut r = SumRollup::new();
        r.append(&["a", "b", "a", "c"], &[10, 5, 7, 100]);
        let top = r.top_k(2);
        assert_eq!(top[0].0, "c");
        assert_eq!(top[0].1, 100);
        assert_eq!(top[1].0, "a");
        assert_eq!(top[1].1, 17);
        assert_eq!(r.rows_absorbed, 4);
    }

    #[test]
    fn lookup_is_exact() {
        let mut r = SumRollup::new();
        r.append(&["a", "b"], &[1, 2]);
        assert_eq!(r.lookup("a"), Some((1, 1)));
        assert_eq!(r.lookup("zz"), None);
    }

    #[test]
    fn recompute_is_idempotent() {
        let mut dict = Dictionary::new();
        for name in ["a", "b", "c"] {
            dict.encode(name);
        }
        let mut r = SumRollup::new().with_dictionary(dict);
        let codes = [0u32, 1, 0, 2];
        let vals = [10i64, 20, 5, 1];
        r.recompute_bucket(&codes, &vals);
        let first = r.top_k(3);
        r.recompute_bucket(&codes, &vals);
        let second = r.top_k(3);
        assert_eq!(first, second, "replay must be idempotent");
        assert_eq!(r.rows_absorbed, 4, "replay must not double-count rows");
        // sums: a(code 0)=15, b(code 1)=20, c(code 2)=1 -> descending: b, a, c
        assert_eq!(first[0].0, "b");
        assert_eq!(first[0].1, 20);
        assert_eq!(first[1].0, "a");
        assert_eq!(first[1].1, 15);
    }

    #[test]
    #[should_panic(expected = "dictionary has 0 entries")]
    fn recompute_without_dictionary_fails_loudly() {
        let mut r = SumRollup::new();
        r.recompute_bucket(&[0u32, 1], &[1i64, 2]);
    }

    #[test]
    fn delta_accumulation_would_double_count_but_recompute_does_not() {
        // Demonstrates the exact bug the replacement design avoids.
        let codes = [0u32, 0, 1];
        let vals = [10i64, 20, 5];

        let mut delta = SumRollup::new();
        delta.append_codes(&codes, &vals);
        delta.append_codes(&codes, &vals); // replay
        assert_eq!(delta.lookup_code(0), Some((60, 4)), "delta double-counts");

        let mut repl = SumRollup::new().with_dictionary({
            let mut d = Dictionary::new();
            d.encode("x");
            d.encode("y");
            d
        });
        repl.recompute_bucket(&codes, &vals);
        repl.recompute_bucket(&codes, &vals); // replay
        assert_eq!(repl.lookup_code(0), Some((30, 2)), "replacement is stable");
    }

    #[test]
    fn distinct_keys_counts_only_populated() {
        let mut r = SumRollup::new();
        r.append(&["a", "b"], &[1, 2]);
        assert_eq!(r.distinct_keys(), 2);
    }
}

impl SumRollup {
    /// Lookup by raw code, for tests and internal callers.
    pub fn lookup_code(&self, code: u32) -> Option<(i64, u64)> {
        let c = code as usize;
        if c >= self.counts.len() || self.counts[c] == 0 {
            return None;
        }
        Some((self.sums[c], self.counts[c]))
    }
}
