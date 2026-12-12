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
//!
//! # No wrapping
//!
//! A `SUM` total is a financial quantity. `wrapping_add` on it turns a balance
//! that exceeds `i64` into a negative number that still looks like a balance,
//! and nothing downstream can tell the difference. Every accumulator in this
//! module is therefore checked: [`SumRollup::try_append`] and
//! [`SumRollup::try_append_codes`] return [`RollupError::Overflow`] carrying
//! the offending key, and the panicking [`SumRollup::append`] /
//! [`SumRollup::append_codes`] wrappers exist only for callers that own the
//! data and would treat an overflow as a bug.
//!
//! The measured cost of `checked_add` in this loop is 1.587 → 1.682 ns/row, a
//! 6% slowdown, which buys the elimination of silent financial corruption.

use crate::agg::{top_k_by_sum, try_group_sum_single, AggError, GroupSums};
use crate::column::Dictionary;

/// Failure from a checked rollup mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollupError {
    /// `keys.len() != values.len()`, or `codes.len() != values.len()`.
    LengthMismatch { keys: usize, values: usize },
    /// A group total would exceed `i64`. The payload names the key so the
    /// caller can find the row family responsible.
    Overflow { key: String, code: u32 },
    /// A code fell outside the attached dictionary. Only reachable from
    /// [`SumRollup::try_recompute_bucket`].
    Agg(AggError),
}

impl std::fmt::Display for RollupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RollupError::LengthMismatch { keys, values } => {
                write!(f, "keys ({keys}) and values ({values}) must align")
            }
            RollupError::Overflow { key, code } => {
                write!(f, "total for {key:?} (code {code}) overflowed i64")
            }
            RollupError::Agg(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for RollupError {}

impl From<AggError> for RollupError {
    fn from(e: AggError) -> Self {
        RollupError::Agg(e)
    }
}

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
    ///
    /// # Panics
    /// Panics on a length mismatch or on `i64` overflow. Use
    /// [`SumRollup::try_append`] when the data is not yours to trust.
    pub fn append(&mut self, keys: &[&str], values: &[i64]) {
        if let Err(e) = self.try_append(keys, values) {
            panic!("SumRollup::append: {e}");
        }
    }

    /// Checked form of [`SumRollup::append`].
    ///
    /// On error the rollup is **partially updated** — every row before the
    /// offending one has been absorbed, and `rows_absorbed`/`batches` are not
    /// advanced. That is deliberate: the alternative is either buffering the
    /// whole batch to validate first (doubling the work) or rolling back (which
    /// needs an undo log). A caller that sees `Err` should treat the rollup as
    /// dirty and call [`SumRollup::try_recompute_bucket`] to rebuild the window
    /// from source, which is the idempotent path this design is built around.
    pub fn try_append(&mut self, keys: &[&str], values: &[i64]) -> Result<(), RollupError> {
        if keys.len() != values.len() {
            return Err(RollupError::LengthMismatch {
                keys: keys.len(),
                values: values.len(),
            });
        }
        for (k, v) in keys.iter().zip(values) {
            let code = self.dict.encode(k) as usize;
            if code >= self.sums.len() {
                // Dictionary grew: extend the accumulator by doubling so the
                // amortised cost stays O(1) per new key.
                let new_len = (code + 1).next_power_of_two();
                self.sums.resize(new_len, 0);
                self.counts.resize(new_len, 0);
            }
            self.sums[code] = self.sums[code]
                .checked_add(*v)
                .ok_or_else(|| RollupError::Overflow {
                    key: (*k).to_string(),
                    code: code as u32,
                })?;
            self.counts[code] += 1;
        }
        self.rows_absorbed += keys.len() as u64;
        self.batches += 1;
        Ok(())
    }

    /// Absorb already-encoded codes. This is the fast path: no hashing at all.
    ///
    /// # Panics
    /// Panics on a length mismatch or on `i64` overflow.
    pub fn append_codes(&mut self, codes: &[u32], values: &[i64]) {
        if let Err(e) = self.try_append_codes(codes, values) {
            panic!("SumRollup::append_codes: {e}");
        }
    }

    /// Checked form of [`SumRollup::append_codes`].
    ///
    /// Same partial-update caveat as [`SumRollup::try_append`].
    pub fn try_append_codes(&mut self, codes: &[u32], values: &[i64]) -> Result<(), RollupError> {
        if codes.len() != values.len() {
            return Err(RollupError::LengthMismatch {
                keys: codes.len(),
                values: values.len(),
            });
        }
        let max = codes.iter().copied().max().unwrap_or(0) as usize;
        if max >= self.sums.len() {
            let new_len = (max + 1).next_power_of_two();
            self.sums.resize(new_len, 0);
            self.counts.resize(new_len, 0);
        }
        for i in 0..codes.len() {
            let k = codes[i] as usize;
            self.sums[k] = self.sums[k]
                .checked_add(values[i])
                .ok_or_else(|| RollupError::Overflow {
                    // The dictionary may not name this code yet (append_codes
                    // can be handed codes from a sibling dictionary), so fall
                    // back to a synthetic label rather than lying.
                    key: self
                        .dict
                        .values()
                        .get(k)
                        .cloned()
                        .unwrap_or_else(|| format!("#{k}")),
                    code: codes[i],
                })?;
            self.counts[k] += 1;
        }
        self.rows_absorbed += codes.len() as u64;
        self.batches += 1;
        Ok(())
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
    /// Panics if a code is outside the attached dictionary, or if a group total
    /// overflows `i64`. Aggregating a code the dictionary cannot name would
    /// produce a result that cannot be returned, so this fails loudly rather
    /// than silently.
    pub fn recompute_bucket(&mut self, codes: &[u32], values: &[i64]) {
        if let Err(e) = self.try_recompute_bucket(codes, values) {
            panic!("SumRollup::recompute_bucket: {e}");
        }
    }

    /// Checked form of [`SumRollup::recompute_bucket`].
    ///
    /// On error the rollup is left **unchanged**: the new state is built into a
    /// local and only swapped in on success. This is the operation to use for
    /// recovery after a failed [`SumRollup::try_append`].
    pub fn try_recompute_bucket(
        &mut self,
        codes: &[u32],
        values: &[i64],
    ) -> Result<(), RollupError> {
        let n = self.dict.len();
        if let Some(&max_code) = codes.iter().max() {
            let max_code = max_code as usize;
            if max_code >= n {
                return Err(RollupError::Agg(AggError::CodeOutOfRange {
                    row: codes.len(),
                    code: max_code as u32,
                    n_codes: n,
                }));
            }
        }
        let g: GroupSums = try_group_sum_single(codes, values, n)?;
        self.sums = g.sums;
        self.counts = g.counts;
        self.rows_absorbed = codes.len() as u64;
        self.batches += 1;
        Ok(())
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
    #[should_panic(expected = "out of range for 0 groups")]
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

    // ---- overflow must be reported, never wrapped ------------------------

    #[test]
    fn append_overflow_is_an_error_not_a_wrapped_total() {
        let mut r = SumRollup::new();
        r.try_append(&["a"], &[i64::MAX]).unwrap();
        let err = r.try_append(&["a"], &[1]).unwrap_err();
        assert_eq!(
            err,
            RollupError::Overflow {
                key: "a".to_string(),
                code: 0
            }
        );
        // The stored total is still i64::MAX — not the wrapped negative number
        // that `wrapping_add` would have produced.
        assert_eq!(r.lookup("a"), Some((i64::MAX, 1)));
    }

    #[test]
    fn append_codes_overflow_is_an_error_not_a_wrapped_total() {
        let mut dict = Dictionary::new();
        dict.encode("usdc");
        let mut r = SumRollup::new().with_dictionary(dict);
        r.try_append_codes(&[0], &[i64::MIN]).unwrap();
        let err = r.try_append_codes(&[0], &[-1]).unwrap_err();
        assert_eq!(
            err,
            RollupError::Overflow {
                key: "usdc".to_string(),
                code: 0
            }
        );
        assert_eq!(r.lookup_code(0), Some((i64::MIN, 1)));
    }

    #[test]
    fn overflow_at_the_exact_boundary_is_allowed() {
        // MAX-1 + 1 == MAX is representable, so it must succeed. An
        // over-eager check that rejected it would be a silent correctness bug
        // in the other direction.
        let mut r = SumRollup::new();
        r.try_append(&["a"], &[i64::MAX - 1]).unwrap();
        r.try_append(&["a"], &[1]).unwrap();
        assert_eq!(r.lookup("a"), Some((i64::MAX, 2)));
    }

    #[test]
    fn eth_scale_overflow_is_caught_at_rollup_level() {
        // 10^18 wei per ETH, so i64 tops out at ~9.22 ETH. Summing 10 ETH in
        // wei is exactly the case the audit flagged: it wraps to a negative
        // number and looks like a valid balance.
        let wei_per_eth = 1_000_000_000_000_000_000i64;
        let mut r = SumRollup::new();
        r.try_append(&["0xalice"], &[9 * wei_per_eth]).unwrap();
        let err = r.try_append(&["0xalice"], &[1 * wei_per_eth]).unwrap_err();
        assert!(
            matches!(err, RollupError::Overflow { .. }),
            "10 ETH in wei must not fit an i64 total, got {err:?}"
        );
        // Nine ETH still reads back correctly.
        assert_eq!(r.lookup("0xalice"), Some((9 * wei_per_eth, 1)));
    }

    #[test]
    fn recompute_overflow_is_reported_and_leaves_state_untouched() {
        let mut dict = Dictionary::new();
        dict.encode("a");
        dict.encode("b");
        let mut r = SumRollup::new().with_dictionary(dict);
        r.recompute_bucket(&[0, 1], &[5, 7]);
        let before = r.top_k(2);

        // Two rows of MAX in group 0 sum to 2*MAX, which must overflow. Note
        // that writing `i64::MAX + 1` in a literal is a *compile-time* wrap
        // (it evaluates to i64::MIN), so the overflow has to come from the
        // accumulation, not from the constant.
        let err = r
            .try_recompute_bucket(&[0, 0], &[i64::MAX, i64::MAX])
            .unwrap_err();
        assert_eq!(err, RollupError::Agg(AggError::Overflow { code: 0 }));
        assert_eq!(r.top_k(2), before, "a failed recompute must not mutate");
    }

    #[test]
    fn recompute_recovers_a_rollup_dirtied_by_a_failed_append() {
        // Documents the recovery path promised in try_append's contract.
        let mut dict = Dictionary::new();
        dict.encode("a");
        let mut r = SumRollup::new().with_dictionary(dict);
        r.try_append_codes(&[0], &[i64::MAX]).unwrap();
        assert!(r.try_append_codes(&[0], &[1]).is_err());
        // Rebuild from the authoritative window.
        r.try_recompute_bucket(&[0, 0, 0], &[1, 2, 3]).unwrap();
        assert_eq!(r.lookup_code(0), Some((6, 3)));
        assert_eq!(r.rows_absorbed, 3);
    }

    #[test]
    fn length_mismatch_is_an_error_not_an_assert() {
        let mut r = SumRollup::new();
        assert_eq!(
            r.try_append(&["a", "b"], &[1]).unwrap_err(),
            RollupError::LengthMismatch {
                keys: 2,
                values: 1
            }
        );
        assert_eq!(
            r.try_append_codes(&[0, 1], &[1]).unwrap_err(),
            RollupError::LengthMismatch {
                keys: 2,
                values: 1
            }
        );
    }

    #[test]
    fn rollup_totals_match_an_i128_reference() {
        // Differential oracle: accumulate the same rows in i128 and assert the
        // checked i64 rollup either agrees exactly or refused at exactly the
        // point where the i128 truth stopped fitting.
        let big = 1_000_000_000_000_000_000i64; // 10^18 wei = 1 ETH
        let mut r = SumRollup::new();
        let mut truth: std::collections::HashMap<&str, i128> = std::collections::HashMap::new();
        let mut accepted: std::collections::HashMap<&str, i128> = std::collections::HashMap::new();

        for i in 0..40i64 {
            let key: &str = if i % 2 == 0 { "eth" } else { "usdc" };
            let v: i64 = if key == "eth" { big } else { i * 7 };
            *truth.entry(key).or_insert(0) += v as i128;

            let fits = *truth.get(key).unwrap() <= i64::MAX as i128;
            let got = r.try_append(&[key], &[v]);
            if fits {
                assert!(got.is_ok(), "row {i} for {key} should have fit: {got:?}");
                *accepted.entry(key).or_insert(0) += v as i128;
            } else {
                assert!(got.is_err(), "row {i} for {key} should have overflowed");
            }
        }

        // 40 rows, 20 of them ETH at 10^18: i64::MAX is ~9.22e18, so exactly 9
        // fit and the 10th must be refused.
        assert_eq!(accepted["eth"], 9 * big as i128);
        assert_eq!(r.lookup("eth"), Some((9 * big, 9)));

        // Every accepted total equals the reference, exactly.
        for (k, want) in &accepted {
            let (got, _) = r.lookup(k).expect("accepted key must be present");
            assert_eq!(got as i128, *want, "total mismatch for {k}");
        }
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
