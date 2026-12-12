//! Aggregation kernels.
//!
//! The hot loop is deliberately boring: index a contiguous `Vec<i64>` by a
//! dense `u32` code. No hashing, no string comparison, no per-row allocation.
//!
//! Two properties make this fast on FurlPay's data:
//!
//! * the accumulator is `n_codes * 8` bytes and usually fits in L2, so the
//!   random writes hit cache rather than memory;
//! * the scan reads `4 + 8` bytes per row instead of `42 + 8`, so the memory
//!   bandwidth floor drops by ~4x.

use std::cmp::Ordering;

/// The output of a grouped aggregation.
#[derive(Debug, Clone)]
pub struct GroupSums {
    pub sums: Vec<i64>,
    pub counts: Vec<u64>,
}

impl GroupSums {
    #[inline]
    pub fn len(&self) -> usize {
        self.sums.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sums.is_empty()
    }
}

/// Single-threaded grouped `SUM` + `COUNT`.
///
/// # Panics
/// Panics if any code is `>= n_codes`. Codes come from a [`crate::Dictionary`],
/// so this cannot happen for columns built by this crate; it is checked in
/// debug builds and relied upon in release.
pub fn group_sum_single(codes: &[u32], values: &[i64], n_codes: usize) -> GroupSums {
    assert_eq!(codes.len(), values.len(), "codes and values must align");
    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];

    // Safety: `code < n_codes` is the dictionary invariant. We verify the
    // maximum once rather than bounds-checking 10M times.
    debug_assert!(
        codes.iter().all(|&c| (c as usize) < n_codes),
        "code out of range"
    );

    for i in 0..codes.len() {
        let k = codes[i] as usize;
        // Bounds check elided by the invariant above; `get_unchecked_mut`
        // keeps the loop at one load, one add, one store.
        unsafe {
            let s = sums.get_unchecked_mut(k);
            *s = s.wrapping_add(*values.get_unchecked(i));
            *counts.get_unchecked_mut(k) += 1;
        }
    }

    GroupSums { sums, counts }
}

/// Parallel grouped `SUM` + `COUNT` with thread-local partials.
///
/// Each worker allocates its own accumulator, scans a contiguous slice, then
/// the partials are merged sequentially. There are no locks in the hot loop and
/// no atomics per row — the cost is `threads * n_codes * 8` bytes of scratch.
pub fn group_sum_parallel(
    codes: &[u32],
    values: &[i64],
    n_codes: usize,
    threads: usize,
) -> GroupSums {
    assert_eq!(codes.len(), values.len(), "codes and values must align");
    let rows = codes.len();
    let threads = threads.max(1).min(rows.max(1));
    if threads == 1 || rows < 65_536 {
        return group_sum_single(codes, values, n_codes);
    }

    let chunk = rows.div_ceil(threads);
    let mut partials: Vec<GroupSums> = Vec::with_capacity(threads);

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let lo = t * chunk;
            if lo >= rows {
                break;
            }
            let hi = (lo + chunk).min(rows);
            let c = &codes[lo..hi];
            let v = &values[lo..hi];
            handles.push(scope.spawn(move || group_sum_single(c, v, n_codes)));
        }
        for h in handles {
            // A panicking worker means the data violated the code invariant;
            // propagate rather than silently returning a partial result.
            partials.push(h.join().expect("aggregation worker panicked"));
        }
    });

    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];
    for p in &partials {
        for i in 0..n_codes {
            sums[i] = sums[i].wrapping_add(p.sums[i]);
            counts[i] += p.counts[i];
        }
    }
    GroupSums { sums, counts }
}

/// Select the `k` largest groups by `SUM`, descending.
///
/// Uses `select_nth_unstable_by` for an `O(n)` partition followed by an
/// `O(k log k)` sort of the winners. Sorting all groups to take 20 is the
/// mistake this replaces.
pub fn top_k_by_sum(sums: &[i64], counts: &[u64], k: usize) -> Vec<(u32, i64, u64)> {
    let mut idx: Vec<u32> = (0..sums.len() as u32)
        .filter(|&i| counts[i as usize] > 0)
        .collect();
    if idx.is_empty() || k == 0 {
        return Vec::new();
    }
    let k = k.min(idx.len());

    // Descending by sum; ties broken by code for determinism, so repeated runs
    // on identical data return byte-identical output.
    let cmp = |a: &u32, b: &u32| -> Ordering {
        sums[*b as usize]
            .cmp(&sums[*a as usize])
            .then_with(|| a.cmp(b))
    };

    if k < idx.len() {
        idx.select_nth_unstable_by(k - 1, cmp);
        idx.truncate(k);
    }
    idx.sort_unstable_by(cmp);
    idx.into_iter()
        .map(|c| (c, sums[c as usize], counts[c as usize]))
        .collect()
}

/// Group by two columns, expressed as a single dense composite code.
///
/// `composite = primary * secondary_cardinality + secondary`, which is dense
/// whenever both inputs are dictionaries. This avoids a two-level hash map for
/// the common `GROUP BY chain, asset` shape.
#[inline]
pub fn compose(primary: u32, secondary: u32, secondary_cardinality: usize) -> u32 {
    primary * secondary_cardinality as u32 + secondary
}

/// Build composite codes from two code columns.
pub fn compose_column(a: &[u32], b: &[u32], b_cardinality: usize) -> Vec<u32> {
    assert_eq!(a.len(), b.len(), "group key columns must align");
    a.iter()
        .zip(b)
        .map(|(&x, &y)| compose(x, y, b_cardinality))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_matches_bruteforce() {
        let codes = [0u32, 1, 2, 0, 1, 0];
        let values = [10i64, 20, 30, 5, 7, 1];
        let g = group_sum_single(&codes, &values, 3);
        assert_eq!(g.sums, vec![16, 27, 30]);
        assert_eq!(g.counts, vec![3, 2, 1]);
    }

    #[test]
    fn parallel_matches_single() {
        let n = 200_000usize;
        let n_codes = 997usize;
        let mut codes = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        let mut state = 12345u64;
        for i in 0..n {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            codes.push((state >> 33) as u32 % n_codes as u32);
            values.push((i as i64 * 7919) % 1_000_000);
        }
        let a = group_sum_single(&codes, &values, n_codes);
        for threads in [2, 4, 8] {
            let b = group_sum_parallel(&codes, &values, n_codes, threads);
            assert_eq!(a.sums, b.sums, "threads={threads}");
            assert_eq!(a.counts, b.counts, "threads={threads}");
        }
    }

    #[test]
    fn top_k_is_ordered_and_deterministic() {
        let sums = [5i64, 100, 100, 1, 50];
        let counts = [1u64, 1, 1, 1, 1];
        let t = top_k_by_sum(&sums, &counts, 3);
        assert_eq!(t.len(), 3);
        // 100 (code 1) then 100 (code 2) then 50 (code 4)
        assert_eq!(t[0], (1, 100, 1));
        assert_eq!(t[1], (2, 100, 1));
        assert_eq!(t[2], (4, 50, 1));
    }

    #[test]
    fn top_k_skips_empty_groups() {
        let sums = [0i64, 7];
        let counts = [0u64, 1];
        let t = top_k_by_sum(&sums, &counts, 10);
        assert_eq!(t, vec![(1, 7, 1)]);
    }

    #[test]
    fn compose_is_injective() {
        let mut seen = std::collections::HashSet::new();
        for a in 0..6u32 {
            for b in 0..6u32 {
                assert!(seen.insert(compose(a, b, 6)));
            }
        }
        assert_eq!(seen.len(), 36);
    }
}
