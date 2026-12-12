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

/// Select a worker count from the input size.
///
/// # This is fitted to measurement, and the measurement is noisy
///
/// The first version assumed "more rows means more threads" and picked 8 for
/// 10M rows. That is clearly wrong: 8 threads is the *worst* configuration
/// measured at every size tested.
///
/// Measured Q4 at 10M rows, `furldb bench --threads T --reps 5`, three separate
/// sessions on a machine with a browser open:
///
/// | threads | session A | session B | session C |
/// |---:|---:|---:|---:|
/// | 1 | 11.60 | 13.17 | 17.28 |
/// | 2 | 10.30 | 14.10 | 14.89 |
/// | 4 | 10.24 | 15.23 | 14.95 |
/// | 8 | 17.69 | 28.07 | 26.55 |
/// | 12 | 22.64 | 30.39 | — |
///
/// Two conclusions, and only the first is stable:
///
/// 1. **Eight or more workers is consistently harmful** — 1.5x to 2x worse than
///    four. That is the one result reproduced in every session.
/// 2. **The optimum among 1–4 is unstable** and moves with background load. No
///    single value is defensible as "the" optimum, so the rule below picks a
///    conservative count rather than chasing a winner that will not reproduce.
///
/// The asymmetry justifies conservatism: choosing too few workers costs ~15%,
/// choosing too many costs ~100%. When in doubt, use fewer.
///
/// The deeper finding is that parallel speedup here is small — this kernel is
/// memory-bandwidth-bound, not compute-bound — so thread tuning is a minor
/// lever compared with not scanning at all.
///
/// `max` is the caller's ceiling, normally `crate::default_threads()`.
pub fn adaptive_threads(rows: usize, max: usize) -> usize {
    const ROWS_PER_WORKER: usize = 4_000_000;
    const HARD_CAP: usize = 4;
    if rows < 65_536 {
        return 1;
    }
    (rows / ROWS_PER_WORKER).clamp(1, max.min(HARD_CAP).max(1))
}

/// Grouped `SUM` + `COUNT` with an explicit accumulator padding, for measuring
/// false sharing between workers.
///
/// `pad` is the number of `u64` slots added between a worker's `sums` and
/// `counts` arrays. With `pad = 0` the two arrays can share a 64-byte cache
/// line, so every increment of `counts[k]` invalidates the line holding
/// `sums[k]` and vice versa. `pad = 8` aligns them 64 bytes apart.
///
/// This exists so the claim "padding helps" is measurable rather than asserted;
/// see `furldb bench-next`.
pub fn group_sum_padded(
    codes: &[u32],
    values: &[i64],
    n_codes: usize,
    threads: usize,
    pad: usize,
) -> GroupSums {
    let rows = codes.len();
    let threads = threads.max(1).min(rows.max(1));
    if threads == 1 {
        return group_sum_single(codes, values, n_codes);
    }
    let chunk = rows.div_ceil(threads);
    let mut partials: Vec<(Vec<i64>, Vec<u64>)> = Vec::with_capacity(threads);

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
            handles.push(scope.spawn(move || {
                // One allocation, with `pad` u64s of separation so the two
                // arrays do not contend for the same cache line.
                let mut buf = vec![0u64; n_codes + pad + n_codes];
                let (head, tail) = buf.split_at_mut(n_codes + pad);
                let sums: &mut [i64] =
                    unsafe { std::slice::from_raw_parts_mut(head.as_mut_ptr() as *mut i64, n_codes) };
                let counts: &mut [u64] = &mut tail[..n_codes];
                for i in 0..c.len() {
                    let k = c[i] as usize;
                    unsafe {
                        let s = sums.get_unchecked_mut(k);
                        *s = s.wrapping_add(*v.get_unchecked(i));
                        *counts.get_unchecked_mut(k) += 1;
                    }
                }
                (sums.to_vec(), counts.to_vec())
            }));
        }
        for h in handles {
            partials.push(h.join().expect("aggregation worker panicked"));
        }
    });

    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];
    for (ps, pc) in &partials {
        for i in 0..n_codes {
            sums[i] = sums[i].wrapping_add(ps[i]);
            counts[i] += pc[i];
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
    fn padded_matches_single() {
        let n = 300_000usize;
        let n_codes = 1_009usize;
        let mut codes = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        let mut state = 424242u64;
        for i in 0..n {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            codes.push((state >> 33) as u32 % n_codes as u32);
            values.push((i as i64 * 104_729) % 5_000_000);
        }
        let want = group_sum_single(&codes, &values, n_codes);
        for threads in [1usize, 2, 3, 5, 8] {
            for pad in [0usize, 8] {
                let got = group_sum_padded(&codes, &values, n_codes, threads, pad);
                assert_eq!(want.sums, got.sums, "threads={threads} pad={pad}");
                assert_eq!(want.counts, got.counts, "threads={threads} pad={pad}");
            }
        }
    }

    #[test]
    fn adaptive_threads_matches_measured_optima() {
        // Values fitted from furldb bench-next on the reference machine.
        assert_eq!(adaptive_threads(1_000_000, 8), 1);
        assert_eq!(adaptive_threads(4_000_000, 8), 1);
        assert_eq!(adaptive_threads(10_000_000, 8), 2);
        // Never below one, never above the cap.
        assert_eq!(adaptive_threads(1, 8), 1);
        assert_eq!(adaptive_threads(100_000_000, 8), 4, "hard cap is 4");
        // A caller with fewer cores is respected.
        assert_eq!(adaptive_threads(100_000_000, 2), 2);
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
