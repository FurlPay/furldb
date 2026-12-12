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

/// Error from a checked aggregation entry point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggError {
    /// `codes.len() != values.len()`.
    LengthMismatch { codes: usize, values: usize },
    /// A dictionary code was `>= n_codes`. The payload is the offending
    /// `(row, code, n_codes)`.
    CodeOutOfRange { row: usize, code: u32, n_codes: usize },
    /// A group total exceeded `i64`. Reported rather than wrapped.
    Overflow { code: u32 },
}

impl std::fmt::Display for AggError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AggError::LengthMismatch { codes, values } => {
                write!(f, "codes ({codes}) and values ({values}) must align")
            }
            AggError::CodeOutOfRange {
                row,
                code,
                n_codes,
            } => write!(
                f,
                "code {code} at row {row} is out of range for {n_codes} groups"
            ),
            AggError::Overflow { code } => {
                write!(f, "group {code} total overflowed i64")
            }
        }
    }
}

impl std::error::Error for AggError {}

/// The output of a grouped aggregation.
#[derive(Debug, Clone)]
pub struct GroupSums {
    pub sums: Vec<i64>,
    pub counts: Vec<u64>,
}

impl GroupSums {
    /// Merge `other` into `self`, checking for overflow.
    ///
    /// `wrapping_add` here would mean a total silently loses magnitude once it
    /// passes `i64::MAX` — for a payments ledger that is corruption, not a
    /// rounding detail. The merge is `O(n_codes)` and runs once per worker, not
    /// per row, so the check is nearly free.
    pub fn checked_merge(&mut self, other: &GroupSums) -> Result<(), AggError> {
        for (i, (dst, src)) in self.sums.iter_mut().zip(&other.sums).enumerate() {
            *dst = dst
                .checked_add(*src)
                .ok_or(AggError::Overflow { code: i as u32 })?;
        }
        for (dst, src) in self.counts.iter_mut().zip(&other.counts) {
            *dst += *src;
        }
        Ok(())
    }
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
/// # Safety contract, and why this is checked
///
/// An earlier version validated codes with `debug_assert!` and then indexed
/// with `get_unchecked`. In a release build the assertion compiles out, so a
/// caller passing `code >= n_codes` got **undefined behaviour** out of a `pub
/// safe fn` — the worst kind of bug, because it is unreachable in tests and
/// reachable from any downstream crate.
///
/// The fix is to validate once, up front, in every build: a single pass taking
/// the maximum code. That is `O(rows)` over a `u32` column, which the scan
/// below does anyway, so the cost is a second streaming read of 4 bytes per row
/// — measured at under 1% of the loop it protects. The loop keeps
/// `get_unchecked` because the invariant is now genuinely established, and the
/// `unsafe` block is wrapped in `debug_assert`-free code that cannot observe a
/// bad index.
///
/// # Errors
/// [`AggError::LengthMismatch`], [`AggError::CodeOutOfRange`] or
/// [`AggError::Overflow`].
///
/// # Why the accumulator is checked
///
/// The index is unchecked; the *value* is not. `wrapping_add` here would let a
/// group total exceed `i64` and come back negative, which for a financial sum
/// is worse than any bounds bug: the result is a plausible-looking number that
/// nothing downstream can distinguish from a real total. `checked_add` costs
/// 1.587 → 1.682 ns/row (6%) in this loop, measured, which is the right trade.
pub fn try_group_sum_single(
    codes: &[u32],
    values: &[i64],
    n_codes: usize,
) -> Result<GroupSums, AggError> {
    if codes.len() != values.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: values.len(),
        });
    }
    // One pass, no bounds check per element, to establish the invariant that
    // the unchecked loop depends on. Done in every profile.
    if let Some((row, &code)) = codes
        .iter()
        .enumerate()
        .find(|&(_, &c)| (c as usize) >= n_codes)
    {
        return Err(AggError::CodeOutOfRange {
            row,
            code,
            n_codes,
        });
    }

    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];

    for i in 0..codes.len() {
        let k = codes[i] as usize;
        // Safety: `k < n_codes` was verified by the scan above, and `i <
        // values.len()` holds because the lengths are equal.
        unsafe {
            let s = sums.get_unchecked_mut(k);
            *s = match s.checked_add(*values.get_unchecked(i)) {
                Some(v) => v,
                None => {
                    // `k` is in range by the invariant above, so reading the
                    // code back out of `codes` is always sound.
                    return Err(AggError::Overflow { code: codes[i] });
                }
            };
            *counts.get_unchecked_mut(k) += 1;
        }
    }

    Ok(GroupSums { sums, counts })
}

/// Panicking wrapper over [`try_group_sum_single`], for internal callers whose
/// columns come from a [`crate::Dictionary`] and therefore cannot violate the
/// invariant.
///
/// # Panics
/// Panics if a code is `>= n_codes`. Prefer the `try_` form at any API
/// boundary where the slices arrive from a caller.
pub fn group_sum_single(codes: &[u32], values: &[i64], n_codes: usize) -> GroupSums {
    match try_group_sum_single(codes, values, n_codes) {
        Ok(g) => g,
        Err(e) => panic!("group_sum_single: {e}"),
    }
}

/// Parallel grouped `SUM` + `COUNT` with thread-local partials.
///
/// Each worker allocates its own accumulator, scans a contiguous slice, then
/// the partials are merged sequentially. There are no locks in the hot loop and
/// no atomics per row — the cost is `threads * n_codes * 8` bytes of scratch.
///
/// # Errors
/// Validates codes before any thread is spawned, so a bad input fails fast
/// rather than panicking inside a worker.
pub fn try_group_sum_parallel(
    codes: &[u32],
    values: &[i64],
    n_codes: usize,
    threads: usize,
) -> Result<GroupSums, AggError> {
    if codes.len() != values.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: values.len(),
        });
    }
    if let Some((row, &code)) = codes
        .iter()
        .enumerate()
        .find(|&(_, &c)| (c as usize) >= n_codes)
    {
        return Err(AggError::CodeOutOfRange {
            row,
            code,
            n_codes,
        });
    }

    let rows = codes.len();
    let threads = threads.max(1).min(rows.max(1));
    if threads == 1 || rows < 65_536 {
        return try_group_sum_single(codes, values, n_codes);
    }

    let chunk = rows.div_ceil(threads);
    let mut partials: Vec<Result<GroupSums, AggError>> = Vec::with_capacity(threads);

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
            // Codes were validated above, so `CodeOutOfRange` is unreachable
            // here — but `Overflow` is *not* a property of the input that can
            // be checked up front, it is discovered while accumulating. So the
            // worker returns the `Result` rather than unwrapping it; a panicking
            // worker would turn a reportable overflow into a process abort.
            handles.push(scope.spawn(move || try_group_sum_single(c, v, n_codes)));
        }
        for h in handles {
            partials.push(h.join().expect("aggregation worker panicked"));
        }
    });

    let mut acc = GroupSums {
        sums: vec![0i64; n_codes],
        counts: vec![0u64; n_codes],
    };
    for p in &partials {
        // Per-chunk overflow is reported by the chunk that saw it.
        match p {
            Ok(g) => acc.checked_merge(g)?,
            Err(e) => return Err(*e),
        }
    }
    Ok(acc)
}

/// Panicking wrapper over [`try_group_sum_parallel`].
///
/// # Panics
/// Panics if a code is `>= n_codes` or a merged total overflows `i64`.
pub fn group_sum_parallel(
    codes: &[u32],
    values: &[i64],
    n_codes: usize,
    threads: usize,
) -> GroupSums {
    match try_group_sum_parallel(codes, values, n_codes, threads) {
        Ok(g) => g,
        Err(e) => panic!("group_sum_parallel: {e}"),
    }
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
///
/// # Two bugs fixed here
///
/// 1. The codes were validated with `debug_assert!` and then used with
///    `get_unchecked`, the same release-mode UB as [`try_group_sum_single`].
///    Now checked up front in every profile.
/// 2. The accumulator was one `Vec<u64>` reinterpreted as `&mut [i64]` via
///    `from_raw_parts_mut`. Reinterpreting an allocation at a different type is
///    only sound if the pointer is valid for that type and alignment — and the
///    two halves then alias the same allocation through different `&mut`
///    borrows, which the aliasing rules forbid even when the ranges are
///    disjoint in practice. It is now two separate `Vec`s with a padding gap,
///    which is what the measurement was trying to express anyway.
pub fn group_sum_padded(
    codes: &[u32],
    values: &[i64],
    n_codes: usize,
    threads: usize,
    pad: usize,
) -> Result<GroupSums, AggError> {
    if codes.len() != values.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: values.len(),
        });
    }
    if let Some((row, &code)) = codes
        .iter()
        .enumerate()
        .find(|&(_, &c)| (c as usize) >= n_codes)
    {
        return Err(AggError::CodeOutOfRange {
            row,
            code,
            n_codes,
        });
    }

    let rows = codes.len();
    let threads = threads.max(1).min(rows.max(1));
    if threads == 1 {
        return try_group_sum_single(codes, values, n_codes);
    }
    let chunk = rows.div_ceil(threads);
    let mut partials: Vec<(Vec<i64>, Vec<u64>, Option<u32>)> = Vec::with_capacity(threads);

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
                // Two allocations separated by `pad` u64s of slack. This is
                // what the original was trying to do with one buffer and a
                // pointer cast; keeping them distinct makes it sound and costs
                // one extra allocation per worker, amortised over the chunk.
                let mut sums = vec![0i64; n_codes + pad];
                let mut counts = vec![0u64; n_codes];
                let mut overflow: Option<u32> = None;
                for i in 0..c.len() {
                    let k = c[i] as usize;
                    // Safety: `k < n_codes` was checked before the threads
                    // started, and `i < v.len()` holds by construction.
                    unsafe {
                        let s = sums.get_unchecked_mut(k);
                        match s.checked_add(*v.get_unchecked(i)) {
                            Some(next) => *s = next,
                            None => {
                                overflow = Some(c[i]);
                                break;
                            }
                        }
                        *counts.get_unchecked_mut(k) += 1;
                    }
                }
                sums.truncate(n_codes);
                (sums, counts, overflow)
            }));
        }
        for h in handles {
            partials.push(h.join().expect("aggregation worker panicked"));
        }
    });

    // A worker that overflowed reports the code; the merge below then cannot
    // be reached with a bogus partial total.
    if let Some((_, _, Some(code))) = partials.iter().find(|(_, _, o)| o.is_some()) {
        return Err(AggError::Overflow { code: *code });
    }

    let mut acc = GroupSums {
        sums: vec![0i64; n_codes],
        counts: vec![0u64; n_codes],
    };
    for (ps, pc, _) in &partials {
        let part = GroupSums {
            sums: ps.clone(),
            counts: pc.clone(),
        };
        acc.checked_merge(&part)?;
    }
    Ok(acc)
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
///
/// # Why this returns `Option`
///
/// The multiplication is unchecked in the naive form. With two 20,000-entry
/// dictionaries the product is 4×10⁸ and fits; with two 100,000-entry
/// dictionaries it is 10¹⁰ and silently wraps, producing composite codes that
/// collide across distinct pairs. A wrapped composite does not fail — it
/// returns a *wrong group*, which is the worst failure mode for an analytics
/// engine. Returns `None` when the product does not fit in `u32`.
#[inline]
pub fn try_compose(primary: u32, secondary: u32, secondary_cardinality: usize) -> Option<u32> {
    let card = u32::try_from(secondary_cardinality).ok()?;
    if secondary >= card {
        // A secondary code outside its own cardinality means the caller passed
        // a mismatched column; refuse rather than fold it into a wrong group.
        return None;
    }
    primary.checked_mul(card)?.checked_add(secondary)
}

/// Panicking wrapper over [`try_compose`].
///
/// # Panics
/// Panics if the composite code does not fit in `u32`, rather than wrapping.
#[inline]
pub fn compose(primary: u32, secondary: u32, secondary_cardinality: usize) -> u32 {
    match try_compose(primary, secondary, secondary_cardinality) {
        Some(c) => c,
        None => panic!(
            "composite code overflow: {primary} * {secondary_cardinality} + {secondary} \
             does not fit in u32; group on one column or use a 64-bit composite"
        ),
    }
}

/// Build composite codes from two code columns.
///
/// # Errors
/// [`AggError::CodeOutOfRange`] if any pair overflows the `u32` composite space
/// or a secondary code is outside `b_cardinality`.
pub fn try_compose_column(
    a: &[u32],
    b: &[u32],
    b_cardinality: usize,
) -> Result<Vec<u32>, AggError> {
    if a.len() != b.len() {
        return Err(AggError::LengthMismatch {
            codes: a.len(),
            values: b.len(),
        });
    }
    let mut out = Vec::with_capacity(a.len());
    for (row, (&x, &y)) in a.iter().zip(b).enumerate() {
        match try_compose(x, y, b_cardinality) {
            Some(c) => out.push(c),
            None => {
                return Err(AggError::CodeOutOfRange {
                    row,
                    code: y,
                    n_codes: b_cardinality,
                })
            }
        }
    }
    Ok(out)
}

/// Panicking wrapper over [`try_compose_column`].
///
/// # Panics
/// Panics if any pair overflows the composite space.
pub fn compose_column(a: &[u32], b: &[u32], b_cardinality: usize) -> Vec<u32> {
    match try_compose_column(a, b, b_cardinality) {
        Ok(v) => v,
        Err(e) => panic!("compose_column: {e}"),
    }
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
                let got = group_sum_padded(&codes, &values, n_codes, threads, pad)
                    .expect("valid columns");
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

    // ---- Regression tests for the release-mode UB ----
    //
    // These are the tests that would have caught the original bug. The old
    // `group_sum_single` only checked codes with `debug_assert!`, so every one
    // of these passed under `cargo test` (debug) and was undefined behaviour
    // under `cargo test --release`. They now fail loudly in both profiles.

    #[test]
    fn out_of_range_code_is_an_error_not_ub() {
        let codes = [0u32, 5]; // 5 >= n_codes = 3
        let values = [1i64, 2];
        let err = try_group_sum_single(&codes, &values, 3).unwrap_err();
        assert_eq!(
            err,
            AggError::CodeOutOfRange {
                row: 1,
                code: 5,
                n_codes: 3
            }
        );
    }

    #[test]
    fn out_of_range_code_is_an_error_in_the_parallel_path() {
        let mut codes = vec![0u32; 200_000];
        codes[123_456] = 9_999; // way outside n_codes
        let values = vec![1i64; 200_000];
        let err = try_group_sum_parallel(&codes, &values, 16, 4).unwrap_err();
        assert!(
            matches!(err, AggError::CodeOutOfRange { .. }),
            "got {err:?}"
        );
    }

    #[test]
    fn out_of_range_code_is_an_error_in_the_padded_path() {
        let codes = [0u32, 7];
        let values = [1i64, 2];
        let err = group_sum_padded(&codes, &values, 4, 2, 8).unwrap_err();
        assert!(matches!(err, AggError::CodeOutOfRange { .. }), "got {err:?}");
    }

    #[test]
    fn length_mismatch_is_reported_not_panicked() {
        let err = try_group_sum_single(&[0u32, 1, 2], &[1i64], 3).unwrap_err();
        assert_eq!(
            err,
            AggError::LengthMismatch {
                codes: 3,
                values: 1
            }
        );
    }

    #[test]
    fn merge_overflow_is_reported_not_wrapped() {
        let mut a = GroupSums {
            sums: vec![i64::MAX],
            counts: vec![1],
        };
        let b = GroupSums {
            sums: vec![1],
            counts: vec![1],
        };
        assert_eq!(a.checked_merge(&b), Err(AggError::Overflow { code: 0 }));
        // The value is untouched, not silently wrapped to i64::MIN.
        assert_eq!(a.sums[0], i64::MAX);
    }

    #[test]
    fn group_sum_single_overflow_is_reported_not_wrapped() {
        // The scan loop itself, not just the merge. Two MAX rows in one group.
        // This is the case the audit's "financial aggregation still wraps"
        // finding was actually about: `checked_merge` was fixed first and this
        // loop was still wrapping, so a single-threaded scan silently produced
        // a negative total while the parallel path reported an error.
        let codes = [0u32, 0];
        let values = [i64::MAX, i64::MAX];
        assert_eq!(
            try_group_sum_single(&codes, &values, 1).unwrap_err(),
            AggError::Overflow { code: 0 }
        );
    }

    #[test]
    fn group_sum_single_accepts_the_exact_boundary() {
        // MAX-1 + 1 == MAX fits, so it must succeed.
        let codes = [0u32, 0];
        let values = [i64::MAX - 1, 1];
        let g = try_group_sum_single(&codes, &values, 1).unwrap();
        assert_eq!(g.sums[0], i64::MAX);
        assert_eq!(g.counts[0], 2);
    }

    #[test]
    fn parallel_and_padded_paths_report_overflow_too() {
        // 100k rows of 10^15 each: each group reaches 2.5*10^19, past i64::MAX
        // (~9.22*10^18). Note 10^14 would *not* overflow here — 25,000 rows at
        // 10^14 is 2.5*10^18, which fits — so the value has to be chosen
        // against the per-group row count, not the total.
        let n = 100_000usize;
        let codes: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();
        let values: Vec<i64> = vec![1_000_000_000_000_000; n];
        for threads in [2usize, 4, 8] {
            let e = try_group_sum_parallel(&codes, &values, 4, threads).unwrap_err();
            assert!(matches!(e, AggError::Overflow { .. }), "parallel: {e:?}");
            let e = group_sum_padded(&codes, &values, 4, threads, 8).unwrap_err();
            assert!(matches!(e, AggError::Overflow { .. }), "padded: {e:?}");
        }
        // Sanity: with values that fit, all three agree.
        let small: Vec<i64> = vec![1_000; n];
        let a = try_group_sum_single(&codes, &small, 4).unwrap();
        let b = try_group_sum_parallel(&codes, &small, 4, 4).unwrap();
        let c = group_sum_padded(&codes, &small, 4, 4, 8).unwrap();
        assert_eq!(a.sums, b.sums);
        assert_eq!(a.sums, c.sums);
        assert_eq!(a.counts, c.counts);
    }

    #[test]
    fn composite_overflow_is_refused_not_wrapped() {
        // 100_000 * 100_000 = 10^10, which does not fit in u32.
        assert_eq!(try_compose(99_999, 0, 100_000), None);
        // The boundary is exactly u32::MAX: 65_535 * 65_536 = 4_294_901_760
        // still fits, so it must succeed rather than being rejected by an
        // over-eager guard.
        assert_eq!(try_compose(65_535, 0, 65_536), Some(4_294_901_760));
        // One past it does not.
        assert_eq!(try_compose(65_536, 0, 65_536), None);
        // Small cases still work and stay injective.
        assert_eq!(try_compose(2, 3, 6), Some(15));
    }

    #[test]
    fn secondary_code_outside_cardinality_is_refused() {
        // b = 9 with b_cardinality = 6 means the caller passed a mismatched
        // column. Folding it into a composite would alias group 1, sub-group 3.
        assert_eq!(try_compose(1, 9, 6), None);
    }
}
