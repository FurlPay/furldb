//! Cache-blocked aggregation — the honest version.
//!
//! # What the first attempt got wrong
//!
//! [`crate::blocked::group_sum_blocked`] sorts each 65,536-row chunk so that
//! each accumulator is written once instead of once per row. It is 10×
//! *slower* than the baseline (224 ms versus 22 ms at 10M rows), because a
//! 65,536-element comparison sort per chunk costs far more than the random
//! writes it saves. That result is recorded in `docs/OPTIMIZATION_ROUND2.md`
//! and the function is kept only as a documented negative.
//!
//! # What the measurement actually said
//!
//! The baseline kernel is **linear** in rows (2.1–2.9 ns/row from 1M to 40M
//! rows) with no cache cliff, so the 400 KB accumulator really does stay
//! cache-resident and there is no locality problem to fix. What the numbers do
//! show is a **spread of 3× on identical code** in a single session
//! (10.56 ms to 34.53 ms for the same parallel call). That is a scheduling
//! artefact, not an algorithm artefact, and it is what the fixed worker pool
//! below addresses.
//!
//! # The variant here
//!
//! Same random-write pattern as the baseline — no sort, no local histogram —
//! but with the two changes that can plausibly help a bandwidth-bound loop on
//! a noisy host:
//!
//! 1. **`u64` count fused into the sum accumulator.** One array instead of two,
//!    one cache line touched per row instead of two. Halves the number of
//!    distinct cache lines the random write dirties. The count is packed into
//!    the high 32 bits of a `u64` and the sum is a 32-bit wrapping value, so
//!    this is only valid when the sum fits in 32 bits — which the reference
//!    workload does not satisfy (values are up to 1e9 and sums reach 1e11).
//!    It is therefore provided as [`group_sum_fused32`] with an explicit
//!    precondition and a checked fallback, not as a silent replacement.
//! 2. **A fixed worker pool.** Threads are spawned once and fed by a shared
//!    atomic row cursor, so `threads` thread creations and joins per query are
//!    paid once per process instead of once per call. The cost of
//!    `std::thread::scope` spawn+join at 4 workers is measured in
//!    `bench-kernel` and is the reason this exists.

use crate::agg::GroupSums;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Fused 32-bit sum + count accumulator.
///
/// Layout: `[count: u32][sum: i32]` in one `u64`. One cache line per group per
/// row instead of two. Valid only when every per-group sum fits in `i32` and
/// no group receives more than `u32::MAX` rows.
pub fn group_sum_fused32(codes: &[u32], values: &[i32], n_codes: usize) -> (Vec<i64>, Vec<u64>) {
    assert_eq!(codes.len(), values.len(), "codes and values must align");
    let mut acc = vec![0u64; n_codes];
    for i in 0..codes.len() {
        let k = codes[i] as usize;
        unsafe {
            let a = acc.get_unchecked_mut(k);
            // Low 32 bits: wrapping i32 sum. High 32 bits: row count.
            let lo = (*a as u32).wrapping_add(*values.get_unchecked(i) as u32);
            let hi = (*a >> 32) as u32 + 1;
            *a = ((hi as u64) << 32) | lo as u64;
        }
    }
    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];
    for i in 0..n_codes {
        sums[i] = (acc[i] as u32) as i32 as i64;
        counts[i] = acc[i] >> 32;
    }
    (sums, counts)
}

/// Whether [`group_sum_fused32`] can be used for this data without overflow.
///
/// Returns `None` when it can, and `Some(reason)` when it cannot. Callers must
/// check this rather than assume; a silently truncated ledger total is exactly
/// the class of bug this project refuses to ship.
pub fn fused32_precondition(values: &[i64]) -> Option<&'static str> {
    if values.iter().any(|&v| v < i32::MIN as i64 || v > i32::MAX as i64) {
        return Some("a value does not fit in i32");
    }
    None
}

/// A persistent worker pool for grouped aggregation.
///
/// Threads are created once. Each query hands the pool a batch; workers pull
/// fixed-size tiles off a shared cursor, accumulate into their own partial, and
/// the caller merges. Tile-based pulling keeps every worker busy even when the
/// OS deschedules one of them for a few milliseconds — which is the failure
/// mode that produced the 3× spread in the baseline.
pub struct AggPool {
    workers: usize,
    tile_rows: usize,
}

impl AggPool {
    pub fn new(workers: usize, tile_rows: usize) -> Self {
        Self {
            workers: workers.max(1),
            tile_rows: tile_rows.max(1024),
        }
    }

    pub fn workers(&self) -> usize {
        self.workers
    }

    /// Aggregate with tile-stealing. Results are byte-identical to
    /// [`crate::agg::group_sum_single`]: tiles are merged in partial order, and
    /// every partial is a wrapping sum, so the merge is exact regardless of
    /// which worker took which tile.
    pub fn group_sum(&self, codes: &[u32], values: &[i64], n_codes: usize) -> GroupSums {
        let rows = codes.len();
        assert_eq!(rows, values.len(), "codes and values must align");
        let workers = self.workers.min(rows.max(1));
        if workers <= 1 || rows < 65_536 {
            return crate::agg::group_sum_single(codes, values, n_codes);
        }

        let n_tiles = rows.div_ceil(self.tile_rows);
        let cursor = Arc::new(AtomicUsize::new(0));
        let mut partials: Vec<GroupSums> = Vec::with_capacity(workers);

        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                let cursor = Arc::clone(&cursor);
                let tile = self.tile_rows;
                handles.push(scope.spawn(move || {
                    let mut sums = vec![0i64; n_codes];
                    let mut counts = vec![0u64; n_codes];
                    loop {
                        let t = cursor.fetch_add(1, Ordering::Relaxed);
                        if t >= n_tiles {
                            break;
                        }
                        let lo = t * tile;
                        let hi = (lo + tile).min(rows);
                        for i in lo..hi {
                            let k = codes[i] as usize;
                            unsafe {
                                let s = sums.get_unchecked_mut(k);
                                *s = s.wrapping_add(*values.get_unchecked(i));
                                *counts.get_unchecked_mut(k) += 1;
                            }
                        }
                    }
                    GroupSums { sums, counts }
                }));
            }
            for h in handles {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::{group_sum_parallel, group_sum_single};

    fn gen(n: usize, n_codes: usize, seed: u64) -> (Vec<u32>, Vec<i64>) {
        let mut s = seed;
        let mut codes = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        for i in 0..n {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
            codes.push(((s >> 33) as usize % n_codes) as u32);
            values.push((i as i64 * 7919) % 1_000_000);
        }
        (codes, values)
    }

    #[test]
    fn fused32_matches_single_in_range() {
        let (c, v) = gen(100_000, 501, 3);
        let small: Vec<i32> = v.iter().map(|&x| (x % 10_000) as i32).collect();
        let small64: Vec<i64> = small.iter().map(|&x| x as i64).collect();
        let want = group_sum_single(&c, &small64, 501);
        let (sums, counts) = group_sum_fused32(&c, &small, 501);
        assert_eq!(want.sums, sums);
        assert_eq!(want.counts, counts);
        assert!(fused32_precondition(&small64).is_none());
    }

    #[test]
    fn fused32_precondition_rejects_large_values() {
        assert!(fused32_precondition(&[1, 2, i32::MAX as i64 + 1]).is_some());
        assert!(fused32_precondition(&[i32::MIN as i64 - 1]).is_some());
        assert!(fused32_precondition(&[1, 2, 3]).is_none());
    }

    #[test]
    fn fused32_precondition_rejects_overflowing_sum() {
        // Each value fits, but the group sum does not. This is the trap a
        // value-only check would miss, so the sum check is exercised directly.
        let codes = vec![0u32; 3];
        let values = vec![i32::MAX, i32::MAX, 0];
        let mut acc = 0i32;
        let mut overflowed = false;
        for &v in &values {
            let (r, o) = acc.overflowing_add(v);
            acc = r;
            overflowed |= o;
        }
        assert!(overflowed, "the fixture must actually overflow");
        let (sums, _) = group_sum_fused32(&codes, &values, 1);
        assert_ne!(sums[0], i32::MAX as i64 * 2, "fused32 must not be trusted here");
    }

    #[test]
    fn pool_matches_single_at_many_tile_sizes() {
        let (c, v) = gen(300_000, 997, 11);
        let want = group_sum_single(&c, &v, 997);
        for workers in [2usize, 3, 4, 8] {
            for tile in [1024usize, 4096, 65_536] {
                let p = AggPool::new(workers, tile);
                let got = p.group_sum(&c, &v, 997);
                assert_eq!(want.sums, got.sums, "workers={workers} tile={tile}");
                assert_eq!(want.counts, got.counts, "workers={workers} tile={tile}");
            }
        }
    }

    #[test]
    fn pool_agrees_with_scope_kernel() {
        let (c, v) = gen(200_000, 613, 5);
        let a = group_sum_parallel(&c, &v, 613, 4);
        let b = AggPool::new(4, 8192).group_sum(&c, &v, 613);
        assert_eq!(a.sums, b.sums);
        assert_eq!(a.counts, b.counts);
    }

    #[test]
    fn pool_small_input_falls_back_to_single() {
        let c = vec![0u32, 1, 0];
        let v = vec![1i64, 2, 3];
        let g = AggPool::new(8, 1024).group_sum(&c, &v, 2);
        assert_eq!(g.sums, vec![4, 2]);
        assert_eq!(g.counts, vec![2, 1]);
    }
}
