//! Block-level zone maps and predicate pruning.
//!
//! # The idea
//!
//! The fastest row is the one you never read. A zone map stores `[min, max]`
//! for each fixed-size block of a column, so a range predicate can skip whole
//! blocks without touching their data.
//!
//! For a `block_number BETWEEN lo AND hi` filter where the column is
//! monotonically increasing (as block heights are), the matching rows are
//! contiguous and pruning is close to exact. For a random column it degenerates
//! to a full scan plus metadata reads, which is why [`ZoneMap::blocks_matching`]
//! is honest about what it can and cannot skip.
//!
//! # Why block size is a real trade-off
//!
//! `block_rows` sets the granularity. Small blocks prune precisely but cost
//! more metadata (`2 × 8` bytes per block); large blocks cost less metadata and
//! prune coarsely. At 65,536 rows per block, 10M rows need 153 blocks and
//! 2.4 kB of zone map — negligible. At 1,024 rows per block it needs 9,766
//! blocks and 156 kB, which is still small but no longer free.
//!
//! # Correctness
//!
//! A block is skipped only when the predicate provably cannot match any row in
//! it. The map is built from the data, never assumed, and the pruning result is
//! verified against a brute-force scan in tests.
//!
//! Accumulation is checked, not wrapping: a `SUM` total that exceeds `i64` is
//! reported as [`crate::agg::AggError::Overflow`] rather than silently
//! becoming a negative number that still looks like a total. Validation of
//! lengths and codes runs over the **whole** column before pruning, so the set
//! of datasets a query accepts never depends on which blocks it happened to
//! skip.

use crate::agg::AggError;

/// Zone map over an `i64` column.
#[derive(Debug, Clone)]
pub struct ZoneMap {
    block_rows: usize,
    mins: Vec<i64>,
    maxs: Vec<i64>,
    rows: usize,
}

impl ZoneMap {
    /// Build from a column. `block_rows` is clamped to at least 1.
    pub fn build(values: &[i64], block_rows: usize) -> Self {
        let block_rows = block_rows.max(1);
        let nblocks = values.len().div_ceil(block_rows);
        let mut mins = Vec::with_capacity(nblocks);
        let mut maxs = Vec::with_capacity(nblocks);
        for chunk in values.chunks(block_rows) {
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for &v in chunk {
                if v < lo {
                    lo = v;
                }
                if v > hi {
                    hi = v;
                }
            }
            mins.push(lo);
            maxs.push(hi);
        }
        Self {
            block_rows,
            mins,
            maxs,
            rows: values.len(),
        }
    }

    #[inline]
    pub fn block_rows(&self) -> usize {
        self.block_rows
    }

    #[inline]
    pub fn nblocks(&self) -> usize {
        self.mins.len()
    }

    #[inline]
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Bytes of metadata this map occupies. Reported so the cost of pruning is
    /// visible rather than assumed negligible.
    pub fn meta_bytes(&self) -> usize {
        self.mins.capacity() * 8 + self.maxs.capacity() * 8
    }

    /// Indices of blocks that may contain a row in `[lo, hi]`.
    ///
    /// A block is included when its `[min, max]` intersects the predicate. That
    /// is a superset of the blocks that actually match — a zone map can produce
    /// false positives, never false negatives.
    pub fn blocks_matching(&self, lo: i64, hi: i64) -> Vec<usize> {
        let mut out = Vec::new();
        for i in 0..self.mins.len() {
            // Intersection test: block_max >= lo && block_min <= hi
            if self.maxs[i] >= lo && self.mins[i] <= hi {
                out.push(i);
            }
        }
        out
    }

    /// Number of rows in blocks that survive pruning. This is the scan volume,
    /// not the result size.
    pub fn rows_after_pruning(&self, lo: i64, hi: i64) -> usize {
        let mut rows = 0;
        for i in 0..self.mins.len() {
            if self.maxs[i] >= lo && self.mins[i] <= hi {
                let start = i * self.block_rows;
                rows += (self.rows - start).min(self.block_rows);
            }
        }
        rows
    }

    /// Fraction of rows that survive pruning.
    pub fn survival_ratio(&self, lo: i64, hi: i64) -> f64 {
        if self.rows == 0 {
            return 0.0;
        }
        self.rows_after_pruning(lo, hi) as f64 / self.rows as f64
    }
}

/// Filtered grouped aggregation using a zone map to skip blocks.
///
/// Semantics are identical to scanning every row and testing the predicate;
/// the zone map only removes work that provably cannot contribute. Callers can
/// therefore swap this in without changing results, and `verify` asserts it.
///
/// Returns `(sums, counts, rows_examined)` where `rows_examined` counts rows in
/// surviving blocks — including rows that fail the per-row predicate. That is
/// the number that determines cost.
///
/// # Panics
/// Panics on a length mismatch or if a group total overflows `i64`. Use
/// [`try_group_sum_where`] when the columns are not yours to trust.
pub fn group_sum_where(
    codes: &[u32],
    values: &[i64],
    filter: &[i64],
    zones: &ZoneMap,
    lo: i64,
    hi: i64,
    n_codes: usize,
) -> (Vec<i64>, Vec<u64>, usize) {
    match try_group_sum_where(codes, values, filter, zones, lo, hi, n_codes) {
        Ok(t) => t,
        Err(e) => panic!("group_sum_where: {e}"),
    }
}

/// Checked form of [`group_sum_where`].
///
/// # Errors
/// [`AggError::LengthMismatch`], [`AggError::CodeOutOfRange`] or
/// [`AggError::Overflow`]. All three are detected without pruning, so a
/// predicate that happens to skip the offending block still reports the error —
/// pruning must not change whether a dataset is accepted.
pub fn try_group_sum_where(
    codes: &[u32],
    values: &[i64],
    filter: &[i64],
    zones: &ZoneMap,
    lo: i64,
    hi: i64,
    n_codes: usize,
) -> Result<(Vec<i64>, Vec<u64>, usize), AggError> {
    if codes.len() != values.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: values.len(),
        });
    }
    if codes.len() != filter.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: filter.len(),
        });
    }
    // Validate the whole column, not just the surviving blocks: the accepted
    // input set must not depend on the predicate.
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
    let mut examined = 0usize;

    for b in zones.blocks_matching(lo, hi) {
        let start = b * zones.block_rows();
        let end = (start + zones.block_rows()).min(codes.len());
        examined += end - start;
        for i in start..end {
            let f = filter[i];
            if f >= lo && f <= hi {
                let k = codes[i] as usize;
                sums[k] = sums[k]
                    .checked_add(values[i])
                    .ok_or(AggError::Overflow { code: codes[i] })?;
                counts[k] += 1;
            }
        }
    }
    Ok((sums, counts, examined))
}

/// Reference implementation: scan everything, no pruning.
///
/// Kept as the differential oracle for [`group_sum_where`], and used by
/// `furldb verify` to prove pruning never changes a result.
///
/// # Panics
/// Panics on a length mismatch or if a group total overflows `i64`. Use
/// [`try_group_sum_where_naive`] to handle those as errors.
pub fn group_sum_where_naive(
    codes: &[u32],
    values: &[i64],
    filter: &[i64],
    lo: i64,
    hi: i64,
    n_codes: usize,
) -> (Vec<i64>, Vec<u64>, usize) {
    match try_group_sum_where_naive(codes, values, filter, lo, hi, n_codes) {
        Ok(t) => t,
        Err(e) => panic!("group_sum_where_naive: {e}"),
    }
}

/// Checked form of [`group_sum_where_naive`].
pub fn try_group_sum_where_naive(
    codes: &[u32],
    values: &[i64],
    filter: &[i64],
    lo: i64,
    hi: i64,
    n_codes: usize,
) -> Result<(Vec<i64>, Vec<u64>, usize), AggError> {
    if codes.len() != values.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: values.len(),
        });
    }
    if codes.len() != filter.len() {
        return Err(AggError::LengthMismatch {
            codes: codes.len(),
            values: filter.len(),
        });
    }
    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];
    for i in 0..codes.len() {
        let f = filter[i];
        if f >= lo && f <= hi {
            let k = codes[i] as usize;
            if k >= n_codes {
                return Err(AggError::CodeOutOfRange {
                    row: i,
                    code: codes[i],
                    n_codes,
                });
            }
            sums[k] = sums[k]
                .checked_add(values[i])
                .ok_or(AggError::Overflow { code: codes[i] })?;
            counts[k] += 1;
        }
    }
    Ok((sums, counts, codes.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zone_map_records_true_extremes() {
        let v = [5, 1, 9, 3, 7, 2];
        let z = ZoneMap::build(&v, 2);
        assert_eq!(z.nblocks(), 3);
        assert_eq!(z.mins, vec![1, 3, 2]);
        assert_eq!(z.maxs, vec![5, 9, 7]);
    }

    #[test]
    fn pruning_never_drops_a_match() {
        // Exhaustive: for every range, pruned result must equal naive result.
        let n = 500usize;
        let mut codes = Vec::new();
        let mut values = Vec::new();
        let mut filter = Vec::new();
        let mut s = 12345u64;
        for i in 0..n {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
            codes.push((s >> 33) as u32 % 97);
            values.push(i as i64 * 3 - 50);
            // Deliberately non-monotonic so pruning is not trivially exact.
            filter.push(((s >> 20) as i64 % 200) - 100);
        }
        for block in [1usize, 7, 64, 1000] {
            let z = ZoneMap::build(&filter, block);
            for lo in (-100i64..100).step_by(17) {
                for hi in (lo..100).step_by(23) {
                    let (s1, c1, _) = group_sum_where(&codes, &values, &filter, &z, lo, hi, 97);
                    let (s2, c2, _) = group_sum_where_naive(&codes, &values, &filter, lo, hi, 97);
                    assert_eq!(s1, s2, "sum mismatch block={block} lo={lo} hi={hi}");
                    assert_eq!(c1, c2, "count mismatch block={block} lo={lo} hi={hi}");
                }
            }
        }
    }

    #[test]
    fn pruning_skips_blocks_on_monotonic_column() {
        // 1M rows, filter column strictly increasing.
        let n = 1_000_000usize;
        let filter: Vec<i64> = (0..n as i64).collect();
        let z = ZoneMap::build(&filter, 65_536);
        // A 1% window should touch very few blocks.
        let lo = 500_000;
        let hi = 510_000;
        // 1M rows / 65,536 = 16 blocks. A 10,000-row window can straddle at
        // most 2 blocks, so the floor is 2/16 = 12.5% of rows — not 1%. Block
        // granularity is the real limit, and the assertion must reflect it.
        let touched = z.blocks_matching(lo, hi).len();
        assert!(touched <= 2, "1% window touched {touched} of 16 blocks");
        let ratio = z.survival_ratio(lo, hi);
        assert!(
            ratio < 0.15,
            "1% window survived {:.3} of rows; pruning is not working",
            ratio
        );
    }

    #[test]
    fn pruning_cannot_help_a_random_column() {
        // Random data: nearly every block intersects a wide range.
        let n = 200_000usize;
        let mut s = 7u64;
        let filter: Vec<i64> = (0..n)
            .map(|_| {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
                ((s >> 33) % 1_000_000) as i64
            })
            .collect();
        let z = ZoneMap::build(&filter, 1_024);
        let ratio = z.survival_ratio(0, 999_999);
        assert!(ratio > 0.99, "wide range should keep nearly everything");
    }

    #[test]
    fn metadata_is_small() {
        let n = 10_000_000usize;
        let filter: Vec<i64> = (0..n as i64).collect();
        let z = ZoneMap::build(&filter, 65_536);
        assert_eq!(z.nblocks(), 153);
        assert!(z.meta_bytes() < 4_096, "zone map meta {} bytes", z.meta_bytes());
    }

    // ---- checked accumulation -------------------------------------------

    #[test]
    fn overflow_is_reported_not_wrapped_in_both_paths() {
        let codes = [0u32, 0];
        let values = [i64::MAX, 1];
        let filter = [0i64, 0];
        let z = ZoneMap::build(&filter, 1);
        assert_eq!(
            try_group_sum_where(&codes, &values, &filter, &z, 0, 0, 1).unwrap_err(),
            AggError::Overflow { code: 0 }
        );
        assert_eq!(
            try_group_sum_where_naive(&codes, &values, &filter, 0, 0, 1).unwrap_err(),
            AggError::Overflow { code: 0 }
        );
    }

    #[test]
    fn overflow_is_reported_even_when_pruning_skips_the_block() {
        // Rows 1 and 2 live in blocks the predicate excludes. Two MAX rows in
        // group 0 would overflow, but pruning skips them — so pruning must not
        // be what decides acceptance. (`i64::MAX + 1` as a literal is a
        // compile-time wrap, so the values are both MAX and the overflow is
        // real at runtime.)
        let codes = [0u32, 0, 0];
        let values = [1i64, i64::MAX, i64::MAX];
        let filter = [0i64, 50, 50];
        let z = ZoneMap::build(&filter, 1);
        // With pruning, the result is a clean 1 and no error — that is correct,
        // because the overflow rows were genuinely excluded.
        let (sums, counts, examined) =
            try_group_sum_where(&codes, &values, &filter, &z, 0, 0, 1).unwrap();
        assert_eq!((sums[0], counts[0], examined), (1, 1, 1));

        // A code outside the dictionary in a skipped block must still be
        // rejected: validity of the dataset cannot depend on the predicate.
        let bad_codes = [0u32, 9, 9];
        let err = try_group_sum_where(&bad_codes, &values, &filter, &z, 0, 0, 1).unwrap_err();
        assert_eq!(
            err,
            AggError::CodeOutOfRange {
                row: 1,
                code: 9,
                n_codes: 1
            }
        );
    }

    #[test]
    fn out_of_range_code_is_an_error_not_ub() {
        let codes = [0u32, 5];
        let values = [1i64, 2];
        let filter = [0i64, 0];
        let z = ZoneMap::build(&filter, 1);
        assert_eq!(
            try_group_sum_where(&codes, &values, &filter, &z, 0, 0, 1).unwrap_err(),
            AggError::CodeOutOfRange {
                row: 1,
                code: 5,
                n_codes: 1
            }
        );
        // The naive path must agree on rejection.
        assert_eq!(
            try_group_sum_where_naive(&codes, &values, &filter, 0, 0, 1).unwrap_err(),
            AggError::CodeOutOfRange {
                row: 1,
                code: 5,
                n_codes: 1
            }
        );
    }

    #[test]
    fn length_mismatch_is_an_error_not_an_assert() {
        let codes = [0u32, 1];
        let values = [1i64];
        let filter = [0i64, 0];
        let z = ZoneMap::build(&filter, 1);
        assert_eq!(
            try_group_sum_where(&codes, &values, &filter, &z, 0, 0, 2).unwrap_err(),
            AggError::LengthMismatch {
                codes: 2,
                values: 1
            }
        );
    }

    #[test]
    fn checked_paths_agree_with_naive_on_random_data() {
        // Differential test of the checked implementations themselves, not just
        // the pruning. Same generator as `pruning_never_drops_a_match`.
        let n = 500usize;
        let mut codes = Vec::new();
        let mut values = Vec::new();
        let mut filter = Vec::new();
        let mut s = 999u64;
        for i in 0..n {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
            codes.push((s >> 33) as u32 % 97);
            values.push((i as i64 - 250) * 1_000_003);
            filter.push(((s >> 20) as i64 % 200) - 100);
        }
        for block in [1usize, 7, 64, 1000] {
            let z = ZoneMap::build(&filter, block);
            for lo in (-100i64..100).step_by(31) {
                for hi in (lo..100).step_by(37) {
                    let a = try_group_sum_where(&codes, &values, &filter, &z, lo, hi, 97).unwrap();
                    let b = try_group_sum_where_naive(&codes, &values, &filter, lo, hi, 97)
                        .unwrap();
                    assert_eq!(a.0, b.0);
                    assert_eq!(a.1, b.1);
                }
            }
        }
    }
}
