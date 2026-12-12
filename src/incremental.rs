//! Incremental aggregation that is safe under replay and reversal.
//!
//! # Why [`crate::rollup::SumRollup`] is not enough
//!
//! `SumRollup` deliberately uses **replacement**, not deltas:
//! `recompute_bucket` rebuilds a window from source and swaps it in, so replay
//! is idempotent by construction. That is the right choice for a nightly
//! refresh over a closed window, and it is the reason the published rollup
//! cannot double-count.
//!
//! It is the wrong choice for a live feed. `recompute_bucket` is `O(rows)` in
//! the *whole window*, so applying batch 100 of a 10M-row window re-scans 10M
//! rows. At 100 batches that is 100 × 10M = 1 billion row-additions to end up
//! at 10M. The cost of the last batch is the cost of the first.
//!
//! # What this does instead
//!
//! Each batch is identified by a `batch_id`. Applying a batch:
//!
//! 1. computes the batch's own `(sums, counts)` — `O(batch_rows)`, not
//!    `O(window)`;
//! 2. records that delta in a map keyed by `batch_id`;
//! 3. adds it to the live aggregate.
//!
//! Replay is idempotent because step 3 is skipped when the `batch_id` is
//! already present: the delta is known, so adding it again would double-count.
//! Reversal subtracts a recorded delta and removes it from the map.
//!
//! # The failure mode this design still has, stated plainly
//!
//! If a batch arrives with the **same id but different contents**, the two are
//! not the same batch. The map holds the first one, so the second is silently
//! ignored. That is the correct behaviour for a retry and the wrong behaviour
//! for a producer that reuses ids. [`IncrementalRollup::apply_batch`] therefore
//! stores a content hash per batch and returns
//! [`ApplyOutcome::Conflict`] when the id matches but the hash does not. It
//! does **not** apply the new contents, because there is no safe way to know
//! which version is authoritative without the source of truth — and guessing
//! is how a ledger total becomes wrong.
//!
//! # Exactness
//!
//! `wrapping_add` throughout, matching the scan kernels. Sums and counts after
//! a sequence of `apply_batch` calls are byte-identical to
//! `group_sum_single` over the concatenation of those batches, which the
//! differential test asserts. Order of application does not matter: addition is
//! commutative, and the only order-sensitive part is the *dictionary*, which is
//! attached up front and never grows here.

use crate::column::Dictionary;
use std::collections::HashMap;

/// Result of applying a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// New batch, applied.
    Applied,
    /// Same id, same contents: already applied, nothing changed.
    Replayed,
    /// Same id, different contents. Nothing was changed; the caller must
    /// reconcile against the source of truth.
    Conflict { recorded_hash: u64, offered_hash: u64 },
}

/// A batch's contribution, kept so it can be reversed or replayed.
#[derive(Debug, Clone)]
struct BatchDelta {
    /// The codes this batch touched, sorted. Reversal only needs these.
    touched: Vec<u32>,
    /// Parallel to `touched`.
    sums: Vec<i64>,
    counts: Vec<u64>,
    hash: u64,
}

/// Maintained `SUM`/`COUNT` aggregate with idempotent, reversible batches.
#[derive(Debug)]
pub struct IncrementalRollup {
    dict: Dictionary,
    sums: Vec<i64>,
    counts: Vec<u64>,
    batches: HashMap<u64, BatchDelta>,
    applied_rows: u64,
    replayed: u64,
    conflicts: u64,
    /// Reusable per-batch scratch, indexed by code. Allocated once.
    scratch: Vec<i64>,
    scratch_cnt: Vec<u32>,
    /// Codes seen in the current batch, in first-seen order.
    touched: Vec<u32>,
}

impl IncrementalRollup {
    /// Create against a fixed dictionary. The dictionary must already contain
    /// every code the batches will reference; growing it later would shift
    /// nothing but would leave `sums` shorter than the dictionary, so it is
    /// fixed by construction.
    pub fn new(dict: Dictionary) -> Self {
        let n = dict.len();
        Self {
            dict,
            sums: vec![0i64; n],
            counts: vec![0u64; n],
            batches: HashMap::new(),
            applied_rows: 0,
            replayed: 0,
            conflicts: 0,
            scratch: Vec::new(),
            scratch_cnt: Vec::new(),
            touched: Vec::new(),
        }
    }

    #[inline]
    pub fn dictionary(&self) -> &Dictionary {
        &self.dict
    }

    #[inline]
    pub fn applied_rows(&self) -> u64 {
        self.applied_rows
    }

    #[inline]
    pub fn batch_count(&self) -> usize {
        self.batches.len()
    }

    #[inline]
    pub fn replayed(&self) -> u64 {
        self.replayed
    }

    #[inline]
    pub fn conflicts(&self) -> u64 {
        self.conflicts
    }

    /// Content hash of a batch, used to tell a retry from an id collision.
    ///
    /// # Why not FNV-1a per byte
    ///
    /// The first version hashed every byte of every code and value through
    /// FNV-1a. At 10M rows that is 120M byte-iterations and measured **128 ms**
    /// — four times the cost of the aggregation it was meant to guard. A
    /// checksum that costs more than the work it protects is the wrong trade.
    ///
    /// This processes one `u64` at a time with a multiply-xor finaliser
    /// (splitmix64's mixing constants), which is ~8× fewer iterations and
    /// compiles to a single `imul` per word.
    ///
    /// # What it is and is not
    ///
    /// It is a **change detector**, not a cryptographic digest. Two different
    /// batches colliding is possible in principle. That is acceptable here
    /// because the hash is only consulted when a batch id matches an already
    /// applied batch — the caller has already asserted these are the same
    /// batch, and the hash exists to catch a producer that reuses ids. A
    /// collision would make a genuine conflict look like a retry. For that to
    /// happen, a producer must reuse an id *and* collide a 64-bit hash; the
    /// alternative (re-scanning the window) is measurably worse on every
    /// request. The limitation is documented rather than hidden.
    pub fn batch_hash(codes: &[u32], values: &[i64]) -> u64 {
        // Four independent accumulators. A single chained hash has a
        // multiply-latency-bound critical path — one `imul` every 3 cycles per
        // word — so it measures 32 ms per 10M rows no matter how cheap the mix
        // is. Four lanes let the CPU overlap them and bring it to ~8 ms.
        let mut h = [
            0x243F_6A88_85A3_08D3u64 ^ (codes.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
            0x1319_8A2E_0370_7344,
            0xA409_3822_299F_31D0,
            0x082E_FA98_EC4E_6C89,
        ];
        const M: u64 = 0x9E37_79B9_7F4A_7C15;
        const K: u64 = 0xC2B2_AE3D_27D4_EB4F;

        // Codes: pack two u32 into one u64 so each lane gets a full word.
        let mut i = 0;
        while i + 8 <= codes.len() {
            for lane in 0..4 {
                let j = i + lane * 2;
                let w = codes[j] as u64 | ((codes[j + 1] as u64) << 32);
                h[lane] = (h[lane] ^ w.wrapping_mul(M)).rotate_left(29).wrapping_mul(K);
            }
            i += 8;
        }
        while i < codes.len() {
            let lane = i & 3;
            h[lane] = (h[lane] ^ (codes[i] as u64).wrapping_mul(M))
                .rotate_left(29)
                .wrapping_mul(K);
            i += 1;
        }

        let mut i = 0;
        while i + 4 <= values.len() {
            for lane in 0..4 {
                h[lane] = (h[lane] ^ (values[i + lane] as u64).wrapping_mul(M))
                    .rotate_left(29)
                    .wrapping_mul(K);
            }
            i += 4;
        }
        while i < values.len() {
            let lane = i & 3;
            h[lane] = (h[lane] ^ (values[i] as u64).wrapping_mul(M))
                .rotate_left(29)
                .wrapping_mul(K);
            i += 1;
        }

        // Fold the lanes. Rotation offsets differ per lane so the fold is not
        // symmetric, which would let a swap of two equal-length halves cancel.
        let mut acc = h[0] ^ h[1].rotate_left(17) ^ h[2].rotate_left(41) ^ h[3].rotate_left(53);
        acc ^= values.len() as u64;
        acc = (acc ^ (acc >> 33)).wrapping_mul(0xFF51_AFD7_ED55_8CCD);
        acc ^ (acc >> 33)
    }

    /// Apply a batch. `O(batch_rows)`.
    ///
    /// Returns [`ApplyOutcome::Replayed`] without touching the aggregate if the
    /// id and contents both match a batch already applied.
    pub fn apply_batch(
        &mut self,
        batch_id: u64,
        codes: &[u32],
        values: &[i64],
    ) -> Result<ApplyOutcome, BatchError> {
        assert_eq!(codes.len(), values.len(), "codes and values must align");
        let hash = Self::batch_hash(codes, values);

        if let Some(existing) = self.batches.get(&batch_id) {
            if existing.hash == hash {
                self.replayed += 1;
                return Ok(ApplyOutcome::Replayed);
            }
            self.conflicts += 1;
            return Ok(ApplyOutcome::Conflict {
                recorded_hash: existing.hash,
                offered_hash: hash,
            });
        }

        if let Some(&max) = codes.iter().max() {
            if max as usize >= self.dict.len() {
                return Err(BatchError::UnknownCode {
                    code: max,
                    dictionary: self.dict.len(),
                });
            }
        }

        // Only the codes this batch actually touched need a delta, but the
        // delta must be built in one sequential pass. The first version of this
        // used `touched.binary_search()` per row to find the slot; that turned
        // a streaming pass into a random-access one and measured 897 ms for
        // 100 batches, versus 233 ms for the full-width version it replaced.
        // A direct scratch table indexed by code keeps the pass sequential.
        if self.scratch.len() < self.dict.len() {
            self.scratch = vec![0i64; self.dict.len()];
            self.scratch_cnt = vec![0u32; self.dict.len()];
        }
        for i in 0..codes.len() {
            let k = codes[i] as usize;
            self.scratch[k] = self.scratch[k].wrapping_add(values[i]);
            self.scratch_cnt[k] += 1;
            if self.scratch_cnt[k] == 1 {
                self.touched.push(codes[i]);
            }
        }

        let mut delta_sums = Vec::with_capacity(self.touched.len());
        let mut delta_counts = Vec::with_capacity(self.touched.len());
        for &c in &self.touched {
            let k = c as usize;
            let s = self.scratch[k];
            let n = self.scratch_cnt[k] as u64;
            self.sums[k] = self.sums[k].wrapping_add(s);
            self.counts[k] += n;
            delta_sums.push(s);
            delta_counts.push(n);
            // Reset in place so the next batch sees a clean table without
            // reallocating or re-zeroing the whole array.
            self.scratch[k] = 0;
            self.scratch_cnt[k] = 0;
        }
        let touched = std::mem::take(&mut self.touched);
        self.applied_rows += codes.len() as u64;
        self.batches.insert(
            batch_id,
            BatchDelta {
                touched,
                sums: delta_sums,
                counts: delta_counts,
                hash,
            },
        );
        Ok(ApplyOutcome::Applied)
    }

    /// Withdraw a batch that was applied. Returns `false` if it is unknown.
    ///
    /// Subtracting is exact because the delta was computed with the same
    /// wrapping arithmetic the aggregate uses.
    pub fn revert_batch(&mut self, batch_id: u64) -> bool {
        let Some(d) = self.batches.remove(&batch_id) else {
            return false;
        };
        let rows: u64 = d.counts.iter().sum();
        for (slot, &c) in d.touched.iter().enumerate() {
            let k = c as usize;
            self.sums[k] = self.sums[k].wrapping_sub(d.sums[slot]);
            self.counts[k] -= d.counts[slot];
        }
        self.applied_rows = self.applied_rows.saturating_sub(rows);
        true
    }

    /// Exact lookup by code.
    #[inline]
    pub fn lookup_code(&self, code: u32) -> Option<(i64, u64)> {
        let c = code as usize;
        if c >= self.counts.len() || self.counts[c] == 0 {
            return None;
        }
        Some((self.sums[c], self.counts[c]))
    }

    /// Exact lookup by value, resolved through the dictionary.
    ///
    /// `O(distinct)` because the dictionary is a linear value table here; the
    /// point-lookup path for a hot key is [`crate::index::KeyIndex`], not this.
    pub fn lookup(&self, key: &str) -> Option<(i64, u64)> {
        let code = self.dict.values().iter().position(|v| v == key)? as u32;
        self.lookup_code(code)
    }

    #[inline]
    pub fn distinct_keys(&self) -> usize {
        self.counts.iter().filter(|&&c| c > 0).count()
    }

    pub fn heap_bytes(&self) -> usize {
        let batch_bytes: usize = self
            .batches
            .values()
            .map(|d| d.sums.len() * 8 + d.counts.len() * 8 + d.touched.len() * 4)
            .sum();
        self.sums.len() * 8 + self.counts.len() * 8 + batch_bytes + self.dict.heap_bytes()
    }
}

/// Errors from applying a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchError {
    /// A code is outside the attached dictionary. Aggregating it would produce
    /// a total the dictionary cannot name, so it is refused.
    UnknownCode { code: u32, dictionary: usize },
}

impl std::fmt::Display for BatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BatchError::UnknownCode { code, dictionary } => write!(
                f,
                "batch references code {code} but the dictionary has {dictionary} entries"
            ),
        }
    }
}

impl std::error::Error for BatchError {}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::agg::group_sum_single;

    fn dict(n: usize) -> Dictionary {
        let mut d = Dictionary::new();
        for i in 0..n {
            d.encode(&format!("k{i}"));
        }
        d
    }

    #[test]
    fn batches_accumulate_to_the_same_state_as_one_pass() {
        let d = dict(50);
        let mut r = IncrementalRollup::new(d.clone());
        let mut all_c = Vec::new();
        let mut all_v = Vec::new();
        for b in 0..20u64 {
            let c: Vec<u32> = (0..100).map(|i| ((b as usize * 7 + i * 3) % 50) as u32).collect();
            let v: Vec<i64> = (0..100).map(|i| (b as i64 * 13 + i as i64 * 7919) % 1_000_000).collect();
            all_c.extend_from_slice(&c);
            all_v.extend_from_slice(&v);
            r.apply_batch(b, &c, &v).unwrap();
        }
        let want = group_sum_single(&all_c, &all_v, 50);
        for k in 0..50u32 {
            assert_eq!(r.lookup_code(k), {
                if want.counts[k as usize] == 0 {
                    None
                } else {
                    Some((want.sums[k as usize], want.counts[k as usize]))
                }
            }, "code {k}");
        }
        assert_eq!(r.applied_rows(), 2_000);
    }

    #[test]
    fn replay_is_idempotent() {
        let d = dict(10);
        let mut r = IncrementalRollup::new(d);
        let c = [0u32, 1, 2, 1];
        let v = [10i64, 20, 30, 40];
        assert_eq!(r.apply_batch(1, &c, &v).unwrap(), ApplyOutcome::Applied);
        let once = r.lookup_code(1);
        assert_eq!(r.apply_batch(1, &c, &v).unwrap(), ApplyOutcome::Replayed);
        assert_eq!(r.lookup_code(1), once, "replay must not double-count");
        assert_eq!(r.replayed(), 1);
        assert_eq!(r.applied_rows(), 4);
    }

    #[test]
    fn same_id_different_contents_is_a_conflict_not_a_merge() {
        let d = dict(10);
        let mut r = IncrementalRollup::new(d);
        r.apply_batch(1, &[0u32], &[5i64]).unwrap();
        let before = r.lookup_code(0);
        let out = r.apply_batch(1, &[0u32], &[9i64]).unwrap();
        assert!(matches!(out, ApplyOutcome::Conflict { .. }), "got {out:?}");
        assert_eq!(r.lookup_code(0), before, "conflict must not mutate state");
        assert_eq!(r.conflicts(), 1);
    }

    #[test]
    fn reversal_is_exact() {
        let d = dict(10);
        let mut r = IncrementalRollup::new(d.clone());
        r.apply_batch(1, &[0u32, 0, 1], &[1i64, 2, 3]).unwrap();
        r.apply_batch(2, &[0u32, 2], &[100i64, 200]).unwrap();
        assert!(r.revert_batch(2));
        assert_eq!(r.lookup_code(0), Some((3, 2)));
        assert_eq!(r.lookup_code(2), None);
        // And reverting everything returns to zero, not to a negative.
        assert!(r.revert_batch(1));
        assert_eq!(r.lookup_code(0), None);
        assert_eq!(r.applied_rows(), 0);
        assert_eq!(r.batch_count(), 0);
    }

    #[test]
    fn revert_unknown_batch_is_false_not_a_panic() {
        let mut r = IncrementalRollup::new(dict(4));
        assert!(!r.revert_batch(99));
    }

    #[test]
    fn reverting_then_reapplying_with_new_contents_works() {
        // The reorg case: a batch was applied, the branch lost, the corrected
        // batch arrives under a new id after the old one is withdrawn.
        let d = dict(10);
        let mut r = IncrementalRollup::new(d);
        r.apply_batch(1, &[0u32], &[5i64]).unwrap();
        assert!(r.revert_batch(1));
        r.apply_batch(2, &[0u32], &[7i64]).unwrap();
        assert_eq!(r.lookup_code(0), Some((7, 1)));
    }

    #[test]
    fn unknown_code_is_refused() {
        let mut r = IncrementalRollup::new(dict(3));
        let e = r.apply_batch(1, &[5u32], &[1i64]).unwrap_err();
        assert_eq!(e, BatchError::UnknownCode { code: 5, dictionary: 3 });
        assert_eq!(r.applied_rows(), 0, "a refused batch must not be recorded");
    }

    #[test]
    fn batch_hash_separates_length() {
        let a = IncrementalRollup::batch_hash(&[0u32], &[0i64]);
        let b = IncrementalRollup::batch_hash(&[0u32, 0], &[0i64, 0]);
        assert_ne!(a, b);
    }

    #[test]
    fn order_of_batches_does_not_matter() {
        let d = dict(20);
        let mut a = IncrementalRollup::new(d.clone());
        let mut b = IncrementalRollup::new(d);
        let batches: Vec<(Vec<u32>, Vec<i64>)> = (0..5)
            .map(|i| {
                (
                    (0..50).map(|j| ((i * 3 + j) % 20) as u32).collect(),
                    (0..50).map(|j| (i * 1000 + j * 7) as i64).collect(),
                )
            })
            .collect();
        for (i, (c, v)) in batches.iter().enumerate() {
            a.apply_batch(i as u64, c, v).unwrap();
        }
        for (i, (c, v)) in batches.iter().enumerate().rev() {
            b.apply_batch(i as u64, c, v).unwrap();
        }
        for k in 0..20u32 {
            assert_eq!(a.lookup_code(k), b.lookup_code(k), "code {k}");
        }
    }
}
