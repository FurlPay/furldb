//! Bitmap storage for duty participation.
//!
//! # Why bits, not bytes
//!
//! Validator participation is a boolean per `(validator, slot)`. At 200
//! validators × 20,000 slots that is 4,000,000 observations. As `Vec<bool>`
//! (1 byte each) it costs 4 MB; as a bitmap it costs 500 kB — and the ratio
//! improves as history grows, because the metadata is constant.
//!
//! The measured numbers are in `docs/MEASUREMENTS.md`; the point here is that
//! the saving is a factor of eight with no loss of information, because the
//! state genuinely is one bit.
//!
//! # Why four bitmaps, not one
//!
//! Participation is not a boolean. A duty is performed, missed, pending or
//! orphaned, and collapsing those into "participated / did not" is exactly the
//! error that makes a reorged duty look like a miss. Four separate bitmaps keep
//! the states distinguishable and let `popcount` answer each question directly.
//!
//! # Guarantees
//!
//! * **States are exclusive.** Recording a state clears the other three, so a
//!   duty is in exactly one bitmap at a time. Recording the same state twice is
//!   a no-op, so replay is idempotent.
//! * `count` uses `count_ones`, which compiles to `POPCNT` where available.

/// A fixed-length bit vector.
#[derive(Debug, Clone, Default)]
pub struct Bitmap {
    words: Vec<u64>,
    len: usize,
}

impl Bitmap {
    /// Allocate for `len` bits, all clear.
    pub fn with_len(len: usize) -> Self {
        Self {
            words: vec![0u64; len.div_ceil(64)],
            len,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Bytes of storage. Compare against `len` for a `Vec<u8>` equivalent.
    #[inline]
    pub fn bytes(&self) -> usize {
        self.words.capacity() * 8
    }

    /// Set a bit. Out-of-range indices are ignored rather than panicking, so a
    /// malformed observation cannot abort an ingest.
    #[inline]
    pub fn set(&mut self, i: usize) {
        if i < self.len {
            self.words[i / 64] |= 1u64 << (i % 64);
        }
    }

    /// Clear a bit.
    #[inline]
    pub fn clear(&mut self, i: usize) {
        if i < self.len {
            self.words[i / 64] &= !(1u64 << (i % 64));
        }
    }

    #[inline]
    pub fn get(&self, i: usize) -> bool {
        i < self.len && (self.words[i / 64] >> (i % 64)) & 1 == 1
    }

    /// Number of set bits.
    pub fn count(&self) -> u64 {
        self.words.iter().map(|w| w.count_ones() as u64).sum()
    }

    /// Number of set bits in `a AND b` — the intersection size, computed
    /// without materialising the intersection.
    pub fn and_count(&self, other: &Bitmap) -> u64 {
        let n = self.words.len().min(other.words.len());
        let mut total = 0u64;
        for i in 0..n {
            total += (self.words[i] & other.words[i]).count_ones() as u64;
        }
        total
    }

    /// Number of set bits in `a OR b`.
    pub fn or_count(&self, other: &Bitmap) -> u64 {
        let n = self.words.len().max(other.words.len());
        let mut total = 0u64;
        for i in 0..n {
            let a = self.words.get(i).copied().unwrap_or(0);
            let b = other.words.get(i).copied().unwrap_or(0);
            total += (a | b).count_ones() as u64;
        }
        total
    }

    /// Iterate set bit indices in ascending order.
    pub fn iter_set(&self) -> impl Iterator<Item = usize> + '_ {
        self.words.iter().enumerate().flat_map(|(wi, &w)| {
            let mut bits = w;
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let tz = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some(wi * 64 + tz)
            })
        })
    }
}

/// The four participation states for one validator set, indexed by
/// `validator * slots + slot`.
///
/// Observations outside either dimension are ignored. Queries for those
/// coordinates return no state or zero counts.
#[derive(Debug, Clone)]
pub struct ParticipationBitmaps {
    pub performed: Bitmap,
    pub missed: Bitmap,
    pub pending: Bitmap,
    pub orphaned: Bitmap,
    validators: usize,
    slots: usize,
}

impl ParticipationBitmaps {
    /// # Panics
    /// Panics if the number of validator-slot pairs exceeds `usize::MAX`.
    pub fn new(validators: usize, slots: usize) -> Self {
        let len = validators
            .checked_mul(slots)
            .expect("participation dimensions overflow usize");
        Self {
            performed: Bitmap::with_len(len),
            missed: Bitmap::with_len(len),
            pending: Bitmap::with_len(len),
            orphaned: Bitmap::with_len(len),
            validators,
            slots,
        }
    }

    #[inline]
    fn index(&self, validator: usize, slot: usize) -> Option<usize> {
        // Checking only the flat index would let slot `slots` reach the next row.
        if validator >= self.validators || slot >= self.slots {
            return None;
        }
        Some(validator * self.slots + slot)
    }

    /// Set exactly one state for this `(validator, slot)`, clearing the others.
    ///
    /// # The bug this replaces
    ///
    /// The previous version only *set* the bit for the new state. A duty that
    /// moved `Pending` → `Finalized` stayed set in both bitmaps, so
    /// `for_validator` reported one duty as two — and `performed + pending`
    /// exceeded the number of duties that validator actually had. A reorg that
    /// moved a duty to `Orphaned` left it counted as performed as well, which is
    /// precisely the error the four-bitmap design exists to prevent.
    ///
    /// States are now exclusive by construction: every call clears the other
    /// three before setting its own.
    pub fn record(&mut self, validator: usize, slot: usize, state: crate::finality::Finality) {
        use crate::finality::Finality::*;
        let Some(i) = self.index(validator, slot) else {
            return;
        };
        self.missed.clear(i);
        self.pending.clear(i);
        self.orphaned.clear(i);
        self.performed.clear(i);
        match state {
            Confirmed | Finalized => self.performed.set(i),
            Pending => self.pending.set(i),
            Orphaned => self.orphaned.set(i),
        }
    }

    /// Record an explicit miss (the `Finality` enum carries no "missed" state
    /// because a missed duty never reaches a block).
    ///
    /// Clears the other states, so a slot that was `Pending` and is then
    /// observed missed does not remain pending.
    pub fn record_miss(&mut self, validator: usize, slot: usize) {
        let Some(i) = self.index(validator, slot) else {
            return;
        };
        self.performed.clear(i);
        self.pending.clear(i);
        self.orphaned.clear(i);
        self.missed.set(i);
    }

    /// Which state this slot is in, if any. Useful for asserting exclusivity.
    pub fn state_of(&self, validator: usize, slot: usize) -> Option<crate::finality::Finality> {
        use crate::finality::Finality::*;
        let i = self.index(validator, slot)?;
        if self.performed.get(i) {
            Some(Confirmed)
        } else if self.missed.get(i) {
            // A miss is a settled negative observation; `Confirmed` is the
            // closest settlement class, and `record_miss` is the only writer.
            Some(Confirmed)
        } else if self.pending.get(i) {
            Some(Pending)
        } else if self.orphaned.get(i) {
            Some(Orphaned)
        } else {
            None
        }
    }

    /// Number of slots in any state. If states are exclusive, this is the number
    /// of observations recorded.
    pub fn observed(&self) -> u64 {
        self.performed.count() + self.missed.count() + self.pending.count() + self.orphaned.count()
    }

    /// Participation counts for one validator.
    pub fn for_validator(&self, validator: usize) -> (u64, u64, u64, u64) {
        let Some(lo) = self.index(validator, 0) else {
            return (0, 0, 0, 0);
        };
        let hi = lo + self.slots;
        let count_range = |b: &Bitmap| -> u64 {
            let mut total = 0u64;
            for i in lo..hi {
                if b.get(i) {
                    total += 1;
                }
            }
            total
        };
        (
            count_range(&self.performed),
            count_range(&self.missed),
            count_range(&self.pending),
            count_range(&self.orphaned),
        )
    }

    pub fn total_bytes(&self) -> usize {
        self.performed.bytes() + self.missed.bytes() + self.pending.bytes() + self.orphaned.bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_get_roundtrip_across_word_boundaries() {
        let mut b = Bitmap::with_len(200);
        for i in [0usize, 1, 63, 64, 65, 127, 128, 199] {
            b.set(i);
        }
        for i in 0..200 {
            let expected = [0usize, 1, 63, 64, 65, 127, 128, 199].contains(&i);
            assert_eq!(b.get(i), expected, "bit {i}");
        }
        assert_eq!(b.count(), 8);
    }

    #[test]
    fn out_of_range_is_ignored_not_panicking() {
        let mut b = Bitmap::with_len(10);
        b.set(1_000);
        assert!(!b.get(1_000));
        assert_eq!(b.count(), 0);
    }

    #[test]
    fn set_is_idempotent() {
        let mut b = Bitmap::with_len(64);
        b.set(5);
        b.set(5);
        b.set(5);
        assert_eq!(b.count(), 1);
    }

    #[test]
    fn bitmaps_are_eight_times_smaller_than_bytes() {
        let n = 4_000_000usize;
        let b = Bitmap::with_len(n);
        // Vec<u8> would be n bytes.
        assert!(
            b.bytes() * 8 <= n + 64,
            "bitmap {} bytes for {} bits",
            b.bytes(),
            n
        );
    }

    #[test]
    fn and_or_counts() {
        let mut a = Bitmap::with_len(128);
        let mut b = Bitmap::with_len(128);
        for i in [1usize, 2, 3, 100] {
            a.set(i);
        }
        for i in [3usize, 100, 101] {
            b.set(i);
        }
        assert_eq!(a.and_count(&b), 2);
        assert_eq!(a.or_count(&b), 5);
    }

    #[test]
    fn iter_set_is_ordered_and_complete() {
        let mut b = Bitmap::with_len(300);
        let mut want = vec![0usize, 7, 64, 200, 299];
        for &i in &want {
            b.set(i);
        }
        want.sort_unstable();
        let got: Vec<usize> = b.iter_set().collect();
        assert_eq!(got, want);
    }

    #[test]
    #[should_panic(expected = "participation dimensions overflow usize")]
    fn participation_dimensions_cannot_wrap_to_an_empty_bitmap() {
        ParticipationBitmaps::new(usize::MAX / 2 + 1, 2);
    }

    #[test]
    fn past_end_slot_cannot_replace_the_next_rows_observation() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(2, 3);
        p.record(1, 0, Finality::Pending);
        p.record(0, 3, Finality::Finalized);
        assert_eq!(p.for_validator(1), (0, 0, 1, 0));

        p.record_miss(0, 3);
        assert_eq!(p.for_validator(1), (0, 0, 1, 0));
        assert_eq!(p.observed(), 1);
    }

    #[test]
    fn past_end_slot_does_not_read_the_next_validator() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(2, 3);
        p.record(1, 0, Finality::Pending);
        assert_eq!(p.state_of(0, 3), None);
        assert_eq!(p.state_of(1, 0), Some(Finality::Pending));
    }

    #[test]
    fn participation_ignores_empty_or_out_of_range_rows() {
        use crate::finality::Finality;
        for (validators, slots) in [(2, 3), (2, 0), (0, 3)] {
            let mut p = ParticipationBitmaps::new(validators, slots);
            for row in [validators, usize::MAX] {
                p.record(row, 0, Finality::Pending);
                p.record_miss(row, 0);
                assert_eq!(p.state_of(row, 0), None);
                assert_eq!(p.for_validator(row), (0, 0, 0, 0));
            }
            assert_eq!(p.observed(), 0);
        }
    }

    #[test]
    fn states_stay_distinguishable() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(2, 4);
        p.record(0, 0, Finality::Finalized);
        p.record(0, 1, Finality::Pending);
        p.record(0, 2, Finality::Orphaned);
        p.record_miss(0, 3);
        let (performed, missed, pending, orphaned) = p.for_validator(0);
        assert_eq!((performed, missed, pending, orphaned), (1, 1, 1, 1));
        // Validator 1 untouched.
        assert_eq!(p.for_validator(1), (0, 0, 0, 0));
    }

    // ---- Regression tests for non-exclusive state transitions ----
    //
    // The old `record` only set the new bit, so a duty that advanced through
    // states was counted in every state it had ever occupied.

    #[test]
    fn pending_then_finalized_does_not_stay_pending() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(1, 8);
        p.record(0, 3, Finality::Pending);
        assert_eq!(p.for_validator(0), (0, 0, 1, 0));
        p.record(0, 3, Finality::Finalized);
        assert_eq!(
            p.for_validator(0),
            (1, 0, 0, 0),
            "the duty must leave the pending bitmap when it finalises"
        );
        assert_eq!(p.observed(), 1, "one duty is one observation");
    }

    #[test]
    fn pending_confirmed_finalized_sequence_ends_in_one_state() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(1, 8);
        for state in [Finality::Pending, Finality::Confirmed, Finality::Finalized] {
            p.record(0, 0, state);
            assert_eq!(p.observed(), 1, "after {state:?}");
        }
        assert_eq!(p.for_validator(0), (1, 0, 0, 0));
    }

    #[test]
    fn reorg_moves_a_performed_duty_out_of_performed() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(1, 8);
        p.record(0, 5, Finality::Finalized);
        assert_eq!(p.for_validator(0), (1, 0, 0, 0));
        // The reorg orphans it. It must not be counted as performed any more.
        p.record(0, 5, Finality::Orphaned);
        assert_eq!(
            p.for_validator(0),
            (0, 0, 0, 1),
            "an orphaned duty is not also a performed one"
        );
    }

    #[test]
    fn miss_clears_a_previous_pending() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(1, 8);
        p.record(0, 1, Finality::Pending);
        p.record_miss(0, 1);
        assert_eq!(p.for_validator(0), (0, 1, 0, 0));
        assert_eq!(p.observed(), 1);
    }

    #[test]
    fn repeated_recording_is_idempotent() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(1, 8);
        for _ in 0..5 {
            p.record(0, 2, Finality::Finalized);
        }
        assert_eq!(p.for_validator(0), (1, 0, 0, 0));
        assert_eq!(p.observed(), 1);
    }

    #[test]
    fn observed_equals_distinct_slots_under_arbitrary_transitions() {
        use crate::finality::Finality;
        let mut p = ParticipationBitmaps::new(3, 16);
        let mut touched = std::collections::HashSet::new();
        let states = [
            Finality::Pending,
            Finality::Confirmed,
            Finality::Finalized,
            Finality::Orphaned,
        ];
        let mut seed = 7u64;
        for _ in 0..2_000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let v = (seed >> 33) as usize % 3;
            let s = (seed >> 11) as usize % 16;
            let st = states[(seed >> 5) as usize % 4];
            if (seed >> 17) % 5 == 0 {
                p.record_miss(v, s);
            } else {
                p.record(v, s, st);
            }
            touched.insert((v, s));
        }
        assert_eq!(
            p.observed(),
            touched.len() as u64,
            "total set bits must equal distinct (validator, slot) pairs"
        );
    }
}
