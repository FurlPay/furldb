//! Validator duty ledger: deduplication, reorg rollback, and duty analytics.
//!
//! # Scope
//!
//! This is validator *telemetry* analytics, not a node. It ingests duty
//! observations (attestations, votes, precommits, proposals) and answers
//! questions an operator actually asks:
//!
//! * What is this validator's participation rate, over duties it actually has?
//! * How many duties did it miss, and were any of them later orphaned?
//! * How concentrated is stake? (Nakamoto coefficient)
//! * How far behind finality is the node we are reading from?
//!
//! # Three properties that are not optional
//!
//! 1. **Idempotent ingestion.** Observation feeds replay. A record already
//!    seen is counted once, by a deterministic identity — not by arrival order.
//! 2. **Reorg awareness.** When a branch loses, its duties become
//!    [`DutyOutcome::Orphaned`] rather than being deleted, and are excluded
//!    from participation denominators.
//! 3. **Chain-shaped duties.** Participation is computed only over
//!    [`crate::chain::Chain::duty_kinds`]. A Solana validator is never marked
//!    down for missing an Ethereum attestation, because that duty does not
//!    exist on its chain.

use crate::chain::{Chain, DutyKind, DutyOutcome};
use crate::finality::{CanonicalChain, ChainError, Finality};
use std::collections::HashSet;

/// Deterministic identity of a duty observation.
///
/// Built from the fields that make an observation the same observation,
/// independent of when or how many times it arrived. `observed_at` is
/// deliberately excluded: a retry carries a new timestamp but is the same duty.
#[inline]
pub fn duty_key(chain: Chain, validator: u32, kind: DutyKind, height: u64, epoch: u64) -> u64 {
    // FNV-1a over the packed fields. Stable across runs and platforms.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut feed = |v: u64| {
        for b in v.to_le_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x1000_0000_01b3);
        }
    };
    feed(chain as u64);
    feed(validator as u64);
    feed(kind as u64);
    feed(height);
    feed(epoch);
    h
}

/// One observed duty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DutyRecord {
    pub validator: u32,
    pub kind: DutyKind,
    pub outcome: DutyOutcome,
    pub finality: Finality,
    pub height: u64,
    pub epoch: u64,
    pub observed_at: i64,
    /// Precomputed identity; see [`duty_key`].
    pub key: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ingest {
    Accepted,
    /// Already present, counted once. Not an error.
    Duplicate,
    /// Duty kind not meaningful on this chain — rejected rather than silently
    /// stored, so a mis-mapped adapter fails loudly.
    WrongDutyForChain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Participation {
    pub performed: u64,
    pub missed: u64,
    pub orphaned: u64,
    /// Duties still pending finality; excluded from the rate.
    pub pending: u64,
}

impl Participation {
    /// `performed / (performed + missed)`, excluding orphaned and pending.
    ///
    /// Returns `None` when there is no settled duty to divide by — which is
    /// different from 0%, and must not be rendered as 0%.
    pub fn rate(&self) -> Option<f64> {
        let denom = self.performed + self.missed;
        if denom == 0 {
            None
        } else {
            Some(self.performed as f64 / denom as f64)
        }
    }
}

/// The ledger. Holds records plus the chain state they were observed against.
#[derive(Debug)]
pub struct DutyLedger {
    chain: Chain,
    validators: Vec<String>,
    records: Vec<DutyRecord>,
    seen: HashSet<u64>,
    pub chain_state: CanonicalChain,
    /// Records rejected because their duty kind does not exist on this chain.
    pub rejected: u64,
}

impl DutyLedger {
    pub fn new(chain: Chain, confirmations_required: u32) -> Self {
        Self {
            chain,
            validators: Vec::new(),
            records: Vec::new(),
            seen: HashSet::new(),
            chain_state: CanonicalChain::new(confirmations_required),
            rejected: 0,
        }
    }

    pub fn chain(&self) -> Chain {
        self.chain
    }

    /// Register a validator, returning its index. Registration is idempotent.
    pub fn register(&mut self, name: &str) -> u32 {
        if let Some(i) = self.validators.iter().position(|v| v == name) {
            return i as u32;
        }
        self.validators.push(name.to_string());
        (self.validators.len() - 1) as u32
    }

    pub fn validator_name(&self, id: u32) -> &str {
        &self.validators[id as usize]
    }

    pub fn validator_count(&self) -> usize {
        self.validators.len()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.records.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Ingest one observation. Idempotent by [`duty_key`].
    pub fn ingest(&mut self, rec: DutyRecord) -> Ingest {
        if !self.chain.duty_kinds().contains(&rec.kind) {
            self.rejected += 1;
            return Ingest::WrongDutyForChain;
        }
        if !self.seen.insert(rec.key) {
            return Ingest::Duplicate;
        }
        self.records.push(rec);
        Ingest::Accepted
    }

    /// Convenience constructor that computes the key.
    pub fn observe(
        &mut self,
        validator: u32,
        kind: DutyKind,
        outcome: DutyOutcome,
        height: u64,
        epoch: u64,
        observed_at: i64,
    ) -> Ingest {
        let key = duty_key(self.chain, validator, kind, height, epoch);
        self.ingest(DutyRecord {
            validator,
            kind,
            outcome,
            finality: self.chain_state.classify(height),
            height,
            epoch,
            observed_at,
            key,
        })
    }

    /// Mark every record above `fork_height` as orphaned and rewind the chain.
    ///
    /// Returns the number of records newly orphaned. Records already orphaned
    /// are not double-counted.
    ///
    /// Survivors are **re-classified**, not left alone. A duty at height 19,900
    /// was `Confirmed` against a head of 20,000; after a reorg to 19,900 the
    /// chain no longer buries it, so it must return to `Pending`. Leaving the
    /// stale classification would let a reorg quietly promote unsettled duties
    /// into a participation denominator.
    pub fn apply_reorg(&mut self, fork_height: u64) -> Result<usize, ChainError> {
        let (_, _) = self.chain_state.reorg(fork_height)?;
        let mut newly = 0;
        for r in self.records.iter_mut() {
            if r.height > fork_height && r.outcome != DutyOutcome::Orphaned {
                r.outcome = DutyOutcome::Orphaned;
                r.finality = Finality::Orphaned;
                newly += 1;
            }
        }
        // Rewind demotes: heights that were buried by the old head are not
        // buried by the new one.
        self.refresh_finality();
        Ok(newly)
    }

    /// Recompute finality for all records against current chain state.
    ///
    /// Called after the head advances so `Pending` becomes `Confirmed` and
    /// `Confirmed` becomes `Finalized`. Orphaned records stay orphaned.
    pub fn refresh_finality(&mut self) {
        let state = self.chain_state.clone();
        for r in self.records.iter_mut() {
            if r.outcome == DutyOutcome::Orphaned {
                r.finality = Finality::Orphaned;
            } else {
                r.finality = state.classify(r.height);
            }
        }
    }

    /// Participation for one validator, over settled duties only.
    pub fn participation(&self, validator: u32) -> Participation {
        let mut p = Participation {
            performed: 0,
            missed: 0,
            orphaned: 0,
            pending: 0,
        };
        for r in &self.records {
            if r.validator != validator {
                continue;
            }
            match r.outcome {
                DutyOutcome::Orphaned => p.orphaned += 1,
                DutyOutcome::Performed | DutyOutcome::Missed => {
                    if r.finality.is_canonical() {
                        if r.outcome == DutyOutcome::Performed {
                            p.performed += 1;
                        } else {
                            p.missed += 1;
                        }
                    } else {
                        p.pending += 1;
                    }
                }
            }
        }
        p
    }

    /// Participation restricted to one duty kind.
    ///
    /// This is the only honest way to compare an Ethereum validator's
    /// attestation rate with its proposal rate; they have different
    /// denominators and different failure modes.
    pub fn participation_by_kind(&self, validator: u32, kind: DutyKind) -> Participation {
        let mut p = Participation {
            performed: 0,
            missed: 0,
            orphaned: 0,
            pending: 0,
        };
        for r in &self.records {
            if r.validator != validator || r.kind != kind {
                continue;
            }
            match r.outcome {
                DutyOutcome::Orphaned => p.orphaned += 1,
                DutyOutcome::Performed | DutyOutcome::Missed => {
                    if r.finality.is_canonical() {
                        if r.outcome == DutyOutcome::Performed {
                            p.performed += 1;
                        } else {
                            p.missed += 1;
                        }
                    } else {
                        p.pending += 1;
                    }
                }
            }
        }
        p
    }

    /// Network-wide participation over settled duties.
    pub fn network_participation(&self) -> Participation {
        let mut p = Participation {
            performed: 0,
            missed: 0,
            orphaned: 0,
            pending: 0,
        };
        for r in &self.records {
            match r.outcome {
                DutyOutcome::Orphaned => p.orphaned += 1,
                DutyOutcome::Performed | DutyOutcome::Missed => {
                    if r.finality.is_canonical() {
                        if r.outcome == DutyOutcome::Performed {
                            p.performed += 1;
                        } else {
                            p.missed += 1;
                        }
                    } else {
                        p.pending += 1;
                    }
                }
            }
        }
        p
    }

    /// Validators ranked by missed settled duties, worst first.
    pub fn worst_offenders(&self, limit: usize) -> Vec<(String, u64, Option<f64>)> {
        let mut rows: Vec<(String, u64, Option<f64>)> = (0..self.validators.len())
            .map(|i| {
                let p = self.participation(i as u32);
                (self.validators[i].clone(), p.missed, p.rate())
            })
            .filter(|(_, missed, _)| *missed > 0)
            .collect();
        rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        rows.truncate(limit);
        rows
    }
}

/// Nakamoto coefficient: the smallest number of entities whose combined stake
/// exceeds `threshold` of the total.
///
/// # Method
///
/// Sort stakes descending, accumulate until the running share exceeds the
/// threshold, return the count. This is the standard definition and it is
/// sensitive to the threshold, so the threshold is a required argument rather
/// than a default.
///
/// * `1/3` is the BFT safety threshold — the point at which a cartel can break
///   safety.
/// * `1/2` is the liveness threshold.
/// * `2/3` is the point at which a cartel can finalise without the rest.
///
/// Returns `None` if total stake is zero, because a coefficient over an empty
/// distribution is not a number.
pub fn nakamoto_coefficient(stakes: &[i64], numerator: u32, denominator: u32) -> Option<usize> {
    if stakes.is_empty() || denominator == 0 || numerator == 0 {
        return None;
    }
    let total: i128 = stakes.iter().map(|&s| s as i128).sum();
    if total <= 0 {
        return None;
    }
    let mut sorted: Vec<i64> = stakes.to_vec();
    sorted.sort_unstable_by(|a, b| b.cmp(a));

    let target = total * numerator as i128;
    let mut running: i128 = 0;
    for (i, &s) in sorted.iter().enumerate() {
        running += s as i128;
        // running / total > numerator / denominator
        if running * denominator as i128 > target {
            return Some(i + 1);
        }
    }
    Some(sorted.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chain::DutyKind;

    fn ledger() -> DutyLedger {
        let mut l = DutyLedger::new(Chain::Ethereum, 2);
        l.register("v0");
        l.register("v1");
        l.chain_state.advance(1000).unwrap();
        l
    }

    #[test]
    fn duplicate_observation_is_counted_once() {
        let mut l = ledger();
        let a = l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 10, 0, 1);
        let b = l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 10, 0, 999);
        assert_eq!(a, Ingest::Accepted);
        assert_eq!(b, Ingest::Duplicate, "retry must not double-count");
        assert_eq!(l.len(), 1);
    }

    #[test]
    fn wrong_duty_for_chain_is_rejected() {
        let mut l = ledger(); // Ethereum
        let r = l.observe(0, DutyKind::Vote, DutyOutcome::Performed, 10, 0, 1);
        assert_eq!(r, Ingest::WrongDutyForChain, "Ethereum has no votes");
        assert_eq!(l.len(), 0);
        assert_eq!(l.rejected, 1);
    }

    #[test]
    fn participation_excludes_pending() {
        let mut l = ledger();
        // height 10 with head 1000 and 2 confirmations -> Confirmed
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 10, 0, 1);
        l.observe(0, DutyKind::Attestation, DutyOutcome::Missed, 11, 0, 1);
        // height 1000 -> pending (1000+2 > 1000)
        l.observe(0, DutyKind::Attestation, DutyOutcome::Missed, 1000, 0, 1);
        let p = l.participation(0);
        assert_eq!(p.performed, 1);
        assert_eq!(p.missed, 1);
        assert_eq!(p.pending, 1);
        assert_eq!(p.rate(), Some(0.5), "pending must not be in the denominator");
    }

    #[test]
    fn no_settled_duty_yields_none_not_zero() {
        let mut l = ledger();
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 1000, 0, 1);
        let p = l.participation(0);
        assert_eq!(p.rate(), None, "unknown is not 0%");
    }

    #[test]
    fn reorg_orphans_and_removes_from_denominator() {
        let mut l = ledger();
        l.chain_state.advance(1000).unwrap();
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 900, 0, 1);
        l.observe(0, DutyKind::Attestation, DutyOutcome::Missed, 901, 0, 1);
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 902, 0, 1);
        // heights 900 and 902 performed, 901 missed
        assert_eq!(l.participation(0).performed, 2);
        assert_eq!(l.participation(0).missed, 1);

        let orphaned = l.apply_reorg(900).unwrap();
        assert_eq!(orphaned, 2, "heights 901 and 902 are above the fork");
        let p = l.participation(0);
        assert_eq!(p.orphaned, 2);
        // Height 900 survives the reorg but is no longer buried by the new
        // head (900 + 2 confirmations > 900), so it returns to pending and
        // leaves the denominator. This is the rewind-demotes rule.
        assert_eq!(p.performed, 0);
        assert_eq!(p.missed, 0, "the missed duty was on the losing branch");
        assert_eq!(p.pending, 1);
        assert_eq!(p.rate(), None, "nothing settled, so the rate is unknown");
    }

    #[test]
    fn reorg_records_are_retained_not_deleted() {
        let mut l = ledger();
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 900, 0, 1);
        l.apply_reorg(899).unwrap();
        assert_eq!(l.len(), 1, "evidence must be preserved");
        assert_eq!(l.records[0].outcome, DutyOutcome::Orphaned);
        assert_eq!(l.records[0].finality, Finality::Orphaned);
    }

    #[test]
    fn reorg_demotes_confirmed_duties_back_to_pending() {
        // head 1000, confirmations 2. Height 950 is Confirmed (950+2 <= 1000).
        let mut l = ledger();
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 950, 0, 1);
        assert_eq!(l.records[0].finality, Finality::Confirmed);
        assert_eq!(l.participation(0).performed, 1);

        // Reorg to 960: height 950 survives, but 950+2 = 952 > 960? No:
        // 952 <= 960, so it is still Confirmed. Use a tighter fork to demote.
        l.apply_reorg(940).unwrap();
        // Height 950 is now above the fork and therefore orphaned, so build a
        // second scenario where the survivor is genuinely no longer buried.
        let mut m = ledger();
        m.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 998, 0, 1);
        assert_eq!(m.records[0].finality, Finality::Confirmed);
        m.apply_reorg(999).unwrap(); // head 1000 -> 999; 998 survives
        assert_eq!(
            m.records[0].finality,
            Finality::Pending,
            "998+2 = 1000 > 999, so the new head no longer buries it"
        );
        assert_eq!(m.participation(0).performed, 0, "must leave the denominator");
        assert_eq!(m.participation(0).pending, 1);
    }

    #[test]
    fn reorg_past_finality_is_refused() {
        let mut l = ledger();
        l.chain_state.advance(1000).unwrap();
        l.chain_state.finalize(950).unwrap();
        assert!(l.apply_reorg(900).is_err());
        assert_eq!(l.chain_state.head(), 1000, "state must be unchanged");
    }

    #[test]
    fn finality_refresh_promotes_confirmed_to_finalized() {
        let mut l = ledger();
        l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, 100, 0, 1);
        assert_eq!(l.records[0].finality, Finality::Confirmed);
        l.chain_state.finalize(100).unwrap();
        l.refresh_finality();
        assert_eq!(l.records[0].finality, Finality::Finalized);
    }

    #[test]
    fn nakamoto_matches_hand_computation() {
        // 4 validators: 40, 30, 20, 10 (total 100)
        let stakes = [40, 30, 20, 10];
        // 1/3 = 33.3 -> 40 alone exceeds it -> 1
        assert_eq!(nakamoto_coefficient(&stakes, 1, 3), Some(1));
        // 1/2 = 50 -> 40+30=70 -> 2
        assert_eq!(nakamoto_coefficient(&stakes, 1, 2), Some(2));
        // 2/3 = 66.7 -> 40+30=70 -> 2
        assert_eq!(nakamoto_coefficient(&stakes, 2, 3), Some(2));
        // 1/1 -> all four
        assert_eq!(nakamoto_coefficient(&stakes, 1, 1), Some(4));
    }

    #[test]
    fn nakamoto_is_order_independent() {
        let a = [10, 40, 20, 30];
        let b = [40, 30, 20, 10];
        assert_eq!(
            nakamoto_coefficient(&a, 1, 3),
            nakamoto_coefficient(&b, 1, 3)
        );
    }

    #[test]
    fn nakamoto_of_empty_is_none() {
        assert_eq!(nakamoto_coefficient(&[], 1, 3), None);
        assert_eq!(nakamoto_coefficient(&[0, 0], 1, 3), None);
    }

    #[test]
    fn participation_by_kind_separates_denominators() {
        let mut l = ledger();
        l.chain_state.advance(1000).unwrap();
        for h in 0..10 {
            l.observe(0, DutyKind::Attestation, DutyOutcome::Performed, h, 0, 1);
        }
        l.observe(0, DutyKind::BlockProposal, DutyOutcome::Missed, 500, 0, 1);
        assert_eq!(l.participation_by_kind(0, DutyKind::Attestation).rate(), Some(1.0));
        assert_eq!(l.participation_by_kind(0, DutyKind::BlockProposal).rate(), Some(0.0));
        // Combined rate hides the distinction.
        assert_eq!(l.participation(0).rate(), Some(10.0 / 11.0));
    }
}
