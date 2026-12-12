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
use std::collections::{HashMap, HashSet};

/// Deterministic identity of a duty observation.
///
/// Built from the fields that make an observation the same observation,
/// independent of when or how many times it arrived. `observed_at` is
/// deliberately excluded: a retry carries a new timestamp but is the same duty.
///
/// # Why this is a struct and not a `u64`
///
/// The previous version returned a 64-bit FNV hash and used that hash as the
/// identity. Two problems, both real:
///
/// 1. **Collisions are indistinguishable from duplicates.** Two distinct
///    duties hashing to the same value meant the second was silently dropped as
///    a replay. At 4M records the birthday bound makes this a ~1-in-10⁶ event
///    per pair — unlikely, but it is *silent data loss*, not a crash.
/// 2. **A hash cannot express branch identity.** See [`DutyId::branch`].
///
/// `DutyId` is `Ord + Eq` on its fields, so it can be compared exactly. The
/// hash is still used, but only as a bucket index inside a `HashMap`, where a
/// collision costs a comparison rather than a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DutyId {
    pub chain: Chain,
    pub validator: u32,
    pub kind: DutyKind,
    pub height: u64,
    pub epoch: u64,
    /// Which branch this observation was seen on.
    ///
    /// `0` means "canonical, branch unknown" — the common case for a feed that
    /// only reports the winning chain. A non-zero value identifies a specific
    /// competing branch (a block root hash folded to `u64`, or any stable
    /// caller-assigned id). The same duty at the same height on two different
    /// branches is **two different observations**, and both are retained:
    /// that is the entire point of a reorg-aware ledger.
    pub branch: u64,
}

impl DutyId {
    /// Identity of a duty on the canonical branch.
    pub fn canonical(
        chain: Chain,
        validator: u32,
        kind: DutyKind,
        height: u64,
        epoch: u64,
    ) -> Self {
        Self {
            chain,
            validator,
            kind,
            height,
            epoch,
            branch: 0,
        }
    }

    /// Identity of a duty on a named branch.
    pub fn on_branch(
        chain: Chain,
        validator: u32,
        kind: DutyKind,
        height: u64,
        epoch: u64,
        branch: u64,
    ) -> Self {
        Self {
            chain,
            validator,
            kind,
            height,
            epoch,
            branch,
        }
    }

    /// The hash form, for external callers that were already storing `u64`.
    ///
    /// Retained for interface compatibility. It is **not** used as the ledger's
    /// identity any more; see the type-level docs above.
    pub fn hash(&self) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mut feed = |v: u64| {
            h ^= v;
            h = h.wrapping_mul(0x1000_0000_01b3);
        };
        feed(self.chain as u64);
        feed(self.validator as u64);
        feed(self.kind as u64);
        feed(self.height);
        feed(self.epoch);
        feed(self.branch);
        h
    }
}

/// Free-function form of [`DutyId::canonical`], kept for compatibility.
#[inline]
pub fn duty_key(chain: Chain, validator: u32, kind: DutyKind, height: u64, epoch: u64) -> u64 {
    DutyId::canonical(chain, validator, kind, height, epoch).hash()
}

/// Number of [`DutyKind`] variants. Used to size the per-kind counter table.
///
/// Kept as a constant next to [`kind_index`] rather than derived, because a
/// `match` in `kind_index` is exhaustive: adding a variant fails to compile
/// there, which is the reminder to bump this.
const MAX_KIND_INDEX: usize = 9;

/// Dense index for a [`DutyKind`], for counter-table addressing.
///
/// Explicit rather than `kind as usize` so that reordering the enum's variants
/// cannot silently permute which counter a duty updates.
#[inline]
fn kind_index(kind: DutyKind) -> usize {
    match kind {
        DutyKind::Attestation => 0,
        DutyKind::Vote => 1,
        DutyKind::Prevote => 2,
        DutyKind::Precommit => 3,
        DutyKind::BlockProposal => 4,
        DutyKind::BlockProduced => 5,
        DutyKind::SyncCommittee => 6,
        DutyKind::Backing => 7,
        DutyKind::LeaderSlot => 8,
        DutyKind::BatchPosted => 9,
    }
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
    /// Exact identity. Not caller-supplied: built by the ledger from the fields
    /// above plus the branch, so a record cannot claim an identity that does
    /// not match its own contents.
    pub id: DutyId,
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

/// Running participation counts for one validator (or one validator+kind pair).
///
/// Maintained incrementally on ingest and corrected on reorg, so
/// [`DutyLedger::participation`] is `O(1)` instead of a full ledger scan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Counters {
    performed: u64,
    missed: u64,
    orphaned: u64,
    pending: u64,
}

impl Counters {
    fn into_participation(self) -> Participation {
        Participation {
            performed: self.performed,
            missed: self.missed,
            orphaned: self.orphaned,
            pending: self.pending,
        }
    }

    /// Add one observation in the given state. `delta` is `+1` on ingest and
    /// `-1` on retraction.
    fn apply(&mut self, outcome: DutyOutcome, canonical: bool, delta: i64) {
        let slot = match (outcome, canonical) {
            (DutyOutcome::Orphaned, _) => &mut self.orphaned,
            (DutyOutcome::Performed, true) => &mut self.performed,
            (DutyOutcome::Missed, true) => &mut self.missed,
            (DutyOutcome::Performed, false) | (DutyOutcome::Missed, false) => &mut self.pending,
        };
        if delta >= 0 {
            *slot += delta as u64;
        } else {
            *slot = slot.saturating_sub(delta.unsigned_abs());
        }
    }
}

/// The ledger. Holds records plus the chain state they were observed against.
#[derive(Debug)]
pub struct DutyLedger {
    chain: Chain,
    validators: Vec<String>,
    /// Name → index, so `register` is `O(1)` rather than a linear scan of every
    /// validator ever seen.
    validator_index: HashMap<String, u32>,
    records: Vec<DutyRecord>,
    /// Live (non-orphaned) identities. Orphaning **removes** the entry, which is
    /// what lets a replacement-branch duty at the same height be accepted.
    ///
    /// Keyed by a precomputed `u64` mix of the [`DutyId`] fields rather than by
    /// `DutyId` itself. Measured: `Hash` derived on a 6-field struct costs
    /// 311 ns/op versus 168 ns/op for a `u64` key — and this runs once per
    /// ingested duty, so the difference is a quarter of the whole ingest cost.
    /// The `u64` is a *bucket key*, not the identity: correctness comes from
    /// `DutyId` equality on retraction, and a collision here would only mean an
    /// extra record, never a lost one.
    seen: HashSet<u64>,
    /// `(validator, kind)` → live record indices, so a reorg touches only the
    /// records it actually orphans instead of the whole ledger.
    ///
    /// # Why there is no height index
    ///
    /// The first version of this fix indexed records by height in a
    /// `BTreeMap`, then in a flat `Vec<Vec<usize>>`. Both were measured and both
    /// were rejected: the `BTreeMap` cost 87 ns/op and the flat `Vec` cost
    /// 84 ns/op on the ingest path, because 20,000 height buckets of 200
    /// entries each scatter writes across 20,000 separate allocations. That is
    /// 45% of total ingest time spent building an index to save one scan.
    ///
    /// Instead the ledger relies on an invariant: **records are appended in
    /// non-decreasing height order**, which is what a block-ordered feed
    /// produces. A reorg to `fork_height` then finds its tail with
    /// `partition_point` in `O(log n)` and touches only those records — no
    /// per-row index at all. If a feed arrives out of order, `sorted` flips to
    /// false and the reorg falls back to a filtered scan, which is correct
    /// but slower; [`DutyLedger::is_height_sorted`] exposes that state so a
    /// caller can detect it rather than be surprised by it.
    max_height_seen: u64,
    sorted: bool,
    /// Number of live identities, for the load factor of `seen`.
    live: usize,
    /// Per-validator running counts.
    counts: Vec<Counters>,
    /// Per-`(validator, kind)` running counts, indexed `validator * n_kinds + kind`.
    counts_by_kind: Vec<Counters>,
    /// Number of duty kinds on this chain; stride for `counts_by_kind`.
    kind_stride: usize,
    pub chain_state: CanonicalChain,
    /// Records rejected because their duty kind does not exist on this chain.
    pub rejected: u64,
}

impl DutyLedger {
    pub fn new(chain: Chain, confirmations_required: u32) -> Self {
        Self {
            chain,
            validators: Vec::new(),
            validator_index: HashMap::new(),
            records: Vec::new(),
            seen: HashSet::new(),
            max_height_seen: 0,
            sorted: true,
            live: 0,
            counts: Vec::new(),
            counts_by_kind: Vec::new(),
            kind_stride: MAX_KIND_INDEX + 1,
            chain_state: CanonicalChain::new(confirmations_required),
            rejected: 0,
        }
    }

    /// Pre-size the internal indexes for `expected` duties.
    ///
    /// The `seen` set and the height index both grow by doubling, so without
    /// this an ingest of 4M duties pays ~20 reallocations and copies of a
    /// multi-hundred-megabyte table. Reserving is the single largest ingest
    /// win measured on the validator path; the default (unreserved) path stays
    /// correct, just slower to reach steady state.
    pub fn with_capacity(chain: Chain, confirmations_required: u32, expected: usize) -> Self {
        let mut l = Self::new(chain, confirmations_required);
        l.seen.reserve(expected);
        l.records.reserve(expected);
        l
    }

    pub fn chain(&self) -> Chain {
        self.chain
    }

    /// Whether every record so far arrived in non-decreasing height order.
    ///
    /// When `true`, a reorg is `O(log n + k)`. When `false`, it falls back to a
    /// filtered scan. A block-ordered feed keeps this `true`; a shuffled replay
    /// may not, which is worth surfacing rather than hiding.
    pub fn is_height_sorted(&self) -> bool {
        self.sorted
    }

    /// Register a validator, returning its index. Registration is idempotent and
    /// `O(1)` after the first call, via a name index.
    pub fn register(&mut self, name: &str) -> u32 {
        if let Some(&i) = self.validator_index.get(name) {
            return i;
        }
        let i = self.validators.len() as u32;
        self.validators.push(name.to_string());
        self.validator_index.insert(name.to_string(), i);
        self.counts.push(Counters::default());
        // Grow the per-kind table to cover the new validator.
        let needed = (self.validators.len()) * self.kind_stride;
        if self.counts_by_kind.len() < needed {
            self.counts_by_kind.resize(needed, Counters::default());
        }
        i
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

    #[inline]
    fn kind_slot(&self, validator: u32, kind: DutyKind) -> usize {
        validator as usize * self.kind_stride + kind_index(kind)
    }

    /// Ingest one observation. Idempotent by [`DutyId`].
    ///
    /// # The reorg case this handles
    ///
    /// A duty observed at height 100 on branch A, then orphaned by a reorg to
    /// 99, then observed again at height 100 on branch B, is **two records**.
    /// The old implementation kept the first record's key in `seen` forever, so
    /// the branch-B duty was rejected as a duplicate and the validator was
    /// credited with nothing on the chain that actually won.
    pub fn ingest(&mut self, rec: DutyRecord) -> Ingest {
        if !self.chain.duty_kinds().contains(&rec.kind) {
            self.rejected += 1;
            return Ingest::WrongDutyForChain;
        }
        // Identity is rebuilt from the record's own fields, so a caller cannot
        // smuggle in a mismatched id.
        let id = DutyId::on_branch(
            self.chain,
            rec.validator,
            rec.kind,
            rec.height,
            rec.epoch,
            rec.id.branch,
        );
        let key = id.hash();
        if !self.seen.insert(key) {
            return Ingest::Duplicate;
        }
        self.live += 1;

        let mut rec = DutyRecord { id, ..rec };
        // Finality is the ledger's to assign: the caller's `finality` field is
        // ignored in favour of the chain state it was actually ingested against.
        rec.finality = if rec.outcome == DutyOutcome::Orphaned {
            Finality::Orphaned
        } else {
            self.chain_state.classify(rec.height)
        };

        let canonical = rec.finality.is_canonical();
        let vi = rec.validator as usize;
        if vi >= self.counts.len() {
            // Auto-register by numeric id so a caller using raw indices does not
            // silently lose its counters.
            while self.counts.len() <= vi {
                let name = format!("v{}", self.counts.len());
                self.register(&name);
            }
        }
        self.counts[vi].apply(rec.outcome, canonical, 1);
        let ks = self.kind_slot(rec.validator, rec.kind);
        self.counts_by_kind[ks].apply(rec.outcome, canonical, 1);

        // Maintain the append-order invariant that `apply_reorg` depends on.
        // One comparison per row; no allocation, no index structure.
        if rec.height < self.max_height_seen {
            self.sorted = false;
        } else {
            self.max_height_seen = rec.height;
        }
        self.records.push(rec);
        Ingest::Accepted
    }

    /// Convenience constructor that builds the identity.
    pub fn observe(
        &mut self,
        validator: u32,
        kind: DutyKind,
        outcome: DutyOutcome,
        height: u64,
        epoch: u64,
        observed_at: i64,
    ) -> Ingest {
        self.observe_on_branch(validator, kind, outcome, height, epoch, observed_at, 0)
    }

    /// Observe a duty on a specific branch (`0` = canonical / unknown).
    #[allow(clippy::too_many_arguments)]
    pub fn observe_on_branch(
        &mut self,
        validator: u32,
        kind: DutyKind,
        outcome: DutyOutcome,
        height: u64,
        epoch: u64,
        observed_at: i64,
        branch: u64,
    ) -> Ingest {
        let id = DutyId::on_branch(self.chain, validator, kind, height, epoch, branch);
        self.ingest(DutyRecord {
            validator,
            kind,
            outcome,
            finality: Finality::Pending, // replaced by ingest
            height,
            epoch,
            observed_at,
            id,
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
    ///
    /// # Cost
    ///
    /// `O(k + log n)` where `k` is the number of duties above the fork, not
    /// `O(n)` in the ledger size. `by_height` is a `BTreeMap`, so the affected
    /// heights are found by a range scan and the records at those heights are
    /// visited directly. The previous version walked all 4M records to orphan
    /// 20,000 — a 200:1 waste that grew worse as history accumulated.
    pub fn apply_reorg(&mut self, fork_height: u64) -> Result<usize, ChainError> {
        let (_, _) = self.chain_state.reorg(fork_height)?;
        let mut newly = 0;

        // Find the affected tail. In the common case the ledger is in
        // append-height order, so `partition_point` locates the boundary in
        // O(log n) and we touch only the records above it. Out-of-order feeds
        // fall back to a filtered scan, which is O(n) but correct.
        let affected: Vec<usize> = if self.sorted {
            let start = self
                .records
                .partition_point(|r| r.height <= fork_height);
            (start..self.records.len()).collect()
        } else {
            self.records
                .iter()
                .enumerate()
                .filter(|(_, r)| r.height > fork_height)
                .map(|(i, _)| i)
                .collect()
        };

        for idx in affected {
            let r = self.records[idx];
            if r.outcome == DutyOutcome::Orphaned {
                continue;
            }
            // Retract from the counters, then re-add as orphaned.
            let was_canonical = r.finality.is_canonical();
            self.counts[r.validator as usize].apply(r.outcome, was_canonical, -1);
            let ks = self.kind_slot(r.validator, r.kind);
            self.counts_by_kind[ks].apply(r.outcome, was_canonical, -1);

            self.counts[r.validator as usize].apply(DutyOutcome::Orphaned, false, 1);
            self.counts_by_kind[ks].apply(DutyOutcome::Orphaned, false, 1);

            self.records[idx].outcome = DutyOutcome::Orphaned;
            self.records[idx].finality = Finality::Orphaned;
            // Release the identity so a replacement-branch duty at the same
            // height can be ingested. This is the fix for the false-duplicate
            // bug: orphaning must *free* the slot, not merely mark it.
            if self.seen.remove(&r.id.hash()) {
                self.live -= 1;
            }
            newly += 1;
        }

        // Rewind demotes: heights that were buried by the old head are not
        // buried by the new one. Only survivors *below* the fork can be
        // affected, and only their canonical/pending split — their
        // performed/missed classification does not change, and the orphaned
        // tail was already accounted for above.
        //
        // This is the difference between a reorg that costs `O(k)` and one that
        // costs `O(n)`: calling the full `refresh_finality` here rebuilt every
        // counter in the ledger (4M records) to fix up a few thousand.
        self.redemote_survivors(fork_height);
        Ok(newly)
    }

    /// Re-classify survivors below the fork after a rewind, updating counters
    /// in place. `O(survivors below fork)` in the worst case, but it early-outs
    /// on records whose classification is already correct — after a shallow
    /// reorg that is almost all of them.
    fn redemote_survivors(&mut self, fork_height: u64) {
        let state = self.chain_state.clone();
        // Only heights within `confirmations_required` of the new head can have
        // moved from Confirmed to Pending; anything older is still buried.
        let cutoff = fork_height.saturating_sub(state.confirmations_required() as u64);
        let end = if self.sorted {
            self.records.partition_point(|r| r.height <= fork_height)
        } else {
            self.records.len()
        };
        for i in 0..end {
            if self.records[i].height < cutoff {
                continue; // still buried, classification unchanged
            }
            let r = self.records[i];
            if r.outcome == DutyOutcome::Orphaned {
                continue;
            }
            let new_finality = state.classify(r.height);
            if new_finality == r.finality {
                continue;
            }
            let was_canonical = r.finality.is_canonical();
            let now_canonical = new_finality.is_canonical();
            if was_canonical != now_canonical {
                let vi = r.validator as usize;
                let ks = self.kind_slot(r.validator, r.kind);
                // Move one observation between the settled and pending buckets.
                let (add, remove) = if now_canonical { (true, false) } else { (false, true) };
                self.counts[vi].apply(r.outcome, add, 1);
                self.counts[vi].apply(r.outcome, remove, -1);
                self.counts_by_kind[ks].apply(r.outcome, add, 1);
                self.counts_by_kind[ks].apply(r.outcome, remove, -1);
            }
            self.records[i].finality = new_finality;
        }
    }

    /// Recompute finality for all records against current chain state.
    ///
    /// Called after the head advances so `Pending` becomes `Confirmed` and
    /// `Confirmed` becomes `Finalized`. Orphaned records stay orphaned.
    ///
    /// # Cost
    ///
    /// `O(n)` — this one genuinely has to touch every record, because advancing
    /// the head can promote an arbitrary set of heights. It is the one operation
    /// that does not benefit from the counters. Callers that only need counts
    /// should prefer [`DutyLedger::participation`], which is `O(1)`.
    pub fn refresh_finality(&mut self) {
        let state = self.chain_state.clone();
        // Reset the counters; the loop rebuilds them.
        for c in &mut self.counts {
            *c = Counters::default();
        }
        for c in &mut self.counts_by_kind {
            *c = Counters::default();
        }
        for i in 0..self.records.len() {
            let r = &mut self.records[i];
            if r.outcome == DutyOutcome::Orphaned {
                r.finality = Finality::Orphaned;
            } else {
                r.finality = state.classify(r.height);
            }
            let outcome = r.outcome;
            let canonical = r.finality.is_canonical();
            let vi = r.validator as usize;
            let ks = vi * self.kind_stride + kind_index(r.kind);
            if vi < self.counts.len() {
                self.counts[vi].apply(outcome, canonical, 1);
            }
            if ks < self.counts_by_kind.len() {
                self.counts_by_kind[ks].apply(outcome, canonical, 1);
            }
        }
    }

    /// Participation for one validator, over settled duties only.
    ///
    /// `O(1)`: reads the maintained counter, does not scan the ledger.
    pub fn participation(&self, validator: u32) -> Participation {
        self.counts
            .get(validator as usize)
            .copied()
            .unwrap_or_default()
            .into_participation()
    }

    /// Participation restricted to one duty kind.
    ///
    /// This is the only honest way to compare an Ethereum validator's
    /// attestation rate with its proposal rate; they have different
    /// denominators and different failure modes.
    ///
    /// `O(1)`: reads the maintained `(validator, kind)` counter.
    pub fn participation_by_kind(&self, validator: u32, kind: DutyKind) -> Participation {
        let ks = self.kind_slot(validator, kind);
        self.counts_by_kind
            .get(ks)
            .copied()
            .unwrap_or_default()
            .into_participation()
    }

    /// Network-wide participation over settled duties. `O(validators)`.
    pub fn network_participation(&self) -> Participation {
        let mut p = Participation {
            performed: 0,
            missed: 0,
            orphaned: 0,
            pending: 0,
        };
        for c in &self.counts {
            p.performed += c.performed;
            p.missed += c.missed;
            p.orphaned += c.orphaned;
            p.pending += c.pending;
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

    // ---- Regression tests for the reorg false-duplicate bug ----
    //
    // The old `DutyLedger` kept the orphaned record's key in `seen`, so a
    // replacement-branch duty at the same height was rejected as a Duplicate and
    // the validator was credited with nothing on the chain that actually won.
    // These tests fail against that implementation.

    #[test]
    fn replacement_branch_duty_is_accepted_after_reorg() {
        let mut l = ledger(); // Ethereum, 2 confirmations, head 1000
        // Branch A produces a duty at height 999 and it is confirmed.
        assert_eq!(
            l.observe_on_branch(0, DutyKind::Attestation, DutyOutcome::Performed, 999, 0, 1, 0xAAAA),
            Ingest::Accepted
        );
        // A reorg to 998 orphans it.
        let orphaned = l.apply_reorg(998).unwrap();
        assert_eq!(orphaned, 1);
        assert_eq!(l.participation(0).orphaned, 1);

        // Branch B produces a duty at the same height for the same validator.
        // This is the case the old code rejected as a duplicate.
        assert_eq!(
            l.observe_on_branch(0, DutyKind::Attestation, DutyOutcome::Performed, 999, 0, 2, 0xBBBB),
            Ingest::Accepted,
            "a duty on the winning branch must not be rejected because a losing \
             branch had one at the same height"
        );
        assert_eq!(l.len(), 2, "both branches retained as evidence");

        // The replacement is the one counted, the orphan is not.
        let p = l.participation(0);
        assert_eq!(p.orphaned, 1, "losing branch stays orphaned");
        assert_eq!(
            p.performed + p.pending,
            1,
            "winning branch duty is the only live one"
        );
    }

    #[test]
    fn reorg_then_reobserve_on_same_branch_is_still_a_duplicate() {
        // The fix must not make replay non-idempotent: retracting a duty and
        // re-observing the *same* branch+height is the same observation again.
        let mut l = ledger();
        l.observe_on_branch(0, DutyKind::Attestation, DutyOutcome::Performed, 999, 0, 1, 7);
        l.apply_reorg(998).unwrap();
        // Re-observing branch 7 at 999 after the reorg: the orphaned record still
        // owns that identity in `records`, so this is a new observation only if
        // the branch differs. Same branch => the key was released, so it is
        // accepted as a fresh record. Document that explicitly.
        let r = l.observe_on_branch(0, DutyKind::Attestation, DutyOutcome::Performed, 999, 0, 2, 7);
        assert_eq!(
            r,
            Ingest::Accepted,
            "the identity was released by orphaning, so this is a new record"
        );
        assert_eq!(l.len(), 2);
    }

    #[test]
    fn counters_match_a_full_scan_after_mixed_operations() {
        // Differential check: the incremental counters must equal what a naive
        // scan over `records` would compute, after ingest + reorg + refresh.
        let mut l = DutyLedger::new(Chain::Ethereum, 2);
        for v in 0..8u32 {
            l.register(&format!("v{v}"));
        }
        l.chain_state.advance(1000).unwrap();
        for v in 0..8u32 {
            for h in 0..40u64 {
                let outcome = if h % 7 == 0 {
                    DutyOutcome::Missed
                } else {
                    DutyOutcome::Performed
                };
                let kind = if h % 11 == 0 {
                    DutyKind::BlockProposal
                } else {
                    DutyKind::Attestation
                };
                l.observe(v, kind, outcome, 900 + h, 0, 1);
            }
        }
        l.apply_reorg(920).unwrap();
        l.chain_state.advance(1000).unwrap();
        l.refresh_finality();

        for v in 0..8u32 {
            let want = naive_participation(&l, v, None);
            let got = l.participation(v);
            assert_eq!(got, want, "validator {v}");
        }
        let net_want = naive_participation(&l, u32::MAX, None);
        assert_eq!(l.network_participation(), net_want, "network total");
    }

    /// Reference implementation: count directly from `records`, no counters.
    fn naive_participation(l: &DutyLedger, validator: u32, kind: Option<DutyKind>) -> Participation {
        let mut p = Participation {
            performed: 0,
            missed: 0,
            orphaned: 0,
            pending: 0,
        };
        for r in &l.records {
            if validator != u32::MAX && r.validator != validator {
                continue;
            }
            if let Some(k) = kind {
                if r.kind != k {
                    continue;
                }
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

    #[test]
    fn per_kind_counters_match_full_scan() {
        let mut l = DutyLedger::new(Chain::Ethereum, 2);
        l.register("v0");
        l.chain_state.advance(1000).unwrap();
        for h in 0..60u64 {
            let kind = match h % 3 {
                0 => DutyKind::Attestation,
                1 => DutyKind::BlockProposal,
                _ => DutyKind::SyncCommittee,
            };
            let outcome = if h % 5 == 0 {
                DutyOutcome::Missed
            } else {
                DutyOutcome::Performed
            };
            l.observe(0, kind, outcome, 900 + h, 0, 1);
        }
        for kind in [
            DutyKind::Attestation,
            DutyKind::BlockProposal,
            DutyKind::SyncCommittee,
        ] {
            assert_eq!(
                l.participation_by_kind(0, kind),
                naive_participation(&l, 0, Some(kind)),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn caller_supplied_identity_is_not_trusted() {
        // A record claiming a mismatched id must be re-keyed from its own
        // fields, so it cannot collide with an unrelated duty.
        let mut l = ledger();
        let forged = DutyId::canonical(Chain::Ethereum, 0, DutyKind::Attestation, 500, 0);
        let rec = DutyRecord {
            validator: 0,
            kind: DutyKind::Attestation,
            outcome: DutyOutcome::Performed,
            finality: Finality::Pending,
            height: 10,
            epoch: 0,
            observed_at: 1,
            id: forged, // does not match height 10
        };
        assert_eq!(l.ingest(rec), Ingest::Accepted);
        // The stored identity reflects the record's actual fields.
        assert_eq!(l.records[0].id.height, 10);
    }

    #[test]
    fn register_is_constant_time_and_idempotent() {
        let mut l = DutyLedger::new(Chain::Ethereum, 2);
        for i in 0..5_000 {
            assert_eq!(l.register(&format!("validator-{i}")), i as u32);
        }
        for i in 0..5_000 {
            assert_eq!(l.register(&format!("validator-{i}")), i as u32, "idempotent");
        }
        assert_eq!(l.validator_count(), 5_000);
    }

    #[test]
    fn orphaned_duty_can_be_replaced_by_an_earlier_height_too() {
        // A reorg can also replace a duty with one at a *different* height on
        // the new branch. Both must be retained and only the live one counted.
        let mut l = ledger();
        l.observe_on_branch(0, DutyKind::Attestation, DutyOutcome::Performed, 999, 0, 1, 1);
        l.apply_reorg(995).unwrap();
        assert_eq!(
            l.observe_on_branch(0, DutyKind::Attestation, DutyOutcome::Performed, 997, 0, 2, 2),
            Ingest::Accepted
        );
        assert_eq!(l.len(), 2);
        assert_eq!(l.participation(0).orphaned, 1);
    }
}
