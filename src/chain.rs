//! Chain metadata: what each network actually is, and what it actually stores.
//!
//! # Why this module exists
//!
//! A validator analytics layer that assumes every chain has "validators" with
//! "attestations" is wrong on the first chain you point it at. Bitcoin has no
//! proof-of-stake validators at all; Solana calls its consensus message a vote
//! transaction, not an attestation; Cosmos signs precommits and prevotes;
//! Polkadot has nominators as well as validators.
//!
//! So this module encodes the differences explicitly rather than flattening
//! them. [`Chain::duty_kinds`] returns what is *meaningful* on that chain, and
//! analytics refuse to compute a participation rate over duties a chain does
//! not have.
//!
//! # Native storage engines
//!
//! The `native_db` field records what the production client actually uses for
//! state. This is research, not speculation — see
//! `docs/BLOCKCHAIN_STORAGE_RESEARCH.md` for sources. It matters for FurlDB
//! because it tells us what a node operator is already running, and therefore
//! what we can read without adding an agent.

/// Consensus family. Determines which duties exist, not which chain it is.
///
/// # Why the L2 and Avalanche variants exist
///
/// The first version mapped Base and Arbitrum to [`Consensus::AttestationPos`]
/// and Avalanche to [`Consensus::BftCommittee`]. Both were wrong in a way that
/// would have produced a plausible-looking but false participation number:
///
/// * An L2 rollup has no beacon-chain validator set. Its *sequencer* posts
///   batches to L1; its finality is L1 settlement, not attestations. Reporting
///   an "attestation rate" for Base was reporting a duty that does not exist.
/// * Avalanche Snowman/Snowball is repeated random subsampling with
///   probabilistic safety — not a CometBFT committee with prevote/precommit
///   rounds. Calling it `BftCommittee` implied duties (prevote, precommit) that
///   Avalanche never performs.
///
/// Each variant now names the duties it actually has, so
/// `Chain::duty_kinds` cannot invent one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consensus {
    /// Proof of work. No validators; miners produce blocks.
    ProofOfWork,
    /// Proof of stake with attestations and proposals (Ethereum-style).
    AttestationPos,
    /// Proof of stake with vote transactions (Solana-style Tower BFT).
    VotePos,
    /// BFT committee with precommit/prevote rounds (Tendermint/CometBFT).
    BftCommittee,
    /// Nominated proof of stake with eras and parachain backing (Polkadot).
    NominatedPos,
    /// Delegated proof of stake with a fixed producer set (TRON SRs).
    DelegatedPos,
    /// Optimistic rollup (Base, Arbitrum). The duties are sequencing and batch
    /// posting, settled on L1 — **not** attestations.
    OptimisticRollup,
    /// Avalanche Snow* consensus: repeated random subsampling with
    /// probabilistic finality. No prevote/precommit rounds.
    AvalancheSnow,
}

impl Consensus {
    pub fn as_str(self) -> &'static str {
        match self {
            Consensus::ProofOfWork => "proof-of-work",
            Consensus::AttestationPos => "attestation-pos",
            Consensus::VotePos => "vote-pos",
            Consensus::BftCommittee => "bft-committee",
            Consensus::NominatedPos => "nominated-pos",
            Consensus::DelegatedPos => "delegated-pos",
            Consensus::OptimisticRollup => "optimistic-rollup",
            Consensus::AvalancheSnow => "avalanche-snow",
        }
    }
}

/// The storage engine a production node uses for its state database.
///
/// Recorded because it determines what FurlDB can attach to read-only, and
/// because "we already run RocksDB" is a materially different operational
/// proposition from "install a new database".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeDb {
    LevelDb,
    RocksDb,
    PebbleDb,
    Mdbx,
    BoltDb,
    FlatFiles,
    Bigtable,
    /// Chain-specific engine (e.g. Cosmos IAVL on top of a KV store).
    Custom(&'static str),
}

/// A supported chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Chain {
    Bitcoin,
    Ethereum,
    Solana,
    CosmosHub,
    Polkadot,
    Tron,
    Avalanche,
    Base,
    Arbitrum,
}

impl Chain {
    pub const ALL: [Chain; 9] = [
        Chain::Bitcoin,
        Chain::Ethereum,
        Chain::Solana,
        Chain::CosmosHub,
        Chain::Polkadot,
        Chain::Tron,
        Chain::Avalanche,
        Chain::Base,
        Chain::Arbitrum,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Chain::Bitcoin => "bitcoin",
            Chain::Ethereum => "ethereum",
            Chain::Solana => "solana",
            Chain::CosmosHub => "cosmos-hub",
            Chain::Polkadot => "polkadot",
            Chain::Tron => "tron",
            Chain::Avalanche => "avalanche",
            Chain::Base => "base",
            Chain::Arbitrum => "arbitrum",
        }
    }

    pub fn consensus(self) -> Consensus {
        match self {
            Chain::Bitcoin => Consensus::ProofOfWork,
            Chain::Ethereum => Consensus::AttestationPos,
            // Base and Arbitrum are optimistic rollups. They have sequencers
            // and batch posters, not beacon-chain attesters.
            Chain::Base | Chain::Arbitrum => Consensus::OptimisticRollup,
            Chain::Solana => Consensus::VotePos,
            Chain::CosmosHub => Consensus::BftCommittee,
            Chain::Polkadot => Consensus::NominatedPos,
            Chain::Tron => Consensus::DelegatedPos,
            // Avalanche Snow* is repeated random subsampling, not a CometBFT
            // committee. Same mistake as the rollup mapping above.
            Chain::Avalanche => Consensus::AvalancheSnow,
        }
    }

    /// Production storage engine for chain state.
    pub fn native_db(self) -> NativeDb {
        match self {
            // Bitcoin Core: LevelDB for chainstate and the block index; raw
            // blocks in blk*.dat flat files; wallets are SQLite (BDB legacy).
            Chain::Bitcoin => NativeDb::LevelDb,
            // Geth: PebbleDB is the default since the Pebble migration;
            // LevelDB still selectable via --db.engine. Ancient chain segments
            // live in the freezer as flat files.
            Chain::Ethereum => NativeDb::PebbleDb,
            // Solana: BlockStore and AccountsDB are RocksDB; long-term history
            // is Google Bigtable; the ledger itself is flat files.
            Chain::Solana => NativeDb::RocksDb,
            // CometBFT (Tendermint) KV store, with IAVL for application state.
            Chain::CosmosHub => NativeDb::Custom("cometbft-kv + iavl"),
            // Substrate: RocksDB default, ParityDB as an alternative.
            Chain::Polkadot => NativeDb::RocksDb,
            // java-tron: LevelDB by default.
            Chain::Tron => NativeDb::LevelDb,
            // AvalancheGo inherits go-ethereum's key-value layer.
            Chain::Avalanche => NativeDb::LevelDb,
            // OP-stack / Arbitrum: geth-derived execution clients.
            Chain::Base => NativeDb::PebbleDb,
            Chain::Arbitrum => NativeDb::PebbleDb,
        }
    }

    /// Does this chain have proof-of-stake validators?
    ///
    /// Bitcoin does not. This is not pedantry: a validator dashboard that shows
    /// Bitcoin "validators" with 0% participation is reporting a measurement it
    /// never took.
    ///
    /// Optimistic rollups return `false` for a different reason: Base and
    /// Arbitrum have a *sequencer*, and its authority comes from the L1 bridge
    /// contract, not from a stake-weighted validator set on the L2 itself.
    /// Reporting an L2 "validator set" conflates the sequencer with a
    /// consensus participant it is not.
    pub fn has_pos_validators(self) -> bool {
        !matches!(
            self.consensus(),
            Consensus::ProofOfWork | Consensus::OptimisticRollup
        )
    }

    /// Duty kinds that are meaningful on this chain.
    ///
    /// Analytics must intersect with this list before computing participation,
    /// otherwise a Solana validator is judged on attestations it never sends.
    pub fn duty_kinds(self) -> &'static [DutyKind] {
        match self.consensus() {
            // Miners produce blocks; there is no voting duty to miss.
            Consensus::ProofOfWork => &[DutyKind::BlockProduced],
            // Ethereum: attestations, proposals, sync committee. Attestations
            // are the high-frequency duty and the one that actually gets missed.
            Consensus::AttestationPos => &[
                DutyKind::Attestation,
                DutyKind::BlockProposal,
                DutyKind::SyncCommittee,
            ],
            // Solana: a vote transaction per slot, plus leader slots.
            Consensus::VotePos => &[DutyKind::Vote, DutyKind::LeaderSlot],
            // CometBFT: prevote and precommit per round, plus the proposal.
            Consensus::BftCommittee => &[
                DutyKind::Prevote,
                DutyKind::Precommit,
                DutyKind::BlockProposal,
            ],
            // Polkadot: backing/availability plus authored blocks per era.
            Consensus::NominatedPos => &[DutyKind::BlockProposal, DutyKind::Backing],
            // TRON: Super Representatives produce blocks in rotation.
            Consensus::DelegatedPos => &[DutyKind::BlockProduced],
            // Optimistic rollups: a sequencer orders transactions and a poster
            // submits batches to L1. There is no attestation duty to miss, and
            // inventing one is how a dashboard reports 0% for a chain that has
            // no such role.
            Consensus::OptimisticRollup => &[DutyKind::BatchPosted, DutyKind::BlockProposal],
            // Avalanche: validators issue votes over subsampled peers and
            // produce Snowman blocks. No prevote/precommit rounds exist, so
            // those kinds are deliberately absent.
            Consensus::AvalancheSnow => &[DutyKind::Vote, DutyKind::BlockProposal],
        }
    }

    /// Slots or blocks per day, used to turn a missed-duty count into a rate.
    ///
    /// Ethereum: 7,200 slots/day at 12 s. Solana: 432,000 slots/day at **200 ms**
    /// (the slot time moved from 400 ms to 200 ms; 432,000 is the 200 ms figure —
    /// at 400 ms it would be 216,000, and the original comment contradicted its
    /// own arithmetic). Cosmos: ~10,800 blocks/day at 8 s.
    ///
    /// These are approximations for denominator sizing only and are labelled as
    /// such. They are **not** protocol constants: a caller that needs an exact
    /// denominator should derive it from observed cluster timing and the active
    /// protocol version, because both change.
    pub fn nominal_slots_per_day(self) -> u64 {
        match self {
            Chain::Bitcoin => 144,          // 10-minute blocks
            Chain::Ethereum | Chain::Base | Chain::Arbitrum => 7_200,
            Chain::Solana => 432_000,
            Chain::CosmosHub => 10_800,
            Chain::Polkadot => 14_400,      // 6 s
            Chain::Tron => 20_571,          // 3 s blocks, 27 SRs rotating
            Chain::Avalanche => 86_400,     // ~1 s
        }
    }
}

/// A consensus duty a validator can be assigned.
///
/// Deliberately not a single flat list applied to all chains — see
/// [`Chain::duty_kinds`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DutyKind {
    /// Ethereum attestation (beacon committee).
    Attestation,
    /// Solana vote transaction.
    Vote,
    /// Tendermint/CometBFT prevote.
    Prevote,
    /// Tendermint/CometBFT precommit.
    Precommit,
    /// Block proposal / authored block.
    BlockProposal,
    /// Block production by a miner or delegated producer.
    BlockProduced,
    /// Ethereum sync committee participation.
    SyncCommittee,
    /// Polkadot parachain backing / availability.
    Backing,
    /// Solana leader slot (a proposal opportunity, distinct from a vote).
    LeaderSlot,
    /// Optimistic-rollup batch submission to L1 (Base, Arbitrum).
    BatchPosted,
}

impl DutyKind {
    pub fn as_str(self) -> &'static str {
        match self {
            DutyKind::Attestation => "attestation",
            DutyKind::Vote => "vote",
            DutyKind::Prevote => "prevote",
            DutyKind::Precommit => "precommit",
            DutyKind::BlockProposal => "block-proposal",
            DutyKind::BlockProduced => "block-produced",
            DutyKind::SyncCommittee => "sync-committee",
            DutyKind::Backing => "backing",
            DutyKind::LeaderSlot => "leader-slot",
            DutyKind::BatchPosted => "batch-posted",
        }
    }
}

/// The outcome of an assigned duty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DutyOutcome {
    /// Performed and observed on the canonical chain.
    Performed,
    /// Assigned but not performed.
    Missed,
    /// Performed, but the containing block was later orphaned by a reorg.
    /// Retained as a distinct outcome rather than deleted, because "we thought
    /// it succeeded and then it did not" is operationally different from
    /// "it never happened".
    Orphaned,
}

impl DutyOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            DutyOutcome::Performed => "performed",
            DutyOutcome::Missed => "missed",
            DutyOutcome::Orphaned => "orphaned",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitcoin_has_no_pos_validators() {
        assert!(!Chain::Bitcoin.has_pos_validators());
        assert!(Chain::Ethereum.has_pos_validators());
    }

    #[test]
    fn rollups_have_no_pos_validator_set() {
        // Base and Arbitrum are secured by an L1 bridge and a sequencer, not by
        // a stake-weighted validator set on the L2. Reporting one is a category
        // error even though the chain does have duties (batch posting).
        for c in [Chain::Base, Chain::Arbitrum] {
            assert!(
                !c.has_pos_validators(),
                "{} has a sequencer, not a PoS validator set",
                c.name()
            );
            assert!(
                !c.duty_kinds().is_empty(),
                "{} still has duties even without PoS validators",
                c.name()
            );
        }
    }

    #[test]
    fn bitcoin_duty_list_has_no_voting() {
        let kinds = Chain::Bitcoin.duty_kinds();
        assert_eq!(kinds, &[DutyKind::BlockProduced]);
        assert!(!kinds.contains(&DutyKind::Attestation));
        assert!(!kinds.contains(&DutyKind::Vote));
    }

    #[test]
    fn each_chain_declares_only_duties_it_actually_has() {
        for c in Chain::ALL {
            let kinds = c.duty_kinds();
            assert!(!kinds.is_empty(), "{} declares no duties", c.name());
            if c.consensus() == Consensus::AttestationPos {
                assert!(kinds.contains(&DutyKind::Attestation));
                assert!(!kinds.contains(&DutyKind::Vote), "ethereum has no votes");
            }
            if c.consensus() == Consensus::VotePos {
                assert!(kinds.contains(&DutyKind::Vote));
                assert!(
                    !kinds.contains(&DutyKind::Attestation),
                    "solana has no attestations"
                );
            }
        }
    }

    #[test]
    fn native_db_matches_research() {
        assert_eq!(Chain::Bitcoin.native_db(), NativeDb::LevelDb);
        assert_eq!(Chain::Solana.native_db(), NativeDb::RocksDb);
        assert_eq!(Chain::Polkadot.native_db(), NativeDb::RocksDb);
    }

    // ---- Protocol-correctness tests ----
    //
    // These lock in the corrected consensus mappings. Before the fix, Base and
    // Arbitrum were `AttestationPos` and Avalanche was `BftCommittee`, which
    // meant a participation dashboard reported duties those chains never assign.

    #[test]
    fn rollups_are_not_beacon_attesters() {
        for c in [Chain::Base, Chain::Arbitrum] {
            assert_eq!(
                c.consensus(),
                Consensus::OptimisticRollup,
                "{} is an L2 rollup, not a beacon chain",
                c.name()
            );
            let kinds = c.duty_kinds();
            assert!(
                !kinds.contains(&DutyKind::Attestation),
                "{} has no attestation duty",
                c.name()
            );
            assert!(
                !kinds.contains(&DutyKind::SyncCommittee),
                "{} has no sync committee",
                c.name()
            );
            assert!(
                kinds.contains(&DutyKind::BatchPosted),
                "{} settles by posting batches to L1",
                c.name()
            );
        }
    }

    #[test]
    fn avalanche_is_snow_not_a_cometbft_committee() {
        assert_eq!(Chain::Avalanche.consensus(), Consensus::AvalancheSnow);
        let kinds = Chain::Avalanche.duty_kinds();
        // Snow* has no prevote/precommit rounds. Declaring them would let a
        // validator be marked down for a duty Avalanche never assigns.
        assert!(!kinds.contains(&DutyKind::Prevote));
        assert!(!kinds.contains(&DutyKind::Precommit));
        assert!(kinds.contains(&DutyKind::Vote));
    }

    #[test]
    fn cometbft_chains_still_declare_prevote_and_precommit() {
        // The fix must not have removed real duties from Cosmos.
        assert_eq!(Chain::CosmosHub.consensus(), Consensus::BftCommittee);
        let kinds = Chain::CosmosHub.duty_kinds();
        assert!(kinds.contains(&DutyKind::Prevote));
        assert!(kinds.contains(&DutyKind::Precommit));
    }

    #[test]
    fn solana_slots_per_day_matches_its_stated_slot_time() {
        // 432,000 slots/day is the 200 ms figure. The comment used to say
        // 400 ms, which would be 216,000 — a self-contradicting constant.
        // Derive the expectation from the number rather than restating it.
        const SECONDS_PER_DAY: u64 = 86_400;
        let slots = Chain::Solana.nominal_slots_per_day();
        let slot_ms = SECONDS_PER_DAY * 1000 / slots;
        assert_eq!(
            slot_ms, 200,
            "432,000 slots/day implies a 200 ms slot, not 400 ms"
        );
        assert_eq!(slots, 432_000);
        // And the 400 ms reading is explicitly *not* what we return.
        assert_ne!(slots, SECONDS_PER_DAY * 1000 / 400);
    }

    #[test]
    fn every_consensus_variant_has_a_non_empty_duty_list() {
        // A new Consensus variant that forgot its duty list would make
        // `has_pos_validators` true while assigning nothing to miss.
        for c in Chain::ALL {
            assert!(
                !c.duty_kinds().is_empty(),
                "{} ({:?}) declares no duties",
                c.name(),
                c.consensus()
            );
        }
    }

    #[test]
    fn no_chain_claims_attestations_unless_it_is_an_attestation_pos_chain() {
        for c in Chain::ALL {
            if c.duty_kinds().contains(&DutyKind::Attestation) {
                assert_eq!(
                    c.consensus(),
                    Consensus::AttestationPos,
                    "{} declares attestations but is {:?}",
                    c.name(),
                    c.consensus()
                );
            }
        }
    }
}
