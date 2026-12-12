//! Finality and reorganisation.
//!
//! # The distinction that matters
//!
//! A blockchain observation is not true the moment it is seen. It becomes true
//! in stages, and an analytics engine that treats "seen" as "settled" will
//! report a validator as having produced a block that the network later
//! discarded.
//!
//! This module encodes four states and the transition rules between them:
//!
//! | State | Meaning |
//! |---|---|
//! | `Pending` | Seen, not yet buried under `confirmations_required` blocks. |
//! | `Confirmed` | Buried, but not yet irreversible. Can still be reorganised. |
//! | `Finalized` | Irreversible under the chain's own finality rule. |
//! | `Orphaned` | Was on a branch that lost. Retained for audit, excluded from totals. |
//!
//! # Why `Orphaned` is a state, not a deletion
//!
//! Deleting reorged records destroys the evidence that a validator *thought* it
//! had produced a block. Operators need that history — a validator that
//! produces blocks which routinely get orphaned has a different problem from
//! one that simply misses slots, and you cannot tell them apart if the record
//! is gone.
//!
//! # Reorg safety
//!
//! [`CanonicalChain::reorg`] marks every observation above the fork point as
//! orphaned and rewinds the head. It refuses to orphan an already-finalised
//! observation: if that happens, the chain violated its own finality guarantee
//! and continuing silently would be worse than failing.

use std::fmt;

/// Settlement state of a single observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Finality {
    /// Seen but not yet buried deep enough. Do not aggregate into settlement.
    Pending,
    /// Buried under the required confirmation depth, still reversible.
    Confirmed,
    /// Irreversible.
    Finalized,
    /// Lost to a reorg. Excluded from canonical aggregates.
    Orphaned,
}

impl Finality {
    /// Should this observation be included in a canonical (settled) total?
    #[inline]
    pub fn is_canonical(self) -> bool {
        matches!(self, Finality::Confirmed | Finality::Finalized)
    }

    /// Is it safe to use this observation for reconciliation?
    #[inline]
    pub fn is_irreversible(self) -> bool {
        matches!(self, Finality::Finalized)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Finality::Pending => "pending",
            Finality::Confirmed => "confirmed",
            Finality::Finalized => "finalized",
            Finality::Orphaned => "orphaned",
        }
    }
}

impl fmt::Display for Finality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainError {
    /// Attempted to reorg past an irreversible observation.
    FinalityViolation { height: u64, finalized_head: u64 },
    /// A height above the current head.
    BeyondHead { height: u64, head: u64 },
}

impl fmt::Display for ChainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChainError::FinalityViolation {
                height,
                finalized_head,
            } => write!(
                f,
                "reorg to {height} would orphan finalised data (finalized head {finalized_head})"
            ),
            ChainError::BeyondHead { height, head } => {
                write!(f, "height {height} is beyond head {head}")
            }
        }
    }
}

impl std::error::Error for ChainError {}

/// Tracks head, finalised head, and the confirmation rule for one chain.
#[derive(Debug, Clone)]
pub struct CanonicalChain {
    /// Highest observed height.
    head: u64,
    /// Highest height known to be irreversible.
    finalized_head: u64,
    /// Depth at which an observation is treated as `Confirmed`.
    confirmations_required: u32,
    /// Number of reorgs observed. A validator operator wants this number.
    pub reorgs: u64,
    /// Deepest reorg seen, in blocks.
    pub deepest_reorg: u64,
}

impl CanonicalChain {
    /// `confirmations_required` is chain-specific: Bitcoin commonly uses 6,
    /// Ethereum treats a checkpoint as final after two epochs, Solana has
    /// optimistic confirmation and then rooted slots. The caller must supply
    /// the value its chain actually uses rather than inheriting a default.
    pub fn new(confirmations_required: u32) -> Self {
        Self {
            head: 0,
            finalized_head: 0,
            confirmations_required,
            reorgs: 0,
            deepest_reorg: 0,
        }
    }

    #[inline]
    pub fn head(&self) -> u64 {
        self.head
    }

    #[inline]
    pub fn finalized_head(&self) -> u64 {
        self.finalized_head
    }

    #[inline]
    pub fn confirmations_required(&self) -> u32 {
        self.confirmations_required
    }

    /// Advance the head. Heights may only move forward; a lower height is a
    /// reorg and must go through [`CanonicalChain::reorg`].
    pub fn advance(&mut self, height: u64) -> Result<(), ChainError> {
        if height > self.head {
            self.head = height;
        }
        Ok(())
    }

    /// Declare finality up to `height`. Never moves backwards.
    pub fn finalize(&mut self, height: u64) -> Result<(), ChainError> {
        if height > self.head {
            return Err(ChainError::BeyondHead {
                height,
                head: self.head,
            });
        }
        if height > self.finalized_head {
            self.finalized_head = height;
        }
        Ok(())
    }

    /// Classify an observation at `height` given the current chain state.
    pub fn classify(&self, height: u64) -> Finality {
        if height <= self.finalized_head {
            Finality::Finalized
        } else if height + self.confirmations_required as u64 <= self.head {
            Finality::Confirmed
        } else {
            Finality::Pending
        }
    }

    /// Rewind to `fork_height` after a reorg.
    ///
    /// Returns the heights that became orphaned, so the caller can mark its own
    /// records. Refuses to cross the finalised head.
    pub fn reorg(&mut self, fork_height: u64) -> Result<(u64, u64), ChainError> {
        if fork_height < self.finalized_head {
            return Err(ChainError::FinalityViolation {
                height: fork_height,
                finalized_head: self.finalized_head,
            });
        }
        let depth = self.head.saturating_sub(fork_height);
        self.head = fork_height;
        self.reorgs += 1;
        self.deepest_reorg = self.deepest_reorg.max(depth);
        Ok((fork_height, depth))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_follows_confirmations() {
        let mut c = CanonicalChain::new(6);
        c.advance(100).unwrap();
        assert_eq!(c.classify(100), Finality::Pending);
        assert_eq!(c.classify(95), Finality::Pending); // 95+6=101 > 100
        assert_eq!(c.classify(94), Finality::Confirmed); // 94+6=100 <= 100
        c.finalize(90).unwrap();
        assert_eq!(c.classify(90), Finality::Finalized);
        assert_eq!(c.classify(91), Finality::Confirmed);
    }

    #[test]
    fn reorg_rewinds_head_and_records_depth() {
        let mut c = CanonicalChain::new(6);
        c.advance(200).unwrap();
        c.finalize(180).unwrap();
        let (fork, depth) = c.reorg(195).unwrap();
        assert_eq!(fork, 195);
        assert_eq!(depth, 5);
        assert_eq!(c.head(), 195);
        assert_eq!(c.reorgs, 1);
        assert_eq!(c.deepest_reorg, 5);
    }

    #[test]
    fn reorg_below_finality_is_refused() {
        let mut c = CanonicalChain::new(6);
        c.advance(200).unwrap();
        c.finalize(180).unwrap();
        assert_eq!(
            c.reorg(100),
            Err(ChainError::FinalityViolation {
                height: 100,
                finalized_head: 180
            })
        );
        // State unchanged after refusal.
        assert_eq!(c.head(), 200);
        assert_eq!(c.reorgs, 0);
    }

    #[test]
    fn finality_never_moves_backwards() {
        let mut c = CanonicalChain::new(6);
        c.advance(100).unwrap();
        c.finalize(80).unwrap();
        c.finalize(70).unwrap();
        assert_eq!(c.finalized_head(), 80);
    }

    #[test]
    fn pending_is_not_canonical() {
        assert!(!Finality::Pending.is_canonical());
        assert!(Finality::Confirmed.is_canonical());
        assert!(Finality::Finalized.is_canonical());
        assert!(!Finality::Orphaned.is_canonical());
        assert!(!Finality::Confirmed.is_irreversible());
        assert!(Finality::Finalized.is_irreversible());
    }
}
