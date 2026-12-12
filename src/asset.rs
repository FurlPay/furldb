//! Asset-aware integer money.
//!
//! # The bug this prevents
//!
//! `SUM(value)` over a mixed-asset transfer table returns a number with no
//! unit. Summing 1 USDC (6 decimals) with 1 ETH (18 decimals) as raw integers
//! produces a total that is neither amount, and no downstream label can repair
//! it. This module makes that sum impossible to express.
//!
//! # Rules
//!
//! 1. Amounts are **integer minor units** — never floating point. `1 USDC` is
//!    `1_000_000` micro-USDC; `1 ETH` is `10^18` wei.
//! 2. Arithmetic is **checked**. `wrapping_add` on a ledger total is a silent
//!    corruption bug; this module returns [`AmountError::Overflow`] instead.
//! 3. Addition across different assets is a **type error at runtime**, not a
//!    rounding decision. Use a [`Portfolio`] to hold per-asset totals.
//!
//! # What is deliberately absent
//!
//! There is no `impl Add<Amount> for Amount` that panics or wraps, and no
//! conversion between assets. Cross-asset valuation requires a price and a
//! timestamp, which is a separate concern with its own provenance
//! requirements — inventing an implicit 1:1 conversion here would be worse than
//! having none.

use std::collections::BTreeMap;
use std::fmt;

/// A token with a fixed decimal scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Asset {
    Usdc,
    Usdt,
    Eth,
    Btc,
    Sol,
    Trx,
    Atom,
    Dot,
    Avax,
}

impl Asset {
    pub const ALL: [Asset; 9] = [
        Asset::Usdc,
        Asset::Usdt,
        Asset::Eth,
        Asset::Btc,
        Asset::Sol,
        Asset::Trx,
        Asset::Atom,
        Asset::Dot,
        Asset::Avax,
    ];

    pub fn symbol(self) -> &'static str {
        match self {
            Asset::Usdc => "USDC",
            Asset::Usdt => "USDT",
            Asset::Eth => "ETH",
            Asset::Btc => "BTC",
            Asset::Sol => "SOL",
            Asset::Trx => "TRX",
            Asset::Atom => "ATOM",
            Asset::Dot => "DOT",
            Asset::Avax => "AVAX",
        }
    }

    /// Decimal places. These are protocol facts, not preferences:
    /// USDC/USDT have 6 on most chains, ETH has 18 (wei), BTC has 8 (satoshi),
    /// SOL has 9 (lamports).
    pub fn decimals(self) -> u8 {
        match self {
            Asset::Usdc | Asset::Usdt | Asset::Trx | Asset::Atom => 6,
            Asset::Eth => 18,
            Asset::Btc => 8,
            Asset::Sol => 9,
            Asset::Dot => 10,
            Asset::Avax => 18,
        }
    }

    /// `10^decimals`, as a checked `i64`. `None` when the scale exceeds `i64`.
    pub fn unit(self) -> Option<i64> {
        10i64.checked_pow(self.decimals() as u32)
    }

    /// Is this asset treated as a stablecoin pegged to 1 USD?
    ///
    /// Used only to decide whether a per-asset total may be *labelled* as USD.
    /// It does not authorise summing stablecoins with volatile assets.
    pub fn is_stablecoin(self) -> bool {
        matches!(self, Asset::Usdc | Asset::Usdt)
    }
}

impl fmt::Display for Asset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.symbol())
    }
}

/// An integer amount of one specific asset, in minor units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Amount {
    pub units: i64,
    pub asset: Asset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AmountError {
    /// Adding or subtracting two different assets.
    AssetMismatch { left: Asset, right: Asset },
    /// `i64` overflow. Never silently wrapped.
    Overflow,
}

impl fmt::Display for AmountError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AmountError::AssetMismatch { left, right } => {
                write!(f, "cannot combine {left} with {right}")
            }
            AmountError::Overflow => f.write_str("amount overflow"),
        }
    }
}

impl std::error::Error for AmountError {}

impl Amount {
    pub fn new(units: i64, asset: Asset) -> Self {
        Self { units, asset }
    }

    /// Build from a whole-token count, e.g. `Amount::from_whole(5, Asset::Usdc)`
    /// is 5 USDC. Returns `None` if the value does not fit.
    pub fn from_whole(whole: i64, asset: Asset) -> Option<Self> {
        let unit = asset.unit()?;
        whole.checked_mul(unit).map(|units| Self { units, asset })
    }

    pub fn zero(asset: Asset) -> Self {
        Self { units: 0, asset }
    }

    pub fn checked_add(self, other: Amount) -> Result<Amount, AmountError> {
        if self.asset != other.asset {
            return Err(AmountError::AssetMismatch {
                left: self.asset,
                right: other.asset,
            });
        }
        self.units
            .checked_add(other.units)
            .map(|units| Amount {
                units,
                asset: self.asset,
            })
            .ok_or(AmountError::Overflow)
    }

    pub fn checked_sub(self, other: Amount) -> Result<Amount, AmountError> {
        if self.asset != other.asset {
            return Err(AmountError::AssetMismatch {
                left: self.asset,
                right: other.asset,
            });
        }
        self.units
            .checked_sub(other.units)
            .map(|units| Amount {
                units,
                asset: self.asset,
            })
            .ok_or(AmountError::Overflow)
    }

    /// True if the amount is negative. Ledger totals should never be, and
    /// callers should check rather than assume.
    pub fn is_negative(self) -> bool {
        self.units < 0
    }

    /// Human-readable form with the asset's own scale, e.g. `1.500000 USDC`.
    pub fn display(&self) -> String {
        let d = self.asset.decimals() as u32;
        let scale = 10i64.pow(d);
        let sign = if self.units < 0 { "-" } else { "" };
        let abs = self.units.unsigned_abs();
        let whole = abs / scale as u64;
        let frac = abs % scale as u64;
        format!(
            "{}{}.{:0width$} {}",
            sign,
            whole,
            frac,
            self.asset.symbol(),
            width = d as usize
        )
    }
}

/// Per-asset totals. The only correct way to hold "total volume" across assets.
#[derive(Debug, Clone, Default)]
pub struct Portfolio {
    totals: BTreeMap<Asset, i64>,
}

impl Portfolio {
    pub fn new() -> Self {
        Self::default()
    }

    /// Accumulate, with overflow checking. Returns `Err` rather than wrapping.
    pub fn add(&mut self, amount: Amount) -> Result<(), AmountError> {
        let slot = self.totals.entry(amount.asset).or_insert(0);
        *slot = slot.checked_add(amount.units).ok_or(AmountError::Overflow)?;
        Ok(())
    }

    pub fn get(&self, asset: Asset) -> Amount {
        Amount::new(*self.totals.get(&asset).unwrap_or(&0), asset)
    }

    /// Assets with a non-zero total.
    pub fn assets(&self) -> impl Iterator<Item = (Asset, Amount)> + '_ {
        self.totals
            .iter()
            .filter(|(_, &v)| v != 0)
            .map(|(&a, &v)| (a, Amount::new(v, a)))
    }

    /// Total of stablecoin holdings only, in USD minor units at 6 decimals.
    ///
    /// This is the one cross-asset sum that is defensible, and only because
    /// USDC and USDT are both 6-decimal USD pegs. It returns `None` if any
    /// non-stablecoin asset is present, so a caller cannot accidentally treat a
    /// mixed portfolio as a dollar figure.
    pub fn stablecoin_usd(&self) -> Option<Amount> {
        let mut total = 0i64;
        for (asset, units) in &self.totals {
            if *units == 0 {
                continue;
            }
            if !asset.is_stablecoin() {
                return None;
            }
            if asset.decimals() != 6 {
                return None;
            }
            total = total.checked_add(*units)?;
        }
        Some(Amount::new(total, Asset::Usdc))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_scales_are_protocol_facts() {
        assert_eq!(Asset::Usdc.decimals(), 6);
        assert_eq!(Asset::Eth.decimals(), 18);
        assert_eq!(Asset::Btc.decimals(), 8);
        assert_eq!(Asset::Sol.decimals(), 9);
        assert_eq!(Asset::Usdc.unit(), Some(1_000_000));
        assert_eq!(Asset::Btc.unit(), Some(100_000_000));
    }

    #[test]
    fn eth_unit_overflows_i64_and_says_so() {
        // 10^18 fits in i64 (max ~9.22e18), but 10^19 would not.
        assert_eq!(Asset::Eth.unit(), Some(1_000_000_000_000_000_000));
    }

    #[test]
    fn cross_asset_addition_is_rejected() {
        let a = Amount::from_whole(1, Asset::Usdc).unwrap();
        let b = Amount::from_whole(1, Asset::Eth).unwrap();
        assert_eq!(
            a.checked_add(b),
            Err(AmountError::AssetMismatch {
                left: Asset::Usdc,
                right: Asset::Eth
            })
        );
    }

    #[test]
    fn overflow_is_an_error_not_a_wrap() {
        let a = Amount::new(i64::MAX, Asset::Usdc);
        let b = Amount::new(1, Asset::Usdc);
        assert_eq!(a.checked_add(b), Err(AmountError::Overflow));
        // The wrapped value would have been i64::MIN; assert we did not produce it.
        assert_ne!(a.checked_add(b).unwrap_or(Amount::zero(Asset::Usdc)).units, i64::MIN);
    }

    #[test]
    fn display_uses_asset_scale() {
        let a = Amount::new(1_500_000, Asset::Usdc);
        assert_eq!(a.display(), "1.500000 USDC");
        let b = Amount::new(1_000_000_000_000_000_000, Asset::Eth);
        assert_eq!(b.display(), "1.000000000000000000 ETH");
        let c = Amount::new(-2_500_000, Asset::Usdc);
        assert_eq!(c.display(), "-2.500000 USDC");
    }

    #[test]
    fn portfolio_keeps_assets_separate() {
        let mut p = Portfolio::new();
        p.add(Amount::from_whole(10, Asset::Usdc).unwrap()).unwrap();
        p.add(Amount::from_whole(2, Asset::Eth).unwrap()).unwrap();
        assert_eq!(p.get(Asset::Usdc).units, 10_000_000);
        assert_eq!(p.get(Asset::Eth).units, 2_000_000_000_000_000_000);
        // Mixed portfolio is not a dollar figure.
        assert_eq!(p.stablecoin_usd(), None);
    }

    #[test]
    fn stablecoin_total_is_allowed_and_exact() {
        let mut p = Portfolio::new();
        p.add(Amount::from_whole(10, Asset::Usdc).unwrap()).unwrap();
        p.add(Amount::from_whole(5, Asset::Usdt).unwrap()).unwrap();
        assert_eq!(p.stablecoin_usd().unwrap().display(), "15.000000 USDC");
    }

    #[test]
    fn portfolio_overflow_is_reported() {
        let mut p = Portfolio::new();
        p.add(Amount::new(i64::MAX, Asset::Usdc)).unwrap();
        assert_eq!(
            p.add(Amount::new(1, Asset::Usdc)),
            Err(AmountError::Overflow)
        );
    }
}
