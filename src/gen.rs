//! Deterministic synthetic data with the same distribution as FurlPay's
//! `scripts/bench-10m.mjs`, so numbers from this crate are directly comparable
//! with the SQLite and DuckDB measurements in `docs/MEASUREMENTS.md`.
//!
//! The generator exploits a structural fact about that dataset: `from_addr`
//! takes exactly 50,000 distinct values (`i % 50_000`), so the dictionary can
//! be built once from the value set and row codes assigned arithmetically. That
//! avoids hashing 10M strings during generation and is not an optimisation of
//! the engine itself — the engine still has to scan the codes.

use crate::column::{Column, Dictionary};
use crate::table::Table;

pub const CHAINS: [&str; 6] = ["eth", "base", "arb", "sol", "bnb", "tron"];
pub const ASSETS: [&str; 6] = ["USDC", "USDT", "USDY", "BUIDL", "OUSG", "PAXG"];
pub const FROM_CARDINALITY: usize = 50_000;
pub const TO_CARDINALITY: usize = 70_000;

/// splitmix64 finaliser — good avalanche, no dependencies.
#[inline]
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut x = z;
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// A 42-character `0x`-prefixed hex key, matching the width of
/// `'0x' || lpad(md5(...), 40, '0')` in the reference harness.
pub fn hex42(x: u64) -> String {
    let a = mix(x);
    let b = mix(a ^ 0xDEAD_BEEF_CAFE_F00D);
    let c = (mix(b ^ x) >> 32) as u32;
    let mut s = String::with_capacity(42);
    s.push_str("0x");
    s.push_str(&format!("{a:016x}{b:016x}{c:08x}"));
    s
}

/// Build the address dictionary in code order, so code == `i % cardinality`.
fn address_dict(cardinality: usize) -> Dictionary {
    let mut d = Dictionary::new();
    for i in 0..cardinality {
        let code = d.encode(&hex42(i as u64));
        debug_assert_eq!(code as usize, i, "dictionary must be dense and ordered");
    }
    d
}

pub struct GenOpts {
    pub rows: usize,
    /// Emit `tx_hash` and `to_addr`. Costs ~42 bytes per row, so the large
    /// aggregation benchmarks disable it; the aggregation workload never reads
    /// those columns.
    pub hashes: bool,
}

impl GenOpts {
    pub fn rows(n: usize) -> Self {
        Self {
            rows: n,
            hashes: false,
        }
    }

    pub fn with_hashes(mut self, yes: bool) -> Self {
        self.hashes = yes;
        self
    }
}

/// Generate a `transfers` table matching the reference distribution.
pub fn transfers(opts: GenOpts) -> Table {
    let n = opts.rows;
    let mut names: Vec<String> = ["block_number", "chain", "asset", "from_addr", "value", "ts"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    if opts.hashes {
        names.push("tx_hash".into());
        names.push("to_addr".into());
    }
    let mut t = Table::new(names);

    let block: Vec<i64> = (0..n)
        .map(|i| ((i as i64 * 21) % 21_000_000) + 1)
        .collect();
    let value: Vec<i64> = (0..n).map(|i| (i as i64 * 7919) % 1_000_000_000).collect();
    let ts: Vec<i64> = (0..n).map(|i| 1_750_000_000 + i as i64 * 3).collect();

    // chain / asset: 6 values each, code == i % 6
    let mut chain_dict = Dictionary::new();
    for c in CHAINS {
        chain_dict.encode(c);
    }
    let mut asset_dict = Dictionary::new();
    for a in ASSETS {
        asset_dict.encode(a);
    }
    let chain_codes: Vec<u32> = (0..n).map(|i| (i % 6) as u32).collect();
    let asset_codes: Vec<u32> = (0..n).map(|i| (i % 6) as u32).collect();

    // from_addr: 50,000 distinct values, code == i % 50_000
    let from_dict = address_dict(FROM_CARDINALITY);
    let from_codes: Vec<u32> = (0..n).map(|i| (i % FROM_CARDINALITY) as u32).collect();

    t.push(Column::I64(block));
    t.push(Column::Dict {
        codes: chain_codes,
        dict: chain_dict,
    });
    t.push(Column::Dict {
        codes: asset_codes,
        dict: asset_dict,
    });
    t.push(Column::Dict {
        codes: from_codes,
        dict: from_dict,
    });
    t.push(Column::I64(value));
    t.push(Column::I64(ts));

    if opts.hashes {
        // Unique per row, so it is stored unencoded: a dictionary of 10M
        // entries would cost more than the strings themselves.
        let tx: Vec<String> = (0..n).map(|i| hex42(i as u64 ^ 0xA5A5_0000_0000)).collect();
        let to_codes: Vec<u32> = (0..n).map(|i| (i % TO_CARDINALITY) as u32).collect();
        let to_dict = address_dict(TO_CARDINALITY);
        t.push(Column::Str(tx));
        t.push(Column::Dict {
            codes: to_codes,
            dict: to_dict,
        });
    }

    t
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_42_chars_and_unique() {
        let a = hex42(1);
        assert_eq!(a.len(), 42);
        assert!(a.starts_with("0x"));
        assert_ne!(hex42(1), hex42(2));
        let set: std::collections::HashSet<_> = (0..10_000).map(hex42).collect();
        assert_eq!(set.len(), 10_000);
    }

    #[test]
    fn generated_codes_are_in_range() {
        let t = transfers(GenOpts::rows(1_000));
        let from = t.col("from_addr");
        assert_eq!(from.cardinality(), Some(FROM_CARDINALITY));
        for &c in from.as_u32() {
            assert!((c as usize) < FROM_CARDINALITY);
        }
    }

    #[test]
    fn values_match_reference_formula() {
        let t = transfers(GenOpts::rows(10));
        let v = t.col("value").as_i64();
        for i in 0..10 {
            assert_eq!(v[i], (i as i64 * 7919) % 1_000_000_000);
        }
    }
}
