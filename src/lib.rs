//! FurlDB — a pure-Rust columnar analytics engine for FurlPay workloads.
//!
//! # Why this exists
//!
//! FurlPay's dashboard analytics were measured against SQLite and DuckDB on a
//! 10M-row transfer table. The dominant query shape is
//!
//! ```sql
//! SELECT from_addr, COUNT(*), SUM(value)
//! FROM transfers GROUP BY from_addr ORDER BY SUM(value) DESC LIMIT 20
//! ```
//!
//! Three facts drove this design, and all three are measured rather than
//! assumed (see `docs/MEASUREMENTS.md`):
//!
//! 1. **The group key is low-cardinality.** The benchmark data has 50,000
//!    distinct addresses over 10M rows. A 50,000-entry accumulator of `i64`
//!    is 400 KB — it lives in L2 cache. Any design that hashes a 42-byte
//!    string per row is paying for work that a 4-byte integer avoids.
//!
//! 2. **A 10M-row scan has a hard floor.** Reading `from_addr` (42 bytes) plus
//!    `value` (8 bytes) is 500 MB, i.e. ~50 ms at 10 GB/s. Dictionary-encoding
//!    the key to `u32` reduces that to 120 MB, ~12 ms. No amount of kernel
//!    tuning removes this floor, which is why sub-millisecond answers on this
//!    query *cannot* come from a faster scan — they come from maintaining the
//!    aggregate (see [`rollup`]).
//!
//! 3. **The result is 20 rows.** Materialising 10M intermediate rows to sort
//!    them is the wrong algorithm. Selection is `O(n)` via `select_nth_unstable`.
//!
//! # Design
//!
//! * **Dictionary-encoded columns.** String columns are stored as dense `u32`
//!   codes plus a shared value table. Grouping becomes array indexing.
//! * **Contiguous accumulators.** Aggregation writes into a `Vec<i64>` indexed
//!   by code — sequential merge, random accumulate, no hashing.
//! * **Thread-local partials.** Parallel scans accumulate into per-thread
//!   vectors and merge at the end. No locks in the hot loop.
//! * **Maintained aggregates.** [`rollup::SumRollup`] keeps the accumulator
//!   live, so the query becomes "read 50,000 integers and select 20".
//!
//! # Honesty constraints
//!
//! This engine does not implement SQL, transactions, durability, or recovery.
//! It is an analytical kernel with a benchmark, not a database. Every number in
//! the README is reproducible from `furldb bench` on the machine described
//! there. Approximate results are never returned as exact ones.

pub mod agg;
pub mod asset;
pub mod bitmap;
pub mod blocked;
pub mod cache;
pub mod chain;
pub mod column;
pub mod csv;
pub mod finality;
pub mod gen;
pub mod incremental;
pub mod index;
pub mod ingest;
pub mod measure;
pub mod persist;
pub mod rollup;
pub mod table;
pub mod topk;
pub mod validator;
pub mod zone;

pub use agg::{adaptive_threads, group_sum_parallel, group_sum_single, top_k_by_sum, GroupSums};
pub use bitmap::{Bitmap, ParticipationBitmaps};
pub use cache::ResultCache;
pub use asset::{Amount, AmountError, Asset, Portfolio};
pub use chain::{Chain, Consensus, DutyKind, DutyOutcome, NativeDb};
pub use column::{Column, Dictionary};
pub use finality::{CanonicalChain, ChainError, Finality};
pub use rollup::{RollupError, SumRollup};
pub use table::Table;
pub use topk::IncrementalTopK;
pub use validator::{nakamoto_coefficient, DutyLedger, DutyRecord, Ingest, Participation};
pub use zone::{
    group_sum_where, group_sum_where_naive, try_group_sum_where, try_group_sum_where_naive,
    ZoneMap,
};

/// Crate version, surfaced in the CLI and in benchmark output.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Number of logical threads to use when the caller does not specify.
///
/// Capped deliberately: an analytics scan that saturates every core starves the
/// application it is supposed to serve. The measured justification is in
/// `docs/MEASUREMENTS.md` §concurrency.
pub fn default_threads() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .min(8)
        .max(1)
}
