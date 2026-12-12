# NOTICE

## Provenance

FurlDB is an **independent implementation in Rust**. It is not a fork of, does
not contain source code from, and is not derived from DuckDB, SQLite, or any
other database engine.

## Third-party projects referenced as benchmarks

FurlDB is measured against other engines. No code from those projects is
included or linked.

### DuckDB

- Project: <https://github.com/duckdb/duckdb>
- License: MIT
- Trademark: DuckDB is a trademark of the DuckDB Foundation.

FurlDB is **not** affiliated with, endorsed by, sponsored by, or certified by
the DuckDB Foundation or the DuckDB project. It does not use DuckDB logos,
visual branding, or marks. References to DuckDB in this repository are factual,
descriptive comparisons only, permitted by the DuckDB trademark guidelines
("compatible with", "compared with", plain factual reference).

DuckDB's MIT license covers its source code and grants no rights to its name,
logos, or other marks; trademark use is governed separately by the DuckDB
Foundation's trademark guidelines. The name **FurlDB** contains no element of
"DuckDB" or "Duck" and does not suggest affiliation.

If any future work incorporates DuckDB source — for example a DuckDB extension
written by FurlPay — that component must carry DuckDB's MIT copyright notice in
full and be clearly separated from this crate. At present no such component
exists.

### SQLite

- Project: <https://sqlite.org>
- License: Public Domain

Used as a benchmark baseline only. No SQLite code is included. SQLite remains
FurlPay's transactional system of record; FurlDB does not replace it.

## Dependencies

FurlDB has **no** third-party dependencies. `[dependencies]` in `Cargo.toml` is
empty. The complete supply chain is the Rust standard library.

This is a deliberate constraint for a component that will sit next to a
financial ledger: a dependency tree with one node can be audited completely.
