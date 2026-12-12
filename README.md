<div align="center">

# FurlDB

**A pure-Rust columnar analytics engine built for FurlPay's real query shapes.**

[![Rust](https://img.shields.io/badge/Rust-1.75%2B-000000?style=for-the-badge&logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Dependencies](https://img.shields.io/badge/dependencies-0-00DDB5?style=for-the-badge)](#zero-dependencies)
[![License](https://img.shields.io/badge/license-MIT-005571?style=for-the-badge)](LICENSE)
[![Status](https://img.shields.io/badge/status-benchmarked%20kernel-FFB020?style=for-the-badge)](#what-this-is-not)

[![Q4 10M](https://img.shields.io/badge/Q4%2010M%20rows-22.03%20ms-0A0A0A?style=for-the-badge)](#measured-results)
[![vs DuckDB](https://img.shields.io/badge/vs%20DuckDB-26%C3%97%20faster-0A0A0A?style=for-the-badge)](#measured-results)
[![Maintained](https://img.shields.io/badge/maintained%20aggregate-0.18%20ms-0A0A0A?style=for-the-badge)](#the-1-ms-question)

</div>

---

## What this is

FurlDB is the analytical kernel behind FurlPay's dashboard. It answers one
family of questions extremely well:

```sql
SELECT from_addr, COUNT(*), SUM(value)
FROM transfers
GROUP BY from_addr
ORDER BY SUM(value) DESC
LIMIT 20
```

On 10 million transfers it runs in **22 ms**. The same query takes **578 ms** in
DuckDB and **448 s** in SQLite on the same class of machine.

It does this with four decisions, none of which is exotic:

| Decision | Why it wins |
|---|---|
| **Dictionary-encoded columns** | The group key is stored as a dense `u32`, not a 42-byte hex string. The scan reads 12 bytes/row instead of 50. |
| **Contiguous accumulators** | `GROUP BY` becomes `sums[code] += value` into a 400 KB L2-resident array. No hashing, no string comparison, no per-row allocation. |
| **Thread-local partials** | Each worker scans a slice into its own accumulator, then partials merge sequentially. Zero locks and zero atomics in the hot loop. |
| **`select_nth_unstable`** | `ORDER BY ... LIMIT 20` is an `O(n)` partition plus an `O(k log k)` sort, not a full sort of 50,000 groups. |

## Measured results

Machine: Windows 11, 12 logical cores, 8 threads, `--release` with `lto = "fat"`,
`codegen-units = 1`. Reproduce with `furldb bench --rows 10000000`.

### Aggregation — 10,000,000 rows

| Query | FurlDB | DuckDB | SQLite |
|---|---:|---:|---:|
| **Q4** top addresses by volume | **22.03 ms** | 578.26 ms | 448,215 ms |
| **Q3** chain + asset aggregation | **8.55 ms** | — | — |
| **Rollup** maintained top-20 | **0.181 ms** | — | — |
| Ingest (build the maintained aggregate) | 19.1 ms | — | — |

- **26× faster than DuckDB** on Q4, **20,346× faster than SQLite**.
- Throughput: **454 M rows/s**, **2.20 ns/row**.
- Working set for the scan: **120 MB** (10M × `u32` code + `i64` value).
- Resident table: 362 MB for 10M rows including dictionaries.

### Access paths — 2,000,000 rows

| Query | Latency | Index build |
|---|---:|---:|
| **Q1** point lookup by `tx_hash` | **56 ns** | 996 ms |
| **Q2** wallet history (latest 100 by block) | **0.338 µs** | 59 ms |

Sub-microsecond figures are timed as batches of 20,000 operations and divided;
the raw `Instant` granularity on Windows is ~100 ns, so a single probe cannot be
measured directly. The CLI reports the batch count next to every such number.

## The 1 ms question

You cannot answer a 10M-row query in 1 ms by scanning faster. The arithmetic is
unforgiving:

```
data volume after dictionary encoding = 10,000,000 × (4 + 8) B = 120 MB
at 10 GB/s memory bandwidth          = 12 ms      <- a hard floor
at 40 GB/s (best case)               =  3 ms      <- still above 1 ms
```

FurlDB's 22 ms scan sits about 1.8× above that floor, which is close to the
limit for a scan that must touch every row.

**Sub-millisecond is reachable only by not scanning.** `SumRollup` keeps the
aggregate live: appending 10M rows costs 19 ms once, and every subsequent
`top_k(20)` reads 50,000 integers and returns in **0.18 ms**. That is a real
measured number, not a cached query result — the difference matters, and this
project does not blur it.

| Path | Latency | What it actually does |
|---|---:|---|
| Fresh scan, 10M rows | 22.03 ms | Reads every row |
| Maintained aggregate | 0.181 ms | Reads 50,000 keys |
| Cached result | ~0.05 ms | Reads nothing |

## Quickstart

```bash
git clone https://github.com/FurlPay/furldb
cd furldb
cargo build --release

./target/release/furldb version
./target/release/furldb verify --rows 1000000
./target/release/furldb bench  --rows 10000000
./target/release/furldb bench-index --rows 2000000
```

`verify` is a differential test, not a smoke test. It asserts that

- the parallel kernel equals the single-threaded kernel for 1, 2, 3, 5, 8 and 12 threads;
- `sum(counts) == rows`, so no row is dropped or double-counted;
- the maintained aggregate equals a fresh scan on the top 20, exactly;
- bucket replacement is idempotent under replay.

## Zero dependencies

`[dependencies]` is empty. No `rayon`, no `arrow`, no `serde`, no `chrono`.
Parallelism is `std::thread::scope`, hashing is FNV-1a, and the CSV reader is
200 lines. A financial engine that will sit next to a ledger should have an
auditable supply chain, and the cheapest way to audit a dependency tree is to
not have one.

Build time on the reference machine: **6 seconds**.

## Design

```
src/
  column.rs   dictionary encoding; dense u32 codes; FNV-1a with exact collision handling
  table.rs    named columns, shared row count, in-place encoding
  agg.rs      grouped SUM/COUNT kernels; parallel partials; O(n) top-K selection
  index.rs    hash index for point lookups; code index for history
  rollup.rs   maintained aggregate; idempotent bucket replacement
  gen.rs      deterministic synthetic data matching bench-10m.mjs
  csv.rs      minimal ingest
  bin/furldb.rs   CLI: version | bench | bench-index | verify
```

## What this is not

Being precise about scope is the difference between an engine and a demo.

- **No SQL parser.** Queries are Rust calls. A SQL front end is a separate project.
- **No transactions, no WAL, no durability, no recovery.** This is an in-memory
  analytical kernel. It must never be the system of record.
- **No Parquet reader yet.** Ingest is CSV or the synthetic generator.
- **No approximate answers.** No HyperLogLog, no Count-Min Sketch, no t-digest.
  Every number it returns is exact. Approximate fast paths are planned as a
  *separately labelled* API, because a sketch result rendered as an exact count
  is a lie with a decimal point.
- **Not a DuckDB fork.** Independent Rust implementation. DuckDB is a separate
  MIT-licensed project and a trademark of the DuckDB Foundation; it is used here
  only as a benchmark baseline. See [NOTICE.md](NOTICE.md).

SQLite remains FurlPay's transactional authority. FurlDB is an optional read
path and nothing else.

## Optimisation results

Six candidates, measured individually against their own baseline. Full detail
and the rejected list: **[docs/OPTIMIZATION_RESULTS.md](docs/OPTIMIZATION_RESULTS.md)**.

| Optimisation | Measured effect | Adopted |
|---|---|---|
| Zone-map pruning (1% selectivity) | **4.99×** (10.82 → 2.17 ms) | yes |
| Incremental top-K | **116×** on query (190 → 1.64 µs) | yes |
| Accumulator padding (false sharing) | **1.13×** | yes |
| Duty bitmap vs `Vec<u8>` | **8.0×** less memory, exact | yes |
| Result cache (generation invalidation) | 0.020 µs hit | yes |
| Adaptive threading | **negative** — 8 threads is 1.7–2× *worse* than 4 | rule rewritten |

**The negative result matters most.** Every previously published figure was
measured at 8 threads, which turns out to be the worst configuration tested:

| threads | session A | session B | session C |
|---:|---:|---:|---:|
| 1 | 11.60 | 13.17 | 17.28 |
| 2 | 10.30 | 14.10 | 14.89 |
| 4 | 10.24 | 15.23 | 14.95 |
| 8 | 17.69 | 28.07 | 26.55 |

So the published **22.03 ms is pessimistic** — it is an upper bound from an
over-threaded run. The kernel does roughly 11–15 ms threaded sensibly, and the
variance between sessions is larger than the gap between the top three
configurations. The figure is left as published rather than replaced with a
lower number from a noisier session.

The reason is structural: this kernel is memory-bandwidth-bound, not
compute-bound. Adding workers adds contention without adding bandwidth, so
thread tuning is a minor lever compared with not scanning at all.

## Blockchain & validator intelligence

FurlDB also models validator duty telemetry, because a payment engine that
cannot see consensus is blind to the thing that decides whether a settlement is
real.

The design refuses to flatten chains into one schema. Bitcoin has no
proof-of-stake validators at all, Solana votes, Cosmos signs precommits, and
Polkadot nominates — so `duty_kinds()` returns what is *meaningful* per chain and
analytics intersect with it before dividing.

```
$ furldb chains
chain        consensus          pos?       native db              duty kinds
bitcoin      ProofOfWork        NO         LevelDb                block-produced
ethereum     AttestationPos     yes        PebbleDb               attestation, block-proposal, sync-committee
solana       VotePos            yes        RocksDb                vote, leader-slot
cosmos-hub   BftCommittee       yes        Custom("cometbft-kv + iavl") prevote, precommit, block-proposal
polkadot     NominatedPos       yes        RocksDb                block-proposal, backing
tron         DelegatedPos       yes        LevelDb                block-produced
```

### Measured — validator duty ledger

```
$ furldb validator-bench --validators 200 --slots 20000
ingest 4,000,000 duties        667 ms   5.99 M duties/s   (167 ns/duty)
replay 4,000,000 duties        820 ms   idempotent, ledger size unchanged
network participation          97.55%   performed 3,901,640 / missed 97,960
nakamoto coefficient           >1/3 = 48 entities, >1/2 = 76 entities
reorg at height 19,900         20,000 duties orphaned in 42.9 ms, evidence retained
reorg past finality            refused: "would orphan finalised data"
pending excluded               400 duties held out of the denominator
```

Three properties are enforced, not documented:

- **Idempotent ingestion.** A duty's identity is a hash of
  `(chain, validator, kind, height, epoch)` — not arrival order or timestamp. A
  full replay of the feed leaves the ledger byte-identical.
- **Reorg awareness.** Duties on a losing branch become `Orphaned`, are removed
  from the participation denominator, and are **retained as evidence**. A
  rewind also demotes previously-`Confirmed` duties back to `Pending`, because
  a shorter chain no longer buries them.
- **Unknown is not zero.** `Participation::rate()` returns `None` when nothing
  has settled, so a dashboard cannot render "0%" for a measurement it never
  took.

The research behind the chain table — what each node client actually stores, and
why none of them can serve these queries — is in
**[docs/BLOCKCHAIN_STORAGE_RESEARCH.md](docs/BLOCKCHAIN_STORAGE_RESEARCH.md)**.

### Asset-aware money

`SUM(value)` over a mixed-asset table returns a number with no unit. `Amount`
refuses to add USDC to ETH at runtime, uses checked arithmetic (no `wrapping_add`
on a ledger total), and keeps per-asset totals in a `Portfolio`. The only
sanctioned cross-asset sum is `stablecoin_usd()`, which returns `None` the moment
a volatile asset is present.

## Whitepaper

A full technical paper — problem statement, the cardinality argument, the
memory-bandwidth floor, design, measurements, threats to validity, and the
source-level case against forking DuckDB:

- **[furldb-whitepaper.pdf](paper/furldb-whitepaper.pdf)** — 11 pages, A4
- **[furldb-whitepaper.tex](paper/furldb-whitepaper.tex)** — LaTeX source (canonical)
- **[paper/build.sh](paper/build.sh)** — `tectonic`, `pdflatex`, or a browser fallback

## Benchmarks in full

The complete measurement record — including the SQLite scaling curve that
motivated this project, the fitted growth exponents, and the four defects found
in the original performance analysis — is in
**[docs/MEASUREMENTS.md](docs/MEASUREMENTS.md)**.

Headline finding from that record: SQLite's cost per row is flat at ~1.1 µs up
to 1M rows, then jumps to **7.2 µs** at 2M and stays there. That is a discrete
threshold, not smooth `n log n` degradation, and it is the real reason the
rollup layer exists.

## License

MIT — see [LICENSE](LICENSE).
