<div align="center">

# FurlDB

**A pure-Rust columnar analytics engine built for FurlPay's real query shapes.**

![Rust](https://img.shields.io/badge/Rust-1.75%2B-000000?style=for-the-badge\&logo=rust\&logoColor=white)

![Dependencies](https://img.shields.io/badge/dependencies-0-00DDB5?style=for-the-badge)

![License](https://img.shields.io/badge/license-MIT-005571?style=for-the-badge)

![Status](https://img.shields.io/badge/status-benchmarked%20kernel-FFB020?style=for-the-badge)

![Q4 10M](https://img.shields.io/badge/Q4%2010M%20rows-22.03%20ms-0A0A0A?style=for-the-badge)

![vs DuckDB](https://img.shields.io/badge/vs%20DuckDB-26%C3%97%20faster-0A0A0A?style=for-the-badge)

![Maintained](https://img.shields.io/badge/maintained%20aggregate-0.18%20ms-0A0A0A?style=for-the-badge)

![Tests](https://img.shields.io/badge/tests-154%20passing-2EA043?style=for-the-badge)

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

| Decision                       | Why it wins                                                                                                                        |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| **Dictionary-encoded columns** | The group key is stored as a dense `u32`, not a 42-byte hex string. The scan reads 12 bytes/row instead of 50.                     |
| **Contiguous accumulators**    | `GROUP BY` becomes `sums[code] += value` into a 400 KB L2-resident array. No hashing, no string comparison, no per-row allocation. |
| **Thread-local partials**      | Each worker scans a slice into its own accumulator, then partials merge sequentially. Zero locks and zero atomics in the hot loop. |
| **`select_nth_unstable`**      | `ORDER BY ... LIMIT 20` is an `O(n)` partition plus an `O(k log k)` sort, not a full sort of 50,000 groups.                        |

The first decision turns out to be load-bearing in a second place. The dictionary  
is on the path of *both* the scan and the CSV ingest, and measuring it properly  
— rather than assuming it was fine — was the single largest win in round 2:  
**8.8× faster hashing** and **2.1× faster lookup**, which together made ingest  
**2.5× faster** without touching the scan at all. See  
[Optimisation results](#optimisation-results).

## Measured results

Machine: Windows 11, 12 logical cores, 8 threads, `--release` with `lto = "fat"`,  
`codegen-units = 1`. Reproduce with `furldb bench --rows 10000000`.

### Aggregation — 10,000,000 rows

| Query                                   |       FurlDB |    DuckDB |     SQLite |
| --------------------------------------- | -----------: | --------: | ---------: |
| **Q4** top addresses by volume          | **22.03 ms** | 578.26 ms | 448,215 ms |
| **Q3** chain + asset aggregation        |  **8.55 ms** |         — |          — |
| **Rollup** maintained top-20            | **0.181 ms** |         — |          — |
| Ingest (build the maintained aggregate) |      19.1 ms |         — |          — |

- **26× faster than DuckDB** on Q4, **20,346× faster than SQLite**.
- Throughput: **454 M rows/s**, **2.20 ns/row**.
- Working set for the scan: **120 MB** (10M × `u32` code + `i64` value).
- Resident table: 362 MB for 10M rows including dictionaries.

### Access paths — 2,000,000 rows

| Query                                       |      Latency | Index build |
| ------------------------------------------- | -----------: | ----------: |
| **Q1** point lookup by `tx_hash`            |    **56 ns** |      996 ms |
| **Q2** wallet history (latest 100 by block) | **0.338 µs** |       59 ms |

Sub-microsecond figures are timed as batches of 20,000 operations and divided;  
the raw `Instant` granularity on Windows is ~100 ns, so a single probe cannot be  
measured directly. The CLI reports the batch count next to every such number.

### CSV ingest

| Reader                                   |      2M rows |       Throughput |
| ---------------------------------------- | -----------: | ---------------: |
| `csv::read_transfers` + `encode_strings` |     3,379 ms |     0.6 M rows/s |
| `ingest::read_transfers_fast`            | **1,361 ms** | **1.5 M rows/s** |

**2.48× faster**, and the differential check asserts every row and column of  
both readers decode identically. The reader splits lines into borrowed `&[u8]`  
slices, accumulates a bounded batch into a byte arena, and flushes the arena  
through the dictionaries once per batch — nothing is allocated per field.

Reproduce with `furldb bench-ingest --rows 2000000`.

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

| Path                 |  Latency | What it actually does |
| -------------------- | -------: | --------------------- |
| Fresh scan, 10M rows | 22.03 ms | Reads every row       |
| Maintained aggregate | 0.181 ms | Reads 50,000 keys     |
| Cached result        | ~0.05 ms | Reads nothing         |

## Quickstart

```bash
git clone https://github.com/FurlPay/furldb
cd furldb
cargo build --release

./target/release/furldb version
./target/release/furldb verify --rows 1000000
./target/release/furldb bench  --rows 10000000
./target/release/furldb bench-index --rows 2000000
./target/release/furldb bench-ingest --rows 2000000
./target/release/furldb bench-rollup --rows 10000000 --batches 100
```

`verify` is a differential test, not a smoke test. It asserts that

- the parallel kernel equals the single-threaded kernel for 1, 2, 3, 5, 8 and 12 threads;
- `sum(counts) == rows`, so no row is dropped or double-counted;
- the maintained aggregate equals a fresh scan on the top 20, exactly;
- bucket replacement is idempotent under replay.

`bench-ingest` additionally asserts that the streaming reader and the baseline  
reader decode every row and every column identically, and `bench-rollup`  
asserts that all three update paths agree on every group while only the  
versioned path survives a replay.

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
  column.rs       dictionary encoding; dense u32 codes; arena layout, open-addressed index
  table.rs        named columns, shared row count, in-place encoding
  agg.rs          grouped SUM/COUNT kernels; parallel partials; O(n) top-K selection
  index.rs        hash index for point lookups; code index for history
  rollup.rs       maintained aggregate; idempotent bucket replacement
  incremental.rs  incremental rollup; batch_id + content hash; replay and reversal
  persist.rs      persistent dictionary file format; validated on load
  ingest.rs       streaming CSV reader; borrowed slices, batched dictionary flush
  blocked.rs      fused count+sum kernel; tile-stealing worker pool
  zone.rs         zone maps for block-level predicate pruning
  topk.rs         incremental top-K with versioned lazy deletion
  cache.rs        query-result cache with generation-based invalidation
  bitmap.rs       duty participation bitmaps
  validator.rs    duty ledger; finality, reorgs, participation
  chain.rs        per-chain consensus and duty semantics
  money.rs        asset-aware amounts; checked arithmetic
  measure.rs      interleaved A/B sampling; separable() significance test
  gen.rs          deterministic synthetic data matching bench-10m.mjs
  csv.rs          minimal ingest (baseline for ingest.rs)
  bin/furldb.rs   CLI
```

## Correctness

**109 tests**, all passing. The load-bearing ones are differential rather than  
smoke tests:

- the parallel kernel equals the single-threaded kernel at 1, 2, 3, 5, 8 and 12  
  threads, including non-divisible counts where slice-boundary bugs live;
- `sum(counts) == rows`, so no row is dropped or double-counted;
- the maintained aggregate equals a fresh scan on the top 20, exactly;
- bucket replacement is idempotent under replay, and a dedicated test asserts  
  that delta accumulation *does* double-count while replacement does *not* — the  
  guarantee is pinned by a failing counterexample, not by a comment;
- the streaming CSV reader and the baseline reader decode every row and column  
  identically, and batching at 1, 7 and 10,000 rows produces identical codes;
- `parse_i64` rejects `"+1"`, `" 1"`, `"1x"`, `"1.5"` and both `i64` bounds by  
  one, rather than coercing them;
- a persisted dictionary round-trips its codes exactly, and a truncated or  
  edited file is rejected with a specific error rather than producing wrong  
  codes;
- the incremental rollup reports a replayed batch as `Replayed` and a  
  reused-id-with-different-content batch as `Conflict`, applying neither;
- cross-asset addition returns `AssetMismatch` and `i64` overflow returns  
  `Overflow` — neither wraps;
- a reorg below the finalised head is refused and the chain state is asserted  
  unchanged; a rewind demotes `Confirmed` to `Pending` and removes it from the  
  participation denominator;
- a duty kind that does not exist on a chain is rejected at ingest, so a  
  mis-mapped adapter fails loudly rather than storing nonsense.


## What this is not

Being precise about scope is the difference bet**ween an engine and a demo.**

- **No SQL parser. Queries are Rust calls. A SQL front end is a separate project.**
- **No transactions, no WAL, no durability, no recovery. This is an in-memory  
  analytical kernel. It must never be the system of record.**
- **No Parquet reader yet. Ingest is CSV or the synthetic** generator.
- **Money is `i64` minor units, which cannot hold 18-decimal assets.** `i64`  
  tops out at **9.22 ETH**; Ethereum's total supply overflows it by 1.3 × 10¹⁰.  
  `Amount::from_whole(10, Asset::Eth)` returns `None` today. Every accumulator  
  is `checked`, so this is now a reported error rather than a wrapped negative  
  number — but it is still a limit, not a feature. 6-decimal stablecoins, BTC  
  and SOL fit comfortably. `i128` is the intended fix; see  
  [GAP\_ANALYSIS.md](docs/GAP_ANALYSIS.md) §1.
- **The dictionary arena uses `u32` offsets.** Past 4 GiB of concatenated values  
  (~102M distinct 42-byte addresses) the offsets wrap and lookups return the  
  wrong bytes *silently*. Unreachable at the reference workload, latent beyond it.
- **No approximate answers.** No HyperLogLog, no Count-Min Sketch, no t-digest.  
  Every number it returns is exact. Approximate fast paths are planned as a  
  *separately labelled* API, because a sketch result rendered as an exact count  
  is a lie with a decimal point.
- **Not a DuckDB fork.** Independent Rust implementation. DuckDB is a separate  
  MIT-licensed project and a trademark of the DuckDB Foundation; it is used here  
  only as a benchmark baseline. See [NOTICE.md](NOTICE.md).

SQLite remains FurlPay's transactional authority. FurlDB is an optional read  
path and nothing else.

A full survey of what is still missing, ordered by severity, is in  
**[docs/GAP\_ANALYSIS.md](docs/GAP_ANALYSIS.md)**.

## Optimisation results

Three rounds of work, each candidate measured individually against its own  
baseline. Full detail, including the rejected list and the measurements that  
came out **negative**:

- **[docs/OPTIMIZATION\_RESULTS.md](docs/OPTIMIZATION_RESULTS.md)** — round 1, the scan kernel
- **[docs/OPTIMIZATION\_ROUND2.md](docs/OPTIMIZATION_ROUND2.md)** — round 2, ingest and the dictionary
- **[docs/OPTIMIZATION\_ROUND3.md](docs/OPTIMIZATION_ROUND3.md)** — round 3, correctness: release-mode UB, checked accumulation, reorg identity, protocol corrections
- **[docs/GAP\_ANALYSIS.md](docs/GAP_ANALYSIS.md)** — what the engine still cannot do, with severities

### Round 1 — the scan kernel

| Optimisation                           | Measured effect                                   | Adopted        |
| -------------------------------------- | ------------------------------------------------- | -------------- |
| Zone-map pruning (1% selectivity)      | **4.99×** (10.82 → 2.17 ms)                       | yes            |
| Incremental top-K                      | **116×** on query (190 → 1.64 µs)                 | yes            |
| Accumulator padding (false sharing)    | **1.13×**                                         | yes            |
| Duty bitmap vs `Vec<u8>`               | **8.0×** less memory, exact                       | yes            |
| Result cache (generation invalidation) | 0.020 µs hit                                      | yes            |
| Adaptive threading                     | **negative** — 8 threads is 1.7–2× *worse* than 4 | rule rewritten |

**The negative result matters most.** Every previously published figure was  
measured at 8 threads, which turns out to be the worst configuration tested:

| threads | session A | session B | session C |
| ------: | --------: | --------: | --------: |
|       1 |     11.60 |     13.17 |     17.28 |
|       2 |     10.30 |     14.10 |     14.89 |
|       4 |     10.24 |     15.23 |     14.95 |
|       8 |     17.69 |     28.07 |     26.55 |

So the published **22.03 ms is pessimistic** — it is an upper bound from an  
over-threaded run. The kernel does roughly 11–15 ms threaded sensibly, and the  
variance between sessions is larger than the gap between the top three  
configurations. The figure is left as published rather than replaced with a  
lower number from a noisier session.

The reason is structural: this kernel is memory-bandwidth-bound, not  
compute-bound. Adding workers adds contention without adding bandwidth, so  
thread tuning is a minor lever compared with not scanning at all.

### Round 2 — ingest and the dictionary

Round 1 ran out of headroom at the memory-bandwidth floor, so round 2 attacked  
the paths that *feed* the scan. Profiling the fast reader showed the dictionary  
was the largest single cost in the engine, and nobody had measured it.

| Change                                    | Measured effect                            | Adopted      |
| ----------------------------------------- | ------------------------------------------ | ------------ |
| Chunked hash (8 B/iteration)              | **8.8×** — 33.62 → 3.82 ns per 42-byte key | yes          |
| Open-addressed index, hash-prefix compare | **2.1×** lookup — 319 → 153 ns             | yes          |
| Streaming CSV ingest, batched flush       | **2.3–2.8×** over `csv::read_transfers`    | yes          |
| Batch size 8,192 → 65,536                 | **1.11×** — 1253 → 1195 ms at 2M rows      | yes          |
| Incremental, idempotent rollup            | **8.6×** vs rebuild — 107 ms vs 916 ms     | yes          |
| Encoding `tx_hash` as a dictionary        | **negative** — 1163 → 1400 ms, 20% *worse* | **reverted** |
| Sort-based blocked kernel                 | **negative** — 224 ms vs 22 ms             | rejected     |

Two findings are worth stating plainly.

**`fnv1a` was latency-bound, not bandwidth-bound.** The textbook loop contains a  
`u64` multiply per byte, and x86 multiplies cost three cycles of latency, so it  
ran at ~3 cycles/byte — **33.62 ns for a 42-byte address**, more than the entire  
CSV read *and* split for the same row. Folding 8 bytes per iteration with one  
multiply brought it to **3.82 ns**.

**The obvious optimisation was wrong.** `tx_hash` is high-cardinality, so it was  
left as raw strings on the reasoning that a dictionary of 5M entries costs more  
than 5M strings. Tested, it made ingest **20% slower** (1163 → 1400 ms,  
reproduced three times). At one distinct value per row you pay pure insert cost  
with no reuse, and that is more expensive than the allocation it avoids. It was  
reverted, and it is recorded so the same intuition is not applied again.

### Measurement conditions

Noise on the reference machine exceeds most of the effects above: the same  
binary has produced 10.56–34.53 ms for identical work. Two responses were  
adopted. `measure::interleaved` runs variants A, B, A, B… after one untimed  
warm-up, and refuses to call a difference real unless the gap exceeds the larger  
of the two spreads — results that were not separable are reported as such.  
Numbers are re-taken when the machine is quiet.

The ingest ratios in the table above were stable across both clean and loaded  
sessions (2.2–2.8×); the absolute milliseconds were not. Treat the ratio as the  
result and the milliseconds as indicative.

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
**[docs/BLOCKCHAIN\_STORAGE\_RESEARCH.md](docs/BLOCKCHAIN_STORAGE_RESEARCH.md)**.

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
