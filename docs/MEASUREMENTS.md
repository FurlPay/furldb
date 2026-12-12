# Measurements

Every number here was produced on the reference machine by a command in this
repository. Nothing is copied from a vendor benchmark, and nothing is
extrapolated without saying so.

- **Machine:** Windows 11, 12 logical cores (6 physical), 8 threads used,
  17 GB free disk, Rust 1.100.0, Node 22.23.4, DuckDB 2.0.1 (`@duckdb/node-api`).
- **Build:** `--release`, `opt-level = 3`, `lto = "fat"`, `codegen-units = 1`.
- **Date:** 2026-12-12.

---

## 1. FurlDB results

### 1.1 Aggregation, 10M rows

Command: `furldb bench --rows 10000000 --reps 5`

| Metric | Value |
|---|---|
| Q4 p50 | **22.03 ms** |
| Q4 p95 | 24.40 ms |
| Q4 min / max | 17.66 / 24.40 ms |
| Throughput | 454.0 M rows/s |
| Cost per row | 2.20 ns |
| Bytes scanned | 120 MB |
| Table resident | 362.1 MB |
| Generation (10M rows) | 239 ms |
| Q3 p50 | 8.55 ms |
| Rollup ingest (10M rows) | 19.1 ms (1.91 ns/row) |
| Rollup query p50 | **0.1811 ms** |
| Rollup query p95 | 0.2425 ms (100 samples) |
| Rollup resident | 2.90 MB (50,000 keys) |

### 1.2 Aggregation, 1M rows

Command: `furldb bench --rows 1000000 --reps 3`

| Metric | Value |
|---|---|
| Q4 p50 | 6.06 ms |
| Q4 p95 | 6.50 ms |
| Throughput | 165.1 M rows/s |
| Rollup query p50 | 0.1371 ms |
| Table resident | 38.1 MB |

The 1M case is *worse* per row (6.06 ns vs 2.20 ns) because thread spawn and
merge overhead is amortised over 10× fewer rows. Reporting only the 10M figure
would be flattering and misleading.

### 1.3 Access paths, 2M rows

Command: `furldb bench-index --rows 2000000 --reps 20`

| Metric | Value |
|---|---|
| Q1 point lookup | **0.0560 µs/op** (56 ns) |
| Q1 index build | 996 ms for 2M keys |
| Q2 wallet history (100 rows) | **0.3378 µs/op** |
| Q2 index build | 59 ms, ~40 rows/wallet |

**Measurement resolution.** `std::time::Instant` on Windows has ~100 ns
granularity. A single 56 ns probe measures as `0.0` or `0.1 µs`, which is why
these are timed as batches of 20,000 operations. The first version of this
benchmark reported "p50 0.100 µs" — a timer artefact, not a result. Fixed.

---

## 2. Cross-engine comparison (Q4, top addresses by volume)

| Engine | 10M rows | Source |
|---|---:|---|
| FurlDB | **22.03 ms** | measured here |
| DuckDB 2.0.1 | 578.26 ms | project harness `scripts/bench-10m.mjs` |
| DuckDB over Parquet | 810.12 ms | same harness |
| SQLite (`node:sqlite`) | 448,215 ms | same harness |

Speedups: **26.2×** vs DuckDB, **20,346×** vs SQLite.

**Comparability caveat, stated plainly.** The DuckDB and SQLite figures come
from a different harness than FurlDB's. They share the data distribution and
query semantics, but not the process, the warm-up protocol or the measurement
code. A 26× gap is far outside plausible harness noise, but these are not
identical protocols and this document does not claim they are. Reproducing all
three engines under one harness is the next measurement task, and until it is
done the cross-engine ratios should be read as *order-of-magnitude*.

---

## 3. The SQLite scaling curve — and four defects in the original analysis

The FurlPay analysis attributed SQLite's 1M → 10M slowdown (9,530 ms →
448,215 ms, **47×** for 10× data) to temp-B-tree spilling, concluding that
growth is superlinear because the B-tree exceeds cache.

That conclusion rested on two **different harnesses** — a Python harness at 1M
and a Node harness at 10M. The document itself flagged this. So the mechanism
was asserted, not measured.

`furldb/bench/scaling.mjs` re-ran both engines under **one harness, one schema,
one generator, one machine**, at 250k / 500k / 1M / 2M / 4M.

| Rows | SQLite Q4 | DuckDB Q4 | SQLite µs/row | DuckDB µs/row |
|---:|---:|---:|---:|---:|
| 250,000 | 288.24 ms | 52.61 ms | 1.15 | 0.210 |
| 500,000 | 767.78 ms | 70.99 ms | 1.54 | 0.142 |
| 1,000,000 | 1,136.02 ms | 74.19 ms | 1.14 | 0.074 |
| 2,000,000 | 14,447.33 ms | 132.65 ms | **7.22** | 0.066 |
| 4,000,000 | 31,624.49 ms | 211.08 ms | **7.91** | 0.053 |

Fitted log-log growth exponents: **SQLite 1.779**, **DuckDB 0.491**.

### Defect 1 — the mechanism is a threshold, not a smooth penalty

Per-row cost is flat at ~1.1–1.5 µs through 1M rows, then **jumps 6.3× to
7.22 µs** at 2M and stays flat to 4M. That is a discrete cliff, not
`n log n × miss_penalty`. A cost model of the form `n log n × k` cannot produce
a step change; a resource threshold can. The original document's *conclusion*
(superlinear, resource-driven) is correct; its *model* (smooth `n log n`
degradation multiplied by a miss penalty) is not, and the difference matters
because the model predicts where the next cliff is and the data shows a step.

Caveat on the likely cause: the GROUP BY temp b-tree holds 50,000 groups at
every size, so its size is **constant** and cannot itself cross a threshold at
2M. The cliff therefore points at the page cache or the temp-store pager, not
at aggregate cardinality. `PRAGMA temp_store` defaults to `FILE`
(`SQLITE_TEMP_STORE=1`) and the TEMP database's default cache is 0 pages; the
harness never configured either. This is a hypothesis consistent with the data,
not a proven attribution — the discriminating experiment is to re-run with
`PRAGMA temp_store=MEMORY` and compare.

### Defect 2 — 448 s is not reproducible from the measured law

Extrapolating the fitted 4M point with exponent 1.779:

```
31,624 ms × (10/4)^1.779 = 31,624 × 5.11 ≈ 161,000 ms ≈ 161 s
```

The reported figure is **448 s**, 2.8× above the prediction. Either a second
threshold exists above 4M, or that run saw a slower environment (cold page
cache on a 2.5 GB file, disk pressure, or the machine under load).

**Unresolved.** The discriminating test is a single 10M SQLite run under the
`scaling.mjs` harness. It was not run here because it needs ~2.5 GB of database
plus a multi-minute load and the host had 17 GB free at 97% utilisation. The
command is documented so anyone can close it out:

```bash
BENCH_ROWS=10000000 node furldb/bench/scaling.mjs
```

Until then, the honest statement is: *SQLite's aggregation degrades sharply and
non-linearly with volume; the exact mechanism above 4M rows is undetermined.*

### Defect 3 — DuckDB's growth is sublinear, which is not a virtue

DuckDB's exponent of 0.491 looks impressive and means something different: at
small N the measurement is dominated by fixed per-query overhead (~40 ms), which
amortises as N grows. Sublinear scaling of a *total* does not imply sublinear
work. Quoting "5.9× for 10× data" as evidence of algorithmic superiority
misreads the model.

### Defect 4 — the comparison never separated planning from execution

Neither harness reports plan time, compile time or result materialisation
separately, so "578 ms" is end-to-end including JavaScript object construction.
For a 20-row result that is negligible; for a claim about engine internals it is
not a clean measurement. FurlDB's `bench` reports scan time only.

---

## 4. The memory-bandwidth floor

Why 22 ms is close to the limit, and why 1 ms is not reachable by scanning:

```
rows                     = 10,000,000
bytes per row (encoded)  = 4 (u32 code) + 8 (i64 value) = 12
data volume              = 120 MB
at 5 GB/s  -> 24 ms
at 10 GB/s -> 12 ms
at 20 GB/s ->  6 ms
at 40 GB/s ->  3 ms
```

FurlDB measures 22.03 ms, i.e. an effective ~5.4 GB/s over 120 MB. There is
perhaps 2–4× of headroom with SIMD-friendly conflict-free accumulation or wider
loads, and no amount of kernel work reaches 1 ms at this volume.

The unencoded path would be 500 MB (42-byte key + 8-byte value), giving a floor
of 50 ms at 10 GB/s. Dictionary encoding is what makes 22 ms possible at all.

---

## 5. Reproducing everything

```bash
# FurlDB
cd furldb && cargo build --release
./target/release/furldb verify      --rows 1000000
./target/release/furldb bench       --rows 10000000 --reps 5
./target/release/furldb bench-index --rows 2000000 --reps 20

# SQLite / DuckDB scaling curve (one harness, five sizes)
node furldb/bench/scaling.mjs
# writes furldb/bench/results/scaling.json

# Mathematics audit
python furldb/math/verify_math.py
```

Raw output: `furldb/bench/results/scaling.json`.

---

## 6. What is still unmeasured

Listed so that no reader mistakes a gap for a result.

1. **A single 10M SQLite run** under `scaling.mjs` — closes Defect 2.
2. **`temp_store=MEMORY` ablation** — tests the threshold hypothesis in Defect 1.
3. **All three engines under one harness** — removes the cross-engine caveat in §2.
4. **Concurrent read/write behaviour** — FurlDB has no concurrency story beyond
   parallel scans; SQLite write latency under analytical load is unmeasured.
5. **Skewed and high-cardinality keys** — every benchmark here uses 50,000
   uniform keys. A 10M-distinct-key variant would exercise the hash path that
   this design deliberately avoids, and would be slower.
6. **Cold-cache numbers** — all figures are warm. The first run of a 120 MB
   working set pays disk reads.
