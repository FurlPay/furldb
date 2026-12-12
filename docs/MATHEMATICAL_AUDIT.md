# Mathematical audit

Every numerical claim in FurlPay's *Mathematics of Incremental Analytics*
(2026-12-12) is re-derived here from first principles. The executable version is
`furldb/math/verify_math.py` — 25 checks, standard library only, no numpy.

Classification:

| Label | Meaning |
|---|---|
| **VERIFIED** | Recomputed here and matches |
| **STANDARD** | Established result, correctly applied |
| **VALID WITH ASSUMPTIONS** | True under conditions the source did not state |
| **HYPOTHESIS** | Plausible, not demonstrated |
| **REJECTED** | Incorrect or unsupported as written |

**Result: 25/25 arithmetic checks pass. The defects are in interpretation, not
in multiplication.** Six are substantive and are listed first.

---

## 1. Six corrections

### 1.1 "47× growth therefore spilling" — HYPOTHESIS, not proof

The source document states the 47× growth is "the signature of spilling" and
that the cost model "stops being `n log n` and starts being `n log n ×
miss_penalty`".

The arithmetic is right: `448,215 / 9,530 = 47.03`. The inference is not, for
two reasons.

**It compares two harnesses.** The document says so itself: the 1M figure came
from a Python harness, the 10M from Node. Different processes, different
pragmas, different warm-up. A 47× ratio across two protocols is not a scaling
measurement.

**A multiplicative penalty cannot produce a step.** Re-running both engines
under one harness (`furldb/bench/scaling.mjs`) shows SQLite's per-row cost is
flat at ~1.1–1.5 µs through 1M rows, then jumps to **7.22 µs** at 2M and stays
flat to 4M:

| Rows | µs/row |
|---:|---:|
| 250,000 | 1.15 |
| 500,000 | 1.54 |
| 1,000,000 | 1.14 |
| 2,000,000 | **7.22** |
| 4,000,000 | 7.91 |

A model of the form `n log n × k` is continuous in `n`; it cannot step by 6.3×
between adjacent sizes. The *conclusion* — superlinear, resource-driven — is
correct. The *model* is wrong, and the distinction matters because the model is
what predicts where the next cliff lies.

**Correction:** *SQLite's aggregation degrades sharply and non-linearly with
volume; the cause is a discrete resource threshold near 2M rows, not a smooth
cache-miss penalty.*

### 1.2 "A CMS never misses a true heavy hitter" — REJECTED

Source: *"a heavy-hitter list built from a CMS never misses a true heavy hitter,
it only adds false ones."*

A Count-Min Sketch stores counters indexed by hash. It has **no key-to-row
mapping** and therefore cannot enumerate anything. It answers "how often does
key `x` occur", not "which keys are frequent". Without an exact candidate set
there is no list to be missing items from.

What the statement should say: *given an exact candidate set, CMS's one-sided
error guarantees no true heavy hitter is under-counted.* Enumeration requires a
different structure — Space-Saving or Misra-Gries.

Empirically, with `k = 10` counters over a stream of 300,000 events whose top 5
items each hold 24,000 counts:

```
true top-5        : [4, 2, 1, 0, 3]   (24,000 each)
Space-Saving top-5: [4, 1, 0, 1000, 2]
true heavy hitters missed: [3]
```

Key 3 was missed because `f = 24,000 < N/k = 30,000`. The Space-Saving guarantee
is **conditional**: every item with `f(x) > N/k` is present. Below that
threshold, misses are permitted. The source document states an unconditional
guarantee that no algorithm provides.

### 1.3 "h typically 8–32 KB per Parquet file" — arithmetically impossible here

Source: 34 partitions totalling 669 KB, "about 20 KB per file", with per-file
overhead `h` "typically 8–32 KB", concluding "roughly half the archive is
overhead".

`669 KB / 34 = 19.7 KB`. If the whole file is 19.7 KB, the footer cannot be
32 KB. The upper bound of the quoted range exceeds the total file size.

The conclusion (small files carry disproportionate overhead) survives; the
supporting range does not. A 6-column schema produces footers in the
sub-KB-to-~2 KB range, not 8–32 KB.

### 1.4 `QUANTILE_CONT` is `O(n)` memory, not `O(n log n)` time

Source: *"`QUANTILE_CONT`, which is exact but must materialise and sort the
window"*.

DuckDB collects values into a quantile state and selects with
`std::nth_element` — expected `O(n)` per group. The binding constraint is
**memory** (every value must be held), not sort time.

**Correction:** *exact but `O(n)` memory*, which changes the engineering
consequence: the limit is how many values fit, not how fast they sort.

### 1.5 p95 cannot be averaged — and neither can a weighted mean of p95s

Source does not make this error explicitly, but the prompt asked for it to be
verified, and it is worth pinning down because rollups invite it.

Two days, different distributions:

```
day 1: p95 = 116.3  (n = 10,000)
day 2: p95 = 417.0  (n = 1,000)
pooled p95          = 398.4

unweighted mean of daily p95 = 266.6   error -131.8
count-weighted mean of p95   = 143.6   error -254.8
```

Both combinations are wrong, and the *weighted* one is worse. Quantiles are not
linear functionals: `Q_p(A ∪ B) ≠ w·Q_p(A) + (1−w)·Q_p(B)`.

The consequence for this codebase is concrete: `rollup_probe_hourly` and
`rollup_probe_daily` are computed **independently from source**, never by
combining hourly p95s. That design is correct and must not be "optimised" into
hourly-to-daily aggregation. Merging quantiles requires merging the underlying
distribution (t-digest, KLL) or re-reading source.

### 1.6 1 ms on a 10M-row scan is below the physical floor — REJECTED as a scan target

```
encoded row      = 4 B (u32 code) + 8 B (i64 value) = 12 B
10M rows         = 120 MB
at  5 GB/s       = 24 ms
at 10 GB/s       = 12 ms
at 40 GB/s       =  3 ms
```

At the most optimistic consumer-desktop bandwidth, a 10M-row scan costs ~3 ms.
**Sub-millisecond is unreachable by scanning**, at any level of kernel
optimisation.

This is not a limitation to be engineered away; it is arithmetic. It means the
"1 ms" goal is a statement about **incremental maintenance**, and must be
benchmarked as such — which is why FurlDB reports fresh scan, maintained
aggregate and cached result as three separate numbers.

---

## 2. Verified as stated

| Claim | Check |
|---|---|
| Rollup rows = \|distinct keys\| × \|buckets\| | 6×365 = 2,190; 6×8,760 = 52,560 |
| Reduction 4,566× daily / 190× hourly | 10,000,000/2,190 = 4,566.2; /52,560 = 190.3 |
| `O(n log n)` predicts 11.7× for 10× data | 10 × log₂(10M)/log₂(1M) = 11.67 |
| Triangle join: binary `O(N²)` vs WCOJ `O(N^{3/2})` | 10¹² vs 10⁹ at N = 10⁶ — ratio 10³ |
| HLL error `1.04/√m` | 3.25%, 0.81%, 0.41%, 0.10% at m = 2¹⁰…2²⁰ |
| HLL memory `6m` bits | 768 B, 12 KB, 48 KB, 768 KB — all exact |
| HLL constant validated by simulation | measured relative SD 3.14% vs theory 3.25%, ratio 0.97 |
| CMS `w = ⌈e/ε⌉`, `d = ⌈ln(1/δ)⌉` | ε=10⁻³, δ=10⁻² → w=2,719, d=5 |
| CMS never under-counts | 0 under-estimates in 200,000 updates |
| Zone-map `P(skip) = (1−s)^g` | `(1−10⁻⁴)^100,000 = 4.54×10⁻⁵ ≈ e⁻¹⁰` |
| Clustered pruning `≈ 1 + sG` | s=10⁻⁴, G=100 → 1.01 groups, 99.0% skipped |
| Zone-map model by simulation | 899/10,000 scanned vs 952 predicted |
| Amdahl `1/(f + (1−f)/p)` | f=0.3, p=4 → 2.105× |
| Wilson 95% for 1/4 | [4.56%, 69.94%] vs claimed [4.6%, 69.9%] |
| Bucket replacement ≡ full recompute | exact match on synthetic Z-set |

**Wilson, extended.** The exact Clopper-Pearson interval for 1/4 is
**[0.60%, 80.65%]**. The source quotes Wilson as [4.6%, 69.9%] and correctly
concludes "almost nothing is known". Worth adding: the *exact* interval is even
wider, so the honest statement is that a 75% failure rate is compatible with
anything from 0.6% to 80.6%. Four samples cannot distinguish Polygon from
Ethereum.

---

## 3. Valid with unstated assumptions

### 3.1 Fractional edge cover — a bound on output, not on runtime

Source correctly cites the AGM bound and WCOJ. The unstated assumption: these
bound the number of result tuples an algorithm must be able to produce. They do
**not** bound the runtime of a particular query on a particular dataset, and for
a query whose output is small the bound is loose and irrelevant.

Practical consequence stands (denormalise rollups to avoid joins at query time),
but the justification is "joins are the wrong shape for a 20-row dashboard
panel", not "the AGM bound forces it".

### 3.2 `εⁿ` error compounding

Ioannidis & Christodoulakis is cited secondhand in the source and labelled 📐.
The qualitative claim — join-size estimate error compounds across a join tree —
is standard. The specific form `εⁿ` is a heuristic upper envelope, not a theorem:
errors can partially cancel, and the paper's own analysis is more nuanced than a
pure product. `1.2⁵ ≈ 2.5×` is arithmetic on an assumption, not a measured
result.

### 3.3 Zone-map pruning model

`(1−s)^g` requires i.i.d. uniform placement of matching rows within groups. That
holds when the file is **not** sorted on the predicate column — exactly the
"partition by date, filter by wallet" case the source analyses. It fails when
the column is clustered, which is Case B and is handled separately and correctly.

Ignored by the model: NULL counts, dictionary-encoded min/max semantics, and
that Parquet statistics are per **column chunk**, not per file.

### 3.4 Row-group sizing

Source says "100K–1M rows per row group is DuckDB's guidance". The actual
default, read from DuckDB source at commit `bdceff3c`
(`src/include/duckdb/storage/storage_info.hpp`):

```c
#define DEFAULT_ROW_GROUP_SIZE 122880ULL
```

122,880 sits inside the quoted range, so the claim is compatible — but 122,880
is a specific number and "up to 1M" is not a DuckDB default.

---

## 4. DuckDB facts read from source, not documentation

At commit `bdceff3c1f15dae2dff269d4fb7fcc41e09ab206` (2026-12-11):

| Fact | Value | File |
|---|---|---|
| Vector size | 2048 | `src/include/duckdb/common/vector_size.hpp` |
| Parquet row group | 122,880 | `src/include/duckdb/storage/storage_info.hpp` |
| Top-K rewrite limit | 10,000 keys/thread | `src/optimizer/group_by_top_key.cpp` |
| Top-K selectivity gate | limit ≤ cardinality/8 | same |

**The most consequential finding.** `src/optimizer/group_by_top_key.cpp`
implements exactly the optimisation a fork would propose first: for
`GROUP BY k … ORDER BY agg LIMIT n` with a small limit, DuckDB rewrites the plan
to push a **top-k filter into the scan**, keeping at most 10,000 distinct keys
per thread. `src/execution/aggregate/` already contains
`physical_perfecthash_aggregate.cpp` (perfect hashing for low-cardinality keys),
`physical_partitioned_aggregate.cpp` with radix partitioning, and
`radix_ht_adaptivity.cpp` (adaptive partitioning).

Partial aggregation, parallel local top-K, radix partitioning and adaptive
partitioning are therefore **already upstream**. A C++ fork adding them would
gain nothing. This is the single strongest argument against the fork strategy,
and it is why FurlDB took the independent-Rust path: not to reimplement
DuckDB's optimiser, but to remove the per-row indirection that a general-purpose
engine must pay and a single-workload kernel need not.

---

## 5. Concurrency: the claim that matters most

Read from DuckDB's own documentation:

> "Read-write mode: one process can both read and write to the database.
> Read-only mode: multiple processes can read from the database, but no
> processes can write."

> "Writing to DuckDB's native database format from multiple processes is
> supported through the Quack remote protocol."

**VERIFIED, with a version-specific caveat.** The installed version is
`@duckdb/node-api` 2.0.1, which ships Quack (first released in 1.5.3). So the
precise statement is: *direct file access is single-writer across processes;
concurrent multi-process writes require Quack or DuckLake.*

This matters for FurlPay because `analytics-rollups.ts` opens
`data/analytics.duckdb` **read-write**, and two distinct processes reach it:
the Next.js server (via `queryRollup`) and `scripts/rollups-refresh.ts` (via
`refreshRollups`). That is the unsupported topology unless a Quack server owns
the file. It is the highest-severity architectural finding in this audit and it
is independent of any performance question.

Two further defects in `analytics-rollups.ts`, found by reading it:

1. **`DELETE` and `INSERT` are separate statements with no transaction.** A
   process killed between them leaves the bucket window empty — silent data loss
   in the rollup, not a crash. The watermark is advanced after the insert, which
   is correct ordering, but without atomicity it does not save the window.
2. **`rollupFreshness()` formats the watermark as
   `new Date(Number(wm)).toISOString()`.** For a seconds-based table
   (`div = 1`) this treats epoch **seconds** as **milliseconds** and reports a
   date in January 1970. For millisecond tables it is correct. The unit is
   already detected by `detectUnit`; the formatting ignores it.

---

## 6. What this audit does not establish

- No 10M SQLite run under the unified harness, so Defect 1.2 in
  `MEASUREMENTS.md` (448 s vs the ~161 s the fitted law predicts) stays open.
- No `temp_store=MEMORY` ablation, so the threshold in 1.1 is attributed to
  cache/temp-store pressure by elimination, not by isolation.
- No Parquet footer measured directly; the 1.3 correction is arithmetic
  (19.7 KB total bounds the footer) rather than a byte count.
- t-digest accuracy and mergeability are asserted from the literature, not
  simulated here. The `p95` non-composability result in 1.5 is measured and does
  not depend on it.
