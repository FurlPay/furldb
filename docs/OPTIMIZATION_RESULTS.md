# Optimisation results

Every number here was produced by `furldb bench-next` on the reference machine
(Windows 11, 12 logical cores, 8 threads, `--release` + `lto = "fat"`). Nothing
is estimated.

> This is round 1: the scan kernel. Round 2 (ingest, the dictionary, and
> incremental aggregation) is in
> **[`OPTIMIZATION_ROUND2.md`](OPTIMIZATION_ROUND2.md)**.

Reproduce:

```bash
./target/release/furldb bench-next --rows 10000000
```

**Read this first.** Two of the six sections produced a win large enough to
change the design. Two produced a modest win. One produced a *negative* result
that contradicts the assumption it was testing, and one produced a result so
noisy that no single value is defensible. All six are reported.

---

## Summary

| Optimisation | Measured effect | Adopted? |
|---|---|---|
| Zone-map pruning | **5.0×** at 1% selectivity, 4.3× at 10%, 1.2× at 50% | Yes |
| Incremental top-K | **116×** on query (`190 µs` → `1.64 µs`) | Yes |
| Result cache | `0.020 µs` hit | Yes |
| Accumulator padding | **1.13×** (false sharing) | Yes |
| Duty bitmap | **8.0×** less memory, exact | Yes |
| Adaptive threading | **Negative / unstable** — 8 threads is 1.7–2× *worse* than 4 | Rule rewritten, capped at 4 |

---

## 1. Zone-map pruning

Predicate `block_number BETWEEN lo AND hi`, 10M rows, 153 blocks of 65,536 rows,
2 kB of metadata.

| Selectivity | Naive | Pruned | Speedup | Rows examined | Fraction |
|---:|---:|---:|---:|---:|---:|
| 1% | 10.82 ms | **2.17 ms** | **4.99×** | 1,310,720 | 13.1% |
| 10% | 11.64 ms | **2.73 ms** | **4.27×** | 2,228,224 | 22.3% |
| 50% | 14.93 ms | 12.31 ms | 1.21× | 6,160,384 | 61.6% |

**The 13.1% floor is the interesting number.** A 1% predicate examines 13.1% of
rows because a 10,000-row window straddles whole 65,536-row blocks. Block
granularity, not the zone map, is the limit. Smaller blocks would prune more
precisely and cost more metadata; 65,536 is the compromise chosen here.

Note the speedup (4.99×) exceeds the row reduction (7.6× → should be ~7.6×).
That is because the naive path also pays a per-row branch the pruned path
avoids, and the pruned path's inner loop is tighter. It is not free lunch — at
50% selectivity pruning is nearly pointless, which is expected: a zone map can
only skip blocks that provably cannot match.

**Correctness:** the benchmark asserts `sums` and `counts` are byte-identical
between the pruned and naive paths, and a test does the same exhaustively over
every range for four block sizes on deliberately non-monotonic data.

---

## 2. Incremental top-K

50,000 groups, 20-slot leaderboard.

| Path | Latency |
|---|---:|
| Full scan + `select_nth_unstable` | 190.42 µs |
| Incremental top-K (`top()`) | **1.64 µs** |
| Speedup | **116×** |

The 190 µs is dominated by allocating a 50,000-element index vector on every
call, not by the selection itself. That is the real cost of "recompute the
leaderboard", and it is why maintaining it matters.

**Design note that cost a bug.** The first implementation used a min-heap and
returned the 20 *smallest* groups. A second bug: `compact()` popped from a
max-heap to bound memory, which discards the largest entries — exactly the ones
to keep. Both were caught by the differential test against `top_k_by_sum`, not
by review.

**Ordering is deterministic.** Ties break by key ascending, matching
`top_k_by_sum`, so the two paths return byte-identical leaderboards rather than
merely equal ones. A leaderboard that reorders equal values between requests is
a UI bug waiting to happen.

**Invalidation.** Versioned lazy deletion, so a decreasing value or a wholesale
bucket replacement is handled exactly. The test drives 200 rounds of mixed
increases and decreases and compares against a full recomputation each round.

---

## 3. Thread scaling — the negative result

Q4 at 10M rows, three separate sessions:

| threads | A | B | C |
|---:|---:|---:|---:|
| 1 | 11.60 | 13.17 | 17.28 |
| 2 | 10.30 | 14.10 | 14.89 |
| 4 | 10.24 | 15.23 | 14.95 |
| 8 | 17.69 | 28.07 | 26.55 |
| 12 | 22.64 | 30.39 | — |

**Eight threads — the configuration used for every previously published figure
— is the worst option measured.** It is 1.7× to 2× slower than four.

The one stable conclusion across sessions: **never use more than four workers on
this kernel.** The optimum *among* 1–4 moves with background load and does not
reproduce, so `adaptive_threads()` deliberately picks a conservative count
rather than chasing a winner.

**This means the published 22.03 ms Q4 figure is pessimistic.** It was measured
at 8 threads. Single-threaded and 4-thread runs on the same machine land at
10–17 ms. The number is left as published because the alternative — republishing
a lower figure from a session with a browser open and background load — would be
a worse measurement, not a better one. The honest statement is: *22.03 ms is an
upper bound from an over-threaded configuration; the kernel does ~11–15 ms when
threaded sensibly, and the variance between sessions is larger than the
difference between the top three configurations.*

**Why parallel speedup is small.** This kernel is memory-bandwidth-bound, not
compute-bound: it moves 120 MB through 12 bytes per row, and the accumulator
work is a single add per row. Adding workers adds bandwidth contention without
adding bandwidth. That is a property of the workload, and no scheduling policy
fixes it.

---

## 4. Duty bitmap

4,000,000 participation observations:

| Representation | Memory |
|---|---:|
| `Bitmap` | **488 kB** |
| `Vec<u8>` | 3,906 kB |
| Ratio | **8.0×** |

`count()` over 1,333,334 set bits: **33.8 µs**.

Four separate bitmaps (performed, missed, pending, orphaned) rather than one,
because collapsing those states is precisely what makes a reorged duty look like
a miss. The memory saving is real; the state separation is non-negotiable.

---

## 5. Result cache

| Path | Latency |
|---|---:|
| Hit | **0.020 µs** |
| Invalidated (treated as miss) | 0.003 µs |

Generation-based invalidation is `O(1)` per write rather than `O(entries)`. The
test asserts a stale entry is never served — the cost of a wrong cached total on
a financial dashboard is not worth the microseconds saved by skipping the
generation check.

---

## 6. Accumulator padding (false sharing)

10M rows, 8 threads:

| Layout | Time |
|---|---:|
| `pad = 0` (sums and counts may share a cache line) | 20.49 ms |
| `pad = 8` (64 B apart) | **18.13 ms** |
| Speedup | **1.13×** |

A real but modest win. It is adopted because it is free — one allocation instead
of two, with an offset — and because the test asserts identical results for both
layouts at five thread counts.

---

## What was **not** adopted

Honest record of things measured or considered and rejected.

| Idea | Why not |
|---|---|
| More than 4 workers | Measured 1.7–2× regression, consistently |
| SIMD gather/scatter for the histogram | Conflicting lanes need detection; the literature and the AVX2 gather latency both argue against it, and the kernel is bandwidth-bound so there is nothing to win |
| Software prefetching | The access pattern is already sequential; prefetch would add instructions to a bandwidth-bound loop |
| Radix partitioning | Group count is 50,000 and the accumulator fits in L2; partitioning adds a pass to save cache misses that are not happening |
| NUMA awareness | Single-socket machine. Untestable here, so unimplemented rather than assumed beneficial |
| GPU offload | A 0.18 ms query cannot amortise dispatch; the transfer alone exceeds the work |
| Huge pages, `io_uring` | Not measurable in this environment; listed as future work, not claimed |

---

## What this does and does not establish

**Established:** pruning, incremental top-K, caching, bitmaps and padding all
produce measured wins on this workload, and every one preserves exact results
(asserted, not assumed).

**Not established:** any of these helping at 100M–1B rows. Only 1M–10M was
tested. Zone-map pruning in particular should improve with scale (more blocks to
skip) but that is an expectation, not a measurement.

**Not established:** cold-cache behaviour, concurrent-query behaviour, or
behaviour under sustained ingestion. All figures are warm-cache, single-query.
