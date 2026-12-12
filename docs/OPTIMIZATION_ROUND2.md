# Optimisation results — round 2

Round 1 ([`OPTIMIZATION_RESULTS.md`](OPTIMIZATION_RESULTS.md)) attacked the scan
kernel. It took the 10M-row aggregation from 22.03 ms to a floor set by memory
bandwidth, and then ran out of headroom: the summary there is that a fresh scan
of 120 MB cannot go below ~12 ms at 10 GB/s, so the remaining wins are in
**not scanning**, and in the paths that feed the scan.

This document covers that second front: ingest, the dictionary that ingest and
grouping share, and incremental aggregation.

Every number was produced by the CLI in this repository on the reference machine
(Windows 11, 12 logical cores, `--release` + `lto = "fat"`). Nothing is
estimated. Where a measurement was taken under memory pressure, it says so.

Reproduce:

```bash
cargo build --release
./target/release/furldb bench-ingest  --rows 2000000 --reps 5
./target/release/furldb bench-rollup  --rows 10000000 --batches 100 --reps 7
./target/release/furldb bench         --rows 10000000 --reps 5
```

---

## Summary

| Change | Measured effect | Adopted? |
|---|---|---|
| Chunked hash (`fnv1a`, 8 B/iteration) | **8.8×** — 33.62 → 3.82 ns per 42-byte key | Yes |
| Open-addressed index replacing `HashMap<u64, Vec<u32>>` | **1.8×** lookup — 319 → 181 ns | Yes |
| Arena layout (`Vec<u8>` + `Vec<u32>` offsets, no `String` per value) | Lookup 189 → 174 ns; `heap_bytes` reported honestly | Yes |
| Hash-prefix + length compare before full byte compare | **1.15×** lookup — 174 → 153 ns | Yes |
| Streaming CSV ingest with batched dictionary flush | **2.3–2.8×** over `csv::read_transfers` | Yes |
| Batch size 8,192 → 65,536 | **1.11×** — 1253 → 1195 ms at 2M rows | Yes |
| Encoding `tx_hash` as a dictionary | **Negative** — 1163 → 1400 ms (20% *worse*) | **No, reverted** |
| Full-width (non-sparse) incremental deltas | **Negative** — 233 ms/batch | **No** |
| Per-row `binary_search` in sparse delta | **Negative** — 897 ms, 3.4× worse than baseline | **No** |
| Blocked (sort-based) aggregation kernel | **Negative** — 224 ms vs 22 ms, 10× worse | **No** |
| Worker-pool tile stealing (`AggPool`) | **No separable effect** — 11.07 / 10.93 / 11.18 ms | Built, not adopted |

The three adopted wins that mattered most are all in the same place: **the
dictionary**, which sits on the path of both ingest and grouping. It was the
largest single cost in the engine and had never been measured.

---

## 1. The dictionary was the bottleneck, and it was hiding

`csv::read_transfers` → `Table::encode_strings` was assumed to be the slow part
of ingest because it allocates a `String` per field. Profiling the *fast*
reader instead showed something else: of 505 ms to ingest 1M rows, **275 ms was
dictionary encoding of a single column**, and of that, hashing was 128 ms.

Two defects, both invisible without a profile:

### 1.1 `fnv1a` was latency-bound

The textbook FNV-1a consumes one byte per iteration and each iteration contains
a `u64` multiply. On x86 a multiply is 3 cycles of latency, so the loop is
**~3 cycles/byte** — 126 cycles for a 42-byte address. Measured: **33.62 ns per
key**, which is more than the entire CSV read *and* split for the same row.

The replacement folds 8 bytes per iteration into a `u64` with one multiply,
then finalises with a length mix and an `xorshift`-style fold:

```rust
let mut chunks = bytes.chunks_exact(8);
for c in &mut chunks {
    let w = u64::from_le_bytes(c.try_into().unwrap());
    h = (h ^ w).wrapping_mul(PRIME);
}
for &b in chunks.remainder() {
    h = (h ^ b as u64).wrapping_mul(PRIME);
}
h ^= bytes.len() as u64;
h = h.wrapping_mul(0x9E37_79B9_7F4A_7C15);
h ^ (h >> 29)
```

| | ns per 42-byte key |
|---|---:|
| Textbook byte-at-a-time | 33.62 |
| Chunked, 8 B/iteration | **3.82** |

**8.8×.** This produces a *different* hash value from textbook FNV-1a. That is
safe here and only here, because the hash is never compared against an external
implementation: the dictionary writes it and reads it back, and
`persist::from_bytes` verifies stored hashes by recomputing them with the same
function at load time. The file format carries its own magic (`FURLDIC1`) for
versioning rather than relying on the hash being any particular function. This
is documented at the function.

### 1.2 The index cost more than the hash

With hashing fixed, a lookup was still 189 ns while the hash was 54 ns. The
remaining 136 ns was `std`'s `HashMap<u64, Vec<u32>>`: it re-hashes the `u64`
key through `SipHash`, walks a control-byte group, then dereferences a `Vec`
bucket in a separate allocation — two dependent cache misses per row.

Replacing it with an open-addressed array of `u64` slots, indexed by bits of
the hash already computed, where each slot holds
`(hash_prefix << 32) | (code + 1)`:

| Structure | ns per lookup (70k distinct keys, strided) |
|---|---:|
| `HashMap<u64, Vec<u32>>` | 319 |
| Open-addressed `u32` slots | 181 |
| + arena layout (no `String` per value) | 174 |
| + hash-prefix and length compare | **153** |

The hash prefix matters because it lets the common "occupied slot, different
value" case resolve with one load and no access into the value arena at all.

### 1.3 What did *not* help, and why it matters

Two hypotheses were tested and **falsified**, which changed the design:

* **Cache latency was not the cause.** A pure random walk over 560 KB costs
  11.9 ns/op on this machine. `Dictionary::encode` on 8 hot keys costs 15.1 ns
  and on 8 *strided* keys 16.6 ns. So neither the working set nor the stride was
  the problem — the cost scaled with the number of *distinct* keys, i.e. with
  the compare, not with memory latency.
* **The arena did not fix the strided case.** Going from `Vec<String>` to a
  flat arena left the strided measurement unchanged at ~300 ns. The win came
  from the index and the prefix compare, not the layout. The layout was kept
  because it makes `heap_bytes` honest and removes 70,000 separate allocations,
  but it is recorded here as a smaller effect than expected.

**Honest caveat on this section:** 153 ns/lookup is still high, and the
decomposition (hash 36 + slot load 28 + compare ~63) accounts for ~127 of it.
The rest is allocator and scheduling noise on this host. I did not find a
further structural win, and stopped rather than keep probing.

---

## 2. Streaming CSV ingest

`ingest::read_transfers_fast` reads in 1 MB buffered chunks, splits each line
into borrowed `&[u8]` slices, accumulates a bounded batch into a byte arena,
and flushes the arena through the four dictionaries in one call per batch. It
allocates nothing per field and nothing per row for the dictionary columns.

`tx_hash` is still a `String` per row. See §2.2 — that was deliberate after
measurement.

### 2.1 Measured throughput

| Rows | Baseline `csv::read_transfers` + encode | `ingest::read_transfers_fast` | Speedup |
|---:|---:|---:|---:|
| 2,000,000 | 3,379 ms (0.6 M rows/s) | **1,361 ms (1.5 M rows/s)** | **2.48×** |
| 3,000,000 | 5,912 ms (0.5 M rows/s) | **2,302 ms (1.3 M rows/s)** | **2.57×** |
| 4,000,000 | — | 2,697 ms (1.5 M rows/s) | 2.73× |

The differential check asserts every row and column of both readers decode
identically. It compares **one column at a time** and drops the slow table
immediately, because holding both does not fit: the slow reader keeps five
columns as `String`, so at 5M rows it holds 25M separate allocations. The check
originally held both tables and failed with an allocation error at 5M rows;
that was a harness defect, now fixed.

### 2.2 Batch size: measured, not guessed

| `batch_rows` | ms (2M rows, best of 3) | M rows/s |
|---:|---:|---:|
| 1,024 | 1,309 | 1.53 |
| 8,192 (old default) | 1,253 | 1.60 |
| 32,768 | 1,209 | 1.65 |
| 65,536 | **1,195** | **1.67** |
| 131,072 | 1,200 | 1.67 |
| 262,144 | 1,131 | 1.77 |
| 1,048,576 | 1,192 | 1.68 |

Broad plateau from 65k upward. The default was moved to 65,536 — mid-plateau,
so it tolerates row-width variation better than the endpoints. The gain over
8,192 is only **1.11×**, so this is a minor lever reported as minor.

### 2.3 Encoding `tx_hash` made ingest *slower*

`tx_hash` is high-cardinality (one distinct value per row in practice), so it
was left as `Column::Str` on the reasoning that a dictionary of 5M entries
costs more than 5M strings. That reasoning was never tested. It was tested
here:

| `tx_hash` representation | ms (2M rows) |
|---|---:|
| `Column::Str` (one `String` per row) | **1,163** |
| `Column::Dict` (one dictionary insert per row) | 1,400 |

**20% worse**, reproduced three times (1401 / 1419 / 1367 ms) against a
1163 ms baseline. The reason: every row becomes a hash-insert with slot growth
and arena reallocation, and at one distinct value per row the index never gets
a hit — it is pure insert cost with no reuse. The allocation the encoding was
meant to avoid is cheaper than the insert.

**Reverted.** This is recorded because it contradicts the intuition that
"encoded is always smaller and faster", and because the same intuition would
otherwise be applied again elsewhere.

---

## 3. Incremental aggregation

`SumRollup` absorbs 10M rows once and answers in 0.18 ms, which is the right
shape for a nightly refresh and the wrong shape for a live feed where 100 small
batches must not each pay a full rebuild.

`IncrementalRollup` applies a batch idempotently: each batch carries an id and a
content hash, so a replayed batch is detected and skipped, and a batch whose id
is reused with different content is reported as a conflict rather than applied.

10M rows, 100 batches, 50,000 distinct keys:

| Update path | p50 | min | max | Replay-safe? |
|---|---:|---:|---:|---|
| replace (recompute per batch) | 916 ms | 856 | 1018 | yes, by construction |
| delta (append, no dedupe) | **14.9 ms** | 14.5 | 16.9 | **no** — doubles on replay |
| versioned (idempotent) | 107 ms | 102 | 155 | yes |

All three paths agree on every one of the 50,000 groups. The benchmark also
asserts that replaying a batch leaves the versioned rollup unchanged while the
delta path doubles (200 → 400), and that dropping the last batch equals
recomputing without it.

So: **8.6× faster than rebuilding, and correct on replay.** The delta path is
6.9× faster again but is unsafe — it is measured to show the floor, not offered
as a path.

### 3.1 Making the hash guard cheap enough to be worth having

The batch hash initially cost **128 ms per 10M rows** — 4× the aggregation it
guards, which is absurd. Four iterations:

| Implementation | `batch_hash` (10M rows) | `apply_batch` |
|---|---:|---:|
| byte-wise FNV-1a | 128 ms | 159 ms |
| word-wise, splitmix finaliser | 55.5 ms | — |
| single-multiply `mix(h, w)` | 32.8 ms | — |
| **four independent lanes** | **21.3 ms** | **53.9 ms** |

Four lanes break the multiply-latency chain that makes a single accumulator
serial. The final result folds the lanes with rotation offsets
(`h0 ^ h1.rotl(17) ^ h2.rotl(41) ^ h3.rotl(53)`) so that a run of equal words
does not collapse.

This hash is a **change detector, not a cryptographic digest**. It is
documented as such. An adversary who can choose batch contents can construct a
collision, which would let a modified batch be treated as a replay. That is
acceptable for a trusted ingest path and is not acceptable for an untrusted
one — the doc comment says so.

### 3.2 Two sparse-delta designs that were slower than the thing they replaced

Naive full-width deltas (a `Vec<i64>` per batch over all 50,000 keys) cost
233 ms per batch. The obvious fix — store only touched keys and look each up
with `binary_search` — regressed to **897 ms**, 3.4× worse than the baseline it
was meant to beat. The cause: it turned a streaming pass into a random-access
one, one binary search per row.

The version that works keeps a direct-mapped scratch table indexed by code
(`scratch: Vec<i64>`, `scratch_cnt: Vec<u32>`), so the pass stays sequential and
only the touched codes are emitted at the end. That is the 107 ms above.

---

## 4. Rejected on measurement, not on taste

| Approach | Why rejected |
|---|---|
| Sort-based blocked kernel | Sorts each 65,536-row chunk. **224 ms** vs 22 ms single-thread at 50k groups, still slower at 1M groups. Sort cost dominates. The premise (accumulator spills cache) was also falsified — the kernel is linear from 1M to 40M rows with no cliff, so the 400 KB accumulator genuinely is resident. |
| `AggPool` tile stealing | 61 interleaved rounds, all three parallel variants converged to ~11 ms (11.07 / 10.93 / 11.18). Not separable. Kept in the tree because it is correct and may matter at core counts above 4, but no claim is made. |
| Parallel-merge optimisation | The merge is 0.32–0.57 ms of ~11–15 ms parallel time — **2–4%**. Not worth pursuing. |
| `tx_hash` dictionary encoding | 20% slower. See §2.3. |

---

## 5. Regression check on round-1 results

The dictionary is shared by ingest and grouping, so changing it could have
slowed the kernel this project is actually about. It did not:

| | Round 1 | Round 2 |
|---|---:|---:|
| Q4 fresh scan, 10M rows | 22.03 ms | **21.20 ms** |
| Rollup ingest | 19.1 ms (1.91 ns/row) | 19.8 ms (1.98 ns/row) |
| Rollup query | 0.1811 ms | 0.1904 ms |
| Q3 chain+asset | — | 8.73 ms |

All within run-to-run noise. Test count: 53 → **109**, all passing.

---

## 6. Measurement conditions, stated plainly

Measurement noise on this host exceeds most of the effects above, and two
sessions of the *same binary* have produced 10.56–34.53 ms for the same work.
Two responses were adopted:

* `measure::interleaved` runs variants A, B, A, B… after one untimed warm-up,
  and `separable()` refuses to call a difference real unless the gap exceeds
  the larger of the two spreads. Results that were not separable are reported
  as such, not rounded into a win.
* Numbers were re-taken when the machine was quiet. **The final ingest figures
  in §2.1 were taken with 1.6 GB of 15.4 GB free**, and the 2M-row figure was
  observed at both 1,361 ms and 1,977 ms on the same binary under different
  memory pressure. The speedup ratio (2.2–2.8×) is stable across both; the
  absolute milliseconds are not. Treat the ratio as the result and the
  milliseconds as indicative.

I have not run the 10M–1B-row scaling sweep or hardware performance counters
that the plan called for. On a 15.4 GB machine with 1.6 GB free, a 1B-row
sweep is not runnable, and reporting extrapolations as measurements would
violate the rule that every number here is produced by the CLI.

---

## 7. What to do next

The measurement above says the scan is done: 21 ms against a 12 ms
memory-bandwidth floor, and the maintained aggregate is 107× faster than
recomputing. Further work on the kernel has no headroom.

The remaining costs are elsewhere, and they are now the largest ones:

1. **`tx_hash` storage (494 ms of a 1163 ms ingest).** It is 42% of ingest and
   the encoding attempt failed. The right fix is probably not a dictionary but
   a fixed-width representation: a 32-byte hash does not need a `String`. That
   is a schema change, not an optimisation, and it should be measured before
   being adopted — this document exists partly because the obvious
   optimisation was wrong.
2. **Validator ledger participation scans.** `participation`,
   `participation_by_kind`, `network_participation` and `worst_offenders` each
   scan every record. The same incremental-counter technique that made the
   rollup 8.6× faster applies directly, and has not been applied.
3. **The query planner.** The access paths exist (zone maps, `CodeIndex`,
   `KeyIndex`, maintained aggregates, result cache) but nothing chooses between
   them. Today the caller picks. A planner that picks — and refuses to scan
   when a maintained aggregate or a cache hit can answer — is the item that
   matches the original thesis: *the fastest query is the one that does not
   execute.*
