# Gap analysis — what FurlDB is still missing

Written after the round-3 correctness work (checked aggregation, branch-aware
duty identity, exclusive bitmap states, protocol corrections). This is a survey
of what the codebase does **not** do, ordered by whether the absence is a
correctness defect or a missing feature.

Every claim below was checked against the local source or an authoritative
external document. Numbers were computed, not estimated.

---

## 1. The i64 money problem — a correctness defect, not a feature gap

**Severity: highest. This one is a live bug, not a roadmap item.**

`Amount` stores `i64` minor units (`src/asset.rs:108`). The accumulator in
`agg.rs`, `rollup.rs`, `zone.rs` and `incremental.rs` is `Vec<i64>`. For
6-decimal stablecoins that is fine. For 18-decimal assets it is not.

Computed:

| Quantity | Value in minor units | Fits `i64`? |
|---|---:|---|
| `i64::MAX` | 9,223,372,036,854,775,807 | — |
| Largest representable ETH amount | **9.2234 ETH** | — |
| 10 ETH in wei | 10,000,000,000,000,000,000 | **no** |
| ETH total supply (~120M) in wei | 120,000,000,000,000,000,000,000,000 | **no, by 1.3×10¹⁰** |
| USDC total supply (~35B) in minor units | 35,000,000,000,000,000 | yes |
| BTC total supply (21M) in satoshi | 2,100,000,000,000,000 | yes |
| SOL total supply (~600M) in lamports | 600,000,000,000,000,000 | yes (0.065× headroom) |

Consequences visible in the current API:

* `Amount::from_whole(10, Asset::Eth)` returns `None`. Ten ETH is not
  representable. This is not a hypothetical: it is the second most common
  amount a payments dashboard would ask about.
* `SUM(value)` over ETH transfers exceeds `i64` after ~9.22 ETH of volume. One
  day of Ethereum mainnet volume is orders of magnitude past that. The checked
  arithmetic added in round 3 now *reports* this instead of wrapping — which is
  correct, but it means the ETH path fails rather than answers.
* ERC-20 mandates `uint256` for `value`, `balanceOf` and `totalSupply`
  ([EIP-20](https://eips.ethereum.org/EIPS/eip-20)). A token with 18 decimals
  and a large supply cannot be held in `i64` at all. This is not an edge case
  the standard permits; it is the standard's declared range.

**What "checked arithmetic" actually bought.** Round 3 replaced
`wrapping_add` with `checked_add` throughout. That converts silent corruption
into a loud error. It does **not** make the engine able to hold the values. The
honest summary is: *we now fail correctly on ETH, where before we lied*. The
next step is to not fail.

### Options, with the trade-off stated

| Approach | Holds ETH supply? | Cost | Verdict |
|---|---|---|---|
| `i128` accumulator | yes (1.7×10²⁰ ETH headroom) | 2× accumulator bytes; 16 MB for 1M groups vs 8 MB | **Recommended.** Fits L2 for realistic cardinality. |
| `u256` | yes, by design | no `std` type; needs a limb implementation or a dependency | Only if on-chain uint256 parity is required. |
| Per-asset scaling to a common 6-decimal unit | no, lossy | loses wei precision below 10¹² | Rejected: a rounding decision disguised as a type. |
| Keep `i64`, document the limit | no | zero | Rejected for ETH; acceptable for USDC/USDT/BTC/SOL only. |

The measurement that matters before choosing: does a `Vec<i128>` accumulator
stay cache-resident at the real group cardinality? At 50,000 groups it is
800 KB (vs 400 KB) — still L2-sized on the reference machine. At 1M groups it
is 16 MB, which is L3. That should be measured, not assumed, before adoption.

---

## 2. No storage format — everything is memory-only

`persist.rs` persists **dictionaries only** (`DictFile`: magic, count, hashes,
lengths, concatenated bytes). There is no persisted column store. `Column` is
in-memory. Restarting means re-reading CSV or regenerating synthetic data.

The module doc is explicit that the persistent dictionary exists because codes
are assigned in first-seen order and would otherwise differ across restarts —
which is the right diagnosis, but it only fixes the *dictionary*, not the
*data*.

What is missing, in dependency order:

1. **A column file format.** The cheapest correct version is one file per
   column per segment: header, code array, optional null bitmap, optional zone
   map. This is ~200 lines and makes the zone maps durable, which they
   currently are not.
2. **Segment metadata.** Row count, height range, code cardinality, min/max.
   Without this, a restart has to scan every segment to learn what it holds.
3. **A manifest.** Which segments are live, in what order, and what the
   dictionary generation is. A manifest is also the natural place to record a
   checksum per segment.

### Parquet: yes, but as an import/export boundary, not the native format

Parquet is the right answer for *interoperability* — FurlPay's other tools speak
it, and it removes CSV from the critical path. It is the wrong answer for the
native format, for a specific reason: Parquet's dictionary encoding is
**per column chunk**, not per file
([Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/)).
Codes are therefore not comparable across row groups, which breaks the single
global code space that makes `sums[code] += value` work. FurlDB's core trick
depends on one dictionary for the whole column.

So the honest plan is:

* **Native format**: global dictionary + dense `u32` codes, as today, written
  to a simple segment file.
* **Parquet**: an adapter for ingest and export. When reading, re-encode the
  chunk-local dictionary into the global one. When writing, emit one row group
  (or accept the re-encode cost).

Also note Parquet's RLE/bit-packing hybrid (LSB-first, varint headers) is a
genuinely better code representation than a flat `u32` array at low
cardinality — worth adopting for the *storage* layer even if the in-memory
form stays `u32`.

---

## 3. No crash recovery and no concurrency control

`SumRollup`, `IncrementalTopK`, `DutyLedger` and `ResultCache` are all `&mut
self` single-writer structures with no locking. That is a legitimate design for
a kernel, and the README says so. But three specific consequences are not
documented and should be:

* **`try_append` leaves the rollup partially updated on error.** Documented in
  the code now, but the only recovery path is `try_recompute_bucket`, which is
  `O(window)`. A caller with no copy of the source window cannot recover. Either
  the API must require a source handle for recovery, or batches must be
  validated before mutation (doubling the work).
* **No snapshot/restore of a live aggregate.** The maintained aggregate is the
  product's whole value proposition, and it cannot be checkpointed. A restart
  costs a full re-ingest (19 ms at 10M rows, but seconds at billions).
* **No reader isolation.** A dashboard reading `top_k` while ingest runs needs
  either a lock (blocks ingest) or a snapshot (costs a copy). Neither exists.

---

## 4. Query layer is hand-wired, not planned

There is no planner. Every query shape is a direct Rust call:
`group_sum_single`, `group_sum_where`, `top_k_by_sum`, `SumRollup::top_k`. The
engine cannot decide *by itself* that a predicate is selective enough to prune,
or that a rollup exists that answers the question without scanning.

The measured facts that a planner would exploit are already in the codebase:

* Zone-map pruning is 4.99× at 1% selectivity but **negative** on a random
  column (`zone.rs` tests assert both).
* Adaptive threading picked 4, not 8, and 8 was 1.7–2× worse.
* The rollup answers the same question 85–120× faster than a scan.

A minimal planner is not a SQL parser. It is a function that takes
`(group_key, aggregate, predicate, limit)` and returns an enum of execution
strategies, choosing by selectivity estimate. That is maybe 300 lines and it is
the difference between a kernel and an engine.

---

## 5. Participation is a duty count, not a stake weight — a metric defect

**Severity: high. The number is arithmetically correct and semantically wrong.**

`Participation::rate()` is `performed / (performed + missed)` over *duties*
(`validator.rs:199`). Every validator contributes equally to that ratio. That is
not Ethereum's participation metric.

Since EIP-7251 (Electra), `MAX_EFFECTIVE_BALANCE_ELECTRA` is **2048 ETH** and
`MIN_ACTIVATION_BALANCE` is **32 ETH**, so effective balances span a **64×
range**. The consensus spec weights proposer selection, sync-committee selection
and the aggregator VRF lottery by effective balance. Duty-count weighting is
therefore off by up to 64× per validator.

The practical failure: an operator that consolidates 64× 32 ETH validators into
one 2048 ETH validator reports **1 missed duty instead of 64**. A dashboard
built on this metric understates large-operator downtime by two orders of
magnitude, and large operators are exactly the ones worth watching.

Verified against [EIP-7251](https://eips.ethereum.org/EIPS/eip-7251), which
states proposer and sync-committee selection "is already weighted by the ratio
of their effective balance to `MAX_EFFECTIVE_BALANCE`" and that the aggregator
lottery is changed "to consider weight, so the probability of having at least
one honest aggregator is not worse".

**Fix.** Accumulate `effective_balance` alongside the duty counters, and expose
a separate `stake_weighted_rate()`. Keep the duty-count rate — it is a legitimate
different question ("did this validator show up?") — but the two must not share
a name, for the same reason `stablecoin_usd` should not share a name with a
market valuation. Note that the denominator also needs the active-set rule:
exited and slashed-but-not-exited validators are excluded from the protocol's
denominator, and FurlDB currently has no concept of validator exit.

---

## 6. Ingestion has no operational state

`ingest.rs` reads bytes and encodes them. It has no notion of *where it is*.
Verified absent by search: no cursor, no checkpoint, no gap detection, no
backfill, no source watermark. (The only `cursor` in the tree is a byte offset
inside `persist.rs`'s parse loop.)

What a production feed needs, none of which exists:

* **A durable source cursor** — last block/slot ingested, so a restart resumes
  rather than re-reads.
* **Gap detection** — a missing height range must be an error, not a silent
  skip. A gap in a duty feed looks exactly like a validator that missed nothing.
* **Backfill** — the ability to re-ingest a range without double-counting, which
  `DutyLedger`'s dedup makes possible but no caller can drive.
* **Retry and backpressure** — an RPC source fails; nothing here handles it.
* **Reconciliation** — comparing local counts against the source node, which is
  the only way to detect a silent gap.

This is the difference between "can parse a feed" and "can be trusted to have
parsed all of it". The second is the one that matters for a payments system.

---

## 7. Approximate aggregation is absent — correctly labelled, but absent

The README refuses to ship sketches because "a sketch result rendered as an
exact count is a lie with a decimal point." That is the right position. But the
practical consequence is that `COUNT(DISTINCT ...)` at high cardinality has no
answer at all: `distinct_keys()` is `O(distinct)` over the counter array, which
is fine at 50,000 and 4 MB at 1M, but unbounded.

What is missing is a **separately typed** result: `Approx<T>` with an error
bound attached, so the type system enforces the label. The sketch itself
(HyperLogLog for distinct, t-digest for quantiles) is standard; the design work
is entirely in making the inexactness non-optional at the type level.

---

## 8. Ingestion adapters: CSV only

`csv.rs` and `ingest.rs` both read CSV. There is no RPC, no websocket, no
block-decoder, no `eth_getLogs` client, no reorg-aware head follower. The
`DutyLedger` models reorgs *given* a reorg signal; nothing produces that signal.

This is the largest gap between "kernel with a benchmark" and "the thing behind
the dashboard". It is also the gap where the project's own honesty matters
most: the benchmark generates synthetic transfers with the same distribution as
the real table, which is a fair way to measure a kernel and is **not** evidence
that the kernel ingests a live chain. The 3.87 M duties/s figure is a kernel
number.

---

## 9. Smaller items, each independently verifiable

| Item | Where | Why it matters |
|---|---|---|
| `Dictionary::encode` casts `len` to `u32` | `column.rs:208` | A dictionary with >2³² entries silently truncates the code. Unreachable today; a guard is one line. |
| **Dictionary arena offset is `u32`** | `column.rs:224` | `push_value` stores `self.arena.len() as u32`. At 4 GB of concatenated values the offset wraps and every later lookup reads the **wrong bytes silently** — no panic, no error, just wrong strings. This is the more dangerous of the two casts and I had not listed it initially. 4 GB of addresses is ~100M distinct values, which is not an absurd number for a multi-chain deployment. |
| Zone-map provenance is unprotected | `zone.rs:49` | `build(values, block_rows)` takes no column identity, so a map built from column A can be passed with column B; nothing checks. `build` should stamp a column identity. |
| `Asset::Usdc` is not chain-specific | `asset.rs:30` | USDC on Ethereum (6 dec) and on other chains differ in contract address; a total across them is not a total of one token. |
| `stablecoin_usd()` is peg-parity, not price | `asset.rs:242` | Returns `Amount` labelled USDC. A depeg makes it wrong. It should be named `stablecoin_parity()` or carry a provenance field. |
| No `MIN`/`MAX` rollup | `rollup.rs` | `SumRollup` handles SUM and COUNT only, though the module doc lists MIN/MAX as valid. |
| No null handling in aggregation | `agg.rs` | Every row contributes. SQL `SUM` skips NULL; there is no way to express that. |
| `top_k_by_sum` allocates a `Vec` per call | `agg.rs:443` | `O(distinct)` allocation per query; `IncrementalTopK` exists but is not wired into `SumRollup`. |

### Benchmark coverage is narrow, and the gap is measurable

Every published figure comes from **one** cardinality (50,000), **one**
distribution (uniform), **one** cache state (warm), and **one** machine. The
suite has no cold-cache run, no p99, no RSS-per-query, and no concurrent
read-plus-ingest case. `bench-kernel` accepts `--cards` and is the only
command that varies cardinality at all.

What is missing, in the order it would change a decision:

1. **Cardinality sweep** — 1K, 50K, 1M, 10M. The design's central claim is that
   the accumulator stays cache-resident; that claim has only been tested at one
   point. This is the single most valuable missing measurement.
2. **Skew** — Zipfian and heavy-hitter, because a 50%-identical-key feed is
   where a single accumulator slot serialises and the current design degrades
   for a reason nobody has measured.
3. **Cold cache** — the first pass pays disk reads and no published number
   includes them.
4. **Row count beyond 10M** — 50M and 100M, to test whether the 2.2 ns/row is
   linear or whether a cache cliff exists above the tested range.
5. **Concurrent read + ingest** — the actual dashboard scenario, currently
   untested because there is no locking story at all.

The `5.99 M duties/s` figure has the same shape of problem: 200 validators, one
slot count, synthetic duties. It is a kernel number and is labelled as one.

---

## 10. What is genuinely done well, so it does not get re-litigated

Recording this because a gap analysis that only lists gaps misrepresents the
project.

* Dictionary encoding, SoA layout, and thread-local partials are implemented
  and measured, not assumed.
* The negative results are documented (`blocked.rs` is 10× slower and is kept
  as a documented negative; 8 threads is worse than 4 and the rule was
  rewritten).
* Differential oracles exist for the scan kernel, the CSV readers, the zone
  pruning, the validator counters and the bitmaps.
* Round 3 fixed the release-mode UB, made every accumulator checked, and fixed
  the reorg false-duplicate. 152 tests pass.
* Protocol claims were corrected against primary sources: Avalanche is Snow\*,
  Base/Arbitrum are optimistic rollups, Solana slots are 200 ms.

---

## Recommended order

Correctness before features, measurement before adoption.

1. **`i128` accumulator** — decide by measuring cache residency at the real
   cardinality. This is the only item on the list that fixes a live wrong
   answer.
2. **Stake-weighted participation** — add `effective_balance` to the counters and
   a separate `stake_weighted_rate()`. The current metric is off by up to 64×
   per validator and is already being displayed.
3. **Column persistence + manifest** — makes zone maps durable and makes a
   restart cheap.
4. **Ingestion cursor, gap detection and backfill** — without these the engine
   cannot distinguish "no duties" from "no data", which is the one distinction a
   payments system cannot get wrong.
5. **Snapshot/restore of the maintained aggregate** — the rollup is the
   product; it should survive a process.
6. **Query strategy selector** — 300 lines that let the engine pick prune vs
   scan vs rollup from a selectivity estimate.
7. **Parquet import/export** — re-encoding chunk dictionaries into the global
   one; keeps CSV off the critical path.
8. **`Approx<T>`** — only once the label is enforced by the type.
9. **Live ingestion adapters** — the largest gap, and the one that needs a
   separate design document, not a patch.

Items 1–4 are weeks. Items 5–8 are months. Item 9 is a different project that
happens to share a library.

---

## Appendix: claims from the external blueprint that are already false

Recorded because a future reader will otherwise re-propose them. Each was
checked against the local source.

| Blueprint claim | Local reality |
|---|---|
| "Convert AoS to SoA" | Already SoA. `Table` holds `Vec<u32>` codes and `Vec<i64>` values. |
| "Add dictionary encoding" | Already done; it was the round-2 optimisation target. |
| "Q4 reads 96 bytes/row, so 89 GiB at 1B rows" | Q4 reads **12 bytes/row** (4-byte code + 8-byte value). 1B rows is ~12 GB for the scan columns. The 96-byte figure is an AoS strawman. |
| "Introduce adaptive ticketing + radix partitioning" | Radix partitioning was measured and rejected: the accumulator is 400 KB and L2-resident, so there is no cache problem to fix. `docs/OPTIMIZATION_RESULTS.md` records it. |
| "Add AVX-512 kernels" | Not measured as a bottleneck. The kernel is bandwidth-bound at 1.4–1.7 ns/row; `checked_add` is free. Rust 1.89 stabilising the intrinsics does not establish a win. |
| "Use `select_unpredictable`" | It is a compiler hint. The Rust docs warn it can *reduce* performance when branches are predictable, and a code filter has predictable branches. |
| "Copy DuckDB's 2048-row vector size" | DuckDB's default is not evidence for this workload. It is a parameter to measure, not to copy. |
| "Run `furldb_bench` / `furldb_soak`" | Neither target exists. The actual commands are `version`, `bench`, `bench-index`, `verify`, `chains`, `validator-bench`, `bench-next`, `bench-kernel`, `bench-ingest`, `bench-rollup` (from `furldb --help`). |
| "5.99 M duties/s ⇒ an Ethereum epoch ingests in 175 ms" | Arithmetically true, evidentially empty. It is a kernel measurement over a synthetic 200-validator feed, not a live ingest. Stated as such in the whitepaper. |

Two claims in the blueprint are **correct and were adopted**: that `i64` cannot
hold EVM quantities (§1), and that Solana's 432,000 slots/day corresponds to
200 ms, not 400 ms (fixed in `chain.rs`).

