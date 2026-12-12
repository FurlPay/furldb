# Optimisation round 3 — correctness, not speed

Rounds 1 and 2 made the kernel faster. Round 3 made it **not wrong**, and in one
case made it slower on purpose. This document records what changed, what it
cost, and what was rejected.

The trigger was an external source audit. Every finding below was verified
against the local source before anything was changed; all of them turned out to
be real, and two additional defects were found while fixing them.

---

## 1. Release-mode UB in the aggregation boundary

**Defect.** `group_sum_single` validated codes with `debug_assert!` and then
indexed with `get_unchecked`. In a release build the assertion compiles out, so
a caller passing `code >= n_codes` got undefined behaviour out of a `pub safe
fn`. The padded variant had the same bug.

**Fix.** Validation moved into an `O(rows)` pre-scan that runs in every profile
and takes the maximum code. The `unsafe` block stays, but now rests on a real
invariant.

**A second bug the audit missed.** The padded path built `&mut [i64]` over a
`Vec<u64>` allocation with `from_raw_parts_mut`, creating two aliasing `&mut`
views of one allocation. Replaced with two separate `Vec`s separated by a
padding gap, which is what the measurement was trying to express.

**Cost.** The pre-scan is a second streaming read of 4 bytes/row. Measured at
under 1% of the loop it protects.

**API.** `try_group_sum_single` / `try_group_sum_parallel` /
`group_sum_padded` return `Result<_, AggError>`; panicking wrappers are kept for
internal callers whose columns come from a `Dictionary` and cannot violate the
invariant.

---

## 2. Financial accumulation was still wrapping — in three places, not one

**Defect.** `agg.rs` had checked arithmetic at the merge boundary but the scan
loop itself used `wrapping_add`. `rollup.rs` and `zone.rs` used `wrapping_add`
throughout. A group total exceeding `i64` came back as a negative number that
still looked like a total.

**Fix.** `checked_add` in every accumulator, with a typed error carrying the
offending code:

* `AggError::Overflow { code }` in `agg.rs` and `zone.rs`
* `RollupError::Overflow { key, code }` in `rollup.rs`
* `try_*` / panicking-wrapper pairs at every public entry point

**Measured cost.** Isolated probe, 10M rows, 50,000 groups, 5 rounds:

```
wrapping   13.66 – 17.44 ms   (1.366 – 1.744 ns/row)
checked    13.23 – 22.38 ms   (1.323 – 2.238 ns/row)
```

Median is within noise. `checked_add` on x86-64 is a `jo` branch that is never
taken, so it is effectively free here. An earlier measurement of "6%" was a
single sample and did not survive repetition — recorded here because the 6%
figure was quoted before it was checked.

**A design flaw found by the new tests.** `try_group_sum_parallel` spawned
workers with `.expect("validated above")`, reasoning that validation happened up
front. But overflow is discovered *during* accumulation, so a worker panicked
instead of returning `Err`. Workers now return `Result` and the parent
propagates.

**Also found:** `try_recompute_bucket` on a dictionary with 0 entries returned
`Ok` for an empty input rather than reporting the missing dictionary. Fixed.

---

## 3. Reorg replay rejected valid replacement duties

**Defect.** `DutyLedger` keyed duties on a caller-supplied `u64`. After a reorg
orphaned a duty, its key stayed in `seen`, so a duty on the replacement branch
at the same height was rejected as `Duplicate` — exactly the duties a reorg is
supposed to allow.

**Fix.** `DutyId { chain, validator, kind, height, epoch, branch }` replaces the
bare hash. `branch: 0` means canonical. Orphaning now **removes** the key from
`seen`, which is what admits the replacement branch.

**Performance, and two rejected designs.** The first fix added a height index to
find the reorg tail. Ingest regressed from 212–288 ns/duty to 918 ns/duty.
Measured per operation:

| Design | Cost | Verdict |
|---|---:|---|
| `BTreeMap<height, Vec<idx>>` | 87 ns/op | rejected — 45% of ingest |
| flat `Vec<Vec<usize>>` | 84 ns/op | rejected — same |
| sorted-append invariant + `partition_point` | ~0 ns/op, 0.003 ms per reorg | **adopted** |

Records arrive in non-decreasing height order, so the reorg tail is a
`partition_point`. A `sorted: bool` flag falls back to a filtered scan if a feed
arrives out of order, exposed via `is_height_sorted()`.

**Final:** 261–301 ns/duty, parity with the original 212–288. Reorg 56–62 ms
after replacing the full `refresh_finality()` rebuild with an incremental
`redemote_survivors()`.

**The query that was the point.** `participation()` scanned all 4M records.
Now it is O(1):

| Operation | Before | After |
|---|---:|---:|
| `participation()` | 5,136,629 ns | **1.5 ns** |
| `network_participation()` | full scan | 39.5 ns |
| `register()` | linear search | O(1) via `validator_index` |

That is a 3.4-million-fold improvement on a 4M-record ledger, because the query
stopped scanning.

---

## 4. Bitmap states were not exclusive

**Defect.** `ParticipationBitmaps::record()` set the new state but never cleared
the old, so one duty could be in `performed` *and* `orphaned`.

**Fix.** `record()` and `record_miss()` clear the other three bitmaps first.
Added `state_of(validator, slot)` and `observed()`, and asserted
`observed() == distinct (validator, slot) pairs` under arbitrary transitions.

---

## 5. Protocol corrections

Checked against primary sources rather than assumed:

| Claim | Correction |
|---|---|
| Base, Arbitrum are `AttestationPos` | `OptimisticRollup`; a sequencer is not a PoS validator set |
| Avalanche is `BftCommittee` | `AvalancheSnow` — Snow\* is repeated random subsampling, not CometBFT prevote/precommit |
| Solana: 432,000 slots/day at 400 ms | 432,000 is the **200 ms** figure. 400 ms would be 216,000. The comment was stale; the number was right. |
| `is_canonical()` | was true for both `Confirmed` and `Finalized`; finality is now a ladder |

`Chain::has_pos_validators()` now returns `false` for `OptimisticRollup` as well
as for `Bitcoin`.

---

## 6. The `u32` arena offset — found while auditing, not fixed

`Dictionary::push_value` stores `self.arena.len() as u32`. Past 4 GiB of
concatenated values the offsets wrap, and `bytes_of` returns a **valid but
wrong** slice: no panic, no error, just the wrong string.

```
4 GiB of 42-byte addresses  = 102,261,126 distinct values
4 GiB of 66-byte tx hashes  =  65,075,262 distinct values
```

Demonstrated by a unit test that constructs the wrapped state directly
(`arena_offset_truncation_is_the_documented_failure_mode`): `get(0)` returns
`"xxxxxxxx"` instead of the real value.

Not fixed, because the fix changes the on-disk dictionary format and that is a
separate decision. Recorded in `docs/GAP_ANALYSIS.md` as the highest-priority
latent bug after the `i64` money limit.

---

## 7. The `i64` money limit — the real finding

Checked arithmetic made the engine **fail loudly** on ETH instead of lying.
That is an improvement and it is not a solution.

| Quantity | Minor units | Fits `i64`? |
|---|---:|---|
| Largest representable ETH amount | 9.2234 ETH | — |
| 10 ETH | 10,000,000,000,000,000,000 | no |
| ETH total supply (~120M) | 1.2 × 10²⁶ | no, by 1.3 × 10¹⁰ |

`Amount::from_whole(10, Asset::Eth)` returns `None` today. ERC-20 mandates
`uint256` for `value`, `balanceOf` and `totalSupply`, so this is the standard's
declared range, not an edge case.

`i128` has 1.7 × 10²⁰ ETH of headroom. The open question is cache residency:
`Vec<i128>` at 50,000 groups is 800 KB (still L2), at 1M groups it is 16 MB
(L3). That must be measured before adoption. See `docs/GAP_ANALYSIS.md` §1.

---

## Benchmark status after round 3

Measured on a loaded machine (40% CPU, Chrome and the IDE running). **The
absolute numbers are not comparable to the published 22.03 ms figure**, which
was taken under lighter load — the same binary measured 23 ms then and 28–39 ms
now.

What is comparable is the A/B, taken back-to-back in one session:

| Variant | Q4 p50 |
|---|---:|
| accumulator `wrapping_add` | 33.99 – 39.44 ms |
| accumulator `checked_add` | 28.00 – 38.59 ms |

No regression attributable to the change. The variance is machine load, not
code.

Unaffected paths, which are stable across runs:

| Path | Value | Band |
|---|---:|---|
| Validator ingest | 258 ns/duty | 261–301 ns/duty (parity) |
| Reorg (20,000 duties) | 60.0 ms | 56–62 ms |
| Rollup ingest | 24.7–33.4 ms | — |
| Rollup query | 0.30–0.46 ms | — |
| Q1 point lookup | 22.2 ns | — |
| Q2 wallet history | 0.350 µs | — |
| `furldb verify` | all checks pass | — |

Tests: **154 passing**, up from 109. New differential oracles compare the
incremental counters and bitmaps against naive full scans, and the checked
accumulators against `i128` references.

---

## What was rejected in round 3

| Idea | Why not |
|---|---|
| `BTreeMap` height index | 87 ns/op, 45% of ingest. The sorted-append invariant costs nothing |
| Flat `Vec<Vec<usize>>` height index | 84 ns/op, same problem |
| Buffering a batch to validate before mutating | Doubles the work; documented the partial-update contract instead |
| Rolling back a failed append | Needs an undo log; `try_recompute_bucket` is the idempotent recovery path |
| `u32` → `u64` offsets in the dictionary | Changes the on-disk format; separate decision, recorded as a gap |
| `i128` accumulator | Not rejected — **deferred pending measurement** of cache residency |

---

## What round 3 does not establish

* That the engine holds real ETH volumes. It does not; it now reports the
  failure honestly.
* That any of this helps at 100M+ rows. Only 1M–10M was tested.
* That the dictionary is safe past 4 GiB of values. It is not.
* Anything about concurrent readers, crash recovery, or cold cache. None of
  those were exercised.
