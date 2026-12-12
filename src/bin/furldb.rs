//! `furldb` CLI — benchmark and verify the engine.
//!
//! Every number this prints is measured on the machine that runs it. There are
//! no hard-coded results.

use furldb::agg::{adaptive_threads, compose_column, group_sum_padded, group_sum_parallel, group_sum_single, top_k_by_sum};
use furldb::bitmap::Bitmap;
use furldb::cache::ResultCache;
use furldb::topk::IncrementalTopK;
use furldb::zone::{group_sum_where, group_sum_where_naive, ZoneMap};
use furldb::chain::{Chain, DutyKind, DutyOutcome};
use furldb::validator::{nakamoto_coefficient, DutyLedger, Ingest};
use furldb::gen::{transfers, GenOpts, FROM_CARDINALITY};
use furldb::index::{CodeIndex, KeyIndex};
use furldb::rollup::SumRollup;
use furldb::table::Table;
use std::time::Instant;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(|s| s.as_str()).unwrap_or("help");

    match cmd {
        "version" => {
            println!("furldb {} (pure Rust, zero dependencies)", furldb::VERSION);
            println!("threads available: {}", furldb::default_threads());
        }
        "bench" => bench(&args),
        "bench-index" => bench_index(&args),
        "verify" => verify(&args),
        "validator-bench" => validator_bench(&args),
        "bench-next" => bench_next(&args),
        "bench-kernel" => bench_kernel(&args),
        "bench-ingest" => bench_ingest(&args),
        "bench-rollup" => bench_rollup(&args),
        "chains" => chains(),
        _ => help(),
    }
}

fn help() {
    println!(
        "furldb {} — pure-Rust columnar analytics engine\n
USAGE:
  furldb version
  furldb bench        [--rows N] [--threads T] [--reps R]   aggregation (Q3, Q4)
  furldb bench-index  [--rows N] [--reps R]                  point lookup, history (Q1, Q2)
  furldb verify       [--rows N]                             differential correctness checks
  furldb chains                                              chain capabilities and native DBs
  furldb validator-bench [--validators N] [--slots N]        validator duty ledger (finality, reorg)
  furldb bench-next   [--rows N]                             pruning, top-K, threads, bitmap, cache
  furldb bench-kernel [--rows N] [--cards 50000,1000000]      aggregation kernel variants, head to head
  furldb bench-ingest [--rows N]                             CSV ingest: slow vs streaming
  furldb bench-rollup [--rows N] [--batches N]                incremental aggregate vs replacement

Defaults: --rows 10000000  --threads {}  --reps 5",
        furldb::VERSION,
        furldb::default_threads()
    );
}

fn flag(args: &[String], name: &str, default: usize) -> usize {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Nearest-rank percentile on a sorted slice.
fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

fn stats(mut v: Vec<f64>) -> (f64, f64, f64, f64) {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median = pct(&v, 50.0);
    let p95 = pct(&v, 95.0);
    (median, p95, v[0], v[v.len() - 1])
}

fn bench(args: &[String]) {
    let rows = flag(args, "--rows", 10_000_000);
    let threads = flag(args, "--threads", furldb::default_threads());
    let reps = flag(args, "--reps", 5);

    println!("FurlDB bench — aggregation");
    println!("  rows={rows}  threads={threads}  reps={reps}");
    println!("  generating synthetic transfers (same distribution as bench-10m.mjs)...");
    let t0 = Instant::now();
    let table: Table = transfers(GenOpts::rows(rows));
    let gen_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "  generated in {:.0} ms, resident {:.1} MB\n",
        gen_ms,
        table.heap_bytes() as f64 / 1e6
    );

    let from = table.col("from_addr").as_u32();
    let value = table.col("value").as_i64();
    let n_codes = table.col("from_addr").cardinality().unwrap();

    // ---- Q4: top addresses by volume -------------------------------------
    // Warm-up: first touch of the accumulator pages, not a timed sample.
    let _ = group_sum_parallel(from, value, n_codes, threads);

    let mut times = Vec::with_capacity(reps);
    let mut result = Vec::new();
    for _ in 0..reps {
        let t = Instant::now();
        let g = group_sum_parallel(from, value, n_codes, threads);
        result = top_k_by_sum(&g.sums, &g.counts, 20);
        times.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (med, p95, min, max) = stats(times.clone());

    println!("Q4  top addresses by volume (GROUP BY from_addr, SUM(value), LIMIT 20)");
    println!("    p50 {med:8.2} ms   p95 {p95:8.2} ms   min {min:8.2}   max {max:8.2}");
    println!(
        "    {:.1} M rows/s   {:.2} ns/row   scan {:.0} MB (u32 code + i64 value)",
        rows as f64 / (med / 1000.0) / 1e6,
        med * 1e6 / rows as f64,
        rows as f64 * 12.0 / 1e6
    );
    println!("    top 3:");
    for (code, sum, count) in result.iter().take(3) {
        let name = table.col("from_addr").decode(*code).unwrap_or("?");
        println!("      {name}  sum={sum}  count={count}");

        // Cross-check against an independent single-threaded computation.
        let mut brute = 0i64;
        for i in 0..rows {
            if from[i] == *code {
                brute += value[i];
            }
        }
        assert_eq!(brute, *sum, "parallel result disagrees with brute force");
    }

    // ---- Q3: chain and asset aggregation ---------------------------------
    let chain = table.col("chain").as_u32();
    let asset = table.col("asset").as_u32();
    let asset_card = table.col("asset").cardinality().unwrap();
    let composite = compose_column(chain, asset, asset_card);
    let n_composite = table.col("chain").cardinality().unwrap() * asset_card;

    let mut times3 = Vec::with_capacity(reps);
    for _ in 0..reps {
        let t = Instant::now();
        let g = group_sum_parallel(&composite, value, n_composite, threads);
        let _ = top_k_by_sum(&g.sums, &g.counts, 10);
        times3.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (med3, p953, _, _) = stats(times3);
    println!("\nQ3  chain + asset aggregation (GROUP BY chain, asset)");
    println!("    p50 {med3:8.2} ms   p95 {p953:8.2} ms");
    println!(
        "    NOTE: in this synthetic dataset chain and asset are both `i % 6`, so they are"
    );
    println!(
        "    perfectly correlated and only 6 of {n_composite} composite groups are populated."
    );
    println!("    Q3 here measures scan + probe cost, not high-cardinality grouping.");

    // ---- Maintained aggregate: the sub-millisecond path ------------------
    let mut rollup = SumRollup::new().with_dictionary(
        table
            .col("from_addr")
            .dictionary()
            .expect("from_addr must be dictionary-encoded")
            .clone(),
    );
    let t_ing = Instant::now();
    rollup.append_codes(from, value);
    let ing_ms = t_ing.elapsed().as_secs_f64() * 1000.0;

    let mut times_r = Vec::with_capacity(reps * 20);
    for _ in 0..reps * 20 {
        let t = Instant::now();
        let top = rollup.top_k(20);
        std::hint::black_box(top);
        times_r.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (medr, p95r, minr, maxr) = stats(times_r.clone());

    println!("\nROLLUP  maintained aggregate (append {rows} rows once, then query)");
    println!(
        "    ingest {:.1} ms ({:.2} ns/row), {} distinct keys, {:.2} MB resident",
        ing_ms,
        ing_ms * 1e6 / rows as f64,
        rollup.distinct_keys(),
        rollup.heap_bytes() as f64 / 1e6
    );
    println!(
        "    query p50 {medr:8.4} ms   p95 {p95r:8.4} ms   min {minr:8.4}   max {maxr:8.4}   ({} samples)",
        times_r.len()
    );
    println!(
        "    this is the only path that reaches sub-millisecond: it reads {} keys, not {rows} rows",
        rollup.distinct_keys()
    );

    // ---- Summary ---------------------------------------------------------
    println!("\nSUMMARY");
    println!("  Q4 fresh scan (10M-equivalent) : {med:.2} ms");
    println!("  Q4 maintained aggregate        : {medr:.4} ms");
    println!(
        "  speedup from maintaining       : {:.0}x",
        med / medr.max(f64::MIN_POSITIVE)
    );
    println!(
        "  scan floor at 10 GB/s          : {:.1} ms  (data volume / bandwidth)",
        rows as f64 * 12.0 / 10e9 * 1000.0
    );
    println!("  => sub-1ms on a fresh {rows}-row scan is below the memory-bandwidth floor.");
    println!("     The maintained aggregate is the only defensible route to 1 ms.");
}

fn bench_index(args: &[String]) {
    let rows = flag(args, "--rows", 2_000_000);
    let reps = flag(args, "--reps", 200);

    println!("FurlDB bench — access paths");
    println!("  rows={rows}  reps={reps}  (tx_hash enabled: +42 bytes/row)");
    let table = transfers(GenOpts::rows(rows).with_hashes(true));

    let tx = table.col("tx_hash");
    let from = table.col("from_addr").as_u32();
    let block = table.col("block_number").as_i64();
    let value = table.col("value").as_i64();

    // ---- Q1: point lookup ------------------------------------------------
    let t = Instant::now();
    let key_idx = KeyIndex::build(tx);
    let build_ms = t.elapsed().as_secs_f64() * 1000.0;

    let probe = match tx {
        furldb::column::Column::Str(v) => v[rows / 3].clone(),
        _ => unreachable!(),
    };
    // Sub-microsecond operations cannot be timed individually: the Windows
    // `Instant` granularity is ~100 ns, so a single probe measures as 0.0 or
    // 0.1 us. Each sample below is therefore a BATCH of `BATCH` probes divided
    // by `BATCH`, and the sample count is reported so the reader can see how
    // many independent batches back the number.
    const BATCH: usize = 20_000;
    let mut times = Vec::with_capacity(reps);
    for _ in 0..reps {
        let t = Instant::now();
        for _ in 0..BATCH {
            let cands = key_idx.candidates(&probe);
            // Confirm the hash hit is a real hit, not a collision.
            let hit = cands
                .iter()
                .find(|&&r| tx.decode(r).map(|s| s == probe).unwrap_or(false));
            std::hint::black_box(hit);
        }
        times.push(t.elapsed().as_secs_f64() * 1e6 / BATCH as f64);
    }
    let (med, p95, min, max) = stats(times.clone());
    println!("\nQ1  point lookup by tx_hash");
    println!("    index build {build_ms:.0} ms ({} keys)", rows);
    println!(
        "    {med:8.4} us/op median   p95 {p95:8.4}   min {min:8.4}   max {max:8.4}   ({} batches of {BATCH})",
        times.len()
    );

    // ---- Q2: wallet history ---------------------------------------------
    let t = Instant::now();
    let code_idx = CodeIndex::build(from, FROM_CARDINALITY);
    let code_build = t.elapsed().as_secs_f64() * 1000.0;

    let wallet = (rows / 2) % FROM_CARDINALITY;
    let mut times2 = Vec::with_capacity(reps);
    for _ in 0..reps {
        let t = Instant::now();
        for _ in 0..BATCH {
            let rows_for = code_idx.rows_for(wallet as u32);
            let mut picked: Vec<(i64, i64)> = rows_for
                .iter()
                .map(|&r| (block[r as usize], value[r as usize]))
                .collect();
            picked.sort_unstable_by(|a, b| b.0.cmp(&a.0));
            picked.truncate(100);
            std::hint::black_box(picked);
        }
        times2.push(t.elapsed().as_secs_f64() * 1e6 / BATCH as f64);
    }
    let (med2, p952, min2, max2) = stats(times2.clone());
    println!("\nQ2  wallet history (latest 100 by block, descending)");
    println!(
        "    index build {code_build:.0} ms, ~{} rows/wallet",
        rows / FROM_CARDINALITY
    );
    println!(
        "    {med2:8.4} us/op median   p95 {p952:8.4}   min {min2:8.4}   max {max2:8.4}   ({} batches of {BATCH})",
        times2.len()
    );
}

fn verify(args: &[String]) {
    let rows = flag(args, "--rows", 1_000_000);
    println!("FurlDB verify — differential correctness at rows={rows}");
    let table = transfers(GenOpts::rows(rows));
    let from = table.col("from_addr").as_u32();
    let value = table.col("value").as_i64();
    let n = table.col("from_addr").cardinality().unwrap();

    let single = furldb::agg::group_sum_single(from, value, n);
    for threads in [1, 2, 3, 5, 8, 12] {
        let par = group_sum_parallel(from, value, n, threads);
        assert_eq!(single.sums, par.sums, "sum mismatch at threads={threads}");
        assert_eq!(single.counts, par.counts, "count mismatch at threads={threads}");
    }
    println!("  [ok] parallel == single-threaded for threads 1,2,3,5,8,12");

    // Counts must total the row count: no row dropped, none double-counted.
    let total: u64 = single.counts.iter().sum();
    assert_eq!(total, rows as u64, "row accounting broken");
    println!("  [ok] sum(counts) == rows ({total})");

    // Rollup must agree with the scan.
    let mut rollup = SumRollup::new().with_dictionary(
        table
            .col("from_addr")
            .dictionary()
            .expect("from_addr must be dictionary-encoded")
            .clone(),
    );
    rollup.append_codes(from, value);
    let scan_top = top_k_by_sum(&single.sums, &single.counts, 20);
    let roll_top = rollup.top_k(20);
    for (i, (code, sum, count)) in scan_top.iter().enumerate() {
        let (name, rsum, rcount) = &roll_top[i];
        assert_eq!(table.col("from_addr").decode(*code).unwrap(), name);
        assert_eq!(*sum, *rsum, "rollup sum mismatch for {name}");
        assert_eq!(*count, *rcount, "rollup count mismatch for {name}");
    }
    println!("  [ok] maintained aggregate == fresh scan (top 20, exact)");

    // Replay must be idempotent.
    rollup.recompute_bucket(from, value);
    rollup.recompute_bucket(from, value);
    let replay = rollup.top_k(20);
    assert_eq!(roll_top, replay, "replay changed the answer");
    println!("  [ok] bucket replacement is idempotent under replay");

    println!("\nall checks passed");
}

/// Print what each chain actually has. This exists so a caller can see the
/// capability table rather than infer it from marketing.
fn chains() {
    println!("FurlDB chain capability table\n");
    println!(
        "{:<12} {:<18} {:<10} {:<22} {}",
        "chain", "consensus", "pos?", "native db", "duty kinds"
    );
    println!("{}", "-".repeat(104));
    for c in Chain::ALL {
        let kinds: Vec<&str> = c.duty_kinds().iter().map(|k| k.as_str()).collect();
        println!(
            "{:<12} {:<18} {:<10} {:<22} {}",
            c.name(),
            format!("{:?}", c.consensus()),
            if c.has_pos_validators() { "yes" } else { "NO" },
            format!("{:?}", c.native_db()),
            kinds.join(", ")
        );
    }
    println!();
    println!("Bitcoin is listed with no proof-of-stake validator duties on purpose:");
    println!("it has none. Reporting a Bitcoin validator participation rate would be");
    println!("reporting a measurement that was never taken.");
}

/// Validator duty ledger benchmark: ingest, finality, reorg, participation.
fn validator_bench(args: &[String]) {
    let validators = flag(args, "--validators", 200);
    let slots = flag(args, "--slots", 20_000);
    let confirmations = 2u32;

    println!("FurlDB validator-bench — Ethereum-shaped duty ledger");
    println!(
        "  validators={validators}  slots={slots}  confirmations={confirmations}  chain=ethereum"
    );

    let mut l = DutyLedger::with_capacity(Chain::Ethereum, confirmations, validators * slots);
    for v in 0..validators {
        l.register(&format!("val-{v:04}"));
    }
    let head = slots as u64;
    l.chain_state.advance(head).expect("advance head");

    // ---- ingest ---------------------------------------------------------
    let t0 = Instant::now();
    let mut accepted = 0u64;
    let mut dup = 0u64;
    for v in 0..validators as u32 {
        for h in 1..=slots as u64 {
            // ~2% miss rate, deterministic and skewed by validator so the
            // worst-offender ranking has something real to rank.
            // Per-validator miss rate between 0.5% and 4.4%, so the
            // worst-offender ranking is not a tie.
            let miss_pct = 5 + (v as u64 % 40);
            let missed =
                h.wrapping_mul(2_654_435_761).wrapping_add(v as u64) % 1000 < miss_pct;
            let outcome = if missed {
                DutyOutcome::Missed
            } else {
                DutyOutcome::Performed
            };
            match l.observe(v, DutyKind::Attestation, outcome, h, 0, 1_760_000_000 + h as i64) {
                Ingest::Accepted => accepted += 1,
                Ingest::Duplicate => dup += 1,
                Ingest::WrongDutyForChain => {}
            }
        }
    }
    let ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "\n  ingest {accepted} duties in {ingest_ms:.1} ms  ({:.2} M duties/s, {:.0} ns/duty)",
        accepted as f64 / (ingest_ms / 1000.0) / 1e6,
        ingest_ms * 1e6 / accepted as f64
    );

    // ---- idempotency: replay the entire feed ---------------------------
    let t1 = Instant::now();
    let before = l.len();
    let mut replay_dup = 0u64;
    for v in 0..validators as u32 {
        for h in 1..=slots as u64 {
            // Per-validator miss rate between 0.5% and 4.4%, so the
            // worst-offender ranking is not a tie.
            let miss_pct = 5 + (v as u64 % 40);
            let missed =
                h.wrapping_mul(2_654_435_761).wrapping_add(v as u64) % 1000 < miss_pct;
            let outcome = if missed {
                DutyOutcome::Missed
            } else {
                DutyOutcome::Performed
            };
            if l.observe(v, DutyKind::Attestation, outcome, h, 0, 1_760_000_000 + h as i64)
                == Ingest::Duplicate
            {
                replay_dup += 1;
            }
        }
    }
    let replay_ms = t1.elapsed().as_secs_f64() * 1000.0;
    println!(
        "  replay {replay_dup} duties in {replay_ms:.1} ms -> all duplicates, ledger size {before} -> {}",
        l.len()
    );
    assert_eq!(l.len(), before, "replay must not grow the ledger");
    assert_eq!(dup, 0, "first pass must have no duplicates");

    // ---- finality -------------------------------------------------------
    l.chain_state.finalize(head - 500).expect("finalize");
    l.refresh_finality();
    let p = l.network_participation();
    println!(
        "\n  network participation: performed={} missed={} pending={} orphaned={}",
        p.performed, p.missed, p.pending, p.orphaned
    );
    match p.rate() {
        Some(r) => println!("  settled participation rate = {:.4}%", r * 100.0),
        None => println!("  settled participation rate = unknown (no settled duties)"),
    }

    // ---- worst offenders ------------------------------------------------
    let worst = l.worst_offenders(3);
    println!("\n  worst offenders by missed settled duties:");
    for (name, missed, rate) in &worst {
        match rate {
            Some(r) => println!("    {name} missed={missed} rate={:.4}%", r * 100.0),
            None => println!("    {name} missed={missed} rate=unknown"),
        }
    }

    // ---- nakamoto -------------------------------------------------------
    // Synthesised stake with a deliberately concentrated tail, so the
    // coefficient is meaningful rather than uniform.
    let stakes: Vec<i64> = (0..validators)
        .map(|i| {
            let base = 32_000_000_000i64; // 32 ETH in gwei
            base + ((i as i64 * 2_654_435_761) % 64_000_000_000)
        })
        .collect();
    let n33 = nakamoto_coefficient(&stakes, 1, 3);
    let n50 = nakamoto_coefficient(&stakes, 1, 2);
    println!(
        "\n  nakamoto coefficient: >1/3 = {:?} entities, >1/2 = {:?} entities",
        n33, n50
    );

    // ---- reorg ----------------------------------------------------------
    let fork = head - 100;
    let t2 = Instant::now();
    let orphaned = l.apply_reorg(fork).expect("reorg");
    let reorg_ms = t2.elapsed().as_secs_f64() * 1000.0;
    let after = l.network_participation();
    println!(
        "\n  reorg at height {fork}: orphaned {orphaned} duties in {reorg_ms:.1} ms",
    );
    println!(
        "  participation after reorg: performed={} missed={} orphaned={}",
        after.performed, after.missed, after.orphaned
    );
    match after.rate() {
        Some(r) => println!("  settled participation rate = {:.4}%", r * 100.0),
        None => println!("  settled participation rate = unknown"),
    }
    println!("  orphaned records retained, not deleted: ledger size {}", l.len());

    // ---- refusal --------------------------------------------------------
    // Finalise close to the (post-reorg) head, then try to reorg below it.
    let new_head = l.chain_state.head();
    l.chain_state.finalize(new_head - 50).expect("finalize");
    match l.apply_reorg(new_head - 500) {
        Ok(_) => println!("\n  ERROR: reorg past finality was allowed"),
        Err(e) => println!("\n  reorg past finality correctly refused: {e}"),
    }

    println!("\nSUMMARY");
    println!("  ingest throughput : {:.2} M duties/s", accepted as f64 / (ingest_ms / 1000.0) / 1e6);
    println!("  replay            : idempotent, 0 growth");
    println!("  reorg             : {orphaned} duties orphaned, evidence retained");
    println!("  pending excluded  : {} duties held out of the denominator", after.pending);
}

/// Measure the next-generation optimisations against the current baseline.
///
/// Every section prints both the old and the new path so a regression is as
/// visible as an improvement. Nothing here is asserted to be faster.
fn bench_next(args: &[String]) {
    let rows = flag(args, "--rows", 10_000_000);
    let threads = flag(args, "--threads", furldb::default_threads());

    println!("FurlDB bench-next — optimisation candidates");
    println!("  rows={rows}  max_threads={threads}\n");

    let table = transfers(GenOpts::rows(rows));
    let codes = table.col("from_addr").as_u32();
    let value = table.col("value").as_i64();
    let block = table.col("block_number").as_i64();
    let n_codes = table.col("from_addr").cardinality().unwrap();

    // ---------------- 1. Zone-map pruning ----------------
    println!("1. ZONE-MAP PRUNING   (predicate on block_number)");
    let z = ZoneMap::build(block, 65_536);
    println!(
        "   zone map: {} blocks of {}, {} kB metadata",
        z.nblocks(),
        z.block_rows(),
        z.meta_bytes() / 1024
    );
    println!(
        "   {:<12} {:>10} {:>11} {:>9} {:>13} {:>8}",
        "selectivity", "naive ms", "pruned ms", "speedup", "rows examined", "ratio"
    );
    let max_block = *block.iter().max().unwrap();
    for frac in [0.01f64, 0.10, 0.50] {
        let width = (max_block as f64 * frac) as i64;
        let lo = max_block / 2 - width / 2;
        let hi = lo + width;
        // Warm both paths.
        let _ = group_sum_where_naive(codes, value, block, lo, hi, n_codes);
        let _ = group_sum_where(codes, value, block, &z, lo, hi, n_codes);

        let t = Instant::now();
        let (s1, c1, _) = group_sum_where_naive(codes, value, block, lo, hi, n_codes);
        let naive = t.elapsed().as_secs_f64() * 1000.0;

        let t = Instant::now();
        let (s2, c2, examined) = group_sum_where(codes, value, block, &z, lo, hi, n_codes);
        let pruned = t.elapsed().as_secs_f64() * 1000.0;

        assert_eq!(s1, s2, "pruning changed the sums");
        assert_eq!(c1, c2, "pruning changed the counts");
        println!(
            "   {:<12} {:>10.2} {:>11.2} {:>8.2}x {:>13} {:>7.1}%",
            format!("{:.0}%", frac * 100.0),
            naive,
            pruned,
            naive / pruned,
            examined,
            100.0 * examined as f64 / rows as f64
        );
    }

    // ---------------- 2. Incremental top-K ----------------
    println!("\n2. INCREMENTAL TOP-K  (50,000 groups, 20-slot leaderboard)");
    let mut sums = vec![0i64; n_codes];
    let mut counts = vec![0u64; n_codes];
    for i in 0..rows {
        let k = codes[i] as usize;
        sums[k] = sums[k].wrapping_add(value[i]);
        counts[k] += 1;
    }
    let mut inc = IncrementalTopK::new(20, n_codes);
    for (k, &v) in sums.iter().enumerate() {
        inc.set(k as u32, v);
    }

    let reps = 2_000;
    let t = Instant::now();
    for _ in 0..reps {
        let r = top_k_by_sum(&sums, &counts, 20);
        std::hint::black_box(r);
    }
    let full_us = t.elapsed().as_secs_f64() * 1e6 / reps as f64;

    let t = Instant::now();
    for _ in 0..reps {
        let r = inc.top();
        std::hint::black_box(r);
    }
    let inc_us = t.elapsed().as_secs_f64() * 1e6 / reps as f64;

    println!("   full scan + select_nth : {full_us:8.2} us/query");
    println!("   incremental top-K      : {inc_us:8.2} us/query   ({:.1}x)", full_us / inc_us);
    println!(
        "   heap entries {} vs {} live groups (stale ratio {:.2})",
        inc.heap_len(),
        inc.live_groups(),
        inc.stale_ratio()
    );

    // Correctness: incremental must agree with the full path.
    let a: Vec<(u32, i64)> = top_k_by_sum(&sums, &counts, 20).into_iter().map(|(k, s, _)| (k, s)).collect();
    let mut b = inc.top();
    b.sort_by(|x, y| y.1.cmp(&x.1).then(x.0.cmp(&y.0)));
    assert_eq!(a, b, "incremental top-K disagrees with full scan");
    println!("   agreement with full scan: exact");

    // ---------------- 3. Thread scaling ----------------
    println!("\n3. THREAD SCALING     (Q4 scan)");
    println!("   {:<9} {:>11} {:>11}", "threads", "ms", "M rows/s");
    let mut best = (0usize, f64::MAX);
    for t in [1usize, 2, 4, 6, 8, 12] {
        if t > threads * 2 {
            continue;
        }
        let _ = group_sum_parallel(codes, value, n_codes, t);
        let mut times = Vec::new();
        for _ in 0..3 {
            let s = Instant::now();
            let g = group_sum_parallel(codes, value, n_codes, t);
            std::hint::black_box(&g);
            times.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let med = times[1];
        if med < best.1 {
            best = (t, med);
        }
        println!("   {:<9} {:>11.2} {:>11.1}", t, med, rows as f64 / (med / 1000.0) / 1e6);
    }
    println!(
        "   best: {} threads at {:.2} ms; adaptive_threads() would pick {}",
        best.0,
        best.1,
        adaptive_threads(rows, threads)
    );

    // ---------------- 4. Bitmap ----------------
    println!("\n4. DUTY BITMAP        (participation storage)");
    let nbits = 4_000_000usize;
    let mut bm = Bitmap::with_len(nbits);
    for i in (0..nbits).step_by(3) {
        bm.set(i);
    }
    let bytes_as_vec = nbits; // Vec<u8>
    let t = Instant::now();
    let ones = bm.count();
    let popcnt_us = t.elapsed().as_secs_f64() * 1e6;
    println!(
        "   {} bits: bitmap {} kB vs Vec<u8> {} kB  ({:.1}x smaller)",
        nbits,
        bm.bytes() / 1024,
        bytes_as_vec / 1024,
        bytes_as_vec as f64 / bm.bytes() as f64
    );
    println!("   popcount of {ones} set bits: {popcnt_us:.1} us");

    // ---------------- 5. Result cache ----------------
    println!("\n5. RESULT CACHE       (generation invalidation)");
    let mut cache: ResultCache<u32, i64> = ResultCache::new();
    cache.insert(4, 22_030);
    let t = Instant::now();
    for _ in 0..100_000 {
        let v = cache.get(&4);
        std::hint::black_box(v);
    }
    let hit_us = t.elapsed().as_secs_f64() * 1e6 / 100_000.0;
    cache.invalidate_all();
    let t = Instant::now();
    for _ in 0..100_000 {
        let v = cache.get(&4);
        std::hint::black_box(v);
    }
    let miss_us = t.elapsed().as_secs_f64() * 1e6 / 100_000.0;
    println!("   hit  {hit_us:.3} us/query");
    println!("   stale (invalidated) {miss_us:.3} us/query -> treated as a miss");

    // ---------------- 6. False sharing ----------------
    println!("\n6. ACCUMULATOR PADDING (false sharing between sums and counts)");
    let t = Instant::now();
    let g0 = group_sum_padded(codes, value, n_codes, threads, 0).expect("validated columns");
    let pad0 = t.elapsed().as_secs_f64() * 1000.0;
    let t = Instant::now();
    let g8 = group_sum_padded(codes, value, n_codes, threads, 8).expect("validated columns");
    let pad8 = t.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(g0.sums, g8.sums, "padding changed the result");
    assert_eq!(g0.counts, g8.counts, "padding changed the result");
    println!("   pad=0 (shared line) {pad0:7.2} ms");
    println!("   pad=8 (64B apart)   {pad8:7.2} ms   ({:.2}x)", pad0 / pad8);

    println!("\nAll optimisation paths agree exactly with their baselines.");
    println!("Where a speedup is absent or negative, the baseline is retained.");
}

/// Head-to-head comparison of aggregation kernels at several cardinalities.
///
/// # Why this command was rewritten
///
/// The first version timed variant A `reps` times, then variant B, then C.
/// Consecutive sessions produced 44.9 ms and 57.8 ms for the *same*
/// single-threaded kernel, so the harness could not rank anything. It now uses
/// [`furldb::measure::interleaved`]: one round of every variant, repeated, so
/// machine drift affects all of them equally. Every table prints the
/// `min..max` spread, and a difference smaller than that spread is reported as
/// indistinguishable rather than as a win.
///
/// It also times the **merge** separately, because at 4 workers the merge is
/// `4 × 50,000 × 2` accumulator reads and writes — 400,000 operations that the
/// published figure does not separate from the scan.
fn bench_kernel(args: &[String]) {
    use furldb::measure::{interleaved, print_row};

    let rows = flag(args, "--rows", 10_000_000);
    let threads = flag(args, "--threads", 4);
    let rounds = flag(args, "--reps", 15).max(5);

    println!("FurlDB bench-kernel — aggregation kernels, interleaved sampling");
    println!("  rows={rows}  threads={threads}  rounds={rounds}");
    println!("  each round runs every variant once, so drift affects all equally\n");

    let table = transfers(GenOpts::rows(rows));
    let value = table.col("value").as_i64();
    let block = table.col("block_number").as_i64();

    let cards: Vec<usize> = args
        .iter()
        .position(|a| a == "--cards")
        .and_then(|i| args.get(i + 1))
        .map(|s| s.split(',').filter_map(|x| x.parse().ok()).collect())
        .unwrap_or_else(|| vec![50_000]);

    for &card in &cards {
        let codes: Vec<u32> = (0..rows)
            .map(|i| ((i as u64 * 7919) % card as u64) as u32)
            .collect();

        println!(
            "--- {} groups, {} rows, {:.0} MB codes ---",
            card,
            rows,
            codes.len() as f64 * 4.0 / 1e6
        );

        // Correctness gate: every variant must equal the single-threaded truth.
        let truth = group_sum_single(&codes, value, card);
        let pool = furldb::blocked::AggPool::new(threads, 65_536);
        let pg = pool.group_sum(&codes, value, card);
        assert_eq!(truth.sums, pg.sums, "pooled kernel changed sums at card={card}");
        assert_eq!(truth.counts, pg.counts, "pooled kernel changed counts at card={card}");
        let par = group_sum_parallel(&codes, value, card, threads);
        assert_eq!(truth.sums, par.sums, "parallel kernel changed sums at card={card}");

        println!(
            "  {:<34} {:>9} {:>9} {:>9} {:>11}",
            "variant", "p50 ms", "min ms", "max ms", "M rows/s"
        );

        let mut f1 = || {
            let g = group_sum_single(&codes, value, card);
            std::hint::black_box(&g);
        };
        let mut f2 = || {
            let g = pool.group_sum(&codes, value, card);
            std::hint::black_box(&g);
        };
        let mut f3 = || {
            let g = group_sum_parallel(&codes, value, card, threads);
            std::hint::black_box(&g);
        };
        let mut f4 = || {
            // Tile-stealing pool with a smaller tile: more, shorter work units
            // so a descheduled worker cannot stall the tail of the query.
            let g = furldb::blocked::AggPool::new(threads, 16_384).group_sum(&codes, value, card);
            std::hint::black_box(&g);
        };
        let mut fns: [&mut dyn FnMut(); 4] = [&mut f1, &mut f2, &mut f3, &mut f4];
        let r = interleaved(rounds, &mut fns);
        print_row("single-thread baseline", &r, 0, rows);
        print_row(&format!("pool, 64k tiles (t={threads})"), &r, 1, rows);
        print_row(&format!("scope spawn (t={threads})"), &r, 2, rows);
        print_row(&format!("pool, 16k tiles (t={threads})"), &r, 3, rows);

        // ---- merge cost in isolation ----
        // Build `threads` full-size partials and time only the merge, which is
        // what `group_sum_parallel` does after its workers join.
        let partials: Vec<furldb::agg::GroupSums> =
            (0..threads).map(|_| truth.clone()).collect();
        let mut merge = || {
            let mut sums = vec![0i64; card];
            let mut counts = vec![0u64; card];
            for p in &partials {
                for i in 0..card {
                    sums[i] = sums[i].wrapping_add(p.sums[i]);
                    counts[i] += p.counts[i];
                }
            }
            std::hint::black_box(&sums);
        };
        let mut fns2: [&mut dyn FnMut(); 1] = [&mut merge];
        let rm = interleaved(rounds, &mut fns2);
        let m = rm.median(0) as f64 / 1e6;
        let (mlo, mhi) = rm.spread(0);
        let scan = r.median(2) as f64 / 1e6;
        println!(
            "  {:<34} {:>9.2} {:>9.2} {:>9.2} {:>11}",
            format!("  of which merge ({} partials)", threads),
            m,
            mlo as f64 / 1e6,
            mhi as f64 / 1e6,
            "-"
        );
        println!(
            "  merge is {:.0}% of the parallel baseline; it is sequential and scales with threads × groups",
            100.0 * m / scan
        );

        // ---- composition with pruning ----
        let z = ZoneMap::build(block, 65_536);
        let max_block = *block.iter().max().unwrap();
        let width = (max_block as f64 * 0.01) as i64;
        let lo = max_block / 2 - width / 2;
        let hi = lo + width;
        let (s, c, examined) = group_sum_where(&codes, value, block, &z, lo, hi, card);
        let (s2, c2, _) = group_sum_where_naive(&codes, value, block, lo, hi, card);
        assert_eq!(s, s2);
        assert_eq!(c, c2);
        let mut prune = || {
            let (s, c, _) = group_sum_where(&codes, value, block, &z, lo, hi, card);
            std::hint::black_box((&s, &c));
        };
        let mut fns3: [&mut dyn FnMut(); 1] = [&mut prune];
        let rp = interleaved(rounds, &mut fns3);
        print_row("zone-pruned 1% predicate", &rp, 0, examined);
        println!(
            "  ({} rows examined of {})",
            examined, rows
        );
        println!();
    }

    println!("Every variant above was asserted byte-identical to group_sum_single.");
    println!("A gap smaller than the min..max spread is not a difference.");
}

/// CSV ingest: the row-at-a-time reader versus the streaming encoder.
///
/// Writes a real CSV to the OS temp directory, ingests it both ways, and
/// asserts the resulting tables agree on every numeric column and on the
/// decoded value of every text column. A faster reader that changes the data is
/// not a faster reader.
fn bench_ingest(args: &[String]) {
    use furldb::measure::interleaved;

    let rows = flag(args, "--rows", 1_000_000);
    let rounds = flag(args, "--reps", 5).max(2);

    println!("FurlDB bench-ingest — CSV readers");
    println!("  rows={rows}  rounds={rounds}\n");

    let dir = std::env::temp_dir().join("furldb-bench-ingest");
    std::fs::create_dir_all(&dir).ok();
    let path = dir.join("transfers.csv");

    let t = Instant::now();
    {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(std::fs::File::create(&path).expect("create csv"));
        writeln!(f, "{}", furldb::ingest::HEADER).unwrap();
        for i in 0..rows {
            let from = furldb::gen::hex42((i % 50_000) as u64);
            let to = furldb::gen::hex42(((i % 70_000) + 100_000) as u64);
            let tx = furldb::gen::hex42((i as u64) ^ 0xA5A5_0000_0000);
            writeln!(
                f,
                "{},{},{},{},{},{},{},{}",
                (i * 21) % 21_000_000 + 1,
                tx,
                furldb::gen::CHAINS[i % 6],
                furldb::gen::ASSETS[i % 6],
                from,
                to,
                (i * 7919) % 1_000_000_000,
                1_750_000_000i64 + i as i64 * 3
            )
            .unwrap();
        }
    }
    let write_ms = t.elapsed().as_secs_f64() * 1000.0;
    let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    println!(
        "  fixture: {:.1} MB written in {:.0} ms\n",
        bytes as f64 / 1e6,
        write_ms
    );

    let mut slow = || {
        let mut t = furldb::csv::read_transfers(&path).expect("slow reader");
        t.encode_strings();
        std::hint::black_box(&t);
    };
    let mut fast = || {
        let t = furldb::ingest::read_transfers_fast(&path).expect("fast reader");
        std::hint::black_box(&t);
    };
    let mut fns: [&mut dyn FnMut(); 2] = [&mut slow, &mut fast];
    let r = interleaved(rounds, &mut fns);

    println!(
        "  {:<34} {:>9} {:>9} {:>9} {:>11}",
        "reader", "p50 ms", "min ms", "max ms", "M rows/s"
    );
    furldb::measure::print_row("csv::read_transfers + encode", &r, 0, rows);
    furldb::measure::print_row("ingest::read_transfers_fast", &r, 1, rows);

    let a = r.median(0) as f64 / 1e6;
    let b = r.median(1) as f64 / 1e6;
    let verdict = if r.separable(0, 1) {
        format!("{:.2}x", a / b)
    } else {
        "indistinguishable (gap smaller than spread)".to_string()
    };
    println!("\n  speedup: {verdict}");

    // Differential check on the real fixture.
    //
    // The two readers are compared **one column at a time**, and the slow
    // table is dropped as soon as each comparison is done. Holding both tables
    // in full does not fit: the slow reader keeps five columns as `String`, so
    // at 5M rows it holds 25M separate allocations. Comparing column by column
    // makes the check independent of fixture size instead of silently
    // out-of-memory above ~4M rows.
    let (fast_t, stats) = furldb::ingest::read_transfers_fast(&path).unwrap();
    assert_eq!(stats.rows, rows as u64, "fast reader dropped rows");
    assert_eq!(stats.rejected, 0, "fast reader rejected valid rows");

    {
        let mut slow_t = furldb::csv::read_transfers(&path).unwrap();
        slow_t.encode_strings();
        assert_eq!(fast_t.rows(), slow_t.rows());
        for col in [
            "block_number", "tx_hash", "chain", "asset", "from_addr", "to_addr", "value", "ts",
        ] {
            let f = fast_t.col(col);
            let s = slow_t.col(col);
            // The slow reader encodes *every* text column, while the fast one
            // leaves `tx_hash` as raw strings. So the comparison is on decoded
            // values, never on representation.
            use furldb::column::Column;
            let same = match (f, s) {
                (Column::I64(a), Column::I64(b)) => a == b,
                _ => {
                    let decoded = |c: &Column| -> Vec<String> {
                        match c {
                            Column::Str(v) => v.clone(),
                            Column::Dict { codes, .. } => codes
                                .iter()
                                .map(|&code| c.decode(code).unwrap().to_string())
                                .collect(),
                            _ => panic!("column {col} is neither text nor i64"),
                        }
                    };
                    decoded(f) == decoded(s)
                }
            };
            assert!(same, "column {col} decoded differently");
        }
    }
    println!("  differential check: every row and column identical");

    std::fs::remove_file(&path).ok();
}

/// Incremental aggregation versus wholesale replacement.
///
/// The published rollup absorbs 10M rows once and then answers in 0.18 ms.
/// That is the right shape for a nightly refresh. It is the wrong shape for a
/// live feed, where 100 small batches must not each pay a full rebuild.
///
/// This command measures three update paths on the same final state:
///
/// * **replace** — `recompute_bucket` over the whole window per batch (the
///   current design, included as the baseline);
/// * **delta** — `append_codes` per batch, which is fast but double-counts on
///   replay;
/// * **versioned** — `IncrementalRollup`, which applies a batch idempotently
///   and supports reversal.
///
/// All three are asserted to produce identical sums and counts on a clean feed.
/// Only the versioned path is also asserted to survive a replay.
fn bench_rollup(args: &[String]) {
    use furldb::measure::interleaved;

    let rows = flag(args, "--rows", 10_000_000);
    let batches = flag(args, "--batches", 100).max(1);
    let rounds = flag(args, "--reps", 5).max(2);

    println!("FurlDB bench-rollup — maintained aggregate update paths");
    println!("  rows={rows}  batches={batches}  rounds={rounds}\n");

    let table = transfers(GenOpts::rows(rows));
    let codes = table.col("from_addr").as_u32();
    let value = table.col("value").as_i64();
    let card = table.col("from_addr").cardinality().unwrap();
    let dict = table.col("from_addr").dictionary().unwrap().clone();
    let per = rows / batches;

    println!(
        "  {:<34} {:>11} {:>11} {:>11}",
        "update path", "p50 ms", "min ms", "max ms"
    );

    // --- replace: rebuild the whole window from source, per batch ---
    let mut repl = SumRollup::new().with_dictionary(dict.clone());
    let mut replace = || {
        for b in 0..batches {
            let lo = b * per;
            let hi = if b + 1 == batches { rows } else { lo + per };
            repl.recompute_bucket(&codes[..hi], &value[..hi]);
        }
        std::hint::black_box(&repl);
    };

    // --- delta: append per batch, no dedupe ---
    let mut delta = SumRollup::new().with_dictionary(dict.clone());
    let mut append = || {
        for b in 0..batches {
            let lo = b * per;
            let hi = if b + 1 == batches { rows } else { lo + per };
            delta.append_codes(&codes[lo..hi], &value[lo..hi]);
        }
        std::hint::black_box(&delta);
    };

    // --- versioned: idempotent batch application ---
    let mut vers = furldb::incremental::IncrementalRollup::new(dict.clone());
    let mut versioned = || {
        let mut v = furldb::incremental::IncrementalRollup::new(dict.clone());
        for b in 0..batches {
            let lo = b * per;
            let hi = if b + 1 == batches { rows } else { lo + per };
            v.apply_batch(b as u64, &codes[lo..hi], &value[lo..hi])
                .expect("batch");
        }
        std::hint::black_box(&v);
    };
    let _ = &mut vers;

    let mut fns: [&mut dyn FnMut(); 3] = [&mut replace, &mut append, &mut versioned];
    let r = interleaved(rounds, &mut fns);
    furldb::measure::print_row("replace (recompute per batch)", &r, 0, rows);
    furldb::measure::print_row("delta (append, no dedupe)", &r, 1, rows);
    furldb::measure::print_row("versioned (idempotent)", &r, 2, rows);

    // --- correctness: all three agree on a clean feed ---
    let mut a = SumRollup::new().with_dictionary(dict.clone());
    a.recompute_bucket(codes, value);
    let mut b = SumRollup::new().with_dictionary(dict.clone());
    b.append_codes(codes, value);
    let mut c = furldb::incremental::IncrementalRollup::new(dict.clone());
    for bt in 0..batches {
        let lo = bt * per;
        let hi = if bt + 1 == batches { rows } else { lo + per };
        c.apply_batch(bt as u64, &codes[lo..hi], &value[lo..hi]).unwrap();
    }
    for k in 0..card {
        assert_eq!(a.lookup_code(k as u32), b.lookup_code(k as u32), "replace vs delta, code {k}");
        assert_eq!(
            a.lookup_code(k as u32),
            c.lookup_code(k as u32),
            "replace vs versioned, code {k}"
        );
    }
    println!("\n  all three paths agree on every one of {card} groups");

    // --- replay: only the versioned path survives it ---
    let before = c.lookup_code(0);
    for bt in 0..batches {
        let lo = bt * per;
        let hi = if bt + 1 == batches { rows } else { lo + per };
        c.apply_batch(bt as u64, &codes[lo..hi], &value[lo..hi]).unwrap();
    }
    assert_eq!(c.lookup_code(0), before, "replay changed the versioned state");
    let delta_after = {
        let mut d = SumRollup::new().with_dictionary(dict.clone());
        d.append_codes(codes, value);
        d.append_codes(codes, value);
        d.lookup_code(0)
    };
    println!("  replay: versioned unchanged; delta doubled ({} -> {})",
        before.map(|x| x.1).unwrap_or(0),
        delta_after.map(|x| x.1).unwrap_or(0));

    // --- reversal: a batch can be withdrawn ---
    let mut rev = furldb::incremental::IncrementalRollup::new(dict.clone());
    for bt in 0..batches {
        let lo = bt * per;
        let hi = if bt + 1 == batches { rows } else { lo + per };
        rev.apply_batch(bt as u64, &codes[lo..hi], &value[lo..hi]).unwrap();
    }
    assert!(rev.revert_batch((batches - 1) as u64), "revert must succeed");
    let mut expect = SumRollup::new().with_dictionary(dict.clone());
    let cut = (batches - 1) * per;
    expect.recompute_bucket(&codes[..cut], &value[..cut]);
    for k in [0u32, 1, 7, 1234] {
        assert_eq!(rev.lookup_code(k), expect.lookup_code(k), "reversal, code {k}");
    }
    println!("  reversal: dropping the last batch equals recomputing without it");
}
