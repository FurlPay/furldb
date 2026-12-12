//! `furldb` CLI — benchmark and verify the engine.
//!
//! Every number this prints is measured on the machine that runs it. There are
//! no hard-coded results.

use furldb::agg::{adaptive_threads, compose_column, group_sum_padded, group_sum_parallel, top_k_by_sum};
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

    let mut l = DutyLedger::new(Chain::Ethereum, confirmations);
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
    let g0 = group_sum_padded(codes, value, n_codes, threads, 0);
    let pad0 = t.elapsed().as_secs_f64() * 1000.0;
    let t = Instant::now();
    let g8 = group_sum_padded(codes, value, n_codes, threads, 8);
    let pad8 = t.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(g0.sums, g8.sums, "padding changed the result");
    assert_eq!(g0.counts, g8.counts, "padding changed the result");
    println!("   pad=0 (shared line) {pad0:7.2} ms");
    println!("   pad=8 (64B apart)   {pad8:7.2} ms   ({:.2}x)", pad0 / pad8);

    println!("\nAll optimisation paths agree exactly with their baselines.");
    println!("Where a speedup is absent or negative, the baseline is retained.");
}
