//! `furldb` CLI — benchmark and verify the engine.
//!
//! Every number this prints is measured on the machine that runs it. There are
//! no hard-coded results.

use furldb::agg::{compose_column, group_sum_parallel, top_k_by_sum};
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
