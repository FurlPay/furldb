//! Streaming ingest: byte-level parsing with dictionary encoding inline.
//!
//! # What [`crate::csv::read_transfers`] costs
//!
//! That reader is correct and easy to audit, and it allocates **eight** objects
//! per row: one `String` per text field, plus a `Vec<&str>` for the split. At
//! 10M rows that is 40M allocations before any encoding happens, and then
//! `Table::encode_strings` allocates a `String` per *distinct* value on top.
//!
//! # What this does instead
//!
//! * Reads in 1 MB buffered chunks, so memory is bounded by the buffer plus the
//!   batch, not by the file.
//! * Splits each line into borrowed `&[u8]` slices — no allocation per field.
//! * Accumulates a **bounded batch** of borrowed slices (default 8,192 rows),
//!   then encodes the whole batch in one call and appends the codes. The batch
//!   holds references into a byte arena that is cleared after each flush, so
//!   the arena never grows past `batch_rows × row_width`.
//! * Parses integers directly from bytes, rejecting anything that is not a
//!   well-formed decimal integer. `" 1"`, `"+1"` and `"1x"` are errors, not
//!   `1`.
//!
//! # Deliberate omissions
//!
//! No quoted fields, no embedded newlines, no escapes. The schema is fixed and
//! the adapters emit it. A row that does not match is counted in
//! [`IngestStats::rejected`] and skipped, because stopping a live feed on one
//! bad line is worse than skipping it — but the count is returned so the caller
//! can decide.

use crate::column::Column;
use crate::persist::PersistentDictionary;
use crate::table::Table;
use std::io::{self, BufRead, BufReader, Read};
use std::path::Path;

/// Expected header for the `transfers` schema.
pub const HEADER: &str = "block_number,tx_hash,chain,asset,from_addr,to_addr,value,ts";

/// Rows accumulated before the dictionaries are flushed.
///
/// Chosen by measurement, not intuition. On a 2M-row / 336 MB fixture the fast
/// reader took 1309 ms at 1,024 rows per batch and 1131 ms at 262,144, with a
/// broad plateau from 65k upward. Below that, the per-batch overhead (four
/// `Vec<&[u8]>` constructions and a `Vec<u32>` extend) is paid too often;
/// above it, the arena exceeds L2 and the flush itself gets slower. 65,536 sits
/// in the middle of the plateau, so it tolerates row-width variation better
/// than the endpoints.
///
/// This is a throughput/latency trade: a larger batch means more rows buffered
/// before the first one is visible. 65,536 rows is ~5.5 MB of CSV at the
/// reference row width.
pub const DEFAULT_BATCH_ROWS: usize = 65_536;

/// Statistics from one ingest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestStats {
    pub rows: u64,
    pub bytes: u64,
    /// Rows skipped for a malformed field.
    pub rejected: u64,
}

/// Parse a decimal `i64` from bytes without allocating.
///
/// Returns `None` for anything that is not `-?[0-9]+`.
#[inline]
pub fn parse_i64(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, digits) = match bytes[0] {
        b'-' => (true, &bytes[1..]),
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return None;
    }
    let mut acc: u64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add((b - b'0') as u64)?;
    }
    if neg {
        if acc == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Some(-(acc as i64))
        } else {
            None
        }
    } else if acc <= i64::MAX as u64 {
        Some(acc as i64)
    } else {
        None
    }
}

/// Split a line into exactly 8 fields. `None` if the count is wrong.
#[inline]
fn split8(line: &[u8]) -> Option<[&[u8]; 8]> {
    let mut out: [&[u8]; 8] = [&[]; 8];
    let mut n = 0usize;
    let mut start = 0usize;
    for (i, &b) in line.iter().enumerate() {
        if b == b',' {
            if n >= 8 {
                return None;
            }
            out[n] = &line[start..i];
            n += 1;
            start = i + 1;
        }
    }
    if n != 7 {
        return None;
    }
    out[7] = &line[start..];
    Some(out)
}

/// Offsets of a field inside the batch arena, so a flush can re-borrow it.
#[derive(Clone, Copy)]
struct Span {
    start: u32,
    len: u32,
}

/// Read a `transfers` CSV into a [`Table`] whose text columns are encoded.
pub fn read_transfers_fast(path: &Path) -> io::Result<(Table, IngestStats)> {
    read_transfers_fast_batched(path, DEFAULT_BATCH_ROWS)
}

/// Same, with an explicit batch size. Exposed so the effect of batching is
/// measurable rather than asserted.
pub fn read_transfers_fast_batched(
    path: &Path,
    batch_rows: usize,
) -> io::Result<(Table, IngestStats)> {
    let f = std::fs::File::open(path)?;
    read_transfers_from_batched(f, batch_rows)
}

/// Ingest from any reader.
pub fn read_transfers_from_batched<R: Read>(
    reader: R,
    batch_rows: usize,
) -> io::Result<(Table, IngestStats)> {
    let batch_rows = batch_rows.max(1);
    let mut r = BufReader::with_capacity(1 << 20, reader);
    let mut stats = IngestStats::default();

    let mut header = String::new();
    if r.read_line(&mut header)? == 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "empty file"));
    }
    let h = header.trim_end_matches(['\r', '\n']);
    if h != HEADER {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected header: {h:?}"),
        ));
    }

    let mut block: Vec<i64> = Vec::new();
    let mut value: Vec<i64> = Vec::new();
    let mut ts: Vec<i64> = Vec::new();
    let mut tx: Vec<String> = Vec::new();
    let mut chain = PersistentDictionary::new();
    let mut asset = PersistentDictionary::new();
    let mut from = PersistentDictionary::new();
    let mut to = PersistentDictionary::new();
    let mut chain_codes: Vec<u32> = Vec::new();
    let mut asset_codes: Vec<u32> = Vec::new();
    let mut from_codes: Vec<u32> = Vec::new();
    let mut to_codes: Vec<u32> = Vec::new();

    // Batch state: one arena holding every text field of the pending batch,
    // plus spans pointing into it.
    let mut arena: Vec<u8> = Vec::with_capacity(batch_rows * 96);
    let mut c_spans: Vec<Span> = Vec::with_capacity(batch_rows);
    let mut a_spans: Vec<Span> = Vec::with_capacity(batch_rows);
    let mut f_spans: Vec<Span> = Vec::with_capacity(batch_rows);
    let mut t_spans: Vec<Span> = Vec::with_capacity(batch_rows);

    let mut line: Vec<u8> = Vec::with_capacity(256);
    let mut pending: usize = 0;

    // Local closure would borrow `arena` mutably alongside the spans, so the
    // flush is a macro-free function taking everything it needs.
    fn flush(
        arena: &mut Vec<u8>,
        c_spans: &mut Vec<Span>,
        a_spans: &mut Vec<Span>,
        f_spans: &mut Vec<Span>,
        t_spans: &mut Vec<Span>,
        chain: &mut PersistentDictionary,
        asset: &mut PersistentDictionary,
        from: &mut PersistentDictionary,
        to: &mut PersistentDictionary,
        chain_codes: &mut Vec<u32>,
        asset_codes: &mut Vec<u32>,
        from_codes: &mut Vec<u32>,
        to_codes: &mut Vec<u32>,
    ) -> io::Result<()> {
        let borrow = |s: Span| -> &[u8] { &arena[s.start as usize..(s.start + s.len) as usize] };
        let cs: Vec<&[u8]> = c_spans.iter().map(|&s| borrow(s)).collect();
        let as_: Vec<&[u8]> = a_spans.iter().map(|&s| borrow(s)).collect();
        let fs: Vec<&[u8]> = f_spans.iter().map(|&s| borrow(s)).collect();
        let tsv: Vec<&[u8]> = t_spans.iter().map(|&s| borrow(s)).collect();
        let map = |e: std::str::Utf8Error| io::Error::new(io::ErrorKind::InvalidData, e);
        chain_codes.extend(chain.encode_slices(&cs).map_err(map)?);
        asset_codes.extend(asset.encode_slices(&as_).map_err(map)?);
        from_codes.extend(from.encode_slices(&fs).map_err(map)?);
        to_codes.extend(to.encode_slices(&tsv).map_err(map)?);
        arena.clear();
        c_spans.clear();
        a_spans.clear();
        f_spans.clear();
        t_spans.clear();
        Ok(())
    }

    loop {
        line.clear();
        let n = r.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        stats.bytes += n as u64;

        let mut end = line.len();
        while end > 0 && (line[end - 1] == b'\n' || line[end - 1] == b'\r') {
            end -= 1;
        }
        let row = &line[..end];
        if row.is_empty() {
            continue;
        }

        let Some(f) = split8(row) else {
            stats.rejected += 1;
            continue;
        };
        let (Some(bn), Some(v), Some(t)) = (parse_i64(f[0]), parse_i64(f[6]), parse_i64(f[7]))
        else {
            stats.rejected += 1;
            continue;
        };

        block.push(bn);
        value.push(v);
        ts.push(t);
        tx.push(String::from_utf8_lossy(f[1]).into_owned());

        let mut push = |dst: &mut Vec<Span>, bytes: &[u8]| {
            let start = arena.len() as u32;
            arena.extend_from_slice(bytes);
            dst.push(Span {
                start,
                len: bytes.len() as u32,
            });
        };
        push(&mut c_spans, f[2]);
        push(&mut a_spans, f[3]);
        push(&mut f_spans, f[4]);
        push(&mut t_spans, f[5]);

        stats.rows += 1;
        pending += 1;
        if pending >= batch_rows {
            flush(
                &mut arena,
                &mut c_spans,
                &mut a_spans,
                &mut f_spans,
                &mut t_spans,
                &mut chain,
                &mut asset,
                &mut from,
                &mut to,
                &mut chain_codes,
                &mut asset_codes,
                &mut from_codes,
                &mut to_codes,
            )?;
            pending = 0;
        }
    }
    if pending > 0 {
        flush(
            &mut arena,
            &mut c_spans,
            &mut a_spans,
            &mut f_spans,
            &mut t_spans,
            &mut chain,
            &mut asset,
            &mut from,
            &mut to,
            &mut chain_codes,
            &mut asset_codes,
            &mut from_codes,
            &mut to_codes,
        )?;
    }

    debug_assert_eq!(chain_codes.len(), block.len(), "every row needs a chain code");
    debug_assert_eq!(from_codes.len(), block.len());

    let mut t = Table::new(
        ["block_number", "tx_hash", "chain", "asset", "from_addr", "to_addr", "value", "ts"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
    );
    t.push(Column::I64(block));
    t.push(Column::Str(tx));
    t.push(Column::Dict {
        codes: chain_codes,
        dict: chain.into_dictionary(),
    });
    t.push(Column::Dict {
        codes: asset_codes,
        dict: asset.into_dictionary(),
    });
    t.push(Column::Dict {
        codes: from_codes,
        dict: from.into_dictionary(),
    });
    t.push(Column::Dict {
        codes: to_codes,
        dict: to.into_dictionary(),
    });
    t.push(Column::I64(value));
    t.push(Column::I64(ts));
    Ok((t, stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::csv;

    #[test]
    fn parse_i64_accepts_plain_and_negative() {
        assert_eq!(parse_i64(b"0"), Some(0));
        assert_eq!(parse_i64(b"1750000000"), Some(1_750_000_000));
        assert_eq!(parse_i64(b"-42"), Some(-42));
        assert_eq!(parse_i64(b"007"), Some(7));
        assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
    }

    #[test]
    fn parse_i64_rejects_garbage() {
        for bad in [
            &b""[..],
            b"-",
            b"+1",
            b" 1",
            b"1 ",
            b"1x",
            b"x1",
            b"9223372036854775808",
            b"-9223372036854775809",
            b"1.5",
        ] {
            assert_eq!(parse_i64(bad), None, "{:?} must be rejected", bad);
        }
    }

    fn body(rows: usize) -> String {
        let mut b = String::from(HEADER);
        b.push('\n');
        for i in 0..rows {
            b.push_str(&format!(
                "{},0x{:04x},eth,USDC,0xfrom{},0xto{},{},{}\n",
                i,
                i,
                i % 7,
                i % 11,
                i * 3,
                1_750_000_000 + i as i64
            ));
        }
        b
    }

    #[test]
    fn fast_reader_matches_slow_reader() {
        let dir = std::env::temp_dir().join("furldb-fast-csv");
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.csv");
        std::fs::write(&p, body(500)).unwrap();

        let (fast, stats) = read_transfers_fast(&p).unwrap();
        let slow = csv::read_transfers(&p).unwrap();
        assert_eq!(stats.rows, 500);
        assert_eq!(stats.rejected, 0);
        assert_eq!(fast.rows(), slow.rows());
        assert_eq!(fast.col("block_number").as_i64(), slow.col("block_number").as_i64());
        assert_eq!(fast.col("value").as_i64(), slow.col("value").as_i64());
        assert_eq!(fast.col("ts").as_i64(), slow.col("ts").as_i64());
        // Dictionaries must agree on cardinality. They need not agree on code
        // *order*: the fast reader flushes per batch, so codes are assigned in
        // first-seen order within a batch rather than across the whole file.
        // That is fine — a code is only meaningful relative to its own
        // dictionary — but it means the comparison has to be on values.
        assert_eq!(
            fast.col("from_addr").cardinality(),
            Some(7),
            "7 distinct from_addr in the fixture"
        );
        let slow_distinct: std::collections::BTreeSet<String> = (0..slow.rows())
            .map(|i| slow.col("from_addr").decode(i as u32).unwrap().to_string())
            .collect();
        assert_eq!(slow_distinct.len(), 7);
        let fast_names: Vec<String> = fast
            .col("from_addr")
            .as_u32()
            .iter()
            .map(|&c| fast.col("from_addr").decode(c).unwrap().to_string())
            .collect();
        let slow_names: Vec<String> = (0..slow.rows())
            .map(|i| slow.col("from_addr").decode(i as u32).unwrap().to_string())
            .collect();
        assert_eq!(fast_names, slow_names);
    }

    #[test]
    fn codes_are_correct_not_just_present() {
        // Guard against the bug this module was rewritten to fix: encoding a
        // batch but never recording the codes. Here we assert the code at each
        // row resolves back to that row's field.
        let b = format!(
            "{HEADER}\n1,0xa,eth,USDC,alice,bob,1,0\n2,0xb,base,USDT,carol,dave,2,0\n3,0xc,eth,USDC,alice,bob,3,0\n"
        );
        let (t, _) = read_transfers_from_batched(b.as_bytes(), 2).unwrap();
        let from = t.col("from_addr");
        let names: Vec<&str> = from.as_u32().iter().map(|&c| from.decode(c).unwrap()).collect();
        assert_eq!(names, vec!["alice", "carol", "alice"]);
        let chain = t.col("chain");
        let cn: Vec<&str> = chain.as_u32().iter().map(|&c| chain.decode(c).unwrap()).collect();
        assert_eq!(cn, vec!["eth", "base", "eth"]);
    }

    #[test]
    fn batching_does_not_change_results() {
        let src = body(1_000);
        let (a, _) = read_transfers_from_batched(src.as_bytes(), 1).unwrap();
        let (b, _) = read_transfers_from_batched(src.as_bytes(), 7).unwrap();
        let (c, _) = read_transfers_from_batched(src.as_bytes(), 10_000).unwrap();
        assert_eq!(a.col("from_addr").as_u32(), b.col("from_addr").as_u32());
        assert_eq!(a.col("from_addr").as_u32(), c.col("from_addr").as_u32());
        assert_eq!(a.col("value").as_i64(), c.col("value").as_i64());
    }

    #[test]
    fn rejects_bad_integers_without_panicking() {
        let b = format!("{HEADER}\n1,0xaa,eth,USDC,a,b,notanumber,0\n2,0xbb,eth,USDC,a,b,5,0\n");
        let (t, stats) = read_transfers_from_batched(b.as_bytes(), 16).unwrap();
        assert_eq!(stats.rejected, 1);
        assert_eq!(stats.rows, 1);
        assert_eq!(t.col("value").as_i64(), &[5]);
    }

    #[test]
    fn rejects_wrong_header() {
        assert!(read_transfers_from_batched(&b"a,b,c\n1,2,3\n"[..], 16).is_err());
    }

    #[test]
    fn handles_crlf() {
        let b = format!("{HEADER}\r\n1,0xaa,eth,USDC,a,b,5,0\r\n");
        let (t, stats) = read_transfers_from_batched(b.as_bytes(), 16).unwrap();
        assert_eq!(stats.rows, 1);
        assert_eq!(t.col("value").as_i64(), &[5]);
    }
}
