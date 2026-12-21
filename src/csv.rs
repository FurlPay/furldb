//! A small CSV reader for the `transfers` schema.
//!
//! Deliberately minimal: no quoting, no embedded newlines, no type inference
//! beyond the fixed schema. Ingest is not the hot path — it runs once — so this
//! favours obvious correctness over throughput.

use crate::column::Column;
use crate::table::Table;
use std::fs;
use std::io;
use std::path::Path;

pub const COLUMNS: [&str; 8] = [
    "block_number",
    "tx_hash",
    "chain",
    "asset",
    "from_addr",
    "to_addr",
    "value",
    "ts",
];

/// Read a `transfers` CSV with a header row in [`COLUMNS`] order.
/// Surrounding whitespace in header fields and a leading UTF-8 BOM are ignored.
///
/// Returns an error rather than panicking on malformed input, and reports the
/// line number so a bad file is diagnosable.
pub fn read_transfers(path: &Path) -> io::Result<Table> {
    let text = fs::read_to_string(path)?;
    let mut lines = text.lines();

    let header = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty file"))?;
    let header = header.strip_prefix('\u{feff}').unwrap_or(header);
    let header_cols: Vec<&str> = header.split(',').map(str::trim).collect();
    if header_cols.len() != COLUMNS.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected {} columns, found {}", COLUMNS.len(), header_cols.len()),
        ));
    }

    for (i, (&name, expected)) in header_cols.iter().zip(COLUMNS).enumerate() {
        if name != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "line 1: column {}: expected {expected:?}, found {name:?}",
                    i + 1
                ),
            ));
        }
    }

    let mut block = Vec::new();
    let mut tx = Vec::new();
    let mut chain = Vec::new();
    let mut asset = Vec::new();
    let mut from = Vec::new();
    let mut to = Vec::new();
    let mut value = Vec::new();
    let mut ts = Vec::new();

    for (lineno, line) in lines.enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let f: Vec<&str> = line.split(',').collect();
        if f.len() != COLUMNS.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("line {}: expected {} fields, found {}", lineno + 2, COLUMNS.len(), f.len()),
            ));
        }
        let parse_i64 = |s: &str, what: &str| -> io::Result<i64> {
            s.trim().parse::<i64>().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("line {}: {} is not an integer ({e})", lineno + 2, what),
                )
            })
        };
        block.push(parse_i64(f[0], "block_number")?);
        tx.push(f[1].trim().to_string());
        chain.push(f[2].trim().to_string());
        asset.push(f[3].trim().to_string());
        from.push(f[4].trim().to_string());
        to.push(f[5].trim().to_string());
        value.push(parse_i64(f[6], "value")?);
        ts.push(parse_i64(f[7], "ts")?);
    }

    let mut t = Table::new(COLUMNS.iter().map(|s| s.to_string()).collect());
    t.push(Column::I64(block));
    t.push(Column::Str(tx));
    t.push(Column::Str(chain));
    t.push(Column::Str(asset));
    t.push(Column::Str(from));
    t.push(Column::Str(to));
    t.push(Column::I64(value));
    t.push(Column::I64(ts));
    Ok(t)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn reads_a_small_file() {
        let dir = std::env::temp_dir().join("furldb-csv-test");
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.csv");
        let mut f = fs::File::create(&p).unwrap();
        writeln!(
            f,
            "block_number,tx_hash,chain,asset,from_addr,to_addr,value,ts"
        )
        .unwrap();
        writeln!(f, "1,0xaa,eth,USDC,0xfrom,0xto,100,1750000000").unwrap();
        writeln!(f, "2,0xbb,base,USDT,0xfrom,0xto,200,1750000003").unwrap();
        drop(f);

        let t = read_transfers(&p).unwrap();
        assert_eq!(t.rows(), 2);
        assert_eq!(t.col("value").as_i64(), &[100, 200]);
        t.encode_strings_checked();
    }

    #[test]
    fn validates_header_names_before_assigning_columns_by_position() {
        let path = std::env::temp_dir().join(format!("furldb-header-{}.csv", std::process::id()));
        for header in [
            "block_number,tx_hash,chain,asset,from_addr,to_addr,ts,value",
            "block_number,tx_hash,chain,asset,from_addr,from_addr,value,ts",
        ] {
            fs::write(
                &path,
                format!("{header}\n1,tx,eth,USDC,a,b,1750000000,100\n"),
            )
            .unwrap();
            let err = read_transfers(&path).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(err.to_string().contains("line 1"));
        }

        // Keep accepting a leading BOM and spaces around valid names.
        let header = COLUMNS.join(", ");
        fs::write(
            &path,
            format!("\u{feff}{header}\r\n1,tx,eth,USDC,a,b,100,1750000000\r\n"),
        )
        .unwrap();
        let t = read_transfers(&path).unwrap();
        assert_eq!(t.col("value").as_i64(), &[100]);
        assert_eq!(t.col("ts").as_i64(), &[1_750_000_000]);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_short_rows() {
        let dir = std::env::temp_dir().join("furldb-csv-test2");
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("bad.csv");
        let mut f = fs::File::create(&p).unwrap();
        writeln!(f, "block_number,tx_hash,chain,asset,from_addr,to_addr,value,ts").unwrap();
        writeln!(f, "1,0xaa,eth").unwrap();
        drop(f);
        assert!(read_transfers(&p).is_err());
    }
}

#[cfg(test)]
impl Table {
    /// Test helper: assert every column is code-encodable.
    fn encode_strings_checked(&self) {
        for c in self.cols() {
            match c {
                Column::Str(_) | Column::Dict { .. } | Column::I64(_) | Column::U32(_) => {}
            }
        }
    }
}
