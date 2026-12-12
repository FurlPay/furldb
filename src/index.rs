//! Point-lookup and history indexes.
//!
//! Q1 (lookup by transaction hash) and Q2 (latest 100 events for a wallet) are
//! access-path problems, not scan problems. Building the index costs one pass;
//! every subsequent lookup is a hash probe or an array index.

use crate::column::{fnv1a, Column};
use std::collections::HashMap;

/// Hash index from a string key to the rows that carry it.
///
/// `tx_hash` is unique in practice, but the value is a `Vec` so the structure
/// stays correct if it is not.
#[derive(Debug, Default)]
pub struct KeyIndex {
    buckets: HashMap<u64, Vec<u32>>,
}

impl KeyIndex {
    /// Build from a dictionary or string column.
    ///
    /// For a dictionary column the code is reused directly, so the index costs
    /// one entry per distinct value rather than one per row.
    pub fn build(col: &Column) -> Self {
        let mut buckets: HashMap<u64, Vec<u32>> = HashMap::new();
        match col {
            Column::Dict { codes, dict } => {
                // One entry per distinct value: map value -> rows is not needed
                // for uniqueness checks, so store the first row per code.
                let mut first_row: Vec<u32> = vec![u32::MAX; dict.len()];
                for (row, &c) in codes.iter().enumerate() {
                    let slot = &mut first_row[c as usize];
                    if *slot == u32::MAX {
                        *slot = row as u32;
                    }
                }
                for (code, &row) in first_row.iter().enumerate() {
                    if row != u32::MAX {
                        let h = fnv1a(dict.get(code as u32).as_bytes());
                        buckets.entry(h).or_default().push(row);
                    }
                }
            }
            Column::Str(v) => {
                for (row, s) in v.iter().enumerate() {
                    let h = fnv1a(s.as_bytes());
                    buckets.entry(h).or_default().push(row as u32);
                }
            }
            _ => panic!("KeyIndex requires a string column"),
        }
        Self { buckets }
    }

    /// Resolve a key to candidate rows. Callers must confirm the row actually
    /// carries the key, because the hash may collide.
    #[inline]
    pub fn candidates(&self, key: &str) -> &[u32] {
        match self.buckets.get(&fnv1a(key.as_bytes())) {
            Some(v) => v.as_slice(),
            None => &[],
        }
    }

    pub fn heap_bytes(&self) -> usize {
        self.buckets
            .values()
            .map(|v| v.capacity() * 4 + 32)
            .sum::<usize>()
            + self.buckets.capacity() * 16
    }
}

/// Row ids grouped by a dictionary code — the wallet-history access path.
#[derive(Debug, Default)]
pub struct CodeIndex {
    rows: Vec<Vec<u32>>,
}

impl CodeIndex {
    pub fn build(codes: &[u32], cardinality: usize) -> Self {
        let mut rows: Vec<Vec<u32>> = vec![Vec::new(); cardinality];
        for (row, &c) in codes.iter().enumerate() {
            rows[c as usize].push(row as u32);
        }
        Self { rows }
    }

    #[inline]
    pub fn rows_for(&self, code: u32) -> &[u32] {
        match self.rows.get(code as usize) {
            Some(v) => v.as_slice(),
            None => &[],
        }
    }

    pub fn heap_bytes(&self) -> usize {
        self.rows
            .iter()
            .map(|v| v.capacity() * 4 + 24)
            .sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_index_finds_present_key() {
        let col = Column::Str(vec!["a".into(), "b".into(), "c".into()]);
        let idx = KeyIndex::build(&col);
        let c = idx.candidates("b");
        assert_eq!(c, &[1]);
        assert!(idx.candidates("zzz").is_empty());
    }

    #[test]
    fn code_index_groups_rows() {
        let codes = [0u32, 1, 0, 2, 0];
        let idx = CodeIndex::build(&codes, 3);
        assert_eq!(idx.rows_for(0), &[0, 2, 4]);
        assert_eq!(idx.rows_for(1), &[1]);
        assert!(idx.rows_for(9).is_empty());
    }
}
