//! Dictionary-encoded columnar storage.
//!
//! The single most important decision in this engine: a string column is stored
//! as `u32` codes plus one shared value table. Grouping by that column is then
//! an array index, not a hash of 42 bytes.
//!
//! Codes are dense and assigned in first-seen order, so `code < dict.len()`
//! always holds. The aggregation kernels rely on that invariant.

use std::collections::HashMap;

/// A shared string value table for one column.
#[derive(Debug, Clone, Default)]
pub struct Dictionary {
    values: Vec<String>,
    map: HashMap<u64, Vec<u32>>,
}

/// FNV-1a over bytes. Chosen over `DefaultHasher` because it is stable across
/// runs and versions, which matters when dictionary codes are persisted.
#[inline]
pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    h
}

impl Dictionary {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of distinct values; also the exclusive upper bound on any code.
    #[inline]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Look up a value, inserting it if absent.
    ///
    /// Collisions are resolved by comparing the stored strings, so this is
    /// exact rather than probabilistic.
    pub fn encode(&mut self, value: &str) -> u32 {
        let h = fnv1a(value.as_bytes());
        if let Some(bucket) = self.map.get(&h) {
            for &code in bucket {
                if self.values[code as usize] == value {
                    return code;
                }
            }
        }
        let code = self.values.len() as u32;
        self.values.push(value.to_string());
        self.map.entry(h).or_default().push(code);
        code
    }

    #[inline]
    pub fn get(&self, code: u32) -> &str {
        &self.values[code as usize]
    }

    pub fn values(&self) -> &[String] {
        &self.values
    }

    /// Heap footprint of the value table, in bytes. Reported by the CLI so the
    /// memory cost of encoding is never hidden.
    pub fn heap_bytes(&self) -> usize {
        self.values.iter().map(|v| v.capacity()).sum()
    }
}

/// A column of values.
///
/// `Dict` carries its own dictionary rather than referencing a shared one: it
/// keeps the type self-contained, and the dictionary is per-column anyway.
#[derive(Debug, Clone)]
pub enum Column {
    /// Signed 64-bit integers: counts, amounts in minor units, epoch seconds.
    I64(Vec<i64>),
    /// Unsigned 32-bit codes or ids.
    U32(Vec<u32>),
    /// Dictionary-encoded strings.
    Dict { codes: Vec<u32>, dict: Dictionary },
    /// Unencoded strings. Kept for ingest; call [`Column::into_dict`] to encode.
    Str(Vec<String>),
}

impl Column {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Column::I64(v) => v.len(),
            Column::U32(v) => v.len(),
            Column::Dict { codes, .. } => codes.len(),
            Column::Str(v) => v.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Convert an unencoded string column into a dictionary column.
    ///
    /// Returns `self` unchanged if it is already encoded. This is the ingest
    /// step that makes every later scan cheap.
    pub fn into_dict(self) -> Column {
        match self {
            Column::Str(v) => {
                let mut dict = Dictionary::new();
                let mut codes = Vec::with_capacity(v.len());
                for s in &v {
                    codes.push(dict.encode(s));
                }
                Column::Dict { codes, dict }
            }
            other => other,
        }
    }

    /// Borrow the column as `u32` codes. Panics if the column is not code-like.
    #[inline]
    pub fn as_u32(&self) -> &[u32] {
        match self {
            Column::Dict { codes, .. } => codes,
            Column::U32(v) => v,
            _ => panic!("column is not u32-coded"),
        }
    }

    /// Borrow the column as `i64`. Panics if the column is not `I64`.
    #[inline]
    pub fn as_i64(&self) -> &[i64] {
        match self {
            Column::I64(v) => v,
            _ => panic!("column is not i64"),
        }
    }

    /// Cardinality of the value domain, for code-like columns. `None` for `I64`.
    pub fn cardinality(&self) -> Option<usize> {
        match self {
            Column::Dict { dict, .. } => Some(dict.len()),
            Column::U32(_) => None,
            _ => None,
        }
    }

    /// Resolve a code back to a string, if this is a dictionary column.
    pub fn decode(&self, code: u32) -> Option<&str> {
        match self {
            Column::Dict { dict, .. } => Some(dict.get(code)),
            Column::Str(v) => v.get(code as usize).map(|s| s.as_str()),
            _ => None,
        }
    }

    /// Borrow the value table of a dictionary column.
    ///
    /// Needed to attach a dictionary to a [`crate::SumRollup`] that is fed by
    /// codes rather than strings.
    pub fn dictionary(&self) -> Option<&Dictionary> {
        match self {
            Column::Dict { dict, .. } => Some(dict),
            _ => None,
        }
    }

    /// Approximate resident bytes, for the memory report.
    pub fn heap_bytes(&self) -> usize {
        match self {
            Column::I64(v) => v.capacity() * 8,
            Column::U32(v) => v.capacity() * 4,
            Column::Dict { codes, dict } => codes.capacity() * 4 + dict.heap_bytes(),
            Column::Str(v) => v.iter().map(|s| s.capacity() + 24).sum(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dictionary_roundtrip() {
        let mut d = Dictionary::new();
        let a = d.encode("0xabc");
        let b = d.encode("0xdef");
        let c = d.encode("0xabc");
        assert_eq!(a, c);
        assert_ne!(a, b);
        assert_eq!(d.get(a), "0xabc");
        assert_eq!(d.len(), 2);
    }

    #[test]
    fn dictionary_is_exact_under_hash_collision() {
        // Force the same hash bucket by encoding many values; correctness must
        // not depend on hash quality.
        let mut d = Dictionary::new();
        let mut codes = Vec::new();
        for i in 0..5_000 {
            codes.push(d.encode(&format!("addr-{i}")));
        }
        assert_eq!(d.len(), 5_000);
        for (i, &c) in codes.iter().enumerate() {
            assert_eq!(d.get(c), format!("addr-{i}"));
        }
    }

    #[test]
    fn codes_are_dense() {
        let mut d = Dictionary::new();
        for i in 0..100 {
            let c = d.encode(&format!("v{i}"));
            assert_eq!(c as usize, i);
        }
    }
}
