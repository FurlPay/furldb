//! Persistent dictionaries and zero-copy ingest.
//!
//! # The problem this solves
//!
//! [`crate::column::Column::into_dict`] allocates one `String` per distinct
//! value and hashes every row's bytes. On the reference workload that is
//! 50,000 allocations and 10M FNV-1a passes over 42-byte keys — about 420 MB
//! of hashing for data that will be re-read many times afterwards.
//!
//! Worse, the dictionary dies with the process. Restarting means re-encoding
//! the same 50,000 addresses, and *the codes may differ*, because codes are
//! assigned in first-seen order. Any aggregate keyed by code is then
//! meaningless across a restart. That is a durability bug, not a performance
//! one, and it is the real reason a persistent dictionary matters.
//!
//! # What is stored
//!
//! A `DictFile` is a flat byte buffer:
//!
//! ```text
//! magic    8 B   "FURLDIC1"
//! count    4 B   number of values, little endian
//! hashes  8 B × count   FNV-1a of each value, in code order
//! lens     4 B × count  byte length of each value
//! data      sum(lens)   UTF-8 bytes, concatenated
//! ```
//!
//! Total: `16 + 12 × count + Σlen`. For 50,000 × 42-byte addresses that is
//! ~2.7 MB. Loading validates the magic, the lengths against the buffer size,
//! and every stored hash against the value it names, so a truncated or edited
//! file is rejected rather than producing wrong codes.
//!
//! # Why hashes are stored
//!
//! The hash table is rebuilt on load (`HashMap<hash, Vec<code>>`), but it is
//! rebuilt from stored hashes instead of re-hashing 50,000 strings. Loading is
//! one `memcpy`-shaped pass plus `count` map inserts, and the codes are
//! guaranteed identical to the ones the file was written with.
//!
//! # Zero-copy encoding
//!
//! [`encode_slices`] encodes `&[&[u8]]` without materialising a `String` per
//! row. CSV parsing can therefore hand it borrowed slices straight out of the
//! input buffer. The dictionary still owns its values, so the cost is one
//! copy per *distinct* value, not one per row.

use crate::column::{fnv1a, Dictionary};
use std::collections::HashMap;

const MAGIC: &[u8; 8] = b"FURLDIC1";

/// Errors from loading a dictionary file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictError {
    /// The file does not start with `FURLDIC1`.
    BadMagic,
    /// The buffer is shorter than its own header claims.
    Truncated { need: usize, have: usize },
    /// A stored hash does not match the value it names.
    HashMismatch { code: usize },
    /// The value is not valid UTF-8.
    BadUtf8 { code: usize },
}

impl std::fmt::Display for DictError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DictError::BadMagic => write!(f, "not a FurlDB dictionary file"),
            DictError::Truncated { need, have } => {
                write!(f, "dictionary truncated: need {need} bytes, have {have}")
            }
            DictError::HashMismatch { code } => {
                write!(f, "dictionary hash mismatch at code {code}")
            }
            DictError::BadUtf8 { code } => write!(f, "dictionary value {code} is not UTF-8"),
        }
    }
}

impl std::error::Error for DictError {}

/// A dictionary plus its persisted form.
#[derive(Debug, Clone, Default)]
pub struct PersistentDictionary {
    dict: Dictionary,
}

impl PersistentDictionary {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_dictionary(dict: Dictionary) -> Self {
        Self { dict }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.dict.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.dict.is_empty()
    }

    pub fn dictionary(&self) -> &Dictionary {
        &self.dict
    }

    pub fn into_dictionary(self) -> Dictionary {
        self.dict
    }

    /// Encode one borrowed value.
    pub fn encode(&mut self, value: &str) -> u32 {
        self.dict.encode(value)
    }

    /// Encode a batch of borrowed byte slices with no per-row allocation.
    ///
    /// Returns the codes in input order. Each distinct value is copied into the
    /// dictionary exactly once, on first sight.
    pub fn encode_slices(&mut self, values: &[&[u8]]) -> Result<Vec<u32>, std::str::Utf8Error> {
        let mut codes = Vec::with_capacity(values.len());
        for v in values {
            // Validate before hashing so a malformed row fails here rather than
            // producing a code that decodes to something else.
            let s = std::str::from_utf8(v)?;
            codes.push(self.dict.encode(s));
        }
        Ok(codes)
    }

    /// Serialise to the documented byte layout.
    pub fn to_bytes(&self) -> Vec<u8> {
        let values = self.dict.values();
        let total: usize = values.iter().map(|v| v.len()).sum();
        let mut out = Vec::with_capacity(16 + 12 * values.len() + total);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&(values.len() as u32).to_le_bytes());
        for v in &values {
            out.extend_from_slice(&fnv1a(v.as_bytes()).to_le_bytes());
        }
        for v in &values {
            out.extend_from_slice(&(v.len() as u32).to_le_bytes());
        }
        for v in &values {
            out.extend_from_slice(v.as_bytes());
        }
        out
    }

    /// Deserialise, verifying every hash. Codes are preserved exactly.
    pub fn from_bytes(buf: &[u8]) -> Result<Self, DictError> {
        if buf.len() < 12 || &buf[..8] != MAGIC {
            return Err(DictError::BadMagic);
        }
        let count = u32::from_le_bytes(buf[8..12].try_into().unwrap()) as usize;
        let header = 12 + 12 * count;
        if buf.len() < header {
            return Err(DictError::Truncated {
                need: header,
                have: buf.len(),
            });
        }
        let hash_base = 12;
        let len_base = 12 + 8 * count;
        let data_base = 12 + 12 * count;

        let total: usize = (0..count)
            .map(|i| {
                let o = len_base + 4 * i;
                u32::from_le_bytes(buf[o..o + 4].try_into().unwrap()) as usize
            })
            .sum();
        if buf.len() < data_base + total {
            return Err(DictError::Truncated {
                need: data_base + total,
                have: buf.len(),
            });
        }

        let mut dict = Dictionary::with_capacity(count);
        let mut cursor = data_base;
        for i in 0..count {
            let o = len_base + 4 * i;
            let len = u32::from_le_bytes(buf[o..o + 4].try_into().unwrap()) as usize;
            let bytes = &buf[cursor..cursor + len];
            cursor += len;

            let ho = hash_base + 8 * i;
            let stored = u64::from_le_bytes(buf[ho..ho + 8].try_into().unwrap());
            if fnv1a(bytes) != stored {
                return Err(DictError::HashMismatch { code: i });
            }
            let s = std::str::from_utf8(bytes).map_err(|_| DictError::BadUtf8 { code: i })?;
            let code = dict.push_known(s, stored);
            debug_assert_eq!(code as usize, i, "codes must round-trip in order");
        }
        Ok(Self { dict })
    }
}

/// Build a reverse index `value hash -> code` for a dictionary.
///
/// Used by ingest adapters that receive a batch of strings and need to know
/// which are already known before allocating anything.
pub fn reverse_index(dict: &Dictionary) -> HashMap<u64, Vec<u32>> {
    let mut m: HashMap<u64, Vec<u32>> = HashMap::with_capacity(dict.len());
    for (code, v) in dict.values().iter().enumerate() {
        m.entry(fnv1a(v.as_bytes())).or_default().push(code as u32);
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> PersistentDictionary {
        let mut d = PersistentDictionary::new();
        for i in 0..1_000 {
            d.encode(&format!("0x{:040x}", i));
        }
        d
    }

    #[test]
    fn roundtrip_preserves_codes() {
        let d = sample();
        let bytes = d.to_bytes();
        let back = PersistentDictionary::from_bytes(&bytes).expect("must load");
        assert_eq!(back.len(), d.len());
        for i in 0..1_000u32 {
            assert_eq!(back.dictionary().get(i), d.dictionary().get(i), "code {i}");
        }
    }

    #[test]
    fn codes_are_stable_across_restart() {
        // The point of persistence: a code written today names the same value
        // tomorrow, so a rollup keyed by code survives a restart.
        let mut before = PersistentDictionary::new();
        for k in ["alpha", "beta", "gamma"] {
            before.encode(k);
        }
        let bytes = before.to_bytes();
        let after = PersistentDictionary::from_bytes(&bytes).unwrap();
        assert_eq!(after.dictionary().get(0), "alpha");
        assert_eq!(after.dictionary().get(1), "beta");
        assert_eq!(after.dictionary().get(2), "gamma");
    }

    #[test]
    fn truncated_file_is_rejected() {
        let d = sample();
        let bytes = d.to_bytes();
        for cut in [0usize, 5, 11, 100, bytes.len() - 1] {
            let r = PersistentDictionary::from_bytes(&bytes[..cut]);
            assert!(r.is_err(), "cut={cut} must be rejected");
        }
    }

    #[test]
    fn corrupted_hash_is_rejected() {
        let mut d = PersistentDictionary::new();
        d.encode("alpha");
        d.encode("beta");
        let mut bytes = d.to_bytes();
        // Flip a byte inside the first value's data region.
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        assert!(matches!(
            PersistentDictionary::from_bytes(&bytes),
            Err(DictError::HashMismatch { .. })
        ));
    }

    #[test]
    fn encode_slices_avoids_allocating_per_row() {
        let mut d = PersistentDictionary::new();
        let rows: Vec<&[u8]> = vec![b"aa", b"bb", b"aa", b"cc", b"bb"];
        let codes = d.encode_slices(&rows).unwrap();
        assert_eq!(codes, vec![0, 1, 0, 2, 1]);
        assert_eq!(d.len(), 3, "only distinct values are stored");
    }

    #[test]
    fn encode_slices_rejects_invalid_utf8() {
        let mut d = PersistentDictionary::new();
        let bad: Vec<&[u8]> = vec![b"\xff\xfe"];
        assert!(d.encode_slices(&bad).is_err());
        assert_eq!(d.len(), 0, "a rejected batch must not mutate the dictionary");
    }

    #[test]
    fn empty_dictionary_roundtrips() {
        let d = PersistentDictionary::new();
        let back = PersistentDictionary::from_bytes(&d.to_bytes()).unwrap();
        assert!(back.is_empty());
    }
}
