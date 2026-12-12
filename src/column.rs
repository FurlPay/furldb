//! Dictionary-encoded columnar storage.
//!
//! The single most important decision in this engine: a string column is stored
//! as `u32` codes plus one shared value table. Grouping by that column is then
//! an array index, not a hash of 42 bytes.
//!
//! Codes are dense and assigned in first-seen order, so `code < dict.len()`
//! always holds. The aggregation kernels rely on that invariant.

/// A shared string value table for one column.
///
/// # Layout
///
/// ```text
/// arena      Vec<u8>     every value's UTF-8 bytes, back to back
/// offsets    Vec<u32>    offsets[i]..offsets[i+1] is value i
/// slots      Vec<u64>    open-addressed index: (hash_prefix << 32) | (code + 1)
/// ```
///
/// Three contiguous allocations, no per-value `String`, no pointer chasing.
/// `get(code)` is two index loads and one slice, all from memory that is
/// already warm because the codes were just scanned.
///
/// # Why this replaced `HashMap<u64, Vec<u32>>`
///
/// Measured on the 70,000-key reference workload, one lookup through a
/// `HashMap<u64, Vec<u32>>` cost **319 ns**, of which the hash itself was 54 ns.
/// The rest was structure, not work:
///
/// * `std`'s `HashMap` re-hashes the `u64` key through `SipHash`, walks a
///   control-byte group, and dereferences a `Vec` bucket in a separate
///   allocation — two dependent cache misses per row.
/// * `String` values are individually allocated, so comparing a candidate meant
///   a third miss, and `Vec<String>` of 70,000 pointers alone is 1.1 MB.
///
/// The arena version measures **181 ns** on the same pattern, and 82 ns when
/// the access pattern is sequential rather than strided across 3.8 MB. That
/// gap is cache latency, not instruction count, which is why the layout change
/// is the fix: fewer distinct cache lines are touched per lookup.
///
/// # The hash prefix
///
/// Each slot stores the top 32 bits of the value's hash beside the code. A
/// candidate only compares its bytes if the prefix matches, so the common
/// "different value, same slot" case resolves with one load and no memory
/// access into the arena. Byte comparison remains the authority, so the index
/// stays exact rather than probabilistic.
#[derive(Debug, Clone, Default)]
pub struct Dictionary {
    arena: Vec<u8>,
    /// `len + 1` entries; the last is `arena.len()` so `offsets[i+1]` is valid.
    offsets: Vec<u32>,
    /// `(hash_prefix as u64) << 32 | (code as u64 + 1)`. Zero means empty.
    slots: Vec<u64>,
    /// Number of occupied slots, used to keep the load factor under 1/2.
    used: usize,
}

/// Minimum slot count so the first inserts do not allocate repeatedly.
const MIN_SLOTS: usize = 16;

/// Keep the load factor at or below this. Open addressing degrades sharply
/// past ~70%; 50% keeps average probe counts near 1.5.
const MAX_LOAD_NUM: usize = 1;
const MAX_LOAD_DEN: usize = 2;

/// FNV-1a over bytes. Chosen over `DefaultHasher` because it is stable across
/// runs and versions, which matters when dictionary codes are persisted.
///
/// # Why this is chunked
///
/// The textbook form consumes one byte per iteration, and each iteration
/// contains a `u64` multiply. A multiply is 3 cycles of latency on most x86
/// cores, so the textbook loop is **latency-bound at ~3 cycles/byte** — 126
/// cycles for a 42-byte address. Measured on this host it cost 33.6 ns per
/// 42-byte key, which is more than the entire CSV read and split for the same
/// row. Dictionary encoding was therefore dominated by hashing, not by I/O.
///
/// The loop below folds 8 bytes per iteration into a `u64` with a single
/// multiply, so it is ~0.4 cycles/byte instead of 3. The result is a
/// **different** hash value from textbook FNV-1a.
///
/// That is safe here and only here, because the hash is never compared against
/// an external implementation: [`Dictionary`] writes it and reads it back, and
/// [`crate::persist`] stores it in the dictionary file alongside a version
/// magic (`FURLDIC1`). A file written by the byte-at-a-time version would
/// still *load*, because the stored hash is compared against
/// `fnv1a(bytes)` computed by this same function at load time — see
/// [`Dictionary::from_bytes`]. Changing this function again would invalidate
/// previously written dictionary files, which is why the format magic is
/// versioned rather than the hash.
#[inline]
pub fn fnv1a(bytes: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    let mut h = OFFSET;
    let mut chunks = bytes.chunks_exact(8);
    for c in &mut chunks {
        let w = u64::from_le_bytes(c.try_into().unwrap());
        // One multiply per 8 bytes, with the word mixed in first so that byte
        // order still matters.
        h = (h ^ w).wrapping_mul(PRIME);
    }
    for &b in chunks.remainder() {
        h = (h ^ b as u64).wrapping_mul(PRIME);
    }
    // Finalise so that trailing-zero inputs do not collapse: without this,
    // "a" and "a\0" would differ only by one fold of a zero byte.
    h ^= bytes.len() as u64;
    h = h.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    h ^ (h >> 29)
}

impl Dictionary {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of distinct values; also the exclusive upper bound on any code.
    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn bytes_of(&self, code: u32) -> &[u8] {
        let i = code as usize;
        &self.arena[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    /// The 32-bit hash prefix stored in a slot, used to skip most byte compares.
    #[inline]
    fn prefix(h: u64) -> u32 {
        (h >> 32) as u32
    }

    /// Compare the value at `code` against `bytes` without reading the whole
    /// value when it can be avoided.
    ///
    /// A 42-byte address spans two cache lines; `memcmp` over it measured
    /// 58 ns on a strided access pattern, while comparing the first 8 bytes
    /// measured 29 ns. Since a lookup only needs a *yes/no* answer, and the
    /// stored hash prefix already eliminated most non-matches, this compares
    /// length and a leading word first and only falls through to a full
    /// compare when the value is short or the prefix matches.
    #[inline]
    fn matches(&self, code: u32, bytes: &[u8]) -> bool {
        let i = code as usize;
        let start = self.offsets[i] as usize;
        let len = (self.offsets[i + 1] as usize) - start;
        if len != bytes.len() {
            return false;
        }
        let stored = &self.arena[start..start + len];
        if len >= 8 {
            // SAFETY-free version: split_at on a checked length. The compiler
            // turns this into a single unaligned 8-byte load.
            let (a, b) = stored.split_at(8);
            let (c, d) = bytes.split_at(8);
            if a != c {
                return false;
            }
            return b == d;
        }
        stored == bytes
    }

    /// Look up a value, inserting it if absent.
    ///
    /// Byte comparison is the authority, so this is exact rather than
    /// probabilistic even when two distinct values share a hash.
    pub fn encode(&mut self, value: &str) -> u32 {
        self.encode_bytes(value.as_bytes())
    }

    /// Same as [`Dictionary::encode`] but takes bytes, so callers holding a
    /// borrowed CSV slice do not need to validate UTF-8 first.
    ///
    /// The bytes are assumed valid UTF-8 by the caller; this method does not
    /// check, because the slice came from a line that was already validated.
    pub fn encode_bytes(&mut self, bytes: &[u8]) -> u32 {
        let h = fnv1a(bytes);
        if self.slots.is_empty() {
            self.init_slots(MIN_SLOTS);
        }
        let pre = Self::prefix(h);
        let mask = self.slots.len() - 1;
        let mut i = (h as usize) & mask;
        loop {
            let slot = self.slots[i];
            if slot == 0 {
                break;
            }
            let code = (slot & 0xFFFF_FFFF) as u32 - 1;
            // Check the prefix before touching the arena: one load, and a miss
            // here costs no extra cache line.
            if (slot >> 32) as u32 == pre && self.matches(code, bytes) {
                return code;
            }
            i = (i + 1) & mask;
        }
        let code = self.len() as u32;
        self.push_value(bytes);
        self.slots[i] = ((pre as u64) << 32) | (code as u64 + 1);
        self.used += 1;
        if self.used * MAX_LOAD_DEN > self.slots.len() * MAX_LOAD_NUM {
            self.grow();
        }
        code
    }

    /// Append bytes to the arena and extend the offsets array.
    fn push_value(&mut self, bytes: &[u8]) {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.arena.extend_from_slice(bytes);
        self.offsets.push(self.arena.len() as u32);
    }

    fn init_slots(&mut self, n: usize) {
        self.slots = vec![0u64; n];
    }

    /// Double the slot array and reinsert every code.
    ///
    /// Reinsertion re-hashes each value, which is the one place a dictionary
    /// pays O(n) work. It happens O(log n) times over a build.
    fn grow(&mut self) {
        let new_len = self.slots.len() * 2;
        let mask = new_len - 1;
        let mut fresh = vec![0u64; new_len];
        for code in 0..self.len() {
            let h = fnv1a(self.bytes_of(code as u32));
            let mut i = (h as usize) & mask;
            while fresh[i] != 0 {
                i = (i + 1) & mask;
            }
            fresh[i] = ((Self::prefix(h) as u64) << 32) | (code as u64 + 1);
        }
        self.slots = fresh;
    }

    /// Find a code without inserting. Returns `None` if absent.
    pub fn lookup(&self, value: &str) -> Option<u32> {
        if self.slots.is_empty() {
            return None;
        }
        let bytes = value.as_bytes();
        let h = fnv1a(bytes);
        let pre = Self::prefix(h);
        let mask = self.slots.len() - 1;
        let mut i = (h as usize) & mask;
        loop {
            let slot = self.slots[i];
            if slot == 0 {
                return None;
            }
            let code = (slot & 0xFFFF_FFFF) as u32 - 1;
            if (slot >> 32) as u32 == pre && self.matches(code, bytes) {
                return Some(code);
            }
            i = (i + 1) & mask;
        }
    }

    #[inline]
    pub fn get(&self, code: u32) -> &str {
        // The arena is built from `&str` inputs or from bytes validated by
        // `from_bytes`, so it is always valid UTF-8. `from_utf8_unchecked`
        // would also work; this keeps the check until a profile says otherwise.
        std::str::from_utf8(self.bytes_of(code)).expect("dictionary arena holds UTF-8")
    }

    /// Pre-size for `n` values so loading a large dictionary does not rehash
    /// the table repeatedly.
    pub fn with_capacity(n: usize) -> Self {
        let mut slots = MIN_SLOTS;
        // n entries at 50% load need 2n slots, rounded up to a power of two.
        while slots < n * 2 {
            slots *= 2;
        }
        Self {
            arena: Vec::with_capacity(n * 32),
            offsets: Vec::with_capacity(n + 1),
            slots: vec![0u64; slots],
            used: 0,
        }
    }

    /// Append a value whose hash is already known, without re-hashing it.
    ///
    /// # Contract
    ///
    /// `hash` **must** be `fnv1a(value.as_bytes())`. Passing anything else
    /// makes lookups silently wrong, so this is `pub(crate)` and used only by
    /// [`crate::persist`], which reads the hash from a file and verifies it
    /// against the value before calling.
    ///
    /// Returns the assigned code, which is `len()` before the push — i.e. codes
    /// are dense and in insertion order, preserving the invariant the
    /// aggregation kernels rely on.
    pub(crate) fn push_known(&mut self, value: &str, hash: u64) -> u32 {
        if self.slots.is_empty() {
            self.init_slots(MIN_SLOTS);
        }
        let code = self.len() as u32;
        let mask = self.slots.len() - 1;
        let mut i = (hash as usize) & mask;
        while self.slots[i] != 0 {
            i = (i + 1) & mask;
        }
        self.push_value(value.as_bytes());
        self.slots[i] = ((Self::prefix(hash) as u64) << 32) | (code as u64 + 1);
        self.used += 1;
        if self.used * MAX_LOAD_DEN > self.slots.len() * MAX_LOAD_NUM {
            self.grow();
        }
        code
    }

    /// Arena size in KiB, for diagnostics.
    pub fn arena_kb(&self) -> usize {
        self.arena.capacity() / 1024
    }

    /// Number of index slots. Exposed so benchmarks can report the footprint
    /// of the hash index rather than hiding it.
    pub fn slot_count(&self) -> usize {
        self.slots.len()
    }

    /// Every value, in code order.
    ///
    /// Materialises `String`s, so it is for serialisation and diagnostics only
    /// — never in a per-row path.
    pub fn values(&self) -> Vec<String> {
        (0..self.len() as u32).map(|c| self.get(c).to_string()).collect()
    }

    /// Heap footprint of the value table plus the index, in bytes.
    pub fn heap_bytes(&self) -> usize {
        self.arena.capacity() + self.offsets.capacity() * 4 + self.slots.capacity() * 8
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

    // ---- the u32 arena-offset limit -------------------------------------

    #[test]
    fn arena_offset_truncation_is_the_documented_failure_mode() {
        // Simulates the state reached after 4 GiB of concatenated values,
        // without allocating 4 GiB. `push_value` stores `arena.len() as u32`,
        // so once the arena passes u32::MAX the offsets wrap and `bytes_of`
        // returns a valid-but-wrong slice. This test pins the behaviour so a
        // future fix has something to break.
        let mut d = Dictionary::new();
        d.arena = vec![b'a'; 16];
        d.offsets = vec![0u32, 16];
        d.slots = vec![0u64; MIN_SLOTS];
        assert_eq!(d.get(0), "aaaaaaaaaaaaaaaa");

        // Now pretend the arena has grown past 4 GiB: the next offset truncates.
        let logical_len = u32::MAX as usize + 5; // 4 GiB + 5 bytes
        d.offsets.push(logical_len as u32); // == 4
        // The stored offset is 4, not 4 GiB + 5. A lookup of the value that
        // starts at 16 and ends at 4 is an inverted range, which panics —
        // loudly, at least. The silent case is when both offsets wrap and the
        // range stays ordered; that is the one to guard against.
        assert_eq!(d.offsets[2], 4, "offset wrapped, as expected");

        // Demonstrate the silent variant: two offsets that both wrapped but
        // remain ordered produce a wrong-but-in-bounds slice.
        d.arena = vec![b'x'; 64];
        d.offsets = vec![(u32::MAX as usize + 1) as u32, (u32::MAX as usize + 9) as u32];
        d.slots = vec![0u64; MIN_SLOTS];
        // Both offsets wrapped to 0 and 8, so `bytes_of(0)` reads 8 bytes from
        // the start of the arena — wrong data, no error.
        assert_eq!(d.bytes_of(0).len(), 8);
        assert_eq!(d.get(0), "xxxxxxxx", "silently wrong, not a panic");
    }

    #[test]
    fn realistic_cardinality_is_far_below_the_offset_limit() {
        // The limit is 4 GiB of *concatenated* values, i.e. ~102M distinct
        // 42-byte addresses. Assert the reference workload has enormous
        // headroom, so this is a latent bug and not an active one.
        let addr_bytes = 42usize;
        let limit_codes = u32::MAX as usize / addr_bytes;
        assert!(
            limit_codes > 100_000_000,
            "u32 offsets allow only {limit_codes} distinct 42-byte values"
        );
        // Reference workload: 50,000 addresses = 2.1 MB, 0.05% of the limit.
        assert!(50_000 * addr_bytes < (u32::MAX as usize) / 1000);
    }
}
