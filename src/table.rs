//! A minimal table: named columns with a shared row count.

use crate::column::Column;

#[derive(Debug, Clone)]
pub struct Table {
    names: Vec<String>,
    cols: Vec<Column>,
    rows: usize,
}

impl Table {
    pub fn new(names: Vec<String>) -> Self {
        Self {
            names,
            cols: Vec::new(),
            rows: 0,
        }
    }

    /// Add a column. Panics if its length disagrees with the existing rows.
    pub fn push(&mut self, col: Column) {
        if self.cols.is_empty() {
            self.rows = col.len();
        } else {
            assert_eq!(col.len(), self.rows, "column length mismatch");
        }
        self.cols.push(col);
    }

    #[inline]
    pub fn rows(&self) -> usize {
        self.rows
    }

    #[inline]
    pub fn cols(&self) -> &[Column] {
        &self.cols
    }

    #[inline]
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// Column index by name. Linear scan is fine: tables here have < 20 columns.
    pub fn col_index(&self, name: &str) -> Option<usize> {
        self.names.iter().position(|n| n == name)
    }

    pub fn col(&self, name: &str) -> &Column {
        let i = self
            .col_index(name)
            .unwrap_or_else(|| panic!("no column named {name}"));
        &self.cols[i]
    }

    /// Encode every unencoded string column in place.
    ///
    /// Call this once after ingest; it is the step that converts a 42-byte
    /// per-row key into a 4-byte code.
    pub fn encode_strings(&mut self) {
        for c in self.cols.iter_mut() {
            let owned = std::mem::replace(c, Column::U32(Vec::new()));
            *c = owned.into_dict();
        }
    }

    /// Approximate resident size of the data, in bytes.
    pub fn heap_bytes(&self) -> usize {
        self.cols.iter().map(|c| c.heap_bytes()).sum()
    }

    /// Truncate to `n` rows (prefix). Used by the scaling benchmark to derive
    /// smaller tables from one generated table without regenerating.
    pub fn truncate(&mut self, n: usize) {
        let n = n.min(self.rows);
        for c in self.cols.iter_mut() {
            match c {
                Column::I64(v) => v.truncate(n),
                Column::U32(v) => v.truncate(n),
                Column::Dict { codes, .. } => codes.truncate(n),
                Column::Str(v) => v.truncate(n),
            }
        }
        self.rows = n;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_and_read() {
        let mut t = Table::new(vec!["a".into(), "v".into()]);
        t.push(Column::Str(vec!["x".into(), "y".into(), "x".into()]));
        t.push(Column::I64(vec![1, 2, 3]));
        t.encode_strings();
        assert_eq!(t.rows(), 3);
        assert_eq!(t.col("a").as_u32(), &[0, 1, 0]);
        assert_eq!(t.col("v").as_i64(), &[1, 2, 3]);
    }

    #[test]
    fn truncate_shrinks_all_columns() {
        let mut t = Table::new(vec!["v".into()]);
        t.push(Column::I64(vec![1, 2, 3, 4]));
        t.truncate(2);
        assert_eq!(t.rows(), 2);
        assert_eq!(t.col("v").as_i64(), &[1, 2]);
    }
}
