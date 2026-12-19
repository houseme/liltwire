//! Offline spreadsheet compilation and immutable, indexed game tables.
//! Enable `formats` in build tools. A game only needs the binary reader.
//! Validate and index data off the simulation thread before publishing it.
//!
//! # Examples
//!
//! The index keeps its sheet alive after the loader drops the workbook.
//!
//! ```
//! use liltwire_tables::{Cell, Compression, Table, Workbook};
//!
//! # fn main() -> std::io::Result<()> {
//! let sheet = Table::new(
//!     "items",
//!     vec!["id".into(), "health".into()],
//!     vec![Cell::Text("001".into()), Cell::Integer(50)],
//! )?;
//! let bytes = Workbook::new(vec![sheet])?.encode(Compression::Auto)?;
//! let loaded = Workbook::decode(&bytes)?;
//! let index = loaded.sheets()[0].index_by("id")?;
//! drop(loaded);
//! assert_eq!(index.get("001", "health"), Some(&Cell::Integer(50)));
//! assert_eq!(index.row_number("1"), None);
//! # Ok(())
//! # }
//! ```

mod binary;
pub use binary::fingerprint;
#[cfg(feature = "formats")]
mod formats;

use crossbeam_queue::ArrayQueue;
use hashbrown::HashMap;
use jiff::{SignedDuration, civil::DateTime};
pub use liltwire::codec::Compression;
use std::{fmt, io, sync::Arc};

/// Byte ceiling for an imported source file, the raw workbook and the encoded body.
/// An on-disk binary can also contain the fixed codec envelope.
pub const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_SHEETS: usize = 128;
const MAX_COLUMNS: usize = 4096;
const MAX_ROWS: usize = 1_048_575;
const MAX_CELLS: usize = 2_000_000;
const MAX_TEXT: usize = 1024 * 1024;

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

/// Typed contents of one cell. Text retains its spelling, including leading zeros.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    /// A blank spreadsheet cell or an empty CSV field.
    Empty,
    /// Shared UTF-8 data, suitable for identifiers whose spelling matters.
    Text(Arc<str>),
    /// Signed whole number stored exactly in the binary format.
    Integer(i64),
    /// Finite numeric value. Table construction rejects NaN and infinities.
    Float(f64),
    /// A logical value distinct from the strings `true` and `false`.
    Bool(bool),
    /// Civil date and time with no assumed time zone.
    DateTime(DateTime),
    /// Elapsed time independent of calendar dates.
    Duration(SignedDuration),
}

impl fmt::Display for Cell {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => Ok(()),
            Self::Text(value) => f.write_str(value),
            Self::Integer(value) => value.fmt(f),
            Self::Float(value) => value.fmt(f),
            Self::Bool(value) => value.fmt(f),
            Self::DateTime(value) => value.fmt(f),
            Self::Duration(value) => value.fmt(f),
        }
    }
}

/// An immutable rectangular sheet with ordered headers and an exact column-name lookup.
#[derive(Clone, Debug)]
pub struct Table {
    name: Arc<str>,
    headers: Arc<[Arc<str>]>,
    columns: Arc<HashMap<Arc<str>, usize>>,
    data: Arc<Vec<Cell>>,
}

impl Table {
    /// Construct a sheet from row-major cells with the header supplied separately.
    /// A header-only table is valid. Column order is part of the binary format.
    ///
    /// # Errors
    ///
    /// Rejects blank names, duplicate headers, incomplete rows, non-finite floats
    /// and data exceeding the sheet dimensions, cell count or UTF-8 byte limits.
    pub fn new(
        name: impl Into<Arc<str>>,
        headers: Vec<Arc<str>>,
        data: Vec<Cell>,
    ) -> io::Result<Self> {
        let name = name.into();
        if name.trim().is_empty() || name.len() > MAX_TEXT {
            return Err(invalid("invalid sheet name"));
        }
        let width = headers.len();
        if !(1..=MAX_COLUMNS).contains(&width)
            || !data.len().is_multiple_of(width)
            || data.len() / width > MAX_ROWS
            || data.len() + width > MAX_CELLS
        {
            return Err(invalid(format!("invalid table dimensions in {name}")));
        }
        let mut columns = HashMap::with_capacity(width);
        for (i, header) in headers.iter().enumerate() {
            if header.trim().is_empty()
                || header.len() > MAX_TEXT
                || columns.insert(header.clone(), i).is_some()
            {
                return Err(invalid(format!(
                    "{name}: empty, oversized or duplicate column {}",
                    i + 1
                )));
            }
        }
        if data.iter().any(|v| {
            matches!(v,Cell::Float(n) if !n.is_finite())
                || matches!(v,Cell::Text(s) if s.len()>MAX_TEXT)
        }) {
            return Err(invalid(format!(
                "{name}: oversized text or non-finite value"
            )));
        }
        Ok(Self {
            name,
            headers: headers.into(),
            columns: Arc::new(columns),
            data: Arc::new(data),
        })
    }

    /// Exact name used by [`Workbook::sheet`].
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Column names in the same order as cells in every row.
    pub fn headers(&self) -> &[Arc<str>] {
        &self.headers
    }
    /// Number of data rows, excluding the header.
    pub fn len(&self) -> usize {
        self.data.len() / self.headers.len()
    }
    /// True when the table contains only its header.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
    /// Borrow contiguous data rows in source order without copying their cells.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = &[Cell]> {
        self.data.chunks_exact(self.headers.len())
    }
    /// Look up a zero-based data row and exact column name. Unknown coordinates return `None`.
    pub fn get(&self, row: usize, column: &str) -> Option<&Cell> {
        let start = row.checked_mul(self.headers.len())?;
        self.data
            .get(start.checked_add(*self.columns.get(column)?)?)
    }

    /// Build an owned lookup that shares this sheet's storage.
    ///
    /// Text keys keep their exact spelling. Integers and integral floats use
    /// decimal integer spelling, so the number 1 and text "1" collide while
    /// "001" remains distinct. Numeric zero includes floating-point negative zero.
    ///
    /// # Errors
    ///
    /// Rejects a missing column, duplicate keys, blank text and any key other than
    /// text, an integer or an integral float with absolute value below 2^53.
    pub fn index_by(&self, column: &str) -> io::Result<RowIndex> {
        let col = *self
            .columns
            .get(column)
            .ok_or_else(|| invalid(format!("missing column {column}")))?;
        // Excel game IDs are usually uniformly integral. Keep those inline
        // rather than allocating a decimal string and an Arc per row.
        if self
            .rows()
            .all(|cells| matches!(cells[col], Cell::Integer(_)))
        {
            let mut keys = HashMap::with_capacity(self.len());
            for (row, cells) in self.rows().enumerate() {
                let Cell::Integer(key) = cells[col] else {
                    unreachable!()
                };
                if keys.insert(key, row).is_some() {
                    return Err(invalid(format!(
                        "{} row {}: duplicate key in {column}",
                        self.name,
                        row + 2
                    )));
                }
            }
            return Ok(RowIndex {
                table: self.clone(),
                keys: Keys::Integers(keys),
            });
        }
        let mut keys = HashMap::with_capacity(self.len());
        for (row, cells) in self.rows().enumerate() {
            let key = match &cells[col] {
                Cell::Text(s) if !s.trim().is_empty() => s.clone(),
                Cell::Integer(n) => Arc::from(n.to_string()),
                Cell::Float(n) if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 => {
                    Arc::from((*n as i64).to_string())
                }
                _ => {
                    return Err(invalid(format!(
                        "{} row {}: invalid key in {column}",
                        self.name,
                        row + 2
                    )));
                }
            };
            if keys.insert(key, row).is_some() {
                return Err(invalid(format!(
                    "{} row {}: duplicate key in {column}",
                    self.name,
                    row + 2
                )));
            }
        }
        // Clone the shared handles so an index can pin only its selected sheet.
        Ok(RowIndex {
            table: self.clone(),
            keys: Keys::Text(keys),
        })
    }
}

/// An owned index. It shares immutable sheet data and can outlive the workbook.
pub struct RowIndex {
    table: Table,
    keys: Keys,
}
enum Keys {
    Integers(HashMap<i64, usize>),
    Text(HashMap<Arc<str>, usize>),
}
impl RowIndex {
    /// Resolve an exact key to its zero-based data row.
    pub fn row_number(&self, key: &str) -> Option<usize> {
        match &self.keys {
            Keys::Text(keys) => keys.get(key).copied(),
            Keys::Integers(keys) => {
                // Only accept spellings produced by i64::to_string.
                match key.as_bytes() {
                    [b'+', ..] | [b'0', _, ..] | [b'-', b'0', ..] => None,
                    _ => keys.get(&key.parse::<i64>().ok()?).copied(),
                }
            }
        }
    }
    /// Borrow a cell by key and column. Missing keys or columns return `None`.
    pub fn get(&self, key: &str, column: &str) -> Option<&Cell> {
        self.table.get(self.row_number(key)?, column)
    }
}

/// Ordered immutable sheets with a name index and a shared cell budget.
#[derive(Debug)]
pub struct Workbook {
    sheets: Vec<Table>,
    names: HashMap<Arc<str>, usize>,
}
impl Workbook {
    /// Keep the supplied sheet order and build a name index.
    ///
    /// # Errors
    ///
    /// Requires 1 to 128 uniquely named sheets with at most 2,000,000 cells
    /// across all headers and data rows combined.
    pub fn new(sheets: Vec<Table>) -> io::Result<Self> {
        if !(1..=MAX_SHEETS).contains(&sheets.len()) {
            return Err(invalid("expected 1 to 128 nonempty sheets"));
        }
        let mut names = HashMap::with_capacity(sheets.len());
        let mut cells = 0;
        for (i, table) in sheets.iter().enumerate() {
            cells += table.headers.len() + table.data.len();
            if cells > MAX_CELLS {
                return Err(invalid("workbook cell limit exceeded"));
            }
            if names.insert(table.name.clone(), i).is_some() {
                return Err(invalid(format!("duplicate sheet {}", table.name)));
            }
        }
        Ok(Self { sheets, names })
    }
    /// Borrow all sheets in the order preserved by [`Workbook::encode`].
    pub fn sheets(&self) -> &[Table] {
        &self.sheets
    }
    /// Find a sheet by its case-sensitive name, without trimming whitespace.
    pub fn sheet(&self, name: &str) -> Option<&Table> {
        self.names.get(name).map(|i| &self.sheets[*i])
    }
}

/// Single-owner publication of a workbook or prebuilt index at a tick boundary.
/// A worker submits a fully validated snapshot via [`Stager::stage`]. The active
/// revision changes only when the owner calls [`Catalog::apply`].
pub struct Catalog<T = Workbook> {
    revision: u64,
    active: Arc<T>,
    pending: Stager<T>,
}

/// Cloneable producer sharing the catalog's single pending slot.
pub struct Stager<T = Workbook>(Arc<ArrayQueue<(u64, Arc<T>)>>);
impl<T> Clone for Stager<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T> Stager<T> {
    /// Queue a candidate without comparing revisions or changing the active value.
    ///
    /// # Errors
    ///
    /// Returns `WouldBlock` if the slot is full. Retain an [`Arc`] clone for retries.
    pub fn stage(&self, revision: u64, book: Arc<T>) -> io::Result<()> {
        self.0
            .push((revision, book))
            .map_err(|_| io::ErrorKind::WouldBlock.into())
    }
}
impl<T> Catalog<T> {
    /// Install the initial revision immediately and leave the staging slot empty.
    pub fn new(revision: u64, book: T) -> Self {
        Self {
            revision,
            active: Arc::new(book),
            pending: Stager(Arc::new(ArrayQueue::new(1))),
        }
    }
    /// Obtain a producer to pass to an offline loader or validation worker.
    pub fn stager(&self) -> Stager<T> {
        self.pending.clone()
    }
    /// Pin the revision and value together. The returned handle survives later updates.
    pub fn current(&self) -> (u64, Arc<T>) {
        (self.revision, self.active.clone())
    }
    /// Consume one pending update, returning `false` when the slot is empty.
    ///
    /// # Errors
    ///
    /// A non-increasing revision returns `InvalidData`. It frees the pending
    /// slot while leaving the active revision and its readers unchanged.
    pub fn apply(&mut self) -> io::Result<bool> {
        let Some((revision, book)) = self.pending.0.pop() else {
            return Ok(false);
        };
        if revision <= self.revision {
            return Err(invalid("stale table revision"));
        }
        self.active = book;
        self.revision = revision;
        Ok(true)
    }
}
