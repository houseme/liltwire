//! Spreadsheet formats are offline inputs. Import trusted workbooks only.
//! Formula results use the cached cell value. No formula or macro is executed.
use super::*;
use calamine::{Data, DataRef, Reader, SheetType, Sheets};
use rayon::prelude::*;
use rust_xlsxwriter::Format;
use std::{io::Cursor, path::Path};

fn other(error: impl fmt::Display) -> io::Error {
    invalid(error.to_string())
}

fn value(cell: &Data) -> io::Result<Cell> {
    Ok(match cell {
        Data::Empty => Cell::Empty,
        Data::String(s) => Cell::Text(s.as_str().into()),
        Data::Bool(v) => Cell::Bool(*v),
        Data::Int(i) => Cell::Integer(*i),
        Data::Float(n) if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 => {
            Cell::Integer(*n as i64)
        }
        Data::Float(n) if n.is_finite() => Cell::Float(*n),
        Data::Float(_) => return Err(invalid("non-finite number")),
        Data::DateTime(dt) if dt.is_duration() => {
            let millis = (dt.as_f64() * 86_400_000.).round();
            if !millis.is_finite() || millis.abs() >= i64::MAX as f64 {
                return Err(invalid("invalid Excel duration"));
            }
            Cell::Duration(SignedDuration::from_millis(millis as i64))
        }
        Data::DateTime(dt) => {
            if !(0.0..2_958_466.0).contains(&dt.as_f64()) {
                return Err(invalid("invalid Excel datetime"));
            }
            let (y, m, d, h, min, s, ms) = dt.to_ymd_hms_milli();
            Cell::DateTime(
                DateTime::new(
                    y as i16,
                    m as i8,
                    d as i8,
                    h as i8,
                    min as i8,
                    s as i8,
                    i32::from(ms) * 1_000_000,
                )
                .map_err(other)?,
            )
        }
        Data::DateTimeIso(s) => Cell::DateTime(
            s.parse::<DateTime>()
                .or_else(|_| {
                    s.parse::<jiff::civil::Date>()
                        .map(|date| date.to_datetime(jiff::civil::time(0, 0, 0, 0)))
                })
                .map_err(other)?,
        ),
        Data::DurationIso(s) => Cell::Duration(s.parse().map_err(other)?),
        Data::Error(e) => return Err(invalid(format!("spreadsheet error {e}"))),
    })
}

// The range API densifies the whole rectangle before returning its dimensions.
// Stream OOXML/XLSB cells instead, checking each row before padding gaps.
fn stream_sheet<'a, E: fmt::Display>(
    name: &str,
    mut next: impl FnMut() -> Result<Option<calamine::Cell<DataRef<'a>>>, E>,
    remaining: usize,
    text_left: &mut usize,
) -> io::Result<Option<Table>> {
    let mut origin = None;
    let mut headers = Vec::new();
    let mut cells = Vec::new();
    while let Some(cell) = next().map_err(other)? {
        let value_ref = cell.get_value();
        if matches!(value_ref, DataRef::Empty) {
            continue;
        }
        let pos = cell.get_position();
        let (top, left) = *origin.get_or_insert(pos);
        let malformed = || invalid(format!("{name}: invalid cell position {pos:?}"));
        let row = pos.0.checked_sub(top).ok_or_else(malformed)? as usize;
        let col = pos.1.checked_sub(left).ok_or_else(malformed)? as usize;
        let text = match value_ref {
            DataRef::SharedString(s) => Some(*s),
            DataRef::String(s) => Some(s.as_str()),
            _ => None,
        };
        if let Some(s) = text {
            if s.len() > MAX_TEXT {
                return Err(invalid("cell text too long"));
            }
            *text_left = text_left
                .checked_sub(s.len())
                .ok_or_else(|| invalid("workbook text limit exceeded"))?;
        }
        if row == 0 {
            if !cells.is_empty() || col != headers.len() || col >= MAX_COLUMNS.min(remaining) {
                return Err(invalid(format!("{name}: missing or excessive headers")));
            }
            headers.push(Arc::from(
                text.ok_or_else(|| invalid(format!("{name}: expected text headers")))?,
            ));
            continue;
        }
        let width = headers.len();
        if col >= width {
            return Err(malformed());
        }
        if row > MAX_ROWS || row >= remaining / width {
            return Err(invalid(format!("{name}: cell limit exceeded")));
        }
        let index = (row - 1) * width + col;
        if index < cells.len() {
            return Err(malformed());
        }
        let item = match text {
            // Adjacent rows often refer to the same shared string. Reuse its
            // allocation without retaining a second unbounded string index.
            Some(s) => match index.checked_sub(width).and_then(|prev| cells.get(prev)) {
                Some(Cell::Text(last)) if last.as_ref() == s => Cell::Text(last.clone()),
                _ => Cell::Text(s.into()),
            },
            None => value(&Data::from(value_ref.clone()))
                .map_err(|e| invalid(format!("{name} R{}C{}: {e}", pos.0 + 1, pos.1 + 1)))?,
        };
        cells.resize(index, Cell::Empty);
        cells.push(item);
    }
    if headers.is_empty() {
        return Ok(None);
    }
    let width = headers.len();
    cells.resize(cells.len().next_multiple_of(width), Cell::Empty);
    Table::new(name, headers, cells).map(Some)
}

// Calamine exposes only range-based access for XLS and ODS.
fn range_sheet(
    name: &str,
    range: &calamine::Range<Data>,
    remaining: usize,
) -> io::Result<Option<Table>> {
    let Some((r, c)) = range.start() else {
        return Ok(None);
    };
    let width = range.width();
    let rows = range.height();
    if width > MAX_COLUMNS || rows > MAX_ROWS + 1 || width > remaining / rows {
        return Err(invalid(format!("{name}: cell limit exceeded")));
    }
    let headers = range
        .rows()
        .next()
        .unwrap()
        .iter()
        .map(|h| match h {
            Data::String(s) => Ok(Arc::from(s.as_str())),
            _ => Err(invalid(format!("{name}: expected text headers"))),
        })
        .collect::<io::Result<_>>()?;
    let count = width * (rows - 1);
    // Use the worksheet origin only for diagnostics. Data starts one row
    // after the header and the output vector stays in row-major order.
    let read = |pos: usize| {
        let row = pos / width + 1;
        let col = pos % width;
        let cell = range.get((row, col)).expect("position inside used range");
        value(cell).map_err(|e| {
            invalid(format!(
                "{name} R{}C{}: {e}",
                r as usize + row + 1,
                c as usize + col + 1
            ))
        })
    };
    // Parallel collection over an indexed range preserves the serial row order.
    let cells = if count >= 32_768 {
        (0..count)
            .into_par_iter()
            .map(read)
            .collect::<io::Result<_>>()?
    } else {
        (0..count).map(read).collect::<io::Result<_>>()?
    };
    Table::new(name, headers, cells).map(Some)
}

impl Workbook {
    /// Import CSV, XLS, XLSX, XLSM, XLSB or ODS from a trusted regular file.
    /// A CSV file uses its UTF-8 file stem as the sheet name, falling back to `Sheet1`.
    ///
    /// # Errors
    ///
    /// Rejects unknown extensions, oversized input and invalid workbook data.
    /// File and parser errors propagate to the caller.
    pub fn import(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let input = binary::read_file(path, MAX_BYTES)?;
        match path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "csv" => Self::from_csv(
                path.file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("Sheet1"),
                &input,
            ),
            "xls" | "xlsx" | "xlsm" | "xlsb" | "ods" => Self::from_excel(&input),
            _ => Err(invalid("expected xls, xlsx, xlsm, xlsb, ods or csv")),
        }
    }

    /// Read one UTF-8 CSV sheet. The first record supplies the column names.
    /// Empty fields become [`Cell::Empty`]. Other values retain their spelling as text.
    ///
    /// # Errors
    ///
    /// Rejects invalid UTF-8, uneven records, invalid headers and exceeded size limits.
    pub fn from_csv(name: &str, input: &[u8]) -> io::Result<Self> {
        if input.len() > MAX_BYTES {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let mut reader = csv::ReaderBuilder::new().flexible(false).from_reader(input);
        let header = reader.headers().map_err(other)?;
        if header.is_empty() || header.len() > MAX_COLUMNS {
            return Err(invalid("invalid CSV header width"));
        }
        let headers: Vec<_> = header.iter().map(Arc::<str>::from).collect();
        let mut data = Vec::new();
        for (row, record) in reader.records().enumerate() {
            let record = record.map_err(other)?;
            if row >= MAX_ROWS || data.len() + record.len() + headers.len() > MAX_CELLS {
                return Err(invalid("CSV cell limit exceeded"));
            }
            for field in record.iter() {
                if field.len() > MAX_TEXT {
                    return Err(invalid("CSV field too long"));
                }
                data.push(if field.is_empty() {
                    Cell::Empty
                } else {
                    Cell::Text(field.into())
                });
            }
        }
        Self::new(vec![Table::new(name, headers, data)?])
    }

    /// Detect the workbook format, skip empty sheets and use each first occupied row as headers.
    /// Formulas contribute their cached values. The importer runs no formulas or macros.
    ///
    /// # Errors
    ///
    /// Fails on unreadable input, non-text headers, spreadsheet errors, invalid
    /// values or insufficient space in the shared workbook budget.
    pub fn from_excel(input: &[u8]) -> io::Result<Self> {
        if input.len() > MAX_BYTES {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let mut book = calamine::open_workbook_auto_from_rs(Cursor::new(input)).map_err(other)?;
        let sheets: Vec<_> = book
            .sheets_metadata()
            .iter()
            .filter(|s| s.typ == SheetType::WorkSheet)
            .map(|s| s.name.clone())
            .collect();
        if sheets.len() > MAX_SHEETS {
            return Err(invalid("too many sheets"));
        }
        let mut tables = Vec::new();
        let mut remaining = MAX_CELLS;
        let mut text_left = MAX_BYTES;
        for name in sheets {
            let imported = match &mut book {
                Sheets::Xlsx(xlsx) => {
                    let mut reader = xlsx.worksheet_cells_reader(&name).map_err(other)?;
                    stream_sheet(&name, || reader.next_cell(), remaining, &mut text_left)?
                }
                Sheets::Xlsb(xlsb) => {
                    let mut reader = xlsb.worksheet_cells_reader(&name).map_err(other)?;
                    stream_sheet(&name, || reader.next_cell(), remaining, &mut text_left)?
                }
                Sheets::Xls(_) | Sheets::Ods(_) => {
                    let range = book.worksheet_range(&name).map_err(other)?;
                    range_sheet(&name, &range, remaining)?
                }
            };
            if let Some(table) = imported {
                remaining -= table.headers.len() + table.data.len();
                tables.push(table);
            }
        }
        Self::new(tables)
    }

    /// Export typed data to a new XLSX file. Formatting, macros and formulas are omitted.
    /// Integers with 16 or more decimal digits become text to preserve their exact value.
    ///
    /// # Errors
    ///
    /// Excel-specific naming and cell constraints can reject a valid in-memory
    /// table. File publication also fails if the destination already exists.
    pub fn export_xlsx(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let mut output = rust_xlsxwriter::Workbook::new();
        let datetime = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss.000");
        let duration = Format::new().set_num_format("[hh]:mm:ss.000");
        for table in &self.sheets {
            let ws = output.add_worksheet();
            ws.set_name(table.name()).map_err(other)?;
            for (i, header) in table.headers.iter().enumerate() {
                ws.write_string(0, i as u16, header.as_ref())
                    .map_err(other)?;
            }
            for (line, values) in table.rows().enumerate() {
                let row = (line + 1) as u32;
                for (i, cell) in values.iter().enumerate() {
                    let col = i as u16;
                    match cell {
                        Cell::Empty => continue,
                        Cell::Text(s) => ws.write_string(row, col, s.as_ref()),
                        Cell::Bool(b) => ws.write_boolean(row, col, *b),
                        Cell::Integer(n) if n.unsigned_abs() >= 1_000_000_000_000_000 => {
                            ws.write_string(row, col, n.to_string())
                        }
                        Cell::Integer(n) => ws.write_number(row, col, *n as f64),
                        Cell::Float(n) => ws.write_number(row, col, *n),
                        Cell::DateTime(dt) => {
                            ws.write_datetime_with_format(row, col, *dt, &datetime)
                        }
                        Cell::Duration(dt) => ws.write_number_with_format(
                            row,
                            col,
                            dt.as_secs_f64() / 86400.,
                            &duration,
                        ),
                    }
                    .map_err(other)?;
                }
            }
        }
        binary::atomic_write(path.as_ref(), |file| {
            output.save_to_writer(file).map_err(other)
        })
    }
}

impl Table {
    /// Write this sheet's headers and displayed values as UTF-8 CSV.
    /// The writer quotes CSV delimiters but leaves formula-like text intact.
    ///
    /// # Errors
    ///
    /// Returns encoding and file errors, including an existing destination.
    pub fn export_csv(&self, path: impl AsRef<Path>) -> io::Result<()> {
        binary::atomic_write(path.as_ref(), |file| {
            let mut writer = csv::Writer::from_writer(file);
            writer.write_record(self.headers.iter().map(|s| s.as_bytes()))?;
            for row in self.rows() {
                writer.write_record(row.iter().map(ToString::to_string))?;
            }
            writer.flush()
        })
    }
}
