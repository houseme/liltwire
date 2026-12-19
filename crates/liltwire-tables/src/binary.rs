//! LWT1 inside the checked LWC1 payload envelope. Every count and string
//! length is u32 little-endian. No file metadata or hash iteration enters the data.
use super::*;
use bytes::{Buf, BufMut};
use liltwire::codec::{Codec, OVERHEAD};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

const MAGIC: &[u8; 4] = b"LWT1";

/// BLAKE3 identifier for the exact artifact, independent of its file name.
pub fn fingerprint(bytes: &[u8]) -> String {
    let mut hash = blake3::Hasher::new();
    if bytes.len() >= 1024 * 1024 && rayon::current_num_threads() > 1 {
        hash.update_rayon(bytes);
    } else {
        hash.update(bytes);
    }
    hex::encode(hash.finalize().as_bytes())
}

fn write_text(out: &mut Vec<u8>, s: &str) -> io::Result<()> {
    if s.len() > MAX_TEXT || out.len() + 4 + s.len() > MAX_BYTES {
        return Err(invalid("table string or archive too large"));
    }
    out.put_u32_le(s.len() as u32);
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn read_u32(src: &mut &[u8]) -> io::Result<usize> {
    Ok(src.try_get_u32_le().map_err(|_| invalid("missing count"))? as usize)
}

fn text<'a>(src: &mut &'a [u8]) -> io::Result<&'a str> {
    let n = read_u32(src)?;
    if n > MAX_TEXT {
        return Err(invalid("oversized string"));
    }
    let (value, rest) = src
        .split_at_checked(n)
        .ok_or_else(|| invalid("truncated string"))?;
    *src = rest;
    std::str::from_utf8(value).map_err(|_| invalid("invalid UTF-8"))
}

fn cell(src: &mut &[u8]) -> io::Result<Cell> {
    let short = || invalid("truncated cell");
    Ok(match src.try_get_u8().map_err(|_| short())? {
        0 => Cell::Empty,
        1 => Cell::Text(text(src)?.into()),
        2 => Cell::Integer(src.try_get_i64_le().map_err(|_| short())?),
        3 => Cell::Float(src.try_get_f64_le().map_err(|_| short())?),
        4 => Cell::Bool(false),
        5 => Cell::Bool(true),
        6 => Cell::DateTime(
            text(src)?
                .parse()
                .map_err(|_| invalid("invalid datetime"))?,
        ),
        7 => Cell::Duration(
            text(src)?
                .parse()
                .map_err(|_| invalid("invalid duration"))?,
        ),
        _ => return Err(invalid("unknown cell type")),
    })
}

pub(super) fn atomic_write(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // Stage on the destination filesystem and publish without replacing an existing asset.
    let mut staged = tempfile::NamedTempFile::new_in(dir)?;
    write(staged.as_file_mut())?;
    staged.as_file_mut().sync_all()?;
    staged.persist_noclobber(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub(super) fn read_file(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    let file = File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() > limit as u64 {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    // The file may grow between metadata lookup and the read.
    file.take(limit as u64 + 1).read_to_end(&mut buf)?;
    if buf.len() > limit {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    Ok(buf)
}

impl Workbook {
    /// Serialize typed cells in sheet, row and column order inside a checked codec envelope.
    ///
    /// # Errors
    ///
    /// Fails on codec errors or when the raw workbook or encoded body exceeds [`MAX_BYTES`].
    pub fn encode(&self, compression: Compression) -> io::Result<Vec<u8>> {
        let mut raw = Vec::new();
        raw.extend_from_slice(MAGIC);
        raw.put_u32_le(self.sheets.len() as u32);
        for sheet in &self.sheets {
            write_text(&mut raw, &sheet.name)?;
            raw.put_u32_le(sheet.headers.len() as u32);
            raw.put_u32_le(sheet.len() as u32);
            for header in sheet.headers.iter() {
                write_text(&mut raw, header)?;
            }
            for value in sheet.data.iter() {
                match value {
                    Cell::Empty => raw.push(0),
                    Cell::Text(s) => {
                        raw.push(1);
                        write_text(&mut raw, s)?;
                    }
                    Cell::Integer(n) => {
                        raw.push(2);
                        raw.put_i64_le(*n);
                    }
                    Cell::Float(n) => {
                        raw.push(3);
                        raw.put_f64_le(*n);
                    }
                    Cell::Bool(false) => raw.push(4),
                    Cell::Bool(true) => raw.push(5),
                    Cell::DateTime(dt) => {
                        raw.push(6);
                        write_text(&mut raw, &dt.to_string())?;
                    }
                    Cell::Duration(dt) => {
                        raw.push(7);
                        write_text(&mut raw, &dt.to_string())?;
                    }
                }
                if raw.len() > MAX_BYTES {
                    return Err(invalid("archive too large"));
                }
            }
        }
        Codec::new(MAX_BYTES)?.encode(&raw, compression)
    }

    /// Verify one complete artifact and rebuild its sheet and column lookups.
    /// Build any application-specific row indexes separately with [`Table::index_by`].
    ///
    /// # Errors
    ///
    /// Rejects corrupt or unsupported envelopes, invalid cell data, inconsistent
    /// dimensions, duplicate names, oversized workbooks and trailing bytes.
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        let raw = Codec::new(MAX_BYTES)?.decode(bytes)?;
        let mut src = raw
            .strip_prefix(MAGIC)
            .ok_or_else(|| invalid("unsupported workbook version"))?;
        let count = read_u32(&mut src)?;
        if !(1..=MAX_SHEETS).contains(&count) {
            return Err(invalid("invalid sheet count"));
        }
        let mut remaining = MAX_CELLS;
        let mut sheets = Vec::with_capacity(count);
        for _ in 0..count {
            let name = Arc::<str>::from(text(&mut src)?);
            let width = read_u32(&mut src)?;
            let rows = read_u32(&mut src)?;
            if !(1..=MAX_COLUMNS).contains(&width) || rows > MAX_ROWS {
                return Err(invalid("invalid dimensions"));
            }
            let cells = width
                .checked_mul(rows)
                .ok_or_else(|| invalid("cell count overflow"))?;
            // Charge the header as well as the data before allocating either vector.
            remaining = remaining
                .checked_sub(width)
                .and_then(|n| n.checked_sub(cells))
                .ok_or_else(|| invalid("cell budget exceeded"))?;
            let headers = (0..width)
                .map(|_| text(&mut src).map(Arc::from))
                .collect::<io::Result<_>>()?;
            // Even an empty cell consumes one tag byte.
            if cells > src.len() {
                return Err(invalid("truncated table"));
            }
            let mut data = Vec::with_capacity(cells);
            for _ in 0..cells {
                data.push(cell(&mut src)?);
            }
            sheets.push(Table::new(name, headers, data)?);
        }
        if !src.is_empty() {
            return Err(invalid("trailing table bytes"));
        }
        Self::new(sheets)
    }

    /// Load the complete immutable table set. No open file remains.
    ///
    /// # Errors
    ///
    /// Propagates file errors and [`Workbook::decode`] failures. The input must
    /// be a regular file within the encoded size limit.
    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::decode(&read_file(path.as_ref(), MAX_BYTES + OVERHEAD)?)
    }

    /// Save to a new path in one publication. Returns the file's BLAKE3 ID.
    ///
    /// # Errors
    ///
    /// Encoding, staging and publication can fail. An existing destination is
    /// never replaced. On Unix a directory sync error can occur after publication.
    pub fn save(&self, path: impl AsRef<Path>, mode: Compression) -> io::Result<String> {
        let encoded = self.encode(mode)?;
        let hash = fingerprint(&encoded);
        atomic_write(path.as_ref(), |file| file.write_all(&encoded))?;
        Ok(hash)
    }
}
