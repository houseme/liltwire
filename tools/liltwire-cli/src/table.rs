//! Offline conversion. Every write uses a new path, never the source file.
use super::{USAGE, invalid};
use liltwire_tables::{Compression, Workbook};
use std::{io, path::Path};

/// Import source data only in pack mode. The other operations decode a checked
/// workbook first, so a rejected artifact never creates an export file.
pub fn run(args: Vec<String>) -> io::Result<()> {
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["pack", input, output, rest @ ..] => {
            let method = match rest {
                [] | ["--compression", "auto"] => Compression::Auto,
                ["--compression", "none"] => Compression::None,
                ["--compression", "lzma2"] => Compression::Lzma2,
                _ => return Err(invalid(USAGE)),
            };
            let book = Workbook::import(input)?;
            let hash = book.save(output, method)?;
            println!(
                "sheets={} bytes={} blake3={hash}",
                book.sheets().len(),
                std::fs::metadata(output)?.len()
            );
        }
        ["inspect", input] => {
            let book = Workbook::load(input)?;
            for table in book.sheets() {
                println!(
                    "sheet={:?} rows={} columns={:?}",
                    table.name(),
                    table.len(),
                    table.headers()
                );
            }
        }
        ["export", input, output, rest @ ..] => {
            let book = Workbook::load(input)?;
            let ext = Path::new(output)
                .extension()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .to_ascii_lowercase();
            // CSV has no sheet boundaries. Require explicit selection whenever
            // choosing the first sheet would silently omit others.
            match (ext.as_str(), rest) {
                ("xlsx", []) => book.export_xlsx(output)?,
                ("csv", ["--sheet", name]) => book
                    .sheet(name)
                    .ok_or_else(|| invalid("unknown sheet"))?
                    .export_csv(output)?,
                ("csv", []) if book.sheets().len() == 1 => book.sheets()[0].export_csv(output)?,
                ("csv", []) => return Err(invalid("select one sheet with --sheet NAME")),
                _ => return Err(invalid(USAGE)),
            }
        }
        ["get", input, sheet, key_column, key, column] => {
            let book = Workbook::load(input)?;
            let table = book.sheet(sheet).ok_or_else(|| invalid("unknown sheet"))?;
            let index = table.index_by(key_column)?;
            let value = index
                .get(key, column)
                .ok_or_else(|| invalid("unknown key or column"))?;
            println!("{value}");
        }
        _ => return Err(invalid(USAGE)),
    }
    Ok(())
}
