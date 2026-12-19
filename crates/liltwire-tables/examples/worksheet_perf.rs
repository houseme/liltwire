//! Generate XLSX inputs separately so generation does not affect import RSS.
//! See README for the release commands. Required feature: formats.
use liltwire_tables::{Compression, Workbook, fingerprint};
use std::{env, error::Error, fs::File, io, time::Instant};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let usage = "worksheet_perf generate|check dense|sparse path.xlsx";
    let [action, shape, path] = args.as_slice() else {
        return Err(usage.into());
    };
    let sparse = match shape.as_str() {
        "sparse" => true,
        "dense" => false,
        _ => return Err(usage.into()),
    };
    match action.as_str() {
        "generate" => {
            let mut w = rust_xlsxwriter::Workbook::new();
            let sheet = w.add_worksheet();
            if sparse {
                for col in 0..64 {
                    sheet.write_string(0, col, format!("field{col}"))?;
                }
                sheet.write_number(39_999, 63, 42)?;
            } else {
                sheet
                    .write_string(0, 0, "id")?
                    .write_string(0, 1, "description")?;
                let repeated = "elixir".repeat(64);
                for i in 1..=100_000 {
                    sheet.write_number(i, 0, i)?.write_string(i, 1, &repeated)?;
                }
            }
            w.save_to_writer(File::create_new(path)?)?;
        }
        "check" => {
            let start = Instant::now();
            let parsed = Workbook::import(path);
            if sparse {
                assert_eq!(parsed.unwrap_err().kind(), io::ErrorKind::InvalidData);
            } else {
                let book = parsed?;
                assert_eq!(book.sheets()[0].len(), 100_000);
                println!("blake3={}", fingerprint(&book.encode(Compression::None)?));
            }
            println!("elapsed_us={}", start.elapsed().as_micros());
        }
        _ => return Err(usage.into()),
    }
    Ok(())
}
