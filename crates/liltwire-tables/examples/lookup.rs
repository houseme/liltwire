//! Run after packing examples/items.csv. The binary reader has no Excel dependency.
use liltwire_tables::Workbook;
use std::{env, io};
fn main() -> io::Result<()> {
    let path = env::args_os()
        .nth(1)
        .ok_or_else(|| io::Error::other("usage: lookup items.bin"))?;
    let workbook = Workbook::load(path)?;
    let items = workbook
        .sheet("items")
        .ok_or_else(|| io::Error::other("missing items sheet"))?;
    let index = items.index_by("id")?;
    drop(workbook); // The index retains just the selected sheet.
    for id in ["001", "003"] {
        let name = index.get(id, "name").ok_or(io::ErrorKind::NotFound)?;
        let hp = index.get(id, "health").ok_or(io::ErrorKind::NotFound)?;
        println!("{id} {name} +{hp} HP");
    }
    Ok(())
}
