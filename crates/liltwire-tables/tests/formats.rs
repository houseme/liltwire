#![cfg(feature = "formats")]
use liltwire_tables::{Cell, Compression, Table, Workbook};
use std::{
    fs,
    io::{self, Write},
};

// A real Excel 97-2003 compound document. Construct the tiny BIFF8 worksheet
// in Rust so the fixture has no local paths, author metadata or external files.
fn fixture(path: &std::path::Path) -> io::Result<()> {
    fn record(dst: &mut Vec<u8>, id: u16, data: &[u8]) {
        dst.extend(id.to_le_bytes());
        dst.extend((data.len() as u16).to_le_bytes());
        dst.extend_from_slice(data);
    }
    fn bof(dst: &mut Vec<u8>, kind: u8) {
        record(
            dst,
            0x809,
            &[
                0, 6, kind, 0, 0xbb, 0x0d, 0xcc, 7, 0x41, 0, 0, 0, 6, 0, 0, 0,
            ],
        );
    }
    fn label(dst: &mut Vec<u8>, r: u16, c: u16, s: &str) {
        let mut rec = Vec::new();
        for n in [r, c, 0, s.encode_utf16().count() as u16] {
            rec.extend(n.to_le_bytes())
        }
        rec.push(1);
        for unit in s.encode_utf16() {
            rec.extend(unit.to_le_bytes())
        }
        record(dst, 0x204, &rec);
    }
    let mut book = Vec::new();
    bof(&mut book, 5);
    record(&mut book, 0x42, &1200u16.to_le_bytes());
    let offset = (book.len() + 4 + 8 + 5 + 4) as u32;
    let mut sheet = offset.to_le_bytes().to_vec();
    sheet.extend([0, 0, 5, 0]);
    sheet.extend(b"Items");
    record(&mut book, 0x85, &sheet);
    record(&mut book, 10, &[]);
    assert_eq!(book.len(), offset as usize);
    bof(&mut book, 0x10);
    label(&mut book, 0, 0, "id");
    label(&mut book, 0, 1, "name");
    label(&mut book, 0, 2, "hp");
    for row in 1..=80 {
        label(&mut book, row, 0, &format!("{row:04}"));
        label(&mut book, row, 1, "治疗药水");
        let mut rec = Vec::new();
        rec.extend(row.to_le_bytes());
        rec.extend([2, 0, 0, 0]);
        rec.extend((f64::from(row) * 5.0).to_le_bytes());
        record(&mut book, 0x203, &rec);
    }
    record(&mut book, 10, &[]);
    let mut file = cfb::create(path)?;
    let mut stream = file.create_stream("Workbook")?;
    stream.write_all(&book)?;
    stream.flush()
}

#[test]
fn excel_97_to_binary_to_memory_then_export() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let xls = tmp.path().join("items.xls");
    let bin = tmp.path().join("items.bin");
    let csv = tmp.path().join("items.csv");
    let xlsx = tmp.path().join("items.xlsx");
    fixture(&xls)?;
    let imported = Workbook::import(&xls)?;
    imported.save(&bin, Compression::Auto)?;
    fs::remove_file(xls)?;
    let book = Workbook::load(&bin)?;
    let table = book.sheet("Items").unwrap();
    let items = table.index_by("id")?;
    assert_eq!(items.get("0017", "hp"), Some(&Cell::Integer(85)));
    assert_eq!(
        items.get("0017", "name"),
        Some(&Cell::Text("治疗药水".into()))
    );
    book.export_xlsx(&xlsx)?;
    table.export_csv(&csv)?;
    assert!(table.rows().eq(Workbook::import(xlsx)?.sheets()[0].rows()));
    assert_eq!(
        Workbook::import(csv)?.sheets()[0].get(16, "id"),
        Some(&Cell::Text("0017".into()))
    );
    Ok(())
}

#[test]
fn xlsx_multi_sheet_dates_and_untrusted_text_round_trip() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.xlsx");
    let date = Cell::DateTime("2024-02-29T01:02:03.250".parse().unwrap());
    let duration = Cell::Duration(jiff::SignedDuration::from_millis(12345));
    let flags = Table::new(
        "活动",
        vec!["start".into(), "cooldown".into(), "active".into()],
        vec![date, duration, Cell::Bool(true)],
    )?;
    let text = Table::new(
        "text",
        vec!["payload".into()],
        vec![Cell::Text("=1+1".into())],
    )?;
    let book = Workbook::new(vec![flags, text])?;
    book.export_xlsx(&path)?;
    let result = Workbook::import(&path)?;
    assert_eq!(result.sheets().len(), 2);
    for (a, b) in result.sheets().iter().zip(book.sheets()) {
        assert_eq!(a.name(), b.name());
        assert!(a.rows().eq(b.rows()), "{a:?} vs {b:?}");
    }
    Ok(())
}

#[test]
fn csv_preserves_quotes_unicode_and_leading_zeroes() -> io::Result<()> {
    let bytes = "id,name,desc\r\n001,\"青,铜\",\"a\nb\"\r\n";
    let book = Workbook::from_csv("item", bytes.as_bytes())?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("item.csv");
    book.sheets()[0].export_csv(&path)?;
    let other = Workbook::import(&path)?;
    assert!(book.sheets()[0].rows().eq(other.sheets()[0].rows()));
    assert!(Workbook::from_csv("bad", b"id,id\n1,2\n").is_err());
    assert!(Workbook::from_csv("bad", b"id,name\n1\n").is_err());
    Ok(())
}

#[test]
fn xlsx_export_keeps_long_integer_keys_exact_across_the_digit_boundary() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ids.xlsx");
    let ids = [
        999_999_999_999_999,
        1_000_000_000_000_000,
        i64::MAX,
        i64::MIN,
    ];
    let sheet = Table::new("ids", vec!["id".into()], ids.map(Cell::Integer).into())?;
    Workbook::new(vec![sheet])?.export_xlsx(&path)?;

    let loaded = Workbook::import(&path)?;
    let sheet = &loaded.sheets()[0];
    assert_eq!(sheet.get(0, "id"), Some(&Cell::Integer(ids[0])));
    let by_id = sheet.index_by("id")?;
    for id in &ids[1..] {
        let key = id.to_string();
        assert_eq!(by_id.get(&key, "id"), Some(&Cell::Text(key.into())));
    }
    Ok(())
}

#[test]
fn streaming_conversion_and_parallel_fingerprint_match_ordered_source() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("inventory.xlsx");
    let description = std::sync::Arc::<str>::from("rare-item".repeat(9));
    let mut rows = Vec::new();
    for id in 1..=17_000 {
        rows.push(Cell::Integer(id));
        rows.push(Cell::Text(description.clone()));
    }
    let table = Table::new("Inventory", vec!["id".into(), "description".into()], rows)?;
    let original = Workbook::new(vec![table])?;
    original.export_xlsx(&path)?;
    let parsed = Workbook::import(&path)?;
    let bytes = parsed.encode(Compression::None)?;
    assert!(bytes.len() > 1_048_576);
    assert_eq!(bytes, original.encode(Compression::None)?);
    assert_eq!(
        liltwire_tables::fingerprint(&bytes),
        blake3::hash(&bytes).to_hex().as_str()
    );
    let index = parsed.sheets()[0].index_by("id")?;
    assert_eq!(index.row_number("17000"), Some(16_999));
    Ok(())
}

#[test]
fn streaming_honors_offsets_blank_rows_and_column_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    let mut file = rust_xlsxwriter::Workbook::new();
    file.add_worksheet().set_name("empty")?;
    let data = file.add_worksheet();
    data.set_name("offset")?;
    data.write_string(2, 3, "id")?.write_string(2, 4, "name")?;
    data.write_number(3, 3, 11)?.write_string(3, 4, "tag")?;
    data.write_string(4, 4, "tag")?;
    data.write_number(6, 3, 20)?;
    let loaded = Workbook::from_excel(&file.save_to_buffer()?)?;
    assert_eq!(loaded.sheets().len(), 1);
    let sheet = loaded.sheet("offset").unwrap();
    assert_eq!(sheet.len(), 4);
    assert_eq!(sheet.get(1, "id"), Some(&Cell::Empty));
    assert_eq!(sheet.get(2, "name"), Some(&Cell::Empty));
    assert_eq!(sheet.get(3, "name"), Some(&Cell::Empty));
    assert_eq!(sheet.get(3, "id"), Some(&Cell::Integer(20)));
    let (Some(Cell::Text(first)), Some(Cell::Text(second))) =
        (sheet.get(0, "name"), sheet.get(1, "name"))
    else {
        panic!("expected text")
    };
    assert!(std::sync::Arc::ptr_eq(first, second));
    Ok(())
}

#[test]
fn sparse_worksheet_outside_budget_fails_before_padding() -> Result<(), Box<dyn std::error::Error>>
{
    let mut file = rust_xlsxwriter::Workbook::new();
    let data = file.add_worksheet();
    for col in 0..64 {
        data.write_string(0, col, format!("field{col}"))?;
    }
    data.write_number(39_999, 63, 42)?;
    let err = Workbook::from_excel(&file.save_to_buffer()?).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("cell limit"));
    Ok(())
}
