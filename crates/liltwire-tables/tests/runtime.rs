use liltwire::codec::Codec;
use liltwire_tables::{Catalog, Cell, Compression, Table, Workbook, fingerprint};
use std::{io, sync::Arc};

fn items(id: i64) -> Workbook {
    let mut cells = Vec::new();
    for i in 0..500 {
        cells.extend([
            Cell::Integer(id + i),
            Cell::Text("药水".into()),
            Cell::Float(1.25),
            Cell::Bool(i % 2 == 0),
            Cell::Empty,
            Cell::DateTime("2024-02-29T10:31:11.012".parse().unwrap()),
            Cell::Duration(jiff::SignedDuration::from_millis(12345)),
        ]);
    }
    Workbook::new(vec![
        Table::new(
            "items",
            ["id", "name", "price", "stack", "extra", "start", "cooldown"]
                .map(Arc::from)
                .into(),
            cells,
        )
        .unwrap(),
    ])
    .unwrap()
}

#[test]
fn binary_preserves_types_and_order_and_loads_without_the_file() -> io::Result<()> {
    let original = items(7);
    let raw = original.encode(Compression::None)?;
    let packed = original.encode(Compression::Auto)?;
    assert!(packed.len() < raw.len());
    assert_eq!(packed, original.encode(Compression::Auto)?);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("items.bin");
    let hash = original.save(&path, Compression::Auto)?;
    assert_eq!(hash, fingerprint(&packed));
    assert_eq!(hash.len(), 64);
    assert!(original.save(&path, Compression::None).is_err());
    let loaded = Workbook::load(&path)?;
    std::fs::remove_file(path)?;
    let table = loaded.sheet("items").unwrap();
    assert_eq!(table.len(), 500);
    assert!(table.rows().eq(original.sheets()[0].rows()));
    let index = table.index_by("id")?;
    assert_eq!(index.get("42", "name"), Some(&Cell::Text("药水".into())));
    assert_eq!(index.row_number("42"), Some(35));
    assert!(index.get("0042", "name").is_none());
    assert!(table.get(usize::MAX, "id").is_none());
    assert!(table.index_by("name").is_err());
    assert!(table.index_by("missing").is_err());
    Ok(())
}

#[test]
fn malformed_but_checksummed_tables_are_rejected() -> io::Result<()> {
    let codec = Codec::new(1 << 20)?;
    let data = items(1).encode(Compression::None)?;
    let raw = codec.decode(&data)?;
    for n in [0, 1, 5, 10, raw.len() - 1] {
        assert!(Workbook::decode(&codec.encode(&raw[..n], Compression::None)?).is_err());
    }
    let mut extra = raw.to_vec();
    extra.push(0);
    assert!(Workbook::decode(&codec.encode(&extra, Compression::None)?).is_err());
    for i in [0, 4, 8, 17, 21] {
        let mut bad = raw.to_vec();
        bad[i..i + 4].fill(255);
        assert!(Workbook::decode(&codec.encode(&bad, Compression::None)?).is_err());
    }
    assert!(Table::new("x", vec!["id".into(), "id".into()], vec![]).is_err());
    assert!(Table::new("x", vec!["n".into()], vec![Cell::Float(f64::NAN)]).is_err());
    assert!(Workbook::new(vec![]).is_err());
    Ok(())
}

#[test]
fn tick_swap_is_bounded_and_keeps_existing_readers_alive() -> io::Result<()> {
    let mut catalog = Catalog::new(3, items(1));
    let old = catalog.current().1;
    let publisher = catalog.stager();
    let updated = Arc::new(items(100));
    publisher.stage(4, updated.clone())?;
    assert_eq!(
        publisher.stage(5, updated.clone()).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(catalog.current().0, 3);
    assert!(catalog.apply()?);
    assert!(!catalog.apply()?);
    assert_eq!(old.sheets()[0].get(0, "id"), Some(&Cell::Integer(1)));
    publisher.stage(3, old)?;
    assert!(catalog.apply().is_err());
    assert!(Arc::ptr_eq(&catalog.current().1, &updated));
    Ok(())
}

#[test]
fn prebuilt_indexes_switch_only_on_apply() -> io::Result<()> {
    let index = |id| items(id).sheets()[0].index_by("id");
    let mut live = Catalog::new(1, index(1)?);
    let pinned = live.current().1;
    let stage = live.stager();
    std::thread::spawn(move || stage.stage(2, Arc::new(index(600)?)))
        .join()
        .unwrap()?;
    assert!(live.current().1.get("1", "name").is_some());
    assert!(live.apply()?);
    assert!(live.current().1.get("1", "name").is_none());
    assert!(pinned.get("1", "name").is_some());
    Ok(())
}

#[test]
fn numeric_keys_share_a_decimal_namespace_but_text_keeps_its_spelling() -> io::Result<()> {
    let column = |values| Table::new("keys", vec!["id".into()], values);
    let index = column(vec![
        Cell::Integer(1),
        Cell::Text("001".into()),
        Cell::Float(-0.0),
        Cell::Float(9_007_199_254_740_991.0),
        Cell::Integer(i64::MAX),
    ])?
    .index_by("id")?;
    for (row, key) in ["1", "001", "0", "9007199254740991", "9223372036854775807"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(index.row_number(key), Some(row), "key {key}");
    }
    for duplicate in [Cell::Float(1.0), Cell::Text("1".into())] {
        assert!(
            column(vec![Cell::Integer(1), duplicate])?
                .index_by("id")
                .is_err()
        );
    }
    for invalid in [
        Cell::Empty,
        Cell::Text(" ".into()),
        Cell::Float(1.5),
        Cell::Float(9_007_199_254_740_992.0),
    ] {
        assert!(column(vec![invalid])?.index_by("id").is_err());
    }
    Ok(())
}

#[test]
fn stale_candidate_frees_the_pending_slot_without_replacing_the_live_value() -> io::Result<()> {
    let mut catalog = Catalog::new(8, "live");
    let first = catalog.stager();
    let second = first.clone();
    let pinned = catalog.current().1;
    first.stage(8, Arc::new("conflict"))?;
    assert_eq!(
        catalog.apply().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let (revision, current) = catalog.current();
    assert_eq!(revision, 8);
    assert!(Arc::ptr_eq(&current, &pinned));

    second.stage(10, Arc::new("fresh"))?;
    assert!(catalog.apply()?);
    let (revision, current) = catalog.current();
    assert_eq!((revision, *current), (10, "fresh"));
    assert_eq!(*pinned, "live");
    Ok(())
}

#[test]
fn integer_indexes_accept_only_canonical_decimal_spellings() -> io::Result<()> {
    let numbers = [i64::MIN, -32, -1, 0, 1, 32, i64::MAX];
    let sheet = Table::new("keys", vec!["id".into()], numbers.map(Cell::Integer).into())?;
    let index = sheet.index_by("id")?;
    for (row, id) in numbers.iter().enumerate() {
        assert_eq!(index.row_number(&id.to_string()), Some(row));
    }
    for not_a_key in [
        "",
        " 1",
        "1 ",
        "-0",
        "00",
        "+1",
        "01",
        "-01",
        "-032",
        "1.0",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        assert_eq!(index.row_number(not_a_key), None, "{not_a_key}");
    }
    let duplicates = Table::new("keys", vec!["id".into()], vec![Cell::Integer(-32); 2])?;
    assert!(duplicates.index_by("id").is_err());
    Ok(())
}

#[test]
fn mixed_indexes_preserve_noncanonical_number_strings() -> io::Result<()> {
    let mut values = vec![Cell::Integer(0), Cell::Integer(-1)];
    let spellings = ["00", "+0", "-0", "-01", "9223372036854775808", "0 ", "货币"];
    values.extend(spellings.map(|s| Cell::Text(s.into())));
    for i in 1..=1024 {
        values.push(Cell::Text(format!("item-{i}").into()));
        values.push(Cell::Text(i.to_string().into()));
    }
    let loaded = Table::new("inventory", vec!["id".into()], values)?.index_by("id")?;
    for (i, key) in spellings.iter().enumerate() {
        assert_eq!(loaded.row_number(key), Some(i + 2));
    }
    for i in 1..=1024 {
        let row = spellings.len() + i * 2;
        assert_eq!(loaded.row_number(&format!("item-{i}")), Some(row));
        assert_eq!(loaded.row_number(&i.to_string()), Some(row + 1));
    }
    Ok(())
}
