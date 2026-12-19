//! Repeatable CPU smoke test. Use a release build and compare identical inputs.
//! Reports median wall time per operation, including destruction of the result.
use liltwire_tables::{Cell, Compression, Table, Workbook};
use std::{hint::black_box, io, sync::Arc, time::Instant};

fn measure<T>(name: &str, repetitions: u32, mut run: impl FnMut() -> T) {
    drop(black_box(run()));
    let mut samples = [0; 7];
    for elapsed in &mut samples {
        let start = Instant::now();
        for _ in 0..repetitions {
            drop(black_box(run()));
        }
        *elapsed = start.elapsed().as_nanos() / u128::from(repetitions);
    }
    samples.sort_unstable();
    println!("{name} {}", samples[samples.len() / 2]);
}

fn main() -> io::Result<()> {
    let count = 100_000u64;
    let mut values = Vec::with_capacity(count as usize * 2);
    for id in 0..count {
        values.push(Cell::Integer(id as i64));
        values.push(Cell::Text(Arc::from(format!("item-{id}"))));
    }
    let table = Table::new("items", vec!["id".into(), "name".into()], values)?;
    let book = Workbook::new(vec![table])?;
    let table = &book.sheets()[0];
    let raw = book.encode(Compression::None)?;
    let packed = book.encode(Compression::Auto)?;
    println!(
        "rows={count} raw={} packed={} unit=ns",
        raw.len(),
        packed.len()
    );
    assert_eq!(Workbook::decode(&packed)?.encode(Compression::None)?, raw);
    measure("numeric_index", 3, || table.index_by("id").unwrap());
    measure("text_index", 3, || table.index_by("name").unwrap());
    for (column, prefix, measurement) in [
        ("id", "", "lookup_100k"),
        ("name", "item-", "lookup_text_100k"),
    ] {
        let index = table.index_by(column)?;
        let keys: Vec<_> = (0..count)
            .map(|n| format!("{prefix}{}", (n * 7919) % count))
            .collect();
        measure(measurement, 3, || {
            let sum: u64 = keys
                .iter()
                .map(|key| index.row_number(black_box(key)).unwrap() as u64)
                .sum();
            assert_eq!(sum, count * (count - 1) / 2);
            sum
        });
    }
    measure("raw_encode", 5, || book.encode(Compression::None).unwrap());
    measure("raw_decode", 3, || {
        Workbook::decode(black_box(&raw)).unwrap()
    });
    measure("packed_decode", 2, || {
        Workbook::decode(black_box(&packed)).unwrap()
    });
    Ok(())
}
