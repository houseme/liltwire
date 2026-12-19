# liltwire-tables

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [Source](src/lib.rs) · [CLI](../../tools/liltwire-cli/README.md)

Compile game configuration spreadsheets into a checked binary artifact, build lookup indexes once and publish a new revision between simulation ticks. The same API works for item definitions, monster statistics and other read-mostly data.

## Choose a build

| Consumer | Feature | Available operations |
| --- | --- | --- |
| Game server | Default, no optional features | Construct sheets, load and save binary workbooks, index keys, stage revisions and calculate fingerprints |
| Offline build tool | `formats` | Add CSV and workbook import plus CSV and XLSX export. The CLI enables this feature |
| Generated game | Through `liltwire_app::tables` | Use the runtime types directly from the application crate |

The [manifest](Cargo.toml) inherits the Rust version and dependencies from the workspace. File access, spreadsheet parsing, compression and indexing are synchronous. Run them before startup or on a blocking worker. The default library keeps spreadsheet parsers out of the runtime dependency graph.

## Pack and query the sample

From the repository root, run the following commands in one POSIX shell. A fresh output directory avoids collisions. The writers require a new destination path. If you installed the CLI, you can replace `cargo +stable run --locked -p liltwire-cli --` with `liltwire`.

```sh
out=$(mktemp -d)
cargo +stable run --locked -p liltwire-cli -- table pack crates/liltwire-tables/examples/items.csv "$out/items.bin" --compression auto
cargo +stable run --locked -p liltwire-cli -- table inspect "$out/items.bin"
cargo +stable run --locked -p liltwire-cli -- table get "$out/items.bin" items id 001 health
cargo +stable run --locked -p liltwire-tables --no-default-features --example lookup -- "$out/items.bin"
cargo +stable run --locked -p liltwire-cli -- table export "$out/items.bin" "$out/items.xlsx"
cargo +stable run --locked -p liltwire-cli -- table export "$out/items.bin" "$out/items.csv" --sheet items
```

[items.csv](examples/items.csv) produces one sheet named `items` with three rows and four columns. The `get` command prints `50`. The [lookup example](examples/lookup.rs) prints two items with IDs `001` and `003`, worth 50 and 300 HP. A workbook with several sheets uses one binary file. For an existing Excel 97–2003 file with a `Monsters` sheet, try the following commands.

```sh
liltwire table pack monsters.xls monsters.bin --compression auto
liltwire table get monsters.bin Monsters id 1001 hp
```

## Load and index data

Pass the generated `items.bin` path to this function. In a generated game replace `liltwire_tables` in the import with `liltwire_app::tables`.

```rust
use liltwire_tables::{Cell, Workbook};
use std::{io, path::Path};

fn check_items(path: &Path) -> io::Result<()> {
    let book = Workbook::load(path)?;
    let items = book.sheet("items").ok_or(io::ErrorKind::NotFound)?;
    let by_id = items.index_by("id")?;
    drop(book);

    assert_eq!(by_id.get("001", "health"), Some(&Cell::Text("50".into())));
    assert_eq!(by_id.row_number("1"), None);
    Ok(())
}
```

- `Workbook::load` closes its file before returning. `Workbook::decode` accepts an in-memory artifact. Both rebuild sheet and column lookups. Build row indexes explicitly for the keys your application needs.
- A `Table` stores row-major cells. `get` and `row_number` use zero-based data rows, excluding the header. A blank cell is `Some(&Cell::Empty)`. A missing sheet, key, column or row yields `None` on lookup.
- `Table::index_by` creates a `RowIndex` sharing only the selected sheet. Text keys keep their exact spelling, including leading zeros and surrounding whitespace. Blank keys are rejected. Integers and integral floats of magnitude below 2^53 share decimal spelling. The bound applies to floats only. Integer `1`, float `1.0` and text `"1"` collide. Text `"001"` remains distinct. Duplicate keys fail index creation. Store padded IDs as text in the original spreadsheet.

## Publish between ticks

1. Give the room owner a `Catalog<Workbook>`, `Catalog<RowIndex>` or a catalog of an application-defined bundle of indexes. Use one bundle for data that must change together.
2. Give a background worker `catalog.stager()`. Validate the candidate, build indexes and call `stage(revision, Arc::new(candidate))`. All producer clones share one pending slot. Keep a separate handle if you need to retry after `WouldBlock`.
3. Call `catalog.apply()` at a tick boundary. `Ok(true)` publishes the staged value. `Ok(false)` means the slot was empty. A revision at or below the active one returns `InvalidData` and frees the slot without changing the active data.
4. Pin the pair returned by `catalog.current()` for the entire tick. Earlier readers retain their old snapshot until they drop it. Budget memory for pinned revisions and the candidate.

## File formats and limits

| Data path | Conversion rules |
| --- | --- |
| XLS, XLSX, XLSM, XLSB, ODS import | Read nonempty worksheets, including hidden ones. The first row of each used range must contain unique, nonblank text headers. Formula cells contribute cached values. Macros and formulas never run. Spreadsheet errors fail import |
| UTF-8 CSV import | Use the file stem as the sheet name and the first record as headers. Keep nonempty fields as text, including quoted content, newlines and leading zeros. Empty fields become blank cells. All records must have the same width |
| XLSX export | Write values from every sheet. Integers with more than 15 decimal digits become text. Source styles, formulas, macros and visibility settings are discarded |
| CSV export | Write one sheet. Select `--sheet` for multi-sheet workbooks. CSV quoting preserves delimiters but leaves formula-like text intact. Review untrusted text before opening the result in a spreadsheet application |

[Format import](src/formats.rs) is designed for trusted build inputs. Each source file, uncompressed workbook and encoded body has a 64 MiB limit. The envelope adds 20 bytes. A workbook supports up to 128 sheets, each with up to 4,096 columns and 1,048,575 data rows. The total budget is 2,000,000 cells including headers. Each name, header or text value is limited to 1 MiB of UTF-8. A spreadsheet parser can allocate memory before range validation. These limits do not bound peak process memory.

For an all-integer index, use the canonical decimal key `1`. The spellings `001`, `+1` and `-0` never match integer keys. Keep identifiers as text if leading zeros matter. The XLSX/XLSB cell readers check row and column bounds before filling gaps and share a 64 MiB text budget across streamed sheets. XLS and ODS use the range reader.

### Binary compatibility

- [The binary writer](src/binary.rs) stores `LWT1` in the [`LWC1` codec envelope](../liltwire/src/codec.rs). Each sheet contains its name, width and row count, ordered headers, then typed cells in row-major order. Counts and string byte lengths are little-endian `u32`. Numbers use little-endian `i64` or `f64`. Strings use UTF-8. Blank, text, integer, float, boolean, civil datetime and duration are distinguished by tags. Jiff civil datetimes have no time zone. Numeric spreadsheet dates and durations are converted with millisecond precision.
- `--compression auto` tries LZMA2 for bodies of at least 256 bytes and keeps it only if smaller. `none` stores raw data with checksums. `lzma2` forces compression. A forced encoding can exceed the limit even when the input fits.
- The 16-byte outer header stores the magic, compression flag, three reserved bytes, original length and original CRC32C. A four-byte CRC32C covers the header and encoded body. The decoder checks bounds and wire integrity before decompression with a fixed 256 KiB dictionary. It checks the original size and checksum and rejects trailing data. CRCs detect accidental corruption. Authenticate the source separately.
- `pack` prints the BLAKE3 hexadecimal fingerprint of the complete file. Files of at least 1 MiB can use Rayon for hashing. The byte order is independent of hashbrown's in-memory lookup order. Publish files to new paths and use a trusted release manifest to select the intended revision.
- Network frames use the codec only by explicit application agreement. Avoid compressing secrets alongside external input. The [TCP example](../liltwire/examples/checked_frame.rs) demonstrates `cargo run -p liltwire --no-default-features --features tcp,codec --example checked_frame`.

## Measure local performance

The [table_perf example](examples/table_perf.rs) checks a 100,000-row binary round trip and reports median nanoseconds over seven samples. Each `lookup_100k` operation covers 100,000 queries. Compare numeric and text index construction separately from raw and compressed decoding.

```sh
cargo +stable run --locked --release -p liltwire-tables --example table_perf
```

[worksheet_perf](examples/worksheet_perf.rs) measures a dense sheet with 100,000 rows of repeated text and a sparse sheet whose used range exceeds the cell limit. Generate the fixtures separately. The dense check includes serialization and prints a BLAKE3 fingerprint. The sparse check must reject the sheet. On macOS, compare the maximum resident set size of the two builds using the same fixtures. On Linux use `/usr/bin/time -v`.

```sh
cargo +stable build --locked --release -p liltwire-tables --features formats --example worksheet_perf
runner=target/release/examples/worksheet_perf
inputs=$(mktemp -d)
for shape in dense sparse; do
    "$runner" generate "$shape" "$inputs/$shape.xlsx"
    /usr/bin/time -l "$runner" check "$shape" "$inputs/$shape.xlsx"
done
```

## Verify

```sh
cargo +stable test --locked -p liltwire-tables --no-default-features
cargo +stable test --locked -p liltwire-tables --all-features
cargo +stable test --locked -p liltwire-cli --test table
cargo +stable test --locked -p liltwire --no-default-features --features codec,simd --lib --test codec
cargo +stable test --locked -p liltwire --no-default-features --features simd-wide --lib legacy_transform
```

[Runtime tests](tests/runtime.rs) cover binary validation, key collisions and revision changes. [Format tests](tests/formats.rs) construct a real BIFF8 workbook in Rust, round-trip CSV and XLSX, check large integer IDs and check streaming conversion and parallel fingerprints.
