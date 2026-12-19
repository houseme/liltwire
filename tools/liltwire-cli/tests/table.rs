use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn table(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_liltwire"))
        .arg("table")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
}

#[test]
fn pack_lookup_export_and_reject_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("items.csv"),
        "id,name,health\n001,药水,50\n002,药丸,100\n",
    )
    .unwrap();
    let output = table(
        root,
        &["pack", "items.csv", "items.bin", "--compression", "lzma2"],
    );
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("blake3=")
    );
    assert!(
        !table(root, &["pack", "items.csv", "items.bin"])
            .status
            .success()
    );
    assert!(table(root, &["inspect", "items.bin"]).status.success());
    let value = table(root, &["get", "items.bin", "items", "id", "001", "name"]);
    assert_eq!(String::from_utf8(value.stdout).unwrap().trim(), "药水");
    assert!(
        table(root, &["export", "items.bin", "export.xlsx"])
            .status
            .success()
    );
    assert!(
        table(root, &["pack", "export.xlsx", "again.bin"])
            .status
            .success()
    );
    assert!(
        table(
            root,
            &["export", "again.bin", "result.csv", "--sheet", "items"]
        )
        .status
        .success()
    );
    assert_eq!(
        fs::read(root.join("items.csv")).unwrap(),
        fs::read(root.join("result.csv")).unwrap()
    );
    let mut bad = fs::read(root.join("items.bin")).unwrap();
    bad[16] ^= 128;
    fs::write(root.join("bad.bin"), bad).unwrap();
    assert!(
        !table(root, &["export", "bad.bin", "bad.xlsx"])
            .status
            .success()
    );
    assert!(!root.join("bad.xlsx").exists());
}

#[test]
fn duplicate_keys_block_indexed_reads_but_preserve_archived_rows() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let csv = "id,name\n01,first\n01,second\n";
    fs::write(root.join("items.csv"), csv).unwrap();
    assert!(
        table(
            root,
            &["pack", "items.csv", "items.bin", "--compression", "none"]
        )
        .status
        .success()
    );
    let result = table(root, &["get", "items.bin", "items", "id", "01", "name"]);
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    assert!(
        table(root, &["export", "items.bin", "rows.csv"])
            .status
            .success()
    );
    assert_eq!(fs::read_to_string(root.join("rows.csv")).unwrap(), csv);
}
