use std::{fs, io, process::Command};

const BASE: &str = r#"
#[derive(Serialize, Deserialize)] struct Item { id: u64, owner: u64 }
impl Event for Item { const ID:u16 = 1; }
impl Route for List {
    const ID:u16 = 1;
    const NAME:&str = "items.list";
    type Request = Option<Vec<u32>>;
    type Response = Vec<Item>;
}
"#;

#[test]
fn check_is_read_only_and_separates_routes_from_events() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let old = dir.path().join("old.rs");
    let new = dir.path().join("new.rs");
    fs::write(&old, BASE)?;
    let check = |candidate: &str| {
        fs::write(&new, candidate).unwrap();
        Command::new(env!("CARGO_BIN_EXE_liltwire"))
            .args(["protocol", "check"])
            .arg(&old)
            .arg(&new)
            .output()
            .unwrap()
    };
    let additive = format!(
        r#"{BASE}
    impl Route for Buy {{
        const ID:u16 = 2;
        const NAME:&str = "items.buy";
        type Request = u32;
        type Response = ();
    }}
    "#
    );
    let success = check(&additive);
    assert!(
        success.status.success(),
        "{}",
        String::from_utf8_lossy(&success.stderr)
    );
    assert!(String::from_utf8_lossy(&success.stdout).contains("compatible"));
    let result = check(
        &BASE
            .replace("id: u64, owner: u64", "owner: u64, id: u64")
            .replace("Vec<u32>", "Vec<u64>")
            .replace("items.list", "items.fetch"),
    );
    assert!(!result.status.success());
    let report = String::from_utf8_lossy(&result.stderr);
    for message in ["route 1", "name", "request", "response", "event 1", "body"] {
        assert!(report.contains(message), "{report}");
    }
    for (new_source, missing) in [
        (BASE.replace("ID:u16 = 1; }", "ID:u16 = 2; }"), "event 1"),
        (BASE.replace("ID:u16 = 1;\n", "ID:u16 = 2;\n"), "route 1"),
    ] {
        let result = check(&new_source);
        assert!(!result.status.success());
        let report = String::from_utf8_lossy(&result.stderr);
        assert!(
            report.contains(missing) && report.contains("removed"),
            "{report}"
        );
    }
    assert!(!check("invalid Rust").status.success());
    assert_eq!(fs::read_to_string(old)?, BASE);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);
    Ok(())
}

#[test]
fn release_pins_source_rules_and_rollback() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let plan = dir.path().join("release.toml");
    let release = include_str!("fixtures/encounter-release.toml");
    let check = |text: &str| {
        fs::write(&plan, text).unwrap();
        Command::new(env!("CARGO_BIN_EXE_liltwire"))
            .args([
                "protocol",
                "release",
                "../../crates/liltwire-protocol/tests/fixtures/encounter_v1.rs",
                "templates/lib.rs",
                "templates/rules.toml",
            ])
            .arg(&plan)
            .output()
            .unwrap()
    };
    let ok = check(release);
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let proof = String::from_utf8(ok.stdout)
        .unwrap()
        .parse::<toml::Table>()
        .unwrap();
    assert_eq!(proof["config_hash"].as_str().unwrap().len(), 64);
    for change in [
        release.replace("config_revision = 1", "config_revision = 2"),
        release.replace("1, 2", "1, 4"),
        release.replace("rollback_revision = 1", "rollback_revision = 2"),
    ] {
        assert!(!check(&change).status.success());
    }
    Ok(())
}
