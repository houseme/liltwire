use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_liltwire"))
        .args(args)
        .arg("--dir")
        .arg(dir)
        .output()
        .unwrap()
}

fn ok(dir: &Path, args: &[&str]) {
    let result = cli(dir, args);
    assert!(
        result.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn installs_first_route_once_and_preserves_existing_handlers() {
    let temp = tempfile::tempdir().unwrap();
    let game = temp.path();
    ok(game, &["init", "all"]);
    let root = game.join("src/lib.rs");
    let module = game.join("src/inventory.rs");
    let first = game.join("src/inventory/list_items.rs");
    let original = fs::read(&root).unwrap();
    ok(game, &["module", "inventory", "--dry-run"]);
    assert!(!module.exists());
    ok(game, &["module", "inventory"]);
    let empty = fs::read(&module).unwrap();
    ok(
        game,
        &["route", "inventory.list_items", "--id", "100", "--dry-run"],
    );
    assert!(!first.parent().unwrap().exists());
    assert_eq!(fs::read(&module).unwrap(), empty);
    assert_eq!(fs::read(&root).unwrap(), original);
    ok(game, &["route", "inventory.list_items", "--id", "100"]);
    let content = fs::read_to_string(&first).unwrap();
    assert!(content.contains("const ID: u16 = 100;"));
    assert!(content.contains("inventory.list_items"));
    let edited = format!("{content}\n// a custom business rule\n");
    fs::write(&first, &edited).unwrap();
    ok(game, &["route", "inventory.sell", "--id", "101"]);
    assert_eq!(fs::read_to_string(first).unwrap(), edited);
    let source = fs::read_to_string(root).unwrap();
    assert_eq!(source.matches(".mount(inventory::Feature)?").count(), 1);
    assert_eq!(source.matches("pub mod inventory;").count(), 1);
    let source = fs::read_to_string(module).unwrap();
    assert!(
        source.contains("list_items::register(routes)?;")
            && source.contains("sell::register(routes)?;")
    );
}

#[test]
fn conflicts_and_invalid_names_never_write() {
    let temp = tempfile::tempdir().unwrap();
    let game = temp.path();
    ok(game, &["init", "monolith"]);
    ok(game, &["module", "shop"]);
    ok(game, &["route", "shop.buy", "--id", "99"]);
    ok(game, &["module", "inventory"]);
    let root = game.join("src/lib.rs");
    let module = game.join("src/inventory.rs");
    let custom = game.join("src/custom.rs");
    fs::write(
        &custom,
        r#"impl liltwire_app::Route for Custom {
        const ID:u16=0x64;
        const NAME:&'static str="inventory.read";
    }"#,
    )
    .unwrap();
    let before = fs::read(&root).unwrap();
    let before_module = fs::read(&module).unwrap();
    for bad in [
        &["module", "shop"][..],
        &["module", "type"],
        &["module", "../../escape"],
        &["route", "shop.buy", "--id", "200"],
        &["route", "unknown.buy", "--id", "98"],
        &["route", "inventory.read", "--id", "97"],
        &["route", "inventory.test", "--id", "100"],
        &["route", "inventory.test", "--id", "99"],
        &["route", "inventory.test", "--id", "1"],
        &["route", "inventory.test", "--id", "65536"],
        &["route", "inventory.test", "--id", "0"],
        &["route", "inventory.async", "--id", "98"],
        &["route", "inventory../test", "--id", "98"],
    ] {
        assert!(!cli(game, bad).status.success(), "{bad:?}");
    }
    assert_eq!(before, fs::read(&root).unwrap());
    assert_eq!(before_module, fs::read(&module).unwrap());
    assert!(!game.join("src/inventory").exists());
    fs::write(&module, "// overwritten by the developer\n").unwrap();
    assert!(
        !cli(game, &["route", "inventory.test", "--id", "44"])
            .status
            .success()
    );
    assert_eq!(
        fs::read_to_string(&module).unwrap(),
        "// overwritten by the developer\n"
    );
}

#[cfg(unix)]
#[test]
fn refuses_linked_route_directory() {
    let temp = tempfile::tempdir().unwrap();
    let game = temp.path();
    ok(game, &["init", "split"]);
    ok(game, &["module", "inventory"]);
    let external = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(external.path(), game.join("src/inventory")).unwrap();
    assert!(
        !cli(game, &["route", "inventory.list", "--id", "3"])
            .status
            .success()
    );
    assert_eq!(fs::read_dir(external.path()).unwrap().count(), 0);
}

#[test]
fn concurrent_edit_releases_the_manifest_lock_before_retry() {
    let temp = tempfile::tempdir().unwrap();
    let game = temp.path();
    ok(game, &["init", "all"]);
    let lock = fs::File::open(game.join("Cargo.toml")).unwrap();
    lock.try_lock().unwrap();
    let command = ["module", "inventory"];
    assert!(!cli(game, &command).status.success());
    assert!(!game.join("src/inventory.rs").exists());
    drop(lock);
    ok(game, &command);
    assert!(game.join("src/inventory.rs").is_file());
}

#[test]
fn ambiguous_route_anchor_keeps_the_unmounted_module_and_root_intact() {
    let temp = tempfile::tempdir().unwrap();
    let game = temp.path();
    ok(game, &["init", "monolith"]);
    ok(game, &["module", "inventory"]);
    let lib = game.join("src/lib.rs");
    let module = game.join("src/inventory.rs");
    let before = fs::read(&lib).unwrap();
    let mut edited = fs::read_to_string(&module).unwrap();
    edited.push_str("\n        // liltwire:routes\n");
    fs::write(&module, &edited).unwrap();
    let result = cli(game, &["route", "inventory.list", "--id", "100"]);
    assert!(!result.status.success());
    assert!(
        String::from_utf8(result.stderr)
            .unwrap()
            .contains("ambiguous")
    );
    assert_eq!(fs::read(lib).unwrap(), before);
    assert_eq!(fs::read_to_string(module).unwrap(), edited);
    assert!(!game.join("src/inventory").exists());
}
