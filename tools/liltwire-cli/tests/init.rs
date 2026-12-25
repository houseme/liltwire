use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn init(mode: &str, project: &Path, flags: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_liltwire"))
        .args(["init", mode, "--dir"])
        .arg(project)
        .args(flags)
        .output()
        .unwrap()
}

#[test]
fn dry_run_and_collision_never_modify_user_files() {
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join("demo");
    let preview = init("all", &project, &["--dry-run"]);
    assert!(preview.status.success());
    assert!(
        String::from_utf8(preview.stdout)
            .unwrap()
            .contains("src/bin/world.rs")
    );
    assert!(!project.exists());
    fs::create_dir(&project).unwrap();
    fs::write(project.join("game.toml"), "mine").unwrap();
    assert!(!init("all", &project, &[]).status.success());
    assert_eq!(
        fs::read_to_string(project.join("game.toml")).unwrap(),
        "mine"
    );
    assert_eq!(fs::read_dir(&project).unwrap().count(), 1);
}

#[test]
fn both_guides_match_the_preview_and_the_generated_server_set() {
    let root = tempfile::tempdir().unwrap();
    for mode in ["all", "split", "monolith"] {
        let dir = root.path().join(mode);
        let plan = init(mode, &dir, &["--dry-run"]);
        assert!(plan.status.success());
        let preview = String::from_utf8(plan.stdout).unwrap();
        assert!(!dir.exists());
        assert!(init(mode, &dir, &[]).status.success());
        for (file, alternate) in [
            ("README.md", "README.zh-CN.md"),
            ("README.zh-CN.md", "README.md"),
        ] {
            let path = dir.join(file);
            assert!(preview.lines().any(|line| Path::new(line) == path));
            let text = fs::read_to_string(path).unwrap();
            assert!(text.contains(&format!("]({alternate})")));
            assert!(!text.contains("__START__") && !text.contains("<!--"));
            assert!(text.contains("LILTWIRE_LISTENER_TLS") && text.contains("LILTWIRE_CLIENT_TLS"));
            assert!(text.contains("LILTWIRE_ADMIN_TLS"));
            assert_eq!(text.contains("LILTWIRE_BACKEND_TLS"), mode != "monolith");
            for name in ["monolith", "world", "gateway", "play"] {
                assert_eq!(
                    text.contains(&format!("cargo run --bin {name}")),
                    dir.join(format!("src/bin/{name}.rs")).is_file(),
                    "{mode} {file} {name}"
                );
            }
        }
    }
}

#[test]
fn wrong_framework_is_rejected_before_creating_a_project() {
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join("demo");
    fs::write(
        root.path().join("Cargo.toml"),
        "[package]\nname = \"liltwire-cli\"\n",
    )
    .unwrap();
    let framework = root.path().to_str().unwrap();
    for flags in [
        &["--framework", framework][..],
        &["--framework", framework, "--dry-run"],
    ] {
        let result = init("all", &project, flags);
        assert!(!result.status.success());
        assert!(
            String::from_utf8(result.stderr)
                .unwrap()
                .contains("liltwire-app")
        );
        assert!(!project.exists());
    }
}

#[test]
fn project_modes_include_only_requested_servers_and_fresh_local_credentials() {
    let root = tempfile::tempdir().unwrap();
    let mut previous = None;
    for mode in ["all", "split", "monolith"] {
        let project = root.path().join(mode);
        let result = init(mode, &project, &[]);
        assert!(result.status.success(), "{:?}", result.stderr);
        assert_eq!(
            project.join("src/bin/monolith.rs").exists(),
            mode != "split"
        );
        for server in ["world", "gateway"] {
            assert_eq!(
                project.join(format!("src/bin/{server}.rs")).exists(),
                mode != "monolith"
            );
        }
        let key = project.join("config/players.key");
        let ignored = fs::read_to_string(project.join(".gitignore")).unwrap();
        assert!(ignored.contains("*.pem") && ignored.contains("*.key"));
        let player = fs::read_to_string(project.join("src/bin/play.rs")).unwrap();
        assert!(player.contains("LILTWIRE_CLIENT_TLS"));
        let lib = fs::read_to_string(project.join("src/lib.rs")).unwrap();
        assert!(lib.contains("LILTWIRE_LISTENER_TLS") && lib.contains("LILTWIRE_ADMIN_TLS"));
        if mode != "monolith" {
            let gateway = fs::read_to_string(project.join("src/bin/gateway.rs")).unwrap();
            assert!(gateway.contains("LILTWIRE_BACKEND_TLS"));
        }
        let bytes = fs::read(&key).unwrap();
        assert!(
            bytes.len() == 64 && bytes[..32] != bytes[32..] && previous.as_ref() != Some(&bytes)
        );
        previous = Some(bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(key).unwrap().permissions().mode() & 0o077, 0);
        }
        assert!(
            fs::read_to_string(project.join(".gitignore"))
                .unwrap()
                .contains("/config/players.key")
        );
        let manifest = fs::read_to_string(project.join("Cargo.toml"))
            .unwrap()
            .parse::<toml::Table>()
            .unwrap();
        let root = include_str!("../../../Cargo.toml")
            .parse::<toml::Table>()
            .unwrap();
        let shared = manifest["workspace"]["dependencies"].as_table().unwrap();
        for feature in ["tellus", "adapters"] {
            assert_eq!(
                manifest["features"][feature][0].as_str().unwrap(),
                format!("liltwire-app/{feature}")
            );
        }
        assert_eq!(shared.len(), 5);
        for name in ["serde", "subtle", "zeroize", "tokio", "tracing"] {
            assert_eq!(shared[name], root["workspace"]["dependencies"][name]);
            assert_eq!(
                manifest["dependencies"][name]["workspace"].as_bool(),
                Some(true)
            );
        }
        assert!(
            Path::new(
                manifest["dependencies"]["liltwire-app"]["path"]
                    .as_str()
                    .unwrap()
            )
            .join("Cargo.toml")
            .is_file()
        );
    }
}

#[test]
fn cloning_can_recreate_dev_keys_but_never_overwrite_them() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let generate = || {
        Command::new(env!("CARGO_BIN_EXE_liltwire"))
            .args(["dev-keys", "--dir"])
            .arg(dir)
            .output()
            .unwrap()
    };
    assert!(!generate().status.success());
    assert!(init("monolith", dir, &[]).status.success());
    let path = dir.join("config/players.key");
    let first = fs::read(&path).unwrap();
    assert!(!generate().status.success());
    assert!(fs::read(&path).unwrap() == first);
    fs::remove_file(&path).unwrap();
    assert!(generate().status.success());
    assert!(fs::read(&path).unwrap() != first);
}
