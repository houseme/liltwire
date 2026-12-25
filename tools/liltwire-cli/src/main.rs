//! Generate editable local Cargo applications without a runtime launcher.
mod deploy;
mod release;
mod scaffold;
mod table;

use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};
const USAGE: &str = "liltwire init [all|monolith|split] --dir PATH [--framework PATH] [--dry-run]
liltwire module MODULE --dir PATH [--dry-run]
liltwire route MODULE.ROUTE --id ID --dir PATH [--dry-run]
liltwire dev-keys --dir PATH
liltwire protocol SRC OUT --version VERSION
liltwire protocol check BASELINE CANDIDATE
liltwire protocol release BASELINE CANDIDATE RULES MANIFEST
liltwire table pack INPUT OUTPUT [--compression auto|none|lzma2]
liltwire table inspect INPUT
liltwire table export INPUT OUTPUT.xlsx|OUTPUT.csv [--sheet NAME]
liltwire table get INPUT SHEET KEY_COLUMN KEY COLUMN";
const COMMON: &[(&str, &str)] = &[
    (
        ".gitignore",
        "/target\n/config/players.key\n/config/tls/\n*.pem\n*.key\n",
    ),
    ("game.toml", include_str!("../templates/game.toml")),
    ("rules.toml", include_str!("../templates/rules.toml")),
    ("src/lib.rs", include_str!("../templates/lib.rs")),
    ("src/bin/play.rs", include_str!("../templates/play.rs")),
];

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason.to_owned())
}

/// Keep the launch instructions next to their translation in the Markdown source.
/// Mode blocks are disjoint. Both the preview and the final write use this plan.
fn project_readme(template: &str, mode: &str) -> String {
    let mut include = true;
    template
        .split_inclusive('\n')
        .filter(|line| {
            include = match line.trim() {
                "<!-- monolith -->" => mode != "split",
                "<!-- split -->" => mode != "monolith",
                "<!-- all -->" => mode == "all",
                "<!-- end -->" => true,
                _ => return include,
            };
            false
        })
        .collect()
}

/// Validate the workspace and render the file set before creating the destination.
fn generate(mode: &str, dir: &Path, framework: &Path, dry: bool) -> io::Result<()> {
    if dir.try_exists()? && (!dir.is_dir() || fs::read_dir(dir)?.next().is_some()) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "choose an empty or new project directory",
        ));
    }
    let framework = framework.canonicalize()?;
    let package = fs::read_to_string(framework.join("Cargo.toml"))?
        .parse::<toml::Table>()
        .map_err(io::Error::other)?;
    if package
        .get("package")
        .and_then(|p| p.get("name"))
        .and_then(toml::Value::as_str)
        != Some("liltwire-app")
    {
        return Err(invalid("--framework must point to the liltwire-app crate"));
    }
    let path = framework
        .to_str()
        .ok_or_else(|| invalid("framework path must be UTF-8"))?;
    // Serialize the absolute path as a TOML string so quotes and backslashes survive.
    let mut manifest = include_str!("../templates/Cargo.toml.in").replace(
        "__FRAMEWORK__",
        &toml::Value::String(path.to_owned()).to_string(),
    );
    // Generated games own a separate workspace. Copy only their shared dependencies.
    let root = include_str!("../../../Cargo.toml")
        .parse::<toml::Table>()
        .map_err(io::Error::other)?;
    for name in ["serde", "subtle", "tokio", "tracing", "zeroize"] {
        let spec = &root["workspace"]["dependencies"][name];
        manifest.push_str(&format!("{name} = {spec}\n"));
    }
    let mut files = COMMON.to_vec();
    files.push(("Cargo.toml", &manifest));
    if mode != "split" {
        files.push((
            "src/bin/monolith.rs",
            include_str!("../templates/monolith.rs"),
        ));
    }
    if mode != "monolith" {
        files.push(("src/bin/world.rs", include_str!("../templates/world.rs")));
        files.push((
            "src/bin/gateway.rs",
            include_str!("../templates/gateway.rs"),
        ));
    }
    let readme = project_readme(include_str!("../templates/README.md"), mode);
    let chinese = project_readme(include_str!("../templates/README.zh-CN.md"), mode);
    files.push(("README.md", &readme));
    files.push(("README.zh-CN.md", &chinese));
    files.extend(deploy::files(mode));
    for name in files.iter().map(|v| v.0).chain(["config/players.key"]) {
        println!("{}", dir.join(name).display());
    }
    if dry {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    for name in ["src", "src/bin"] {
        fs::create_dir(dir.join(name))?;
    }
    // The initial vacancy check is only a snapshot. Never truncate a file
    // created by another writer between validation and this publication.
    for (name, content) in files {
        fs::File::create_new(dir.join(name))?.write_all(content.as_bytes())?;
    }
    dev_keys(dir)?;
    println!("Run cargo test in {}.", dir.display());
    if mode == "split" {
        println!("Start cargo run --bin world and cargo run --bin gateway in separate terminals.");
    } else {
        println!("Start cargo run --bin monolith.");
    }
    println!("Play with cargo run --bin play -- 1");
    Ok(())
}

/// Create exactly two local player credentials. Re-running this command must
/// never rotate the credentials of an existing game.
fn dev_keys(dir: &Path) -> io::Result<()> {
    let config = dir.join("config");
    if !dir.join("game.toml").is_file()
        || !fs::read_to_string(dir.join(".gitignore"))?
            .lines()
            .any(|line| line == "/config/players.key")
        || config.is_symlink()
    {
        return Err(invalid(
            "expected a generated project with ignored local keys",
        ));
    }
    let mut keys = [0u8; 64];
    getrandom::fill(&mut keys)
        .map_err(|_| io::Error::other("could not generate development credentials"))?;
    fs::create_dir_all(&config)?;
    let mut key_file = OpenOptions::new();
    key_file.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        key_file.mode(0o600);
    }
    key_file.open(config.join("players.key"))?.write_all(&keys)
}

fn main() -> io::Result<()> {
    let mut args = env::args().skip(1).peekable();
    match args.next().as_deref() {
        Some("--version") => {
            println!("liltwire {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some("--help" | "-h") => {
            println!("{USAGE}");
            return Ok(());
        }
        Some("init") => (),
        Some("protocol") => {
            let remaining = args.collect::<Vec<_>>();
            if let [command, baseline, candidate, rules, manifest] = remaining.as_slice()
                && command == "release"
            {
                return release::check(baseline, candidate, rules, manifest);
            }
            if let [command, baseline, candidate] = remaining.as_slice()
                && command == "check"
            {
                // The release number is metadata for generation only.
                let old = liltwire_protocol::describe(Path::new(baseline), 1)?;
                let new = liltwire_protocol::describe(Path::new(candidate), 1)?;
                let changes = old.breaking_changes(&new);
                if !changes.is_empty() {
                    for change in changes {
                        eprintln!("{change}");
                    }
                    return Err(invalid("incompatible static protocol"));
                }
                println!(
                    "compatible with {} routes and {} events",
                    old.routes.len(),
                    old.events.len()
                );
                return Ok(());
            }
            let [src, out, flag, version] = remaining.as_slice() else {
                return Err(invalid(USAGE));
            };
            if flag != "--version" {
                return Err(invalid(USAGE));
            }
            let version = version
                .parse::<u32>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or_else(|| invalid(USAGE))?;
            liltwire_protocol::generate(Path::new(src), Path::new(out), version)?;
            return Ok(());
        }
        Some("table") => return table::run(args.collect()),
        Some(command @ ("module" | "route")) => return scaffold::run(command, args),
        Some("dev-keys") => {
            let remaining: Vec<_> = args.collect();
            return match remaining.as_slice() {
                [flag, path] if flag == "--dir" => dev_keys(Path::new(path)),
                _ => Err(invalid(USAGE)),
            };
        }
        _ => return Err(invalid(USAGE)),
    }
    let mode = if matches!(
        args.peek().map(String::as_str),
        Some("all" | "monolith" | "split")
    ) {
        args.next().unwrap()
    } else {
        "all".to_owned()
    };
    let mut dir = None;
    let mut framework = None;
    let mut dry = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" if dir.is_none() => {
                dir = Some(PathBuf::from(
                    args.next()
                        .filter(|arg| !arg.starts_with("--"))
                        .ok_or_else(|| invalid(USAGE))?,
                ))
            }
            "--framework" if framework.is_none() => {
                framework = Some(PathBuf::from(
                    args.next()
                        .filter(|arg| !arg.starts_with("--"))
                        .ok_or_else(|| invalid(USAGE))?,
                ))
            }
            "--dry-run" => dry = true,
            _ => return Err(invalid(USAGE)),
        }
    }
    let framework = framework
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/liltwire-app"));
    generate(&mode, &dir.ok_or_else(|| invalid(USAGE))?, &framework, dry)
}
