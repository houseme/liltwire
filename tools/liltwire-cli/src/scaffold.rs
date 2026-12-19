//! Extend a generated Cargo application without replacing gameplay code.
use super::{USAGE, invalid};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};
use syn::visit::Visit;
use tempfile::NamedTempFile;

const MOUNT: &str = "    .mount(Combat(room))?";
const REGISTER: &str = "        // liltwire:routes";

/// A generated name must be valid both as an unquoted Rust identifier and as
/// a single path component on every supported platform.
fn name(value: &str) -> io::Result<()> {
    if value.len() > 48
        || !value.starts_with(|c: char| c.is_ascii_lowercase())
        || !value
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        || value.contains("__")
        || value.ends_with('_')
        || matches!(
            value,
            "gen" | "std" | "liltwire_app" | "serde" | "tokio" | "subtle" | "zeroize"
        )
        || syn::parse_str::<syn::Ident>(value).is_err()
    {
        return Err(invalid(
            "expected a lowercase Rust identifier in snake_case",
        ));
    }
    Ok(())
}

fn require_vacant(path: &Path) -> io::Result<()> {
    if path.is_symlink() || path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("refusing to overwrite {}", path.display()),
        ));
    }
    Ok(())
}

// Inspect literal protocol declarations, including hand-written routes. The
// World builder remains the final authority for generated or dynamic code.
struct Conflict<'a> {
    id: u16,
    route: &'a str,
    found: bool,
}
impl<'ast> Visit<'ast> for Conflict<'_> {
    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        if item
            .trait_
            .as_ref()
            .is_some_and(|(_, path, _)| path.segments.last().is_some_and(|s| s.ident == "Route"))
        {
            for member in &item.items {
                let syn::ImplItem::Const(field) = member else {
                    continue;
                };
                let syn::Expr::Lit(expr) = &field.expr else {
                    continue;
                };
                self.found |= match &expr.lit {
                    syn::Lit::Int(n) if field.ident == "ID" => {
                        n.base10_parse::<u16>().ok() == Some(self.id)
                    }
                    syn::Lit::Str(s) if field.ident == "NAME" => s.value() == self.route,
                    _ => false,
                };
            }
        }
        syn::visit::visit_item_impl(self, item);
    }
}

fn inspect(src: &Path, check: &mut Conflict<'_>) -> io::Result<()> {
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        if kind.is_symlink() {
            return Err(invalid("refusing symlinks in src"));
        }
        if kind.is_dir() {
            inspect(&path, check)?;
        }
        if kind.is_file() && path.extension().is_some_and(|ext| ext == "rs") {
            let source = fs::read_to_string(&path)?;
            check.visit_file(
                &syn::parse_file(&source)
                    .map_err(|e| invalid(&format!("{}: {e}", path.display())))?,
            );
            if check.found {
                return Err(invalid(&format!(
                    "duplicate route ID or name in {}",
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

/// Match exactly one whole line and keep the surrounding line endings.
/// Refuse ambiguous templates instead of guessing which handler to edit.
fn insert(text: &str, anchor: &str, after: &str) -> io::Result<String> {
    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let marker = format!("{newline}{anchor}{newline}");
    if text.lines().filter(|line| *line == anchor).count() != 1 || !text.contains(&marker) {
        return Err(invalid("missing or ambiguous registration point"));
    }
    Ok(text.replacen(&marker, &format!("{marker}{after}{newline}"), 1))
}

/// Parse before writing and stage beside the destination so each rename stays
/// on one filesystem. Publishing several files is not an atomic transaction.
fn stage(path: &Path, content: &str) -> io::Result<NamedTempFile> {
    syn::parse_file(content).map_err(|e| invalid(&e.to_string()))?;
    let mut file = NamedTempFile::new_in(path.parent().unwrap())?;
    if path.exists() {
        file.as_file()
            .set_permissions(path.metadata()?.permissions())?;
    }
    file.write_all(content.as_bytes())?;
    file.as_file().sync_all()?;
    Ok(file)
}

pub(super) fn run(command: &str, mut args: impl Iterator<Item = String>) -> io::Result<()> {
    let target = args.next().ok_or_else(|| invalid(USAGE))?;
    let mut dir = None;
    let mut dry = false;
    let mut id = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" if dir.is_none() => {
                dir = Some(PathBuf::from(
                    args.next()
                        .filter(|p| !p.starts_with("--"))
                        .ok_or_else(|| invalid(USAGE))?,
                ))
            }
            "--id" if id.is_none() && command == "route" => {
                id = Some(
                    args.next()
                        .and_then(|s| s.parse::<u16>().ok())
                        .filter(|n| *n != 0)
                        .ok_or_else(|| invalid("expected --id 1..65535"))?,
                );
            }
            "--dry-run" if !dry => dry = true,
            _ => return Err(invalid(USAGE)),
        }
    }
    let dir = dir.ok_or_else(|| invalid(USAGE))?;
    let (module, route) = if command == "module" {
        (target.as_str(), None)
    } else {
        let (module, route) = target.split_once('.').ok_or_else(|| invalid(USAGE))?;
        name(route)?;
        (module, Some((route, id.ok_or_else(|| invalid(USAGE))?)))
    };
    name(module)?;
    if matches!(module, "lib" | "main" | "bin" | "io") {
        return Err(invalid("reserved application module name"));
    }
    let src = dir.join("src");
    let lib = src.join("lib.rs");
    let manifest = dir.join("Cargo.toml");
    if src.is_symlink()
        || lib.is_symlink()
        || manifest.is_symlink()
        || !dir.join("game.toml").is_file()
    {
        return Err(invalid("expected a generated Liltwire project"));
    }
    // Serialize concurrent CLI edits without creating a lock file on dry runs.
    let lock = File::open(manifest)?;
    lock.try_lock().map_err(io::Error::other)?;
    let root = fs::read_to_string(&lib)?;
    if root.lines().filter(|line| *line == MOUNT).count() != 1 {
        return Err(invalid("expected one Combat mount in src/lib.rs"));
    }
    let module_file = src.join(format!("{module}.rs"));
    let folder = src.join(module);
    let declaration = format!("pub mod {module};");
    let mount = format!("    .mount({module}::Feature)?");
    let marker = format!("// liltwire:module {module}");
    let Some((route, id)) = route else {
        require_vacant(&module_file)?;
        require_vacant(&folder)?;
        let ast = syn::parse_file(&root).map_err(|e| invalid(&e.to_string()))?;
        if ast
            .items
            .iter()
            .any(|item| matches!(item,syn::Item::Mod(m) if m.ident==module))
        {
            return Err(invalid("module already declared"));
        }
        println!("create {}", module_file.display());
        if !dry {
            let content = include_str!("../templates/module.rs").replace("__MODULE__", module);
            stage(&module_file, &content)?.persist_noclobber(&module_file)?;
        }
        return Ok(());
    };
    inspect(
        &src,
        &mut Conflict {
            id,
            route: &target,
            found: false,
        },
    )?;
    let original = fs::read_to_string(&module_file)?;
    if original.lines().next() != Some(&marker) {
        return Err(invalid("expected a module generated by liltwire module"));
    }
    let file = folder.join(format!("{route}.rs"));
    require_vacant(&file)?;
    require_vacant(&folder.join(route))?;
    let ast = syn::parse_file(&original).map_err(|e| invalid(&e.to_string()))?;
    if ast
        .items
        .iter()
        .any(|item| matches!(item,syn::Item::Mod(m) if m.ident==route))
    {
        return Err(invalid("route module already declared"));
    }
    // An empty module has neither declaration nor mount. Once it has a route,
    // both must be present, even when later routes only edit the module file.
    let first = !root.lines().any(|line| line == declaration);
    if first == root.lines().any(|line| line == mount) {
        return Err(invalid("inconsistent module registration"));
    }
    let mut feature = insert(
        &original,
        REGISTER,
        &format!("        {route}::register(routes)?;"),
    )?;
    feature.push_str(&format!("\npub mod {route};\n"));
    let entry = if first {
        let mut body = insert(&root, MOUNT, &mount)?;
        body.push_str(&format!("\n{declaration}\n"));
        Some(body)
    } else {
        None
    };
    let body = include_str!("../templates/route.rs")
        .replace("__ID__", &id.to_string())
        .replace("__MODULE__", module)
        .replace("__ROUTE__", route);
    println!(
        "create {}\nregister {target} ({id}) in {}",
        file.display(),
        module_file.display()
    );
    if first {
        println!("mount {module} in {}", lib.display());
    }
    if dry {
        return Ok(());
    }
    let entry = entry.map(|body| stage(&lib, &body)).transpose()?;
    let updated = stage(&module_file, &feature)?;
    fs::create_dir_all(&folder)?;
    let new = stage(&file, &body)?;
    if fs::read_to_string(&lib)? != root || fs::read_to_string(&module_file)? != original {
        return Err(invalid("project changed during generation"));
    }
    // Publish leaf code first. A failed rename can leave an unreferenced file
    // but cannot introduce a reference to a route that was never written.
    new.persist_noclobber(&file)?;
    updated.persist(&module_file)?;
    if let Some(entry) = entry {
        entry.persist(&lib)?;
    }
    Ok(())
}
