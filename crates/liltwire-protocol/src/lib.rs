//! Static protocol generation for one application. The Rust SDK reuses the
//! actual liltwire_app client for handshake, retries and typed exchanges.
mod emit;
mod parse;
use std::{collections::BTreeMap, fs, io, path::Path};

#[derive(Debug, PartialEq, Eq)]
pub struct ProtocolDesc {
    pub version: u32,
    pub source_hash: String,
    pub routes: BTreeMap<u16, Route>,
    pub events: BTreeMap<u16, Event>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Route {
    pub name: String,
    pub request: Shape,
    pub response: Shape,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Event {
    pub name: String,
    pub body: Shape,
}

/// Serializable wire shapes in declaration order. A missing field name denotes a tuple field.
#[derive(Debug, PartialEq, Eq)]
pub enum Shape {
    Primitive(String),
    Tuple(Vec<Shape>),
    Record(String, Vec<(Option<String>, Shape)>),
    List(Box<Shape>),
    Optional(Box<Shape>),
}

/// Read a single source or the .rs files in a source tree. IDs are scoped to one World.
pub fn describe(root: &Path, version: u32) -> io::Result<ProtocolDesc> {
    parse::describe(root, version)
}

/// Write three reproducible files to a separate generated directory.
/// Existing unrelated files are never replaced.
pub fn generate(root: &Path, out: &Path, version: u32) -> io::Result<ProtocolDesc> {
    let desc = describe(root, version)?;
    let files = emit::files(&desc)?;
    fs::create_dir_all(out)?;
    let dest = out.canonicalize()?;
    if dest.starts_with(root.canonicalize()?) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output must be outside source",
        ));
    }
    for (name, body) in &files {
        let path = dest.join(name);
        if path.is_symlink() || (path.try_exists()? && fs::read(&path)? != body.as_bytes()) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("use an empty output directory for {}", path.display()),
            ));
        }
    }
    for (name, body) in files {
        use io::Write;
        let path = dest.join(name);
        if !path.try_exists()? {
            fs::File::create_new(path)?.write_all(body.as_bytes())?;
        }
    }
    Ok(desc)
}
