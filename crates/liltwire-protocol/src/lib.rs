//! Static protocol generation for one application. The Rust SDK reuses the
//! actual liltwire_app client for handshake, retries and typed exchanges.
mod emit;
mod parse;
use std::{collections::BTreeMap, fs, io, path::Path};

/// Static schema for one World with independent request and push IDs.
#[derive(Debug, PartialEq, Eq)]
pub struct ProtocolDesc {
    /// Positive protocol release number.
    pub version: u32,
    /// Digest of sorted source paths and contents.
    pub source_hash: String,
    /// Request declarations ordered by wire ID.
    pub routes: BTreeMap<u16, Route>,
    /// Push declarations ordered by wire ID.
    pub events: BTreeMap<u16, Event>,
}

impl ProtocolDesc {
    /// Report changes to existing command and push contracts in ID order.
    ///
    /// Call on the baseline with the proposed replacement. New IDs are
    /// allowed. Names, field order and nested types are compared strictly,
    /// including renames that only affect generated clients. Source digests
    /// and release numbers are ignored. Only statically described declarations
    /// are covered, not runtime semantics or negotiated feature sets.
    pub fn breaking_changes(&self, candidate: &Self) -> Vec<String> {
        let mut changes = Vec::new();
        for (id, old) in &self.routes {
            let Some(new) = candidate.routes.get(id) else {
                changes.push(format!("route {id} ({}) removed", old.name));
                continue;
            };
            if old.name != new.name {
                changes.push(format!(
                    "route {id} name changed from {} to {}",
                    old.name, new.name
                ));
            }
            if old.request != new.request {
                changes.push(format!("route {id} ({}) request changed", old.name));
            }
            if old.response != new.response {
                changes.push(format!("route {id} ({}) response changed", old.name));
            }
        }
        for (id, old) in &self.events {
            let Some(new) = candidate.events.get(id) else {
                changes.push(format!("event {id} ({}) removed", old.name));
                continue;
            };
            if old.name != new.name {
                changes.push(format!(
                    "event {id} name changed from {} to {}",
                    old.name, new.name
                ));
            }
            if old.body != new.body {
                changes.push(format!("event {id} ({}) body changed", old.name));
            }
        }
        changes
    }
}

/// Request and response shapes for one command.
#[derive(Debug, PartialEq, Eq)]
pub struct Route {
    /// Stable diagnostic name.
    pub name: String,
    /// Postcard input layout.
    pub request: Shape,
    /// Successful reply layout.
    pub response: Shape,
}
/// One server-to-client push definition.
#[derive(Debug, PartialEq, Eq)]
pub struct Event {
    /// Source type name.
    pub name: String,
    /// Postcard event layout.
    pub body: Shape,
}

/// Serializable wire shapes in declaration order. A missing field name denotes a tuple field.
#[derive(Debug, PartialEq, Eq)]
pub enum Shape {
    /// Supported scalar or string.
    Primitive(String),
    /// Ordered tuple, including unit.
    Tuple(Vec<Shape>),
    /// Type name and fields in serialization order.
    Record(String, Vec<(Option<String>, Shape)>),
    /// Length-prefixed sequence.
    List(Box<Shape>),
    /// Presence tag followed by the value when present.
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
