use super::{Event, ProtocolDesc, Route, Shape};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};
use syn::{
    Expr, ExprLit, GenericArgument, ImplItem, ItemImpl, ItemStruct, Lit, PathArguments, Type,
    spanned::Spanned, visit::Visit,
};

fn err(path: &Path, line: usize, why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}:{line}: {why}", path.display()),
    )
}

fn collect(path: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
    if path.is_symlink() {
        return Err(err(path, 1, "symlink not supported"));
    }
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            let child = entry?.path();
            if child.is_dir() || child.extension().is_some_and(|e| e == "rs") {
                collect(&child, files)?
            }
        }
    } else {
        files.push(path.to_owned())
    }
    Ok(())
}

#[derive(Default)]
struct Items<'a> {
    records: BTreeMap<String, Vec<&'a ItemStruct>>,
    commands: Vec<(&'a ItemImpl, bool)>,
}

impl<'a> Visit<'a> for Items<'a> {
    fn visit_item_struct(&mut self, item: &'a ItemStruct) {
        self.records
            .entry(item.ident.to_string())
            .or_default()
            .push(item)
    }
    fn visit_item_impl(&mut self, item: &'a ItemImpl) {
        if let Some((_, path, _)) = &item.trait_
            && let Some(segment) = path.segments.last()
            && (segment.ident == "Route" || segment.ident == "Event")
        {
            self.commands.push((item, segment.ident == "Event"))
        }
        syn::visit::visit_item_impl(self, item)
    }
}

fn derive_both(item: &ItemStruct) -> bool {
    let mut ser = false;
    let mut de = false;
    for attr in &item.attrs {
        if attr.path().is_ident("derive") {
            let result = attr.parse_nested_meta(|meta| {
                if let Some(seg) = meta.path.segments.last() {
                    ser |= seg.ident == "Serialize";
                    de |= seg.ident == "Deserialize";
                }
                Ok(())
            });
            if result.is_err() {
                return false;
            }
        }
    }
    ser && de
}
impl Items<'_> {
    fn shape(&self, path: &Path, t: &Type, depth: u8, budget: &mut usize) -> io::Result<Shape> {
        let bad = |why| err(path, t.span().start().line, why);
        if depth >= 16 || *budget == 0 {
            return Err(bad("recursive or oversized wire type"));
        }
        *budget -= 1;
        let mut child = |t| self.shape(path, t, depth + 1, budget);
        match t {
            Type::Tuple(tuple) => Ok(Shape::Tuple(
                tuple.elems.iter().map(child).collect::<io::Result<_>>()?,
            )),
            Type::Path(p) => {
                let s = p.path.segments.last().ok_or_else(|| bad("empty type"))?;
                let name = s.ident.to_string();
                if let PathArguments::AngleBracketed(args) = &s.arguments
                    && args.args.len() == 1
                    && let Some(GenericArgument::Type(element)) = args.args.first()
                {
                    return match name.as_str() {
                        "Vec" => Ok(Shape::List(Box::new(child(element)?))),
                        "Option" => Ok(Shape::Optional(Box::new(child(element)?))),
                        _ => Err(bad("unsupported generic type")),
                    };
                }
                if !matches!(s.arguments, PathArguments::None) {
                    return Err(bad("unsupported generic arguments"));
                }
                if matches!(
                    name.as_str(),
                    "u8" | "u16"
                        | "u32"
                        | "u64"
                        | "usize"
                        | "i8"
                        | "i16"
                        | "i32"
                        | "i64"
                        | "bool"
                        | "String"
                ) {
                    return Ok(Shape::Primitive(name));
                }
                let Some([item]) = self.records.get(&name).map(Vec::as_slice) else {
                    return Err(bad(
                        "wire struct must have one declaration in the same source file",
                    ));
                };
                if !derive_both(item)
                    || item.attrs.iter().any(|a| a.path().is_ident("serde"))
                    || !item.generics.params.is_empty()
                {
                    return Err(bad(
                        "expected a non-generic #[derive(Serialize, Deserialize)] struct without custom serde attributes",
                    ));
                }
                let mut fields = Vec::new();
                for field in &item.fields {
                    if field
                        .attrs
                        .iter()
                        .any(|a| a.path().is_ident("serde") || a.path().is_ident("cfg"))
                    {
                        return Err(bad("conditional or custom serde fields unsupported"));
                    }
                    fields.push((
                        field.ident.as_ref().map(ToString::to_string),
                        child(&field.ty)?,
                    ));
                }
                Ok(Shape::Record(name, fields))
            }
            _ => Err(bad("unsupported wire type")),
        }
    }

    fn append(&self, path: &Path, desc: &mut ProtocolDesc) -> io::Result<()> {
        for &(item, event) in &self.commands {
            let bad = |why| err(path, item.span().start().line, why);
            let (mut id, mut name, mut request, mut response) = (None, None, None, None);
            for field in &item.items {
                match field {
                    ImplItem::Const(c) => {
                        if let Expr::Lit(ExprLit { lit, .. }) = &c.expr {
                            match lit {
                                Lit::Int(n) if c.ident == "ID" => id = n.base10_parse::<u16>().ok(),
                                Lit::Str(n) if c.ident == "NAME" => name = Some(n.value()),
                                _ => {}
                            }
                        }
                    }
                    ImplItem::Type(t) if t.ident == "Request" => request = Some(&t.ty),
                    ImplItem::Type(t) if t.ident == "Response" => response = Some(&t.ty),
                    _ => {}
                }
            }
            let id = id
                .filter(|n| *n != 0)
                .ok_or_else(|| bad("expected literal nonzero u16 ID"))?;
            let mut budget = 512;
            if event {
                if desc.events.contains_key(&id) {
                    return Err(bad("duplicate event ID"));
                }
                let body = self.shape(path, &item.self_ty, 0, &mut budget)?;
                let Shape::Record(name, _) = &body else {
                    return Err(bad("expected event struct"));
                };
                desc.events.insert(
                    id,
                    Event {
                        name: name.clone(),
                        body,
                    },
                );
            } else {
                let name = name
                    .filter(|n| !n.trim().is_empty() && !n.chars().any(char::is_control))
                    .ok_or_else(|| bad("expected nonempty literal NAME"))?;
                if desc.routes.contains_key(&id) {
                    return Err(bad("duplicate route ID"));
                }
                if desc.routes.values().any(|r| r.name == name) {
                    return Err(bad("duplicate route NAME"));
                }
                desc.routes.insert(
                    id,
                    Route {
                        name,
                        request: self.shape(
                            path,
                            request.ok_or_else(|| bad("missing Request"))?,
                            0,
                            &mut budget,
                        )?,
                        response: self.shape(
                            path,
                            response.ok_or_else(|| bad("missing Response"))?,
                            0,
                            &mut budget,
                        )?,
                    },
                );
            }
        }
        Ok(())
    }
}

pub(super) fn describe(root: &Path, version: u32) -> io::Result<ProtocolDesc> {
    if version == 0 {
        return Err(err(root, 1, "zero protocol version"));
    }
    let mut desc = ProtocolDesc {
        version,
        source_hash: String::new(),
        routes: BTreeMap::new(),
        events: BTreeMap::new(),
    };
    let mut files = Vec::new();
    collect(root, &mut files)?;
    files.sort();
    let mut hash = blake3::Hasher::new();
    for path in files {
        let text = fs::read_to_string(&path)?;
        let relative = path
            .strip_prefix(root)
            .map_err(io::Error::other)?
            .to_string_lossy()
            .replace('\\', "/");
        for value in [relative.as_bytes(), text.as_bytes()] {
            hash.update(&(value.len() as u64).to_le_bytes())
                .update(value);
        }
        let source = syn::parse_file(&text)
            .map_err(|e| err(&path, e.span().start().line, &e.to_string()))?;
        let mut items = Items::default();
        items.visit_file(&source);
        items.append(&path, &mut desc)?;
    }
    if desc.routes.is_empty() && desc.events.is_empty() {
        return Err(err(root, 1, "no static Route or Event implementations"));
    }
    desc.source_hash = hash.finalize().to_hex().to_string();
    Ok(desc)
}
