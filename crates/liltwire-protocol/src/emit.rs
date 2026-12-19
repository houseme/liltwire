use super::{ProtocolDesc, Shape};
use serde_json::{Value, json};
use std::io;

impl Shape {
    fn generate(&self, defs: &mut String, name: &str) -> (String, Value) {
        match self {
            Self::Primitive(ty) => (ty.clone(), json!(ty)),
            Self::Tuple(items) => {
                let (rust, ts): (Vec<String>, Vec<Value>) = items
                    .iter()
                    .enumerate()
                    .map(|(i, t)| t.generate(defs, &format!("{name}Item{i}")))
                    .unzip();
                let comma = if rust.len() == 1 { "," } else { "" };
                (format!("({}{comma})", rust.join(", ")), json!({"tuple":ts}))
            }
            Self::Optional(t) | Self::List(t) => {
                let (rust, ts) = t.generate(defs, &format!("{name}Value"));
                if matches!(self, Self::List(_)) {
                    (format!("Vec<{rust}>"), json!({"list":ts}))
                } else {
                    (format!("Option<{rust}>"), json!({"option":ts}))
                }
            }
            Self::Record(_, fields) => {
                let named = fields.first().is_some_and(|f| f.0.is_some());
                let mut rust_fields = Vec::new();
                let mut ts_fields = Vec::new();
                for (i, (ident, t)) in fields.iter().enumerate() {
                    let (rust, ts) = t.generate(defs, &format!("{name}Field{i}"));
                    if let Some(field) = ident {
                        rust_fields.push(format!("pub {field}: {rust}"));
                        ts_fields.push(json!([field.trim_start_matches("r#"), ts]));
                    } else {
                        rust_fields.push(format!("pub {rust}"));
                        ts_fields.push(ts);
                    }
                }
                let fields = rust_fields.join(", ");
                let (suffix, ts) = if named {
                    (format!(" {{ {fields} }}"), json!({"fields":ts_fields}))
                } else {
                    (format!("({fields});"), json!({"tuple":ts_fields}))
                };
                defs.push_str(&format!(
                    "#[derive(serde::Serialize, serde::Deserialize)]\npub struct {name}{suffix}\n"
                ));
                (name.to_owned(), ts)
            }
        }
    }
    fn label(&self) -> String {
        match self {
            Self::Primitive(name) | Self::Record(name, _) => name.clone(),
            Self::Tuple(t) => format!(
                "({})",
                t.iter().map(Self::label).collect::<Vec<_>>().join(", ")
            ),
            Self::Optional(inner) => format!("Option<{}>", inner.label()),
            Self::List(inner) => format!("Vec<{}>", inner.label()),
        }
    }
}

pub(super) fn files(desc: &ProtocolDesc) -> io::Result<[(&'static str, String); 3]> {
    let header = format!("Liltwire v{} • BLAKE3 {}", desc.version, desc.source_hash);
    let mut rust = format!("// {header}\npub use liltwire_app::Client;\n");
    let mut doc =
        format!("# {header}\n\n| Route ID | Name | Request | Response |\n|---|---|---|---|\n");
    let mut routes = json!({});
    let mut events = json!({});
    for (id, r) in &desc.routes {
        doc.push_str(&format!(
            "| {id} | {} | `{}` | `{}` |\n",
            r.name.replace('|', "\\|"),
            r.request.label(),
            r.response.label()
        ));
        rust.push_str(&format!("pub mod route_{id} {{\n"));
        let (req, a) = r.request.generate(&mut rust, "Input");
        let (res, b) = r.response.generate(&mut rust, "Output");
        rust.push_str(&format!("pub struct Command;\nimpl liltwire_app::Route for Command {{\nconst ID: u16 = {id};\nconst NAME: &'static str = {:?};\ntype Request = {req};\ntype Response = {res};\n}}\n}}\n",r.name));
        routes[id.to_string()] = json!({"name":r.name,"request":a,"response":b});
    }
    doc.push_str("\n| Push ID | Type |\n|---|---|\n");
    for (id, event) in &desc.events {
        doc.push_str(&format!("| {id} | {} |\n", event.name));
        rust.push_str(&format!("pub mod event_{id} {{\n"));
        let (_, body) = event.body.generate(&mut rust, "Push");
        rust.push_str(&format!(
            "impl liltwire_app::Event for Push {{ const ID: u16 = {id}; }}\n}}\n"
        ));
        events[id.to_string()] = json!({"name":event.name,"body":body});
    }
    doc.push_str("
## Client payloads

Use little-endian fixed-width envelope integers. TCP includes a u32 length counting the prefix. Each WebSocket message is one payload. Feed payloads without the transport prefix to sdk.ts.

* 0x01 + credential (1–4096 bytes) or 0x02 + player:u64 + 32-byte reconnect ticket.
* 0x81 + player, room, connection generation, last admitted sequence (four u64) + 32-byte ticket, optionally followed by reconnect TTL:u32 seconds. Keep both ticket types secret.
* Request = positive sequence:u64 + route:u16 + Postcard input (up to 32 KiB). Response = 0x82 + sequence:u64 + route:u16 + status:u8 + Postcard output on status zero. Reconcile durable effects after timeouts.
* 0x84 + event:u16 + Postcard body may arrive before the response. Event IDs are independent.
* Logout 0x03 → 0x83. Heartbeat 0x04 → 0x85. Ticket rotation = ten zero bytes + 0x05 + ticket → 0x86 + TTL:u32 + new ticket or 0x87. Room full = 0x88 + retry delay:u32 milliseconds.
");
    syn::parse_file(&rust)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let ts = format!(
        "// {header}\n{}\nexport const routes: Record<number, Route> = {routes};\nexport const events: Record<number, Push> = {events};\n",
        include_str!("codec.ts")
    );
    Ok([("sdk.rs", rust), ("sdk.ts", ts), ("protocol.md", doc)])
}
