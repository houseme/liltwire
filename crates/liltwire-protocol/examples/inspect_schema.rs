//! Generate a temporary SDK.
use liltwire_protocol::generate;
fn main() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("routes.rs");
    std::fs::write(
        &input,
        r#"
struct Inspect;
impl Route for Inspect {
const ID:u16=12;
const NAME:&'static str="arena.inspect";
type Request=();
type Response=(u64,u16);
}"#,
    )?;
    let out = dir.path().join("sdk");
    let schema = generate(&input, &out, 1)?;
    assert_eq!(schema.routes[&12].name, "arena.inspect");
    for name in ["sdk.rs", "sdk.ts", "protocol.md"] {
        println!("{name} bytes={}", out.join(name).metadata()?.len());
    }
    Ok(())
}
