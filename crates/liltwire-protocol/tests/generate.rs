use liltwire_protocol::{describe, generate};
use std::{
    fs, io,
    path::{Path, PathBuf},
    process::Command,
};

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}
fn template() -> PathBuf {
    workspace().join("tools/liltwire-cli/templates/lib.rs")
}

#[test]
fn deterministic_real_templates() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let a = temp.path().join("a");
    let b = temp.path().join("b");
    let first = generate(&template(), &a, 1)?;
    let second = generate(&template(), &b, 1)?;
    assert_eq!(first, second);
    assert_eq!(first.routes.len(), 2);
    assert_eq!(first.routes[&1].name, "encounter.inspect");
    for name in ["sdk.rs", "sdk.ts", "protocol.md"] {
        assert_eq!(fs::read(a.join(name))?, fs::read(b.join(name))?)
    }
    assert!(fs::read_to_string(a.join("protocol.md"))?.contains(include_str!("golden.md")));
    let gateway = generate(
        &workspace().join("crates/liltwire-app/examples/adapter_gateway.rs"),
        &temp.path().join("gateway"),
        2,
    )?;
    assert_eq!(gateway.events[&1].name, "Welcome");
    assert_eq!(gateway.routes[&10].name, "party.ready");
    assert!(generate(&template(), &a, 2).is_err());
    Ok(())
}
#[test]
fn conflicts_and_invalid_types() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let input = temp.path().join("lib.rs");
    let source = fs::read_to_string(template())?;
    for (from, to, expected) in [
        ("u16 = 2;", "u16 = 1;", "duplicate route ID"),
        ("u16 = 2;", "u16 = 0;", "nonzero"),
        ("encounter.hit", "encounter.inspect", "duplicate route NAME"),
        ("Serialize, Deserialize", "Serialize", "Deserialize"),
        ("u16 = 2;", "u16 = SOME_CONST;", "literal"),
    ] {
        fs::write(&input, source.replace(from, to))?;
        let e = describe(&input, 1).unwrap_err().to_string();
        assert!(e.contains("lib.rs:") && e.contains(expected), "{e}");
    }
    fs::write(
        &input,
        "#[derive(Serialize,Deserialize)] struct Push(u64); impl Event for Push {const ID:u16=1;} impl Route for Query { const ID:u16=1; const NAME:&str=\"ok\"; type Request=();type Response=u64; }",
    )?;
    assert_eq!(describe(&input, 1)?.events.len(), 1);
    Ok(())
}

#[test]
#[ignore = "requires tsc and node"]
fn typescript_frames() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("routes.rs");
    let mut source = fs::read_to_string(template())?;
    source.push_str(
        r#"
struct Change;
impl Route for Change {
    const ID: u16 = 3;
    const NAME: &'static str = "optional.change";
    type Request = Option<Option<u32>>;
    type Response = Option<Option<u32>>;
}
"#,
    );
    fs::write(&input, source)?;
    generate(&input, dir.path(), 1)?;
    assert!(
        Command::new("tsc")
            .args([
                "--target", "es2020", "--module", "commonjs", "--strict", "sdk.ts"
            ])
            .current_dir(dir.path())
            .status()?
            .success()
    );
    let mut reply = vec![0x82];
    reply.extend(9_u64.to_le_bytes());
    reply.extend(2_u16.to_le_bytes());
    reply.push(0);
    reply.extend(postcard::to_allocvec(&(401_u64, 672_u16)).unwrap());
    let script = format!(
        r#"
const sdk = require('./sdk.js');
const assert = require('assert').strict;
assert.deepEqual([...sdk.request(2,9n,[])],[9,0,0,0,0,0,0,0,2,0]);
assert.deepEqual(sdk.reply(Uint8Array.from({reply:?}),2,9n).value,{{tick:401n,health:672}});
for (const [value, bytes] of [[null,[0]],[{{some:null}},[1,0]],[{{some:9}},[1,1,9]]]) {{
    assert.deepEqual([...sdk.request(3,9n,value).slice(10)],bytes);
    const frame = Uint8Array.of(0x82,9,0,0,0,0,0,0,0,3,0,0,...bytes);
    assert.deepEqual(sdk.reply(frame,3,9n).value,value);
}}
assert.throws(() => sdk.reply(Uint8Array.from({reply:?}),1,9n));
assert.throws(() => sdk.request(2,0n,[]));
assert.equal(sdk.control(Uint8Array.of(0x87)).kind,"renewDenied");
const token = new Uint8Array(32).fill(7);
assert.deepEqual(sdk.renew(token).slice(11),token);
assert.deepEqual(sdk.control(Uint8Array.of(0x86,30,0,0,0,...token)).ticket,token);
assert.equal(sdk.control(Uint8Array.of(0x88,10,0,0,0)).retryMs,10);
for (const size of [65,69]) {{
    const data=new Uint8Array(size);
    data[0]=129; data[1]=5; data[9]=1; data[17]=3; data[65]=60;
    assert.equal(sdk.welcome(data).player,5n);
}}
"#
    );
    assert!(
        Command::new("node")
            .args(["-e", &script])
            .current_dir(dir.path())
            .status()?
            .success()
    );
    Ok(())
}
#[test]
#[ignore = "builds a separate Cargo application with liltwire-app"]
fn rust_sdk_calls_real_world() -> io::Result<()> {
    exercise_rust_sdk(None)
}

#[test]
#[ignore = "builds a separate Cargo application with liltwire-app"]
fn historical_rust_sdk_f222a39() -> io::Result<()> {
    // Keep these bytes independent of the current generator so a codec
    // change cannot silently update both sides of the compatibility test.
    exercise_rust_sdk(Some(include_str!("fixtures/f222a39/encounter.rs")))
}

fn exercise_rust_sdk(frozen: Option<&str>) -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let src = dir.path().join("src");
    if let Some(source) = frozen {
        fs::create_dir(&src)?;
        fs::write(src.join("sdk.rs"), source)?;
    } else {
        generate(
            &workspace().join("crates/liltwire-protocol/tests/fixtures/encounter_v1.rs"),
            &src,
            1,
        )?;
    }
    fs::write(
        dir.path().join("Cargo.toml"),
        format!(
            r#"
[workspace]
[package]
name="sdk-check"
edition="2024"
version="0.0.1"
[dependencies]
liltwire-app={{path={:?}}}
serde={{version="1", features=["derive"]}}
tokio={{version="1",features=["rt","macros"]}}
"#,
            workspace().join("crates/liltwire-app")
        ),
    )?;
    fs::write(
        src.join("main.rs"),
        r#"
mod sdk;
use liltwire_app::prelude::*;
#[derive(serde::Serialize,serde::Deserialize)]
struct Score{ tick:u64, health:u16 }
struct Inspect;
impl Route for Inspect {
    const ID:u16=1;
    const NAME:&'static str="encounter.inspect";
    type Request=();
    type Response=Score;
}
struct Hit;
impl Route for Hit {
    const ID: u16 = 2;
    const NAME: &'static str = "encounter.hit";
    type Request = ();
    type Response = Score;
}
struct Feature;
impl Module for Feature {
    fn register(self,routes:&mut Routes)->std::io::Result<()>{
        routes.register::<Inspect,_,_>(|_,()|async{Ok(Score{tick:401,health:672})})?;
        routes.register::<Hit,_,_>(|_,()|async{Ok(Score{tick:402,health:671})})
    }
}
#[tokio::main(flavor="current_thread")]
async fn main()->std::io::Result<()>{
    let world=World::builder(5,|_|Ok(VerifiedPlayer{player:1,last_sequence:0})).mount(Feature)?.build(2,std::time::Duration::from_secs(1))?;
    let mut client:sdk::Client=world.local_client(b"local").await?;
    let data=client.call::<sdk::route_1::Command>(()).await?;
    assert_eq!((data.tick,data.health),(401,672));
    let data=client.call::<sdk::route_2::Command>(()).await?;
    assert_eq!((data.tick,data.health),(402,671));
    client.logout().await?;
    world.stop().await
}
"#,
    )?;
    assert!(
        Command::new(env!("CARGO"))
            .args(["run", "--offline", "--quiet"])
            .current_dir(dir.path())
            .status()?
            .success()
    );
    Ok(())
}

#[test]
fn app_business_routes() -> io::Result<()> {
    use liltwire_protocol::Shape;
    let dir = tempfile::tempdir()?;
    let desc = generate(
        &workspace().join("crates/liltwire-app/src/business.rs"),
        dir.path(),
        1,
    )?;
    assert_eq!(desc.routes[&60001].name, "profile.get");
    assert_eq!(desc.routes[&60002].name, "mail.claim");
    assert_eq!(desc.routes[&60004].name, "mail.list");
    assert_eq!(desc.routes[&60005].name, "mail.read");
    assert_eq!(desc.routes[&60006].name, "mail.delete");
    let Shape::List(messages) = &desc.routes[&60004].response else {
        panic!("expected a mail page")
    };
    assert_eq!(messages.as_ref(), &desc.routes[&60005].response);
    let page = &desc.routes[&60003];
    assert_eq!(page.name, "leaderboard.page");
    let Shape::List(row) = &page.response else {
        panic!("expected a page")
    };
    let Shape::Record(_, fields) = row.as_ref() else {
        panic!("expected a row")
    };
    assert_eq!(
        fields
            .iter()
            .map(|(key, _)| key.as_deref())
            .collect::<Vec<_>>(),
        [Some("player"), Some("score")]
    );
    Ok(())
}

#[test]
fn conflicting_generated_file_prevents_partial_publication() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let out = temp.path().join("sdk");
    fs::create_dir(&out)?;
    fs::write(out.join("sdk.ts"), "host-owned")?;
    assert_eq!(
        generate(&template(), &out, 1).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read_to_string(out.join("sdk.ts"))?, "host-owned");
    assert!(!out.join("sdk.rs").exists());
    assert!(!out.join("protocol.md").exists());
    Ok(())
}
