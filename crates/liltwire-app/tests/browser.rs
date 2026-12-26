//! Opt-in real browser exercise. Use an isolated profile and loopback ports.
use liltwire_app::{
    network::{Policy, websocket},
    prelude::*,
};
use serde::{Deserialize, Serialize};
use std::{fs, io, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

struct Inspect;
impl Route for Inspect {
    const ID: u16 = 1;
    const NAME: &'static str = "room.inspect";
    type Request = ();
    type Response = u64;
}
#[derive(Serialize, Deserialize)]
struct Notice {
    value: u32,
}
impl Event for Notice {
    const ID: u16 = 2;
}
struct Extra;
impl Route for Extra {
    const ID: u16 = 3;
    const NAME: &'static str = "room.new";
    type Request = ();
    type Response = ();
}
impl Module for Inspect {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Extra, _, _>(|_, ()| async { Ok(()) })?;
        routes.register::<Inspect, _, _>(|ctx, ()| async move {
            ctx.push(ctx.player, &Notice { value: 19 })?;
            Ok(ctx.room)
        })
    }
}

fn baseline() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../liltwire-protocol/tests/fixtures/browser_v1.rs")
}
#[test]
fn browser_contract_remains_additive() -> io::Result<()> {
    let old = liltwire_protocol::describe(&baseline(), 1)?;
    let new = liltwire_protocol::describe(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/browser.rs"),
        2,
    )?;
    assert!(old.breaking_changes(&new).is_empty());
    assert_eq!(new.routes.len(), old.routes.len() + 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Chrome or Chromium and tsc"]
async fn old_browser_login_push_delayed_reply_and_resume() -> io::Result<()> {
    exercise_browser(None).await
}

#[tokio::test]
#[ignore = "requires Chrome or Chromium and tsc"]
async fn historical_browser_sdk_f222a39() -> io::Result<()> {
    // Keep these bytes independent of the current generator so a codec
    // change cannot silently update both sides of the compatibility test.
    exercise_browser(Some(include_str!(
        "../../liltwire-protocol/tests/fixtures/f222a39/browser.ts"
    )))
    .await
}

async fn exercise_browser(frozen: Option<&str>) -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    if let Some(source) = frozen {
        fs::write(tmp.path().join("sdk.ts"), source)?;
    } else {
        liltwire_protocol::generate(&baseline(), tmp.path(), 1)?;
    }
    let compiled = std::process::Command::new("tsc")
        .current_dir(tmp.path())
        .args([
            "--target", "es2020", "--module", "es2020", "--strict", "sdk.ts",
        ])
        .status()?;
    assert!(compiled.success());
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let android = std::env::var("LILTWIRE_ANDROID_EMULATOR").ok();
    let ios = std::env::var("LILTWIRE_IOS_SIMULATOR").ok();
    if android.is_some() && ios.is_some() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let host = if android.is_some() {
        "10.0.2.2"
    } else {
        "127.0.0.1"
    };
    let url = format!("http://{host}:{}", http.local_addr()?.port());
    let world = World::builder(42, |bytes| {
        if bytes != b"demo" {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(VerifiedPlayer {
            player: 7,
            last_sequence: 0,
        })
    })
    .mount(Inspect)?
    .build(2, Duration::from_secs(20))?;
    let js = fs::read_to_string(tmp.path().join("sdk.js"))?;
    let page = format!(
        r#"<!doctype html><meta charset="utf-8"><script type="module">
{js}
const endpoint="ws://{host}:{}/";
const exercise=(previous)=>new Promise((resolve,reject)=>{{
    const socket=new WebSocket(endpoint);
    socket.binaryType="arraybuffer";
    let session, pushed=false, replied=false;
    socket.onopen=()=>socket.send(previous ? resume(previous.player,previous.ticket) : login(new TextEncoder().encode("demo")));
    socket.onerror=reject;
    socket.onmessage=({{data}})=>{{
        try {{
            const packet=new Uint8Array(data);
            if (!session) {{
                session=welcome(packet);
                if(session.player!==7n || session.room!==42n || session.sequence!==(previous?1n:0n)) throw Error();
                if(previous && session.generation<=previous.generation) throw Error();
                socket.send(previous?logout():request(1,1n,[]));
            }} else if (previous) {{
                if (control(packet).kind!=="loggedOut") throw Error();
                resolve(session);
            }} else if (packet[0]===132) {{
                pushed=push(packet).value.value===19;
            }} else {{
                replied=reply(packet,1,1n).value===42n;
            }}
        }} catch(e) {{reject(e);}}
    }};
    socket.onclose=()=>pushed && replied ? resolve(session) : reject(Error());
}});
try {{await exercise(await exercise(null)); await fetch("/pass");}}
catch (_) {{await fetch("/fail");}}
</script>"#,
        ws.local_addr()?.port()
    );
    let web = async {
        loop {
            let (mut stream, _) = http.accept().await?;
            let mut raw = [0; 4096];
            let mut used = 0;
            while !raw[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                let size = stream.read(&mut raw[used..]).await?;
                if size == 0 {
                    break;
                }
                used += size;
            }
            if used == 0 {
                continue;
            }
            let request = &raw[..used];
            let body = if request.starts_with(b"GET / ") {
                page.as_str()
            } else {
                ""
            };
            stream.write_all(format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",body.len(),body).as_bytes()).await?;
            if request.starts_with(b"GET /pass ") {
                return io::Result::Ok(());
            }
            if request.starts_with(b"GET /fail ") {
                return Err(io::Error::other("browser rejected protocol exchange"));
            }
        }
    };
    let relay = async {
        for attempt in 0..2 {
            let mut socket = websocket::accept_origin(ws.accept().await?.0, Some(&url)).await?;
            let mut link = world.local_stream()?;
            for responses in [1, if attempt == 0 { 2 } else { 1 }] {
                link.try_send(
                    socket.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?,
                    Policy::Required,
                )?;
                for _ in 0..responses {
                    let message = link.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    socket.send(message).await?;
                }
            }
            // Sever the first connection without logging out, after a delayed reply.
            drop(link);
            if attempt == 0 {
                socket.close().await?;
            }
        }
        io::Result::Ok(())
    };
    // Explicit device IDs keep the opt-in test away from unrelated devices.
    let mut browser = if let Some(device) = ios {
        let status = tokio::process::Command::new("xcrun")
            .args(["simctl", "openurl", &device, &url])
            .status()
            .await?;
        if !status.success() {
            return Err(io::Error::other("simctl openurl failed"));
        }
        None
    } else if let Some(device) = android {
        if !device.starts_with("emulator-") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let status = tokio::process::Command::new("adb")
            .args([
                "-s",
                &device,
                "shell",
                "am",
                "start",
                "-a",
                "android.intent.action.VIEW",
                "-d",
                &url,
            ])
            .status()
            .await?;
        if !status.success() {
            return Err(io::Error::other("emulator browser failed"));
        }
        None
    } else {
        let chrome = std::env::var_os("LILTWIRE_CHROME").unwrap_or_else(|| {
            if cfg!(target_os = "macos") {
                "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome".into()
            } else {
                "google-chrome".into()
            }
        });
        Some(
            tokio::process::Command::new(chrome)
                .kill_on_drop(true)
                .args([
                    "--headless",
                    "--no-first-run",
                    "--disable-background-networking",
                    "--no-default-browser-check",
                    "--disable-gpu",
                ])
                .arg(format!(
                    "--user-data-dir={}",
                    tmp.path().join("browser").display()
                ))
                .arg(&url)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?,
        )
    };
    let result = timeout(Duration::from_secs(30), async {
        tokio::try_join!(web, relay)
    })
    .await;
    if let Some(browser) = browser.as_mut() {
        let _ = browser.kill().await;
    }
    result??;
    world.stop().await
}
