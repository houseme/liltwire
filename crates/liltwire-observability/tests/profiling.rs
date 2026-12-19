//! Keep the process-wide CPU sampling timer isolated from all other tests.
#![cfg(all(
    feature = "profiling",
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use flate2::read::GzDecoder;
use liltwire_observability::{Settings, init};
use prost::Message;
use pyroscope::encode::r#gen::{google::Profile, push::PushRequest};
use std::{
    hint::black_box,
    io::{self, Read},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};

const RATE: u32 = 99;

async fn receive(listener: &TcpListener) -> io::Result<usize> {
    let (stream, _) = listener.accept().await?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    assert!(line.starts_with("POST /push.v1.PusherService/Push "));
    let mut len = None;
    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if line == "\r\n" {
            break;
        }
        if let Some(size) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            len = Some(size.trim().parse::<usize>().unwrap());
        }
    }
    let mut body = vec![0; len.expect("missing profile length")];
    reader.read_exact(&mut body).await?;
    let mut decoded = Vec::new();
    GzDecoder::new(&body[..]).read_to_end(&mut decoded)?;
    let request = PushRequest::decode(&decoded[..])?;
    let series = &request.series[0];
    for (name, value) in [
        ("service_name", "profile-test"),
        ("__name__", "process_cpu"),
    ] {
        assert!(
            series
                .labels
                .iter()
                .any(|l| l.name == name && l.value == value)
        );
    }
    let profile = Profile::decode(&series.samples[0].raw_profile[..])?;
    assert_eq!(profile.period, 1_000_000_000 / i64::from(RATE));
    reader
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
        .await?;
    Ok(profile.sample.len())
}

#[tokio::test]
async fn shutdown_uploads_cpu_samples_to_loopback() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut settings = Settings::new("profile-test");
    settings.pyroscope_url = Some(format!("http://{}", listener.local_addr()?));
    settings.sample_rate = RATE;
    let guard = init(settings).await?;

    // ITIMER_PROF advances on process CPU time, so exercise this process.
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(300) {
        black_box((0_u64..1024).map(black_box).sum::<u64>());
    }

    // A periodic upload may precede the final flush near a bucket boundary.
    let mut samples = 0;
    let shutdown = timeout(Duration::from_secs(30), guard.shutdown());
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            received = receive(&listener) => samples += received?,
            done = &mut shutdown => { done??; break; }
        }
    }
    assert!(samples > 0, "no CPU samples in uploaded profiles");
    Ok(())
}
