//! Global subscribers are isolated per process.
use liltwire_observability::{
    Operation, RuntimeStats, Settings, append_metrics, encoded_snapshot, init, observe, run,
};
use prost::Message;
use std::{fs, io, process::Command};

#[tokio::test]
async fn stdout_and_file_logging_without_exporters() -> io::Result<()> {
    const CHILD: &str = "LILTWIRE_LOG_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return run("test-service", async {
            tracing::info!("message without remote telemetry");
            Ok(())
        })
        .await;
    }
    for mode in ["stdout", "file", "mirror"] {
        let temp = tempfile::tempdir()?;
        let mut cmd = Command::new(std::env::current_exe()?);
        cmd.args([
            "--exact",
            "stdout_and_file_logging_without_exporters",
            "--nocapture",
        ])
        .env_clear()
        .env(CHILD, mode);
        if mode != "stdout" {
            cmd.env("LILTWIRE_LOG_DIR", temp.path())
                .env(
                    "LILTWIRE_LOG_STDOUT",
                    if mode == "mirror" { "true" } else { "false" },
                )
                .env("LILTWIRE_LOG_MAX_FILE_BYTES", "180");
        }
        let result = cmd.output()?;
        assert!(result.status.success(), "{:?}", result);
        let output = String::from_utf8(result.stdout).unwrap();
        assert_eq!(
            output.contains("message without remote telemetry"),
            mode != "file",
            "{mode}"
        );
        let mut logs = Vec::new();
        for file in fs::read_dir(temp.path())? {
            let path = file?.path();
            if path.extension().is_some_and(|ext| ext == "log") {
                assert!(path.metadata()?.len() <= 180);
                logs.push(fs::read_to_string(path)?);
            }
        }
        if mode == "stdout" {
            assert!(logs.is_empty())
        } else {
            assert!(logs.len() >= 2);
            assert!(logs.concat().contains("message without remote telemetry"));
            assert!(logs.concat().contains("service stopped"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn counters_roundtrip_and_duplicate_setup_preserves_the_first_writer() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut bad = Settings::new("test");
    bad.otlp_endpoint = Some("https://user:secret@localhost:4318/?bad".into());
    assert!(
        matches!(init(bad).await,Err(e) if e.kind()==io::ErrorKind::InvalidInput && !e.to_string().contains("secret"))
    );
    let mut settings = Settings::new("test");
    let mut file = liltwire_observability::logging::Settings::new(dir.path(), "worker");
    file.queue_bytes = 256;
    settings.log = Some(file);
    let guard = init(settings.clone()).await?;
    assert!(matches!(init(settings).await,Err(e) if e.kind()==io::ErrorKind::AlreadyExists));
    tracing::info!("{}", "x".repeat(512));
    observe(Operation::Session, async { Ok::<_, io::Error>(()) }).await?;
    assert!(
        observe(Operation::Command, async {
            Err::<(), _>(io::ErrorKind::TimedOut)
        })
        .await
        .is_err()
    );
    let bytes = encoded_snapshot().unwrap();
    let stats = RuntimeStats::decode(bytes.as_slice())?;
    assert_eq!(stats.service, "test");
    assert_eq!((stats.log_records_dropped, stats.log_io_errors), (1, 0));
    assert_eq!(stats.operations[0].completed, 1);
    assert_eq!(
        (stats.operations[1].completed, stats.operations[1].failed),
        (1, 1)
    );
    let mut text = String::new();
    append_metrics(&mut text);
    assert!(text.contains("liltwire_failures_total{operation=\"command\"} 1\n"));
    assert!(text.contains("liltwire_log_records_dropped_total 1\n"));
    guard.shutdown().await
}
