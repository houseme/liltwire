//! These cases fail before installing the global subscriber or contacting a service.
use liltwire_observability::{Settings, init, logging, snapshot};
use std::io;

#[tokio::test]
async fn invalid_destinations_never_create_a_log_directory_or_disclose_the_url() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("logs");
    for destination in [
        "file:///private/test",
        "https://user:secret@localhost",
        "https://localhost/collector?token=secret",
        "https://localhost/collector#secret",
    ] {
        for signal in ["otlp", "profiling"] {
            let mut settings = Settings::new("room");
            settings.log = Some(logging::Settings::new(&dir, "room"));
            if signal == "otlp" {
                settings.otlp_endpoint = Some(destination.into());
            } else {
                settings.pyroscope_url = Some(destination.into());
            }
            let Err(error) = init(settings).await else {
                panic!("invalid {signal} destination accepted");
            };
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(!error.to_string().contains("secret"));
            assert!(!dir.exists());
            assert!(snapshot().is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn empty_and_multiline_service_names_do_not_install_a_subscriber() {
    for name in ["", "  ", "room\ngateway", "room\0"] {
        assert!(matches!(
            init(Settings::new(name)).await,
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
    assert!(snapshot().is_none());
}

#[cfg(not(feature = "otlp"))]
#[tokio::test]
async fn requesting_an_uncompiled_exporter_fails_explicitly() {
    let mut settings = Settings::new("room");
    settings.otlp_endpoint = Some("http://127.0.0.1:4318".into());
    assert!(matches!(
        init(settings).await,
        Err(error) if error.kind() == io::ErrorKind::Unsupported
    ));
    assert!(snapshot().is_none());
}

#[tokio::test]
async fn invalid_sampling_is_rejected_before_installation() {
    for ratio in [-0.01, 1.01, f64::NAN, f64::INFINITY] {
        let mut settings = Settings::new("worker");
        settings.trace_sample_ratio = Some(ratio);
        assert!(matches!(init(settings).await,Err(e) if e.kind()==io::ErrorKind::InvalidInput));
    }
    assert!(snapshot().is_none());
}
