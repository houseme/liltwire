//! Keep the single successful installation isolated from tests in other processes.
use liltwire_observability::{
    Operation, Settings, append_metrics, encoded_snapshot, init, observe, snapshot,
};
use std::{future::pending, io};

#[tokio::test]
async fn cancelled_operations_leave_no_sample_and_shutdown_keeps_the_final_totals() -> io::Result<()>
{
    let mut body = String::from("existing_metric 1\n");
    append_metrics(&mut body);
    assert_eq!(body, "existing_metric 1\n");
    assert!(encoded_snapshot().is_none());
    let before = observe(Operation::Session, async { Err::<(), _>("closed") }).await;
    assert_eq!(before, Err("closed"));
    assert!(snapshot().is_none());

    let guard = init(Settings::new("room")).await?;
    #[cfg(feature = "otlp")]
    assert!(guard.meter("game").is_none());
    let initial = snapshot().unwrap();
    // Poll the observed future once and then drop it without a result.
    tokio::select! {
        biased;
        _ = observe(Operation::Command, async {
            assert_eq!(snapshot().unwrap().operations[1].in_flight,1);
            let mut scrape=String::new();
            append_metrics(&mut scrape);
            assert!(scrape.contains("liltwire_operations_in_flight{operation=\"command\"} 1\n"));
            assert!(scrape.contains("liltwire_log_queued_bytes 0\n"));
            pending::<io::Result<()>>().await
        }) => unreachable!(),
        () = std::future::ready(()) => {}
    }
    assert_eq!(snapshot().unwrap(), initial);
    #[cfg(feature = "otlp")]
    assert!(metrics::set_global_recorder(metrics::NoopRecorder).is_ok());
    let reply = observe(Operation::Command, async { Ok::<_, io::Error>(42) }).await?;
    assert_eq!(reply, 42);
    let final_stats = snapshot().unwrap();
    let commands = final_stats
        .operations
        .iter()
        .find(|o| o.name == "command")
        .unwrap();
    assert_eq!((commands.completed, commands.failed), (1, 0));
    guard.shutdown().await?;
    assert_eq!(snapshot().unwrap(), final_stats);
    assert!(matches!(
        init(Settings::new("replacement")).await,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists
    ));
    Ok(())
}
