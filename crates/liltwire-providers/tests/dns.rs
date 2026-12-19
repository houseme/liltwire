//! Exercise the OS resolver through the same APIs used by file-backed gateways.
use liltwire_gateway::GatewayLimits;
use liltwire_providers::{CancellationToken, Source, Update};
use std::{io, time::Duration};

const DEADLINE: Duration = Duration::from_secs(3);

#[tokio::test]
async fn localhost_refresh_and_watch_share_the_original_revision() -> io::Result<()> {
    let source = Source::dns("counter", "localhost", 7001, 8)?;
    let snapshot = source.load(DEADLINE).await?;
    assert_eq!(snapshot.routes.service, "counter");
    assert_eq!(snapshot.routes.revision, 1);
    assert!(!snapshot.routes.backends.is_empty());
    for (name, backend) in &snapshot.routes.backends {
        assert!(backend.addr.ip().is_loopback());
        assert_eq!(backend.addr.port(), 7001);
        assert_eq!(backend.capacity, 8);
        assert!(snapshot.discovery.healthy.contains(name));
    }
    let gateway = snapshot.gateway(GatewayLimits::default())?;
    let other = source.clone();
    let (a, b) = tokio::try_join!(
        source.refresh(&gateway, DEADLINE),
        other.refresh(&gateway, DEADLINE)
    )?;
    assert_eq!([a, b], [Update::Unchanged(1); 2]);

    let stop = CancellationToken::new();
    let mut updates = Vec::new();
    other
        .watch(gateway, DEADLINE, DEADLINE, stop.clone(), |event| {
            updates.push(event);
            stop.cancel();
        })
        .await?;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates.pop().unwrap()?, Update::Unchanged(1));
    Ok(())
}

#[test]
fn rejects_invalid_configuration_before_lookup() {
    for (service, host, port, capacity) in [
        (" ", "localhost", 7001, 8),
        ("counter", "", 7001, 8),
        ("counter", " localhost", 7001, 8),
        ("counter", "localhost", 0, 8),
        ("counter", "localhost", 7001, 0),
        ("counter", "localhost", 7001, usize::MAX),
    ] {
        assert!(Source::dns(service, host, port, capacity).is_err());
    }
}
