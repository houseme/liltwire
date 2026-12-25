use liltwire::{Tcp, TcpConfig};
use liltwire_adapters::outbox::{DispatcherConfig, MemoryOutbox};
use liltwire_cluster::{Client, Coordinator, Limits, Owner};
use liltwire_eventbus::*;
use liltwire_profile::Store;
use std::{
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(serde::Serialize, serde::Deserialize)]
struct Score(u32);
#[test]
fn queued_payloads_do_not_reserve_a_full_frame() {
    let small = event(1);
    assert_eq!(small.payload.len(), 1);
    assert!(small.payload.capacity() <= 16);
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Blob(Vec<u8>);
    impl Event for Blob {
        const TOPIC: &'static str = "game.blob";
        const VERSION: u32 = 1;
    }
    for length in [
        liltwire_cluster::MAX_PAYLOAD - 8,
        liltwire_cluster::MAX_PAYLOAD + 1,
    ] {
        let result = EventEnvelope::new(Uuid::new_v4(), "west", 1, 100, &Blob(vec![1; length]));
        assert_eq!(result.err().unwrap().kind(), ErrorKind::FileTooLarge);
    }
}
impl Event for Score {
    const TOPIC: &'static str = "game.score";
    const VERSION: u32 = 1;
}
fn event(n: u64) -> EventEnvelope {
    EventEnvelope::new(Uuid::from_u128(u128::from(n)), "west", n, 100, &Score(9)).unwrap()
}
#[derive(Default)]
struct Counter(AtomicU32);

#[async_trait::async_trait]
impl Subscriber for Counter {
    async fn consume(&self, e: &EventEnvelope) -> io::Result<()> {
        self.0.fetch_add(e.read::<Score>()?.0, Relaxed);
        Ok(())
    }
}
fn sub(store: Store, c: Arc<dyn Subscriber>) -> Subscription {
    Subscription::new("achievements", Score::TOPIC, 1, store, c).unwrap()
}
#[tokio::test]
async fn rejects_gaps_schema_conflicts_and_suppresses_repeated_messages() -> io::Result<()> {
    let c = Arc::new(Counter::default());
    let store = Store::memory();
    let s = sub(store.clone(), c.clone());
    assert_eq!(
        s.dispatch(&event(2)).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(s.next_sequence("west").await?, 1);
    assert_eq!(s.dispatch(&event(1)).await?, Outcome::Applied);
    let after = sub(store, c.clone());
    assert_eq!(after.next_sequence("west").await?, 2);
    assert_eq!(after.dispatch(&event(1)).await?, Outcome::Duplicate);
    let mut bad = event(2);
    bad.schema_version = 5;
    assert_eq!(
        s.dispatch(&bad).await.unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(s.dispatch(&event(2)).await?, Outcome::Applied);
    assert_eq!(c.0.load(Relaxed), 18);
    let (sender, _rx) = Ingress::bounded(1)?;
    assert!(sender.try_send(event(1)).is_ok());
    assert!(sender.try_send(event(2)).is_err());
    assert_eq!(sender.rejected(), 1);
    Ok(())
}
struct Slow;
#[async_trait::async_trait]
impl Subscriber for Slow {
    async fn consume(&self, _: &EventEnvelope) -> io::Result<()> {
        std::future::pending().await
    }
}
#[tokio::test(start_paused = true)]
async fn slow_queue_is_quarantined_and_independent_queue_delivers() -> io::Result<()> {
    let c = Arc::new(Counter::default());
    let slow = sub(Store::memory(), Arc::new(Slow));
    let fast = sub(Store::memory(), c.clone());
    let a = OutboxBus(Arc::new(MemoryOutbox::new()));
    let b = OutboxBus(Arc::new(MemoryOutbox::new()));
    a.publish(&event(1)).await?;
    b.publish(&event(1)).await?;
    b.publish(&event(1)).await?;
    let token = CancellationToken::new();
    let cfg = DispatcherConfig {
        max_attempts: 2,
        ..Default::default()
    };
    let deadline = Duration::from_secs(1);
    tokio::try_join!(
        a.run("a", &slow, cfg, deadline, token.clone()),
        b.run("b", &fast, cfg, deadline, token.clone()),
        async {
            tokio::time::sleep(Duration::from_secs(6)).await;
            token.cancel();
            Ok(())
        }
    )?;
    assert_eq!(c.0.load(Relaxed), 9);
    assert_eq!(a.0.stats().await?.dead, 1);
    assert_eq!(b.0.stats().await?.pending, 0);
    assert!(a.0.replay(event(1).id).await?);
    Ok(())
}
async fn node(directory: &Coordinator, id: u64) -> io::Result<Client> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let inbound = listener.accept().await?;
    let d = directory.clone();
    tokio::spawn(async move { d.serve_as(inbound, id).await });
    Client::register(stream, id, 2).await
}
#[tokio::test]
async fn loopback_cross_node_redelivery() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut target = node(&directory, 1).await?;
    let mut sender = node(&directory, 2).await?;
    let owner: Owner = target.assign(4).await?;
    let c = Arc::new(Counter::default());
    let s = sub(Store::memory(), c.clone());
    for (seq, outcome) in [(1, Outcome::Applied), (2, Outcome::Duplicate)] {
        assert!(cluster_bus::send(&mut sender, owner, seq, &event(1)).await?);
        assert_eq!(
            cluster_bus::receive(&mut target, owner, &s, |id, name| id == 2 && name == "west")
                .await?,
            Some(outcome)
        );
    }
    assert!(target.poll(owner).await?.is_none());
    assert_eq!(c.0.load(Relaxed), 9);
    Ok(())
}

#[tokio::test]
async fn failed_handler_does_not_advance_the_durable_cursor() -> io::Result<()> {
    struct Retry;
    #[async_trait::async_trait]
    impl Subscriber for Retry {
        async fn consume(&self, _: &EventEnvelope) -> io::Result<()> {
            Err(ErrorKind::TimedOut.into())
        }
    }
    let store = Store::memory();
    let first = event(1);
    assert_eq!(
        sub(store.clone(), Arc::new(Retry))
            .dispatch(&first)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
    let counter = Arc::new(Counter::default());
    let recovered = sub(store, counter.clone());
    assert_eq!(recovered.dispatch(&first).await?, Outcome::Applied);
    assert_eq!(recovered.dispatch(&first).await?, Outcome::Duplicate);
    let mut other = event(1);
    other.producer = "east".into();
    assert_eq!(recovered.dispatch(&other).await?, Outcome::Applied);
    assert_eq!(counter.0.load(Relaxed), 18);
    Ok(())
}
