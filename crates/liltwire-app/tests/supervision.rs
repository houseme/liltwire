#![cfg(feature = "commerce")]

use liltwire_app::{
    adapters::messaging::MemoryBus,
    adapters::outbox::MemoryOutbox,
    commerce::{PaymentReconciler, Shop},
    economy::Bank,
    eventbus::{EventEnvelope, Publisher},
    infrastructure::AccountFloors,
    mailbox::Mailbox,
    maintenance::{
        CancellationToken, ResidentAlert, ResidentLimits, ResidentManager, ResidentNotice,
        ResidentTask, SweepPolicy,
    },
    profile::Store,
    providers::payment::PaymentRegistry,
};
use std::{io, sync::Mutex, time::Duration};

#[derive(Default)]
struct Lost(Mutex<Vec<EventEnvelope>>);

#[async_trait::async_trait]
impl Publisher for Lost {
    async fn publish(&self, event: &EventEnvelope) -> io::Result<()> {
        let mut q = self.0.lock().unwrap();
        q.push(event.clone());
        if q.len() == 1 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn group_tracks_failed_scans_preserves_alert_ids_and_stops_together() -> io::Result<()> {
    let store = Store::memory();
    let floors = AccountFloors::new(store.clone());
    let bus = MemoryBus::new(2)?;
    let shop = Shop::new(store.clone());
    let registry = PaymentRegistry::new();
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store.clone());
    let outbox = MemoryOutbox::new();
    let payments = PaymentReconciler {
        shop: &shop,
        registry: &registry,
        order_total_channels: &[],
        bank: &bank,
        mail: &mail,
        outbox: &outbox,
    };
    let policy = SweepPolicy {
        interval: Duration::from_secs(1),
        ..Default::default()
    };
    let limits = ResidentLimits {
        stale_after: Duration::from_secs(10),
        failures: 2,
    };
    let manager = ResidentManager::new(payments, &floors, &[], &bus, policy, limits)?;
    let monitor = manager.monitor();
    assert!(!monitor.ready());
    let stop = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let runner = manager.run(stop.clone(), move |task, page| {
        if task == ResidentTask::Revocations {
            tx.send(page.scan_error).unwrap();
        }
    });
    fn assert_send(_: &impl Send) {}
    assert_send(&runner);
    let verify = async {
        let publisher = Lost::default();
        let publish = |at| monitor.publish_alerts(&store, &publisher, "test-service", at);
        let key = "auth:revocations:v1";
        assert_eq!(rx.recv().await.unwrap(), None);
        tokio::task::yield_now().await;
        assert!(monitor.ready());
        assert_eq!(publish(1).await?, 0);
        let valid = postcard::to_allocvec(&(0u64, 0u64)).unwrap();
        assert!(store.compare_exchange(key, None, &[0xff]).await?);
        for _ in 0..2 {
            assert_eq!(rx.recv().await.unwrap(), Some(io::ErrorKind::InvalidData));
        }
        assert_eq!(
            monitor.alerts(),
            [ResidentAlert::Failures(ResidentTask::Revocations)]
        );
        assert!(!monitor.ready());
        assert_eq!(
            publish(2).await.unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert!(store.compare_exchange(key, Some(&[0xff]), &valid).await?);
        assert_eq!(rx.recv().await.unwrap(), None);
        assert_eq!(publish(3).await?, 2);
        assert_eq!(publish(4).await?, 0);
        let q = publisher.0.lock().unwrap();
        assert!(q[0] == q[1]);
        assert_eq!(q[2].sequence, 2);
        assert!(q[2].read::<ResidentNotice>()?.active.is_empty());
        let mut text = String::new();
        monitor.append_metrics(&mut text);
        assert!(text.contains("liltwire_resident_ready 1"));
        assert!(text.contains("liltwire_resident_failures_total{task=\"revocations\"} 2"));
        assert!(!text.contains("auth:"));
        stop.cancel();
        io::Result::Ok(())
    };
    tokio::try_join!(runner, verify)?;
    assert!(!monitor.ready());
    assert_eq!(monitor.alerts(), [ResidentAlert::Stopped]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stale_pages_trigger_periodic_alerts_and_cancel_cleanly() -> io::Result<()> {
    let store = Store::memory();
    let floors = AccountFloors::new(store.clone());
    let bus = MemoryBus::new(2)?;
    let shop = Shop::new(store.clone());
    let registry = PaymentRegistry::new();
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store.clone());
    let outbox = MemoryOutbox::new();
    let manager = ResidentManager::new(
        PaymentReconciler {
            shop: &shop,
            registry: &registry,
            order_total_channels: &[],
            bank: &bank,
            mail: &mail,
            outbox: &outbox,
        },
        &floors,
        &[],
        &bus,
        SweepPolicy {
            interval: Duration::from_secs(3),
            ..Default::default()
        },
        ResidentLimits {
            stale_after: Duration::from_secs(5),
            failures: 1,
        },
    )?;
    let monitor = manager.monitor();
    let stop = CancellationToken::new();
    let service = manager.run(stop.clone(), |_, _| {});
    tokio::pin!(service);
    tokio::select! {
        result=&mut service=>panic!("unexpected exit {result:?}"),
        ()=tokio::time::sleep(Duration::from_millis(10))=>{}
    }
    assert!(monitor.ready());
    tokio::time::advance(Duration::from_secs(6)).await;
    assert!(monitor.ready());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(!monitor.ready());
    assert!(
        monitor
            .alerts()
            .contains(&ResidentAlert::Stale(ResidentTask::Delivery))
    );
    let publisher = Lost::default();
    let token = CancellationToken::new();
    let alerts = monitor.run_alerts(
        &store,
        &publisher,
        "scope",
        Duration::from_secs(1),
        token.clone(),
    );
    tokio::pin!(alerts);
    tokio::select! {
        result=&mut alerts=>panic!("unexpected exit {result:?}"),
        ()=tokio::time::sleep(Duration::from_millis(2500))=>{}
    }
    token.cancel();
    alerts.await?;
    let mut metrics = String::new();
    monitor.append_metrics(&mut metrics);
    assert!(metrics.contains("liltwire_resident_publish_errors_total 1"));
    assert_eq!(publisher.0.lock().unwrap().len(), 2);
    stop.cancel();
    service.await?;
    assert_eq!(monitor.alerts(), [ResidentAlert::Stopped]);
    Ok(())
}

#[cfg(feature = "statements")]
#[tokio::test]
async fn statement_replays_keep_only_unresolved_comparisons() -> io::Result<()> {
    use liltwire_app::commerce::statement::{StatementReport, Totals};
    let store = Store::memory();
    let floors = AccountFloors::new(store.clone());
    let bus = MemoryBus::new(2)?;
    let shop = Shop::new(store.clone());
    let registry = PaymentRegistry::new();
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store.clone());
    let outbox = MemoryOutbox::new();
    let manager = ResidentManager::new(
        PaymentReconciler {
            shop: &shop,
            registry: &registry,
            order_total_channels: &[],
            bank: &bank,
            mail: &mail,
            outbox: &outbox,
        },
        &floors,
        &[],
        &bus,
        Default::default(),
        Default::default(),
    )?;
    let monitor = manager.monitor();
    use liltwire_app::commerce::statement::{Difference, Issue};
    let mut report = StatementReport {
        channel: "alipay",
        day: "2026-12-01".parse().unwrap(),
        digest: [1; 32],
        comparison: [2; 32],
        totals: Totals::default(),
        matched: 0,
        issues: vec![Issue {
            order: Some(96345678),
            row: None,
            reason: Difference::MissingFromStatement,
        }],
    };
    monitor.record_statement(&report)?;
    monitor.record_statement(&report)?;
    let mut text = String::new();
    monitor.append_metrics(&mut text);
    assert!(text.contains("liltwire_resident_statement_differences 1"));
    assert!(!text.contains("96345678"));
    report.issues.clear();
    report.comparison = [3; 32];
    monitor.record_statement(&report)?;
    assert_eq!(monitor.alerts(), [ResidentAlert::Statement]);
    report.comparison = [2; 32];
    monitor.record_statement(&report)?;
    assert!(monitor.alerts().is_empty());
    Ok(())
}
