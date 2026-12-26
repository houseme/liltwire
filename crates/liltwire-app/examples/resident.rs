//! Two-process drill for a disposable PostgreSQL database only.
//! The single fixture charge and local gateway are deliberately offline.
use liltwire_app::{
    adapters::messaging::{MemoryBus, SessionControlTransport},
    adapters::outbox::SqlOutbox,
    cluster::{Coordinator, Limits, OpenMode, TakeoverController, TakeoverPolicy},
    commerce::{PaymentReconciler, Product, Purchase, Shop},
    economy::SqlBank,
    infrastructure::AccountFloors,
    mailbox::Mailbox,
    maintenance::{CancellationToken, ResidentLimits, ResidentManager, ResidentTask, SweepPolicy},
    profile::Store,
    providers::{
        ProviderError, ProviderResult,
        payment::{
            Money, Payment, PaymentCapabilities, PaymentLookup, PaymentProvider, PaymentRegistry,
            PaymentStatus,
        },
    },
    storage::Database,
};
use sqlx::PgPool;
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
#[path = "support/directory.rs"]
mod directory;

const NAME: &str = "resident_example";
const ORDER: u64 = 91001;
const TTL: Duration = Duration::from_secs(3);

struct Fixture;
#[async_trait::async_trait]
impl PaymentProvider for Fixture {
    fn name(&self) -> &str {
        "fixture"
    }
    fn capabilities(&self) -> PaymentCapabilities {
        PaymentCapabilities {
            query: true,
            ..Default::default()
        }
    }
    async fn query(&self, lookup: PaymentLookup) -> ProviderResult<Payment> {
        if lookup != PaymentLookup::merchant(ORDER.to_string()) {
            return Err(ProviderError::Unsupported);
        }
        Ok(Payment {
            merchant_order_id: ORDER.to_string(),
            provider_order_id: Some("demo-receipt".into()),
            amount: Some(Money::new("USD", 10)?),
            status: PaymentStatus::Succeeded,
            payer_id: Some("demo".into()),
            paid_at: None,
        })
    }
}

async fn shutdown() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            _=term.recv()=>Ok(()),
            result=tokio::signal::ctrl_c()=>result,
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let floor = match args.as_slice() {
        [cmd] if cmd == "seed" => None,
        [cmd, rev] if cmd == "run" => Some(rev.parse::<u64>()?),
        _ => return Err("expected seed or run MIN_REVISION".into()),
    };
    let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
    let pool = PgPool::connect(&url).await?;
    let store = Store::database(Database::postgres(&url, NAME, Default::default()).await?);
    let floors = AccountFloors::new(store.clone());
    let shop = Shop::new(store.clone());
    let bank = SqlBank::postgres(pool.clone());
    let bus = MemoryBus::new(16)?;
    let Some(minimum) = floor else {
        Coordinator::ensure_postgres_schema(&pool).await?;
        bank.ensure_schema().await?;
        let dir =
            Coordinator::postgres(pool, NAME, Limits::default(), OpenMode::Create, TTL).await?;
        let (mut client, _nodes) = directory::link(dir.clone(), 1).await?;
        let owner = client.assign(1).await?;
        client.write_value(owner, 0, b"room-v1").await?;
        shop.publish(
            Product {
                sku: 1,
                revision: 1,
                price: Money::new("USD", 10)?,
                currency: 1,
                units: 10,
            },
            1,
        )
        .await?;
        shop.reserve(Purchase {
            order: ORDER,
            player: (1, 1, 91001),
            sku: 1,
            revision: 1,
            quantity: 1,
            provider: "fixture".into(),
            payer: Some("demo".into()),
            environment: None,
        })
        .await?;
        let pending = floors
            .revoke_and_notify(91001, 2, &[], &bus, &["demo"])
            .await?;
        assert_eq!(pending.gateway_failures.len(), 1);
        println!("minimum_revision={}", dir.stats()?.revision);
        return Ok(());
    };
    let mail = Mailbox::new(store.clone());
    let alerts =
        liltwire_app::eventbus::OutboxBus(std::sync::Arc::new(SqlOutbox::postgres(pool.clone())));
    let outbox = SqlOutbox::postgres(pool.clone());
    let registry = PaymentRegistry::new();
    registry.register(Fixture)?;
    let payments = PaymentReconciler {
        shop: &shop,
        registry: &registry,
        order_total_channels: &["fixture"],
        bank: &bank,
        mail: &mail,
        outbox: &outbox,
    };
    let controller = TakeoverController::new(
        pool,
        NAME,
        Limits::default(),
        minimum,
        TakeoverPolicy {
            ttl: TTL,
            poll: Duration::from_millis(250),
            ..Default::default()
        },
    )?;
    let mut state = controller.subscribe();
    let stop = CancellationToken::new();
    let policy = SweepPolicy {
        interval: Duration::from_secs(1),
        ..Default::default()
    };
    let manager = ResidentManager::new(
        payments,
        &floors,
        &[],
        &bus,
        policy,
        ResidentLimits::default(),
    )?;
    let monitor = manager.monitor();
    let service = manager.run_with_controller(
        controller,
        stop.clone(),
        |leader, owners, token| {
            let bus = &bus;
            async move {
                let (mut peer, mut nodes) = directory::link(leader, 1).await?;
                if owners.len() != 1 || owners[0].room != 1 {
                    return Err(ErrorKind::InvalidData.into());
                }
                let current = peer.recover(owners[0]).await?;
                if peer.read_value(current).await? != (1, b"room-v1".to_vec()) {
                    return Err(ErrorKind::InvalidData.into());
                }
                Ok(async move {
                    let heartbeat = async {
                        while !token.is_cancelled() {
                            peer.heartbeat().await?;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                        io::Result::Ok(())
                    };
                    let workers = async {
                        tokio::try_join!(
                            heartbeat,
                            bus.subscribe_control("demo", token.clone(), &|_| {
                                println!("revocation_received");
                                Ok(())
                            }),
                        )?;
                        io::Result::Ok(())
                    };
                    tokio::select! {
                        result=workers=>result,
                        _=nodes.join_next()=>Err(ErrorKind::NotConnected.into()),
                    }
                })
            }
        },
        |task, page| {
            if page.scan_error.is_some() || !page.failures.is_empty() {
                eprintln!("worker_error task={task:?}");
            }
            if task == ResidentTask::Audit && page.completed == 1 {
                println!("receipt_verified");
            }
            if task == ResidentTask::Revocations && page.completed > 0 {
                println!("revocation_confirmed");
            }
        },
    );
    let signal = shutdown();
    let publish = async {
        let Ok(producer) = std::env::var("LILTWIRE_DEMO_ALERT_PRODUCER") else {
            return std::future::pending::<io::Result<()>>().await;
        };
        monitor
            .run_alerts(
                &store,
                &alerts,
                &producer,
                Duration::from_secs(1),
                stop.clone(),
            )
            .await
    };
    tokio::pin!(service, signal, publish);
    loop {
        tokio::select! {
            result=&mut service=>return Ok(result?),
            result=&mut publish=>{stop.cancel();service.await?;return Ok(result?);},
            result=&mut signal=>{
                stop.cancel();
                service.await?;
                let mut metrics=String::new();
                monitor.append_metrics(&mut metrics);
                print!("{metrics}");
                return Ok(result?);
            },
            Ok(())=state.changed()=>println!("state={:?}",*state.borrow_and_update()),
        }
    }
}
