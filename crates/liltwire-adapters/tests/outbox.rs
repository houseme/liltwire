use liltwire_adapters::outbox::{
    Delivery, DispatcherConfig, IdempotencyStore, MemoryOutbox, OutboxDispatcher, OutboxEvent,
    OutboxStore,
};
use std::{
    io::{self, ErrorKind},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const TTL: Duration = Duration::from_secs(3);

fn event() -> OutboxEvent {
    OutboxEvent::new("player.created", vec![255, 0]).unwrap()
}

async fn lifecycle(queue: &dyn OutboxStore, receipts: &dyn IdempotencyStore) -> io::Result<()> {
    let first = event();
    queue.append(first.clone()).await?;
    assert_eq!(
        queue.append(first.clone()).await.unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    let (a, b) = tokio::join!(queue.claim("a", TTL), queue.claim("b", TTL));
    let mut leases = a?.into_iter().chain(b?).collect::<Vec<_>>();
    assert_eq!(leases.len(), 1);
    let lease = leases.pop().unwrap();
    assert_eq!(lease.event, first);
    assert_eq!(lease.attempt, 1);
    let mut wrong = lease.clone();
    wrong.worker.push('x');
    assert!(!queue.renew(&wrong, TTL).await?);
    assert!(!queue.ack(&wrong).await?);
    assert!(queue.renew(&lease, TTL).await?);
    assert!(queue.retry(&lease, Duration::ZERO).await?);
    assert!(!queue.ack(&lease).await?);
    let new = queue.claim(&lease.worker, TTL).await?.unwrap();
    assert_eq!(new.attempt, 2);
    assert_ne!(new.token, lease.token);
    assert!(!queue.dead_letter(&lease).await?);
    assert!(queue.dead_letter(&new).await?);
    assert!(queue.claim("worker", TTL).await?.is_none());
    assert_eq!(queue.dead_letters(1).await?, std::slice::from_ref(&first));
    assert_eq!(queue.stats().await?.dead, 1);
    assert!(queue.replay(first.id).await?);
    assert!(!queue.replay(first.id).await?);
    assert!(queue.dead_letters(1).await?.is_empty());
    let replayed = queue.claim("worker", TTL).await?.unwrap();
    assert_eq!(replayed.event, first);
    assert_eq!(replayed.attempt, 1);
    assert_eq!(queue.stats().await?.pending, 1);
    assert!(!receipts.contains(first.id).await?);
    let (a, b) = tokio::join!(
        receipts.record(first.id, TTL),
        receipts.record(first.id, TTL)
    );
    assert_ne!(a?, b?);
    assert!(receipts.contains(first.id).await?);
    assert!(!receipts.record(first.id, TTL).await?);
    assert!(queue.ack(&replayed).await?);
    assert!(!queue.ack(&replayed).await?);
    assert_eq!(queue.stats().await?.pending, 0);
    Ok(())
}

#[tokio::test]
async fn memory_lifecycle() -> io::Result<()> {
    let queue = MemoryOutbox::new();
    lifecycle(&queue, &queue).await
}

#[tokio::test(start_paused = true)]
async fn expiry_fences_even_the_same_worker() -> io::Result<()> {
    let queue = MemoryOutbox::new();
    queue.append(event()).await?;
    let old = queue.claim("worker", TTL).await?.unwrap();
    queue.record(old.event.id, TTL).await?;
    tokio::time::advance(TTL).await;
    assert!(!queue.contains(old.event.id).await?);
    assert!(!queue.renew(&old, TTL).await?);
    assert!(!queue.ack(&old).await?);
    let current = queue.claim("worker", TTL).await?.unwrap();
    assert!(!queue.retry(&old, Duration::ZERO).await?);
    assert!(queue.retry(&current, TTL).await?);
    assert!(queue.claim("worker", TTL).await?.is_none());
    tokio::time::advance(TTL + TTL).await;
    assert_eq!(queue.stats().await?.oldest_lag, TTL);
    assert_eq!(queue.claim("worker", TTL).await?.unwrap().attempt, 3);
    Ok(())
}

#[tokio::test]
async fn invalid_input_does_not_mutate_the_queue() -> io::Result<()> {
    assert!(OutboxEvent::new(" ", vec![]).is_err());
    assert!(OutboxEvent::new("x", vec![0; 256 * 1024 + 1]).is_err());
    let queue = MemoryOutbox::with_capacity(1)?;
    let mut invalid = event();
    invalid.topic.clear();
    assert!(queue.append(invalid).await.is_err());
    queue.append(event()).await?;
    assert_eq!(
        queue.append(event()).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert!(queue.claim("", TTL).await.is_err());
    assert!(queue.claim("worker", Duration::ZERO).await.is_err());
    assert!(queue.claim("worker", Duration::MAX).await.is_err());
    assert!(queue.dead_letters(0).await.is_err());
    assert_eq!(queue.claim("worker", TTL).await?.unwrap().attempt, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn dispatcher_renews_retries_and_drains_before_exit() -> io::Result<()> {
    let queue = Arc::new(MemoryOutbox::new());
    queue.append(event()).await?;
    let stop = CancellationToken::new();
    let dispatcher = OutboxDispatcher::new(
        queue.clone(),
        "worker",
        DispatcherConfig {
            lease_ttl: TTL,
            max_attempts: 2,
            ..Default::default()
        },
    )?;
    dispatcher
        .run(stop.clone(), |lease| {
            let stop = &stop;
            let queue = &queue;
            async move {
                tokio::time::sleep(TTL + TTL).await;
                assert!(queue.claim("peer", TTL).await.unwrap().is_none());
                if lease.attempt == 2 {
                    stop.cancel();
                }
                Delivery::Retry
            }
        })
        .await?;
    assert_eq!(queue.dead_letters(1).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn cancellation_stops_claims_and_lost_leases_stop_the_dispatcher() -> io::Result<()> {
    let queue = Arc::new(MemoryOutbox::new());
    queue.append(event()).await?;
    let stop = CancellationToken::new();
    let dispatcher = OutboxDispatcher::new(queue.clone(), "worker", DispatcherConfig::default())?;
    stop.cancel();
    dispatcher
        .run(stop, async |_| panic!("cancelled worker claimed an event"))
        .await?;
    let peer = queue.clone();
    let failed = tokio::spawn(async move {
        dispatcher
            .run(CancellationToken::new(), |lease| {
                let peer = &peer;
                async move {
                    assert_eq!(lease.attempt, 1);
                    assert!(peer.retry(&lease, Duration::ZERO).await.unwrap());
                    Delivery::Ack
                }
            })
            .await
    })
    .await
    .unwrap();
    assert_eq!(failed.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(queue.claim("peer", TTL).await?.unwrap().attempt, 2);
    Ok(())
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable LILTWIRE_TEST_REDIS database"]
async fn redis_lifecycle() -> io::Result<()> {
    use liltwire_adapters::{outbox::RedisOutbox, redis::RedisBackend};
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("set LILTWIRE_TEST_REDIS");
    let namespace = format!("tests-{}", uuid::Uuid::new_v4());
    let queue = RedisOutbox::with_capacity(RedisBackend::connect(&url, &namespace).await?, 1)?;
    queue.append(event()).await?;
    assert_eq!(
        queue.append(event()).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    let old = queue
        .claim("worker", Duration::from_millis(2))
        .await?
        .unwrap();
    let replacement = tokio::time::timeout(TTL, async {
        loop {
            if let Some(next) = queue.claim("worker", TTL).await? {
                return Ok::<_, io::Error>(next);
            }
        }
    })
    .await??;
    assert!(!queue.ack(&old).await?);
    assert!(queue.ack(&replacement).await?);
    lifecycle(&queue, &queue).await
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable comma-separated LILTWIRE_TEST_REDIS_CLUSTER"]
async fn cluster_lifecycle() -> io::Result<()> {
    use liltwire_adapters::{outbox::RedisOutbox, redis::RedisBackend};
    let nodes =
        std::env::var("LILTWIRE_TEST_REDIS_CLUSTER").expect("set LILTWIRE_TEST_REDIS_CLUSTER");
    let prefix = format!("test:{{{}}}:outbox", uuid::Uuid::new_v4());
    let queue = RedisOutbox::new(RedisBackend::connect_cluster(nodes.split(','), &prefix).await?);
    lifecycle(&queue, &queue).await
}

#[tokio::test(start_paused = true)]
async fn a_stuck_handler_times_out_across_renewals_and_reaches_dead_letters() -> io::Result<()> {
    let queue = Arc::new(MemoryOutbox::new());
    let original = event();
    queue.append(original.clone()).await?;
    let stop = CancellationToken::new();
    let worker = OutboxDispatcher::new(
        queue.clone(),
        "orders",
        DispatcherConfig {
            lease_ttl: TTL,
            max_attempts: 2,
            retry_delay: Duration::ZERO,
            ..Default::default()
        },
    )?
    .with_handler_timeout(TTL * 2)?;
    let run = worker.run(stop.clone(), |lease| {
        assert_eq!(lease.event.id, original.id);
        if lease.attempt == 2 {
            stop.cancel();
        }
        std::future::pending()
    });
    tokio::time::timeout(TTL * 5, run).await??;
    assert_eq!(worker.handler_timeouts(), 2);
    assert_eq!(queue.dead_letters(1).await?, [original]);
    assert_eq!(queue.stats().await?.pending, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn dispatcher_deadlines_preserve_success_and_reject_invalid_budgets() -> io::Result<()> {
    let queue = Arc::new(MemoryOutbox::new());
    let new = || OutboxDispatcher::new(queue.clone(), "orders", DispatcherConfig::default());
    for duration in [Duration::ZERO, Duration::MAX] {
        assert!(new()?.with_handler_timeout(duration).is_err());
    }
    queue.append(event()).await?;
    let stop = CancellationToken::new();
    let worker = new()?.with_handler_timeout(TTL)?;
    worker
        .run(stop.clone(), |_| {
            stop.cancel();
            std::future::ready(Delivery::Ack)
        })
        .await?;
    assert_eq!(worker.handler_timeouts(), 0);
    assert_eq!(queue.stats().await?.pending, 0);
    Ok(())
}

// Exercise the real dispatcher against a loopback HTTP receiver. The receiver
// applies one effect but loses the first successful response.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn webhook_recovers_throttling_outage_and_lost_ack() -> io::Result<()> {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        time::{sleep, timeout},
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let queue = Arc::new(MemoryOutbox::new());
    let event = event();
    let id = event.id;
    queue.append(event).await?;
    let worker = OutboxDispatcher::new(
        queue.clone(),
        "webhook",
        DispatcherConfig {
            retry_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(5),
            max_attempts: 8,
            ..Default::default()
        },
    )?
    .with_handler_timeout(Duration::from_secs(2))?;
    let stop = CancellationToken::new();
    let receiver = async {
        let mut applied = std::collections::HashSet::new();
        for status in [429, 500, 502, 503, 0, 204] {
            let (socket, _) = listener.accept().await?;
            let mut reader = BufReader::new(socket);
            let mut first = String::new();
            reader.read_line(&mut first).await?;
            assert_eq!(first, format!("POST /{id} HTTP/1.1\r\n"));
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await? == 0 {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                if line == "\r\n" {
                    break;
                }
            }
            if status == 0 || status == 204 {
                applied.insert(first);
            }
            if status == 0 {
                continue;
            }
            reader
                .get_mut()
                .write_all(
                    format!(
                        "HTTP/1.1 {status} Result\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await?;
        }
        assert_eq!(applied.len(), 1);
        while queue.stats().await?.pending != 0 {
            sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(queue.stats().await?.dead, 0);
        stop.cancel();
        io::Result::Ok(())
    };
    let http = reqwest::Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .build()
        .map_err(io::Error::other)?;
    let dispatch = worker.run(stop.clone(), |lease| {
        let request = http.post(format!("{endpoint}/{}", lease.event.id));
        async move {
            match request.send().await {
                Ok(reply) if reply.status().is_success() => Delivery::Ack,
                Ok(reply) if reply.status().is_client_error() && reply.status().as_u16() != 429 => {
                    Delivery::DeadLetter
                }
                _ => Delivery::Retry,
            }
        }
    });
    timeout(Duration::from_secs(10), async {
        tokio::try_join!(receiver, dispatch)
    })
    .await??;
    Ok(())
}
