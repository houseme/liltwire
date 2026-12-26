//! Private-lab World and paced clients. Use only synthetic identities in an
//! isolated test network. Never expose this credential verifier to players.
use liltwire_app::{
    network::{Tcp, TcpConfig},
    prelude::*,
};
use std::{
    io::{self, ErrorKind::InvalidInput},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, timeout},
};

struct Echo;
impl Route for Echo {
    const ID: u16 = 1;
    const NAME: &'static str = "simulation.echo";
    type Request = u64;
    type Response = (u64, u64);
}
impl Module for Echo {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Self, _, _>(|ctx, n| async move { Ok((ctx.player, n)) })
    }
}

fn address(s: &str) -> io::Result<SocketAddr> {
    let a = s.parse::<SocketAddr>().map_err(|_| InvalidInput)?;
    if !a.ip().is_loopback() && !matches!(a.ip(),std::net::IpAddr::V4(ip) if ip.is_private()) {
        return Err(InvalidInput.into());
    }
    Ok(a)
}

async fn serve(listener: liltwire_app::network::tcp::TcpListener) -> io::Result<()> {
    let world = World::builder(1, |bytes| {
        let player = u64::from_le_bytes(bytes.try_into().map_err(|_| InvalidInput)?);
        if !(1..=5000).contains(&player) {
            return Err(InvalidInput.into());
        }
        Ok(VerifiedPlayer {
            player,
            last_sequence: 0,
        })
    })
    .mount(Echo)?
    .build(5000, Duration::from_secs(30))?;
    world.start().await?;
    println!("ready={}", listener.local_addr()?);
    let mut jobs = JoinSet::new();
    loop {
        tokio::select! {
            Some(done)=jobs.join_next()=>{done.map_err(io::Error::other)?;}
            result=listener.accept(),if jobs.len()<5100=>{
                let stream=result?;
                let w=world.clone();
                jobs.spawn(async move {let _=w.serve(stream).await;});
            }
        }
    }
}

async fn load(addr: SocketAddr, players: usize, seconds: u64) -> io::Result<()> {
    if !(1..=5000).contains(&players) || !(1..=259200).contains(&seconds) {
        return Err(InvalidInput.into());
    }
    let dial = || async {
        timeout(
            Duration::from_secs(5),
            Tcp::connect(addr, TcpConfig::plain()),
        )
        .await?
    };
    let mut clients = Vec::with_capacity(players);
    for player in 1..=players as u64 {
        clients.push(Client::login(dial().await?, &player.to_le_bytes()).await?);
    }
    // Fixed memory regardless of run length. Each bucket is the upper bound in 100 us units.
    let histogram: Arc<[AtomicU64]> = (0..=100_000).map(|_| AtomicU64::new(0)).collect();
    let mut jobs = JoinSet::new();
    let start = Instant::now();
    let duration = Duration::from_secs(seconds);
    for mut client in clients {
        let hist = histogram.clone();
        jobs.spawn(async move {
            let mut resumed = false;
            let mut n = 0;
            while start.elapsed() < duration {
                if !resumed && start.elapsed() >= duration / 2 {
                    let ticket = client.disconnect();
                    sleep(Duration::from_millis(50)).await;
                    client = Client::resume(
                        timeout(
                            Duration::from_secs(5),
                            Tcp::connect(addr, TcpConfig::plain()),
                        )
                        .await??,
                        ticket,
                    )
                    .await?;
                    resumed = true;
                }
                n += 1;
                let before = Instant::now();
                let reply = client.call::<Echo>(n).await?;
                if reply != (client.player(), n) || client.sequence() != n {
                    return Err(io::Error::other("reply or sequence mismatch"));
                }
                let bucket = before.elapsed().as_micros().div_ceil(100) as usize;
                hist.get(bucket)
                    .ok_or(io::ErrorKind::TimedOut)?
                    .fetch_add(1, Relaxed);
                sleep(Duration::from_millis(100)).await;
            }
            client.logout().await?;
            if !resumed || n < 2 {
                return Err(io::Error::other("incomplete player cycle"));
            }
            Ok(())
        });
    }
    while let Some(job) = jobs.join_next().await {
        job.map_err(io::Error::other)??;
    }
    let elapsed = start.elapsed().as_secs_f64();
    let count: u64 = histogram.iter().map(|v| v.load(Relaxed)).sum();
    let percentile = |permille: u64| {
        let target = (count * permille).div_ceil(1000);
        let mut sum = 0;
        histogram
            .iter()
            .position(|v| {
                sum += v.load(Relaxed);
                sum >= target
            })
            .unwrap()
            * 100
    };
    println!(
        "players={players} seconds={elapsed:.3} resumed={players} replies={count} failures=0 qps={:.2} p50_us={} p95_us={} p99_us={} p999_us={}",
        count as f64 / elapsed,
        percentile(500),
        percentile(950),
        percentile(990),
        percentile(999)
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, addr] if mode == "serve" => {
            serve(Tcp::bind(address(addr)?, TcpConfig::plain()).await?).await
        }
        [mode, addr, n, t] if mode == "load" => {
            load(
                address(addr)?,
                n.parse().map_err(|_| InvalidInput)?,
                t.parse().map_err(|_| InvalidInput)?,
            )
            .await
        }
        [mode, n, t] if mode == "local" => {
            let listener = Tcp::bind(address("127.0.0.1:0")?, TcpConfig::plain()).await?;
            let addr = listener.local_addr()?;
            tokio::select! {
                result=serve(listener)=>result,
                result=load(addr,n.parse().map_err(|_|InvalidInput)?,t.parse().map_err(|_|InvalidInput)?)=>result,
            }
        }
        #[cfg(feature = "postgres")]
        [mode, scope] if mode == "primary" || mode == "standby" => arbitration(mode, scope).await,
        _ => Err(io::Error::new(
            InvalidInput,
            "local PLAYERS SECONDS | serve ADDR | load ADDR PLAYERS SECONDS | primary SCOPE | standby SCOPE",
        )),
    }
}

// Run against one disposable primary. The first process intentionally stops
// renewing while its node connection remains alive. No database clock edits.
#[cfg(feature = "postgres")]
async fn arbitration(mode: &str, scope: &str) -> io::Result<()> {
    use liltwire_app::cluster::{Client as Node, Coordinator, Limits, OpenMode};
    let url = std::env::var("LILTWIRE_TEST_POSTGRES").map_err(|_| InvalidInput)?;
    let pool = sqlx::PgPool::connect(&url)
        .await
        .map_err(io::Error::other)?;
    let ttl = Duration::from_secs(6);
    let primary = mode == "primary";
    let directory = if primary {
        Coordinator::ensure_postgres_schema(&pool).await?;
        Coordinator::postgres(
            pool.clone(),
            scope,
            Limits::default(),
            OpenMode::Create,
            ttl,
        )
        .await?
    } else {
        timeout(
            Duration::from_secs(45),
            Coordinator::standby_postgres(
                pool.clone(),
                scope,
                Limits::default(),
                1,
                ttl,
                Duration::from_millis(100),
            ),
        )
        .await??
    };
    let listener = Tcp::bind(address("127.0.0.1:0")?, TcpConfig::plain()).await?;
    let link = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let socket = listener.accept().await?;
    let service = directory.clone();
    let id = if primary { 1 } else { 2 };
    let worker = tokio::spawn(async move { service.serve_as(socket, id).await });
    let mut node = Node::register(link, id, 2).await?;
    if primary {
        let owner = node.assign(9).await?;
        node.write_value(owner, 0, b"saved").await?;
        node.send(owner, 1, b"pending").await?;
        directory.renew_leadership().await?;
        println!("term=1 saved=1");
        timeout(Duration::from_secs(60), async {
            loop {
                let term: i64 =
                    sqlx::query_scalar("SELECT term FROM liltwire_authority WHERE name=$1")
                        .bind(scope)
                        .fetch_one(&pool)
                        .await
                        .map_err(io::Error::other)?;
                if term == 2 {
                    break;
                }
                sleep(Duration::from_millis(150)).await;
            }
            io::Result::Ok(())
        })
        .await??;
        assert!(node.write_value(owner, 1, b"late").await.is_err());
        assert!(directory.renew_leadership().await.is_err());
        println!("term=1 stale_write=rejected renewal=rejected");
    } else {
        assert_eq!(directory.leadership_term(), Some(2));
        let old = node.inspect(9).await?;
        let owner = node.recover(old).await?;
        assert!(owner.epoch > old.epoch);
        assert_eq!(node.read_value(owner).await?, (1, b"saved".to_vec()));
        let msg = node.poll(owner).await?.ok_or(io::ErrorKind::InvalidData)?;
        assert_eq!(msg.payload, b"pending");
        node.ack(owner, msg.receipt).await?;
        assert!(node.poll(owner).await?.is_none());
        assert_eq!(node.write_value(owner, 1, b"after").await?, 2);
        println!("term=2 recovered=1 ack=1 revision=2");
    }
    worker.abort();
    Ok(())
}
