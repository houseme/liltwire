//! Local TCP load check. Usage: gateway_load [clients] [requests_per_phase] [timeout_ms].
//! This example never connects to a supplied address or production gateway.
#[allow(dead_code)]
mod counter_backend;

use bytes::Bytes;
use liltwire::{Admission, Policy, Tcp, TcpConfig, TcpSession};
use liltwire_gateway::{Backend, Config, Gateway};
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

const LOCAL: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

#[derive(Clone, Copy)]
struct Load {
    clients: usize,
    rounds: usize,
    deadline: Duration,
}

impl Load {
    fn parse(args: impl Iterator<Item = String>) -> io::Result<Self> {
        let invalid = || {
            io::Error::new(
                ErrorKind::InvalidInput,
                "gateway_load [clients 1..512] [requests_per_phase 1..100000] [timeout_ms 1..60000], clients * requests_per_phase <= 1000000",
            )
        };
        let mut values = [32, 300, 3000];
        for (i, arg) in args.enumerate() {
            *values.get_mut(i).ok_or_else(invalid)? =
                arg.parse::<usize>().map_err(|_| invalid())?;
        }
        let [clients, rounds, millis] = values;
        if !(1..=512).contains(&clients)
            || !(1..=100_000).contains(&rounds)
            || !(1..=60_000).contains(&millis)
            || clients * rounds > 1_000_000
        {
            return Err(invalid());
        }
        Ok(Self {
            clients,
            rounds,
            deadline: Duration::from_millis(millis as u64),
        })
    }
}

async fn next(client: &mut TcpSession, expected: usize, deadline: Duration) -> io::Result<()> {
    if client.try_send(Bytes::from_static(b"next"), Policy::Required)? != Admission::Queued {
        return Err(ErrorKind::WouldBlock.into());
    }
    let reply = timeout(deadline, client.recv())
        .await??
        .ok_or(ErrorKind::UnexpectedEof)?;
    if reply.as_ref() != (expected as u64).to_le_bytes() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("expected counter {expected}, got {reply:?}"),
        ));
    }
    Ok(())
}

fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p).div_ceil(100).saturating_sub(1))
        .copied()
        .unwrap_or_default()
}

// Keep each socket alive through all three phases, including after a fast worker
// has finished its own batch. A slow transfer must not reduce the migration set.
async fn batch(load: Load, clients: &mut Vec<TcpSession>, phase: usize) -> io::Result<()> {
    let start = Instant::now();
    let mut workers = JoinSet::new();
    for (id, mut client) in clients.drain(..).enumerate() {
        workers.spawn(async move {
            let mut samples = Vec::with_capacity(load.rounds);
            for n in 0..load.rounds {
                let expected = 2 + phase * load.rounds + n;
                let sent = Instant::now();
                if let Err(error) = next(&mut client, expected, load.deadline).await {
                    eprintln!("worker={id} expected={expected} error={error}");
                    return (client, samples, Some(error.kind()));
                }
                samples.push(sent.elapsed().as_nanos() as u64);
            }
            (client, samples, None)
        });
    }
    let mut samples = Vec::with_capacity(load.clients * load.rounds);
    let mut errors = 0;
    let mut timeouts = 0;
    while let Some(result) = workers.join_next().await {
        let (client, times, failure) = result.map_err(io::Error::other)?;
        clients.push(client);
        samples.extend(times);
        errors += usize::from(failure.is_some());
        timeouts += usize::from(failure == Some(ErrorKind::TimedOut));
    }
    let elapsed = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let label = ["before", "switch", "after"][phase];
    println!(
        "phase={label} verified={} errors={errors} timeouts={timeouts} unattempted={} elapsed_s={elapsed:.6} rps={:.1} p50_us={:.3} p95_us={:.3} p99_us={:.3} max_us={:.3}",
        samples.len(),
        load.clients * load.rounds - samples.len() - errors,
        samples.len() as f64 / elapsed,
        percentile(&samples, 50) as f64 / 1000.0,
        percentile(&samples, 95) as f64 / 1000.0,
        percentile(&samples, 99) as f64 / 1000.0,
        percentile(&samples, 100) as f64 / 1000.0
    );
    if errors > 0 {
        return Err(io::Error::other("client failure, refusing to continue"));
    }
    Ok(())
}

#[tokio::main(worker_threads = 4)]
async fn main() -> io::Result<()> {
    let load = Load::parse(std::env::args().skip(1))?;
    run(load).await
}

async fn run(load: Load) -> io::Result<()> {
    println!(
        "clients={} requests_per_phase={} timeout_ms={}",
        load.clients,
        load.rounds,
        load.deadline.as_millis()
    );
    let mut servers = JoinSet::new();
    let mut backends = std::collections::BTreeMap::new();
    for name in ["blue", "green"] {
        let listener = TcpListener::bind(LOCAL).await?;
        backends.insert(
            name.into(),
            Backend {
                addr: listener.local_addr()?,
                capacity: load.clients,
            },
        );
        servers.spawn(counter_backend::run(listener));
    }
    let gateway = Gateway::new(Config {
        service: "load".into(),
        revision: 1,
        target: "blue".into(),
        backends,
        window_ms: 30_000,
        max_pause_ms: 2_000,
        parallelism: 32,
    })?;
    let listener = Tcp::bind(LOCAL, TcpConfig::plain()).await?;
    let addr = listener.local_addr()?;
    let mut sessions = JoinSet::new();
    let mut clients = Vec::with_capacity(load.clients);
    let config = TcpConfig::plain();
    for _ in 0..load.clients {
        let (mut client, front) = timeout(load.deadline, async {
            tokio::try_join!(Tcp::connect(addr, config.clone()), listener.accept())
        })
        .await??;
        let gw = gateway.clone();
        sessions.spawn(async move { gw.serve_session(front).await });
        next(&mut client, 1, load.deadline).await?;
        clients.push(client);
    }
    drop(listener);
    batch(load, &mut clients, 0).await?;
    let switch = async {
        let start = Instant::now();
        let before = gateway.stats().client_messages;
        let migrated = gateway.drain("blue", "green").await?;
        let elapsed = start.elapsed();
        let stats = gateway.stats();
        println!(
            "migrated={migrated} drain_ms={:.3} forwarded_during_drain={}",
            elapsed.as_secs_f64() * 1000.0,
            stats.client_messages - before
        );
        if migrated != load.clients
            || stats.active_sessions != load.clients
            || stats.uncertain_backends != 0
            || stats.moving_sessions != 0
            || gateway
                .sessions()
                .iter()
                .any(|s| s.backend != "green" || s.epoch != 2)
        {
            return Err(io::Error::other("unexpected assignment after migration"));
        }
        Ok(())
    };
    let (traffic, migration) = tokio::join!(biased; batch(load, &mut clients, 1), switch);
    traffic?;
    migration?;
    batch(load, &mut clients, 2).await?;
    drop(clients);
    timeout(load.deadline, async {
        while let Some(result) = sessions.join_next().await {
            result.map_err(io::Error::other)??;
        }
        io::Result::Ok(())
    })
    .await??;
    let expected = (load.clients * (1 + 3 * load.rounds)) as u64;
    let stats = gateway.stats();
    if stats.active_sessions != 0
        || stats.admitted_sessions != load.clients as u64
        || stats.rejected_sessions != 0
        || stats.rate_limited_sessions != 0
        || stats.client_messages != expected
        || stats.server_messages != expected
        || stats.client_bytes != expected * 4
        || stats.server_bytes != expected * 8
    {
        return Err(io::Error::other(format!(
            "unexpected final metrics {stats:?}"
        )));
    }
    servers.shutdown().await;
    println!("result=ok active_sessions=0 verified_including_warmup={expected}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn two_clients_across_migration() {
        let load = Load {
            clients: 2,
            rounds: 5,
            deadline: Duration::from_secs(3),
        };
        timeout(Duration::from_secs(10), run(load))
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn nearest_rank_and_safe_limits() {
        assert_eq!(percentile(&[], 99), 0);
        assert_eq!(percentile(&[1, 2, 3, 4], 50), 2);
        assert_eq!(percentile(&[1, 2, 3, 4], 99), 4);
        for args in ["0", "513", "1 0", "100 100000", "32 15 0", "1 1 1 1", "bad"] {
            assert!(Load::parse(args.split_whitespace().map(str::to_owned)).is_err());
        }
        assert!(Load::parse(std::iter::empty()).is_ok());
    }
}
