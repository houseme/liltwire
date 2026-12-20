//! Closed-loop local World load. Each client alternates profile reads,
//! leaderboard queries and mail claims. No external endpoint is contacted.
use liltwire_app::{
    business::{ClaimMail, GetProfile, Scores, Services},
    economy::Bank,
    leaderboard::{Leaderboard, ScoreEntry, Season},
    mailbox::{Attachment, Mail, Mailbox},
    prelude::*,
    profile::{Profile, ProfileStore},
};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

fn options(args: &[String]) -> io::Result<(usize, usize)> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "service_load [clients rounds], clients 1..256, rounds >= 2, total requests <= 1,000,000",
        )
    };
    let (clients, rounds) = match args {
        [] => (16, 200),
        [c, r] => (
            c.parse::<usize>().map_err(|_| invalid())?,
            r.parse::<usize>().map_err(|_| invalid())?,
        ),
        _ => return Err(invalid()),
    };
    if !(1..=256).contains(&clients) || rounds < 2 || rounds > 1_000_000 / (clients * 3) {
        return Err(invalid());
    }
    Ok((clients, rounds))
}

async fn run(clients: usize, rounds: usize) -> io::Result<()> {
    let services = Arc::new(Services {
        profiles: ProfileStore::memory(),
        leaderboard: Leaderboard::memory(),
        mailbox: Mailbox::memory(),
        economy: Arc::new(Bank::memory()),
    });
    services
        .leaderboard
        .publish(Season {
            id: 1,
            revision: 1,
            start: 1,
            end: 100,
            currency: 1,
            rewards: vec![1],
        })
        .await?;
    services
        .mailbox
        .put_attachment(
            1,
            Attachment {
                currency: 1,
                amount: 7,
            },
        )
        .await?;
    let world = World::ticketed(1, TicketPolicy::default())
        .mount(services.clone())?
        .build(clients, Duration::from_secs(10))?;
    let ready = Arc::new(Barrier::new(clients + 1));
    let mut jobs = JoinSet::new();
    for user in 1..=clients as u64 {
        let player = (1, 1, user);
        assert!(
            services
                .profiles
                .put_compare_and_swap(None, &Profile::new(player, user, 1)?)
                .await?
        );
        assert!(
            services
                .leaderboard
                .submit_score(
                    1,
                    ScoreEntry {
                        player,
                        score: user as i64,
                        achieved_at: 2,
                        revision: 1
                    }
                )
                .await?
        );
        assert!(
            services
                .mailbox
                .send_mail(
                    Mail {
                        id: 1,
                        player,
                        title: "Welcome".into(),
                        body: String::new(),
                        attachment: Some(1),
                        created_at: 1,
                        expires_at: u64::MAX
                    },
                    2
                )
                .await?
        );
        let ticket = world.issue_login(
            Identity {
                region_id: 1,
                realm_id: 1,
                user_id: user,
                account_id: user,
                generation: 1,
            },
            0,
        )?;
        let mut client = world.local_client(ticket.as_bytes()).await?;
        // Warm up dispatch before timing. The first real claim stays in the sample.
        assert_eq!(client.call::<GetProfile>(()).await?.player, user);
        let gate = ready.clone();
        jobs.spawn(async move {
            let mut times = Vec::with_capacity(rounds * 3);
            let mut receipt = None;
            gate.wait().await;
            for _ in 0..rounds {
                let start = Instant::now();
                let profile = client.call::<GetProfile>(()).await?;
                times.push(start.elapsed());
                assert_eq!(profile.player, user);
                let start = Instant::now();
                let scores = client.call::<Scores>((1, 0, 10)).await?;
                times.push(start.elapsed());
                assert_eq!(scores[0].player, (1, 1, clients as u64));
                let start = Instant::now();
                let id = client.call::<ClaimMail>(1).await?;
                times.push(start.elapsed());
                assert_eq!(*receipt.get_or_insert(id), id);
            }
            let finished = Instant::now();
            client.logout().await?;
            io::Result::Ok((times, finished))
        });
    }
    let mut samples = Vec::with_capacity(clients * rounds * 3);
    let start = Instant::now();
    ready.wait().await;
    let mut end = start;
    while let Some(task) = jobs.join_next().await {
        let (times, finished) = task??;
        end = end.max(finished);
        samples.extend(times);
    }
    world.stop().await?;
    for id in 1..=clients as u64 {
        assert_eq!(services.economy.balance((1, 1, id), 1).await?, 7);
    }
    samples.sort_unstable();
    let n = samples.len();
    assert_eq!(n, clients * rounds * 3);
    let percentile = |p: usize| samples[(n * p).div_ceil(100) - 1];
    println!(
        "clients={clients} requests={n} requests_per_second={:.0} p50={:?} p95={:?} p99={:?} grants={clients}",
        n as f64 / (end - start).as_secs_f64(),
        percentile(50),
        percentile(95),
        percentile(99)
    );
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> io::Result<()> {
    let (clients, rounds) = options(&std::env::args().skip(1).collect::<Vec<_>>())?;
    tokio::time::timeout(Duration::from_secs(120), run(clients, rounds)).await?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn load_limits() {
        for (clients, rounds) in [(0, 2), (257, 2), (1, 1), (1, usize::MAX), (256, 1303)] {
            assert!(options(&[clients.to_string(), rounds.to_string()]).is_err());
        }
    }
    #[tokio::test]
    async fn replay_is_scoped_per_client() -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(10), run(4, 3)).await?
    }
}
