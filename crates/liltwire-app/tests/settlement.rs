//! The durable match result doubles as the publication intent. A restarted
//! host replays it before acknowledging the source. Each effect has a stable ID.
#![cfg(all(
    feature = "progression",
    feature = "leaderboard",
    feature = "scheduler"
))]
use liltwire_app::{
    economy::{Bank, Economy},
    eventbus::{Event, EventEnvelope, Subscription, Uuid},
    leaderboard::{Leaderboard, ScoreEntry, Season, SeasonState},
    profile::Store,
    progression::{Activity, Period, Progression, Rules, TaskDefinition},
    scheduler::{Engine, Job, JobOutcome, Policy, Scheduler, TaskDefinition as Schedule, TaskRun},
};
use std::{io, sync::Arc};

const PLAYER: (u32, u32, u64) = (1, 2, 3);
const KEY: &str = "results:12:1";

struct CloseSeason;
#[async_trait::async_trait]
impl Job for CloseSeason {
    async fn prepare(&self, run: &TaskRun) -> io::Result<Vec<u8>> {
        Ok(run.window_id.to_le_bytes().to_vec())
    }
}

async fn record(store: Store) -> io::Result<()> {
    let activity = Activity {
        player: PLAYER,
        metric: 1,
        amount: 3,
        revision: 1,
    };
    let event = EventEnvelope::new(Uuid::new_v4(), "match-12", 1, 45, &activity)?;
    let board = Leaderboard::new(store.clone());
    board
        .publish(Season {
            id: 1,
            revision: 1,
            start: 1,
            end: 60,
            currency: 1,
            rewards: vec![10],
        })
        .await?;
    assert!(store.compare_exchange(KEY, None, &event.encode()?).await?);
    let scheduler = Engine::new(store, Policy::default())?;
    scheduler
        .register_task(Schedule {
            id: "close".into(),
            cron: "* * * * *".into(),
            timezone: "UTC".into(),
            enabled: true,
            rule_version: 1,
        })
        .await
}

async fn process(store: Store) -> io::Result<()> {
    let bytes = store.get(KEY).await?.unwrap();
    let event = EventEnvelope::decode(&bytes)?;
    let activity = event.read::<Activity>()?;
    let rules = Rules {
        revision: 1,
        tasks: vec![TaskDefinition {
            id: 1,
            metric: 1,
            target: 3,
            period: Period::Lifetime,
            currency: 1,
            amount: 5,
        }],
    };
    let progress = Arc::new(Progression::new(store.clone(), rules)?);
    let sub = Subscription::new(
        "wins",
        Activity::TOPIC,
        Activity::VERSION,
        store.clone(),
        progress.clone(),
    )?;
    sub.dispatch(&event).await?;
    let bank = Bank::new(store.clone());
    let board = Leaderboard::new(store.clone());
    if board.season_state(1).await? == SeasonState::Open {
        board
            .submit_score(
                1,
                ScoreEntry {
                    player: activity.player,
                    score: activity.amount as i64,
                    achieved_at: 45,
                    revision: 1,
                },
            )
            .await?;
    }
    assert_eq!(board.rank_of(1, PLAYER).await?, Some(1));
    progress.claim_reward(PLAYER, 1, 45, &bank).await?;
    let engine = Engine::with_clock(store, Policy::default(), || 100)?;
    let run = engine
        .trigger("close", 60, &CloseSeason, Default::default())
        .await?;
    assert_eq!(
        run.outcome,
        JobOutcome::Succeeded(60i64.to_le_bytes().to_vec())
    );
    board.settle(1, run.window_id as u64, 100, &bank).await?;
    assert_eq!(bank.balance(PLAYER, 1).await?, 15);
    Ok(())
}

#[tokio::test]
async fn replay_result_and_window() -> io::Result<()> {
    let store = Store::memory();
    record(store.clone()).await?;
    process(store.clone()).await?;
    process(store).await
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn reopen_before_and_after_rewards() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let open = async || {
        liltwire_app::storage::Database::fjall(tmp.path(), "recovery", Default::default())
            .await
            .map(Store::database)
    };
    record(open().await?).await?;
    process(open().await?).await?;
    process(open().await?).await
}

macro_rules! live {
    ($backend:ident,$feature:literal,$var:literal) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        #[ignore = $var]
        async fn $backend() -> io::Result<()> {
            let url = std::env::var($var).expect("requires disposable test database");
            let ns = format!("match_{}", Uuid::new_v4().simple());
            let open = async || {
                liltwire_app::storage::Database::$backend(&url, &ns, Default::default())
                    .await
                    .map(Store::database)
            };
            record(open().await?).await?;
            process(open().await?).await?;
            process(open().await?).await
        }
    };
}
live!(postgres, "postgres", "LILTWIRE_TEST_POSTGRES");
live!(mysql, "mysql", "LILTWIRE_TEST_MYSQL");
live!(redis, "redis", "LILTWIRE_TEST_REDIS");

#[cfg(all(feature = "flags", feature = "matchmaking"))]
#[tokio::test]
async fn toggling_ranked_off_does_not_cancel_an_accepted_result() -> io::Result<()> {
    use liltwire_app::{
        ConfigCenter,
        config::Revision,
        flags::{FlagSet, FlagValue},
        matchmaking::{MatchRequest, Matchmaker, MemoryRatings, RatingPolicy},
    };
    let revision = |revision, enabled| {
        let mut values = FlagSet::default();
        values
            .flags
            .insert("ranked".into(), FlagValue::Enabled(enabled));
        Revision { revision, values }
    };
    let mut config = ConfigCenter::new(revision(1, true), FlagSet::validate)?;
    let reader = config.subscribe();
    let pinned = reader.current();
    let mut queue = Matchmaker::new(
        (1, 2),
        MemoryRatings::default(),
        RatingPolicy {
            revision: pinned.revision,
            positions: vec![1, 2],
            tiers: vec![0],
            initial_gap: 100,
            expand_per_second: 10,
            relax_seconds: 5,
            expire_seconds: 10,
        },
        1,
        2,
    )?;
    assert!(pinned.values.evaluate("ranked"));
    queue
        .enqueue(MatchRequest {
            mode: 1,
            members: vec![(PLAYER, 1), ((1, 2, 4), 2)],
        })
        .await?;
    let matched = queue.poll(1, 12)?.unwrap();
    assert!(matched.members.contains(&PLAYER));
    config.publish(revision(2, false))?;
    assert!(!reader.current().values.evaluate("ranked"));
    assert!(pinned.values.evaluate("ranked"));
    let store = Store::memory();
    record(store.clone()).await?;
    queue.close(matched.room)?;
    process(store.clone()).await?;
    process(store).await
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn partitioned_awards_resume_after_the_first_credit_and_reopen() -> io::Result<()> {
    use liltwire_app::leaderboard::League;
    let tmp = tempfile::tempdir()?;
    let open = async || {
        let db = liltwire_app::storage::Database::fjall(tmp.path(), "league", Default::default())
            .await?;
        let store = Store::database(db);
        let rules = Season {
            id: 20,
            revision: 1,
            start: 1,
            end: 10,
            currency: 7,
            rewards: vec![30, 10],
        };
        let league = League::open(store.clone(), rules, 2, 2, 5).await?;
        io::Result::Ok((league, Bank::new(store)))
    };
    let row = |id| ScoreEntry {
        player: (1, 1, id),
        score: id as i64,
        achieved_at: 8,
        revision: 1,
    };
    {
        let (league, bank) = open().await?;
        for id in 1..=4 {
            assert!(league.submit(row(id), 12).await?);
        }
        // Simulate the first reward already having reached the ledger.
        bank.credit(row(4).player, 7, 30, "league:20:6:0", "league")
            .await?;
        assert_eq!(bank.balance(row(3).player, 7).await?, 0);
    }
    let archive_dir = tempfile::tempdir()?;
    let archive_store = async || {
        liltwire_app::storage::Database::fjall(archive_dir.path(), "archive", Default::default())
            .await
            .map(Store::database)
    };
    for pass in 0..2 {
        let (league, bank) = open().await?;
        league.settle(6, 15, &bank).await?;
        assert!(league.settle(7, 16, &bank).await.is_err());
        assert_eq!(league.state().await?, SeasonState::Settled(6));
        assert_eq!(league.archive(0).await?, [row(4), row(2)]);
        assert_eq!(league.archive(1).await?, [row(3), row(1)]);
        let target = archive_store().await?;
        if pass == 0 {
            league.export_archive(&target, 4).await?;
        }
        let copy = liltwire_app::leaderboard::LeagueArchive::open(&target, 20, 4).await?;
        assert_eq!(copy.settlement(), 6);
        assert_eq!(copy.len(), 4);
        for id in 1..=4 {
            assert_eq!(copy.partition((id % 4) as u16).await?, [row(id)]);
        }
        for (id, balance) in [(4, 30), (3, 10), (2, 0), (1, 0)] {
            assert_eq!(bank.balance(row(id).player, 7).await?, balance);
        }
    }
    Ok(())
}
