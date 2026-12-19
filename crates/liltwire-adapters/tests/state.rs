use liltwire_adapters::SessionId;
use liltwire_adapters::state::{
    AccountVersionStore, MemoryAccountVersionStore, MemoryOtpStore, MemoryReplayStore,
    MutableAccountVersionStore, OTP_MAX_ATTEMPTS, OtpCreateResult, OtpRecord, OtpStore,
    ReplayStore,
};
use std::{
    io,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{sync::Barrier, task::JoinSet, time};

async fn versions(store: Arc<dyn MutableAccountVersionStore>, account: u64) -> io::Result<()> {
    let reader: &dyn AccountVersionStore = store.as_ref();
    assert_eq!(reader.minimum_generation(account).await?, 0);
    assert!(reader.minimum_generation(0).await.is_err());
    assert!(store.raise(0, 1).await.is_err());
    assert_eq!(store.raise(account, 200).await?, 200);
    assert_eq!(store.raise(account, 99).await?, 200);
    let mut tasks = JoinSet::new();
    for generation in [u64::MAX - 1, u64::MAX, 0, 1 << 63] {
        let store = store.clone();
        tasks.spawn(async move {
            let actual = store.raise(account, generation).await?;
            assert!(actual >= generation);
            io::Result::Ok(())
        });
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    assert_eq!(reader.minimum_generation(account).await?, u64::MAX);
    Ok(())
}

async fn replay(store: Arc<dyn ReplayStore>) -> io::Result<()> {
    let deadline = SystemTime::now() + Duration::from_secs(60);
    assert!(store.reserve("", deadline).await.is_err());
    assert!(
        store
            .reserve("x", deadline + Duration::from_hours(25))
            .await
            .is_err()
    );
    assert!(!store.reserve("x", SystemTime::UNIX_EPOCH).await?);
    let owner = SessionId::new_v4();
    let barrier = Arc::new(Barrier::new(8));
    let mut tasks = JoinSet::new();
    for _ in 0..8 {
        let store = store.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            store.reserve_for("x", deadline, owner).await
        });
    }
    let mut winners = 0;
    while let Some(result) = tasks.join_next().await {
        winners += usize::from(result??);
    }
    assert_eq!(winners, 1);
    assert!(!store.reserve("x", deadline).await?);
    store
        .release("x", deadline + Duration::from_micros(1), owner)
        .await?;
    store.release("x", SystemTime::UNIX_EPOCH, owner).await?;
    store.release("x", deadline, SessionId::new_v4()).await?;
    assert!(!store.reserve("x", deadline).await?);
    store.release("x", deadline, owner).await?;
    assert!(store.reserve("x", deadline).await?);
    // A delayed retry for the first attempt cannot release its successor.
    store.release("x", deadline, owner).await?;
    assert!(!store.reserve("x", deadline).await?);
    assert!(store.reserve("y", deadline).await?);
    Ok(())
}

fn challenge(subject: &str, purpose: &str) -> OtpRecord {
    OtpRecord {
        subject_key: subject.to_owned(),
        purpose: purpose.to_owned(),
        code_digest: [42; 32],
    }
}

async fn otp(store: Arc<dyn OtpStore>) -> io::Result<()> {
    let ttl = Duration::from_secs(60);
    assert!(
        store
            .create(challenge("", "login"), ttl, ttl)
            .await
            .is_err()
    );
    assert!(
        store
            .create(challenge("u", "login"), Duration::ZERO, ttl)
            .await
            .is_err()
    );
    assert!(store.verify("u", "", &[42; 32]).await.is_err());
    let mut tasks = JoinSet::new();
    for _ in 0..8 {
        let store = store.clone();
        tasks.spawn(async move { store.create(challenge("u:1", "login"), ttl, ttl).await });
    }
    let mut winners = 0;
    while let Some(result) = tasks.join_next().await {
        winners += usize::from(result?? == OtpCreateResult::Stored);
    }
    assert_eq!(winners, 1);
    assert!(!store.verify("u", "1:login", &[42; 32]).await?);
    assert!(!store.verify("u:1", "login", &[41; 32]).await?);
    let mut tasks = JoinSet::new();
    for _ in 0..8 {
        let store = store.clone();
        tasks.spawn(async move { store.verify("u:1", "login", &[42; 32]).await });
    }
    let mut successes = 0;
    while let Some(result) = tasks.join_next().await {
        successes += usize::from(result??);
    }
    assert_eq!(successes, 1);
    assert_eq!(
        store.create(challenge("u:1", "login"), ttl, ttl).await?,
        OtpCreateResult::Cooldown
    );

    assert_eq!(
        store.create(challenge("u:1", "buy"), ttl, ttl).await?,
        OtpCreateResult::Stored
    );
    for _ in 0..OTP_MAX_ATTEMPTS {
        assert!(!store.verify("u:1", "buy", &[43; 32]).await?);
    }
    assert!(!store.verify("u:1", "buy", &[42; 32]).await?);
    assert_eq!(
        store.create(challenge("u:1", "buy"), ttl, ttl).await?,
        OtpCreateResult::Cooldown
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_account_versions_never_decrease() -> io::Result<()> {
    versions(Arc::new(MemoryAccountVersionStore::new()), u64::MAX).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exactly_one_ticket_reservation_wins() -> io::Result<()> {
    replay(Arc::new(MemoryReplayStore::new())).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_time_challenges_and_attempts_are_atomic() -> io::Result<()> {
    otp(Arc::new(MemoryOtpStore::new())).await
}

#[tokio::test(start_paused = true)]
async fn challenge_lifetime_and_cooldown_are_independent() -> io::Result<()> {
    let store = MemoryOtpStore::new();
    let short = Duration::from_secs(10);
    let long = short * 2;
    store.create(challenge("a", "login"), short, long).await?;
    store.create(challenge("b", "login"), long, short).await?;
    time::advance(short).await;
    assert!(!store.verify("a", "login", &[42; 32]).await?);
    assert_eq!(
        store.create(challenge("a", "login"), short, long).await?,
        OtpCreateResult::Cooldown
    );
    let mut replacement = challenge("b", "login");
    replacement.code_digest = [99; 32];
    assert_eq!(
        store.create(replacement, short, long).await?,
        OtpCreateResult::Stored
    );
    assert!(!store.verify("b", "login", &[42; 32]).await?);
    assert!(store.verify("b", "login", &[99; 32]).await?);
    time::advance(short).await;
    assert_eq!(
        store.create(challenge("a", "login"), short, long).await?,
        OtpCreateResult::Stored
    );
    Ok(())
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable Redis via LILTWIRE_TEST_REDIS"]
async fn redis_state() -> io::Result<()> {
    use liltwire_adapters::{
        redis::RedisBackend,
        state::{RedisAccountVersionStore, RedisOtpStore, RedisReplayStore},
    };
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("LILTWIRE_TEST_REDIS required");
    let backend = RedisBackend::connect(&url, &format!("state-{}", uuid::Uuid::new_v4())).await?;
    versions(
        Arc::new(RedisAccountVersionStore::new(backend.clone())),
        u64::MAX,
    )
    .await?;
    replay(Arc::new(RedisReplayStore::new(backend.clone()))).await?;
    otp(Arc::new(RedisOtpStore::new(backend))).await
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
async fn sql_versions(store: liltwire_adapters::state::SqlAccountVersionStore) -> io::Result<()> {
    store.ensure_schema().await?;
    store.ensure_schema().await?;
    versions(Arc::new(store), uuid::Uuid::new_v4().as_u64_pair().0).await
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable PostgreSQL via LILTWIRE_TEST_POSTGRES"]
async fn postgres_state() -> io::Result<()> {
    let url = std::env::var("LILTWIRE_TEST_POSTGRES").expect("LILTWIRE_TEST_POSTGRES required");
    let pool = sqlx::PgPool::connect(&url)
        .await
        .map_err(io::Error::other)?;
    sql_versions(liltwire_adapters::state::SqlAccountVersionStore::postgres(
        pool,
    ))
    .await
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires a disposable MySQL via LILTWIRE_TEST_MYSQL"]
async fn mysql_state() -> io::Result<()> {
    let url = std::env::var("LILTWIRE_TEST_MYSQL").expect("LILTWIRE_TEST_MYSQL required");
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .map_err(io::Error::other)?;
    sql_versions(liltwire_adapters::state::SqlAccountVersionStore::mysql(
        pool,
    ))
    .await
}
