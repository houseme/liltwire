//! Run the two roles on separate hosts against one disposable PostgreSQL
//! primary. The only shared transport is PostgreSQL. No clock or lease edits.
#[path = "support/directory.rs"]
mod directory;
use liltwire_app::{
    cluster::{
        CancellationToken, Coordinator, Limits, OpenMode, Owner, TakeoverController, TakeoverPolicy,
    },
    recovery::RoomArchive,
    storage::{Database, PoolConfig},
};
use sqlx::PgPool;
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout};

const TTL: Duration = Duration::from_secs(4);
const POLL: Duration = Duration::from_millis(100);

async fn mark(db: &Database, key: &str, bytes: &[u8]) -> io::Result<()> {
    if !db.compare_exchange(key, None, bytes).await? {
        return Err(ErrorKind::AlreadyExists.into());
    }
    Ok(())
}

async fn wait(db: &Database, key: &str) -> io::Result<Vec<u8>> {
    loop {
        if let Some(value) = db.get(key).await? {
            return Ok(value);
        }
        sleep(POLL).await;
    }
}

async fn primary(pool: PgPool, db: Database, scope: &str, mode: &str) -> io::Result<()> {
    Coordinator::ensure_postgres_schema(&pool).await?;
    let leader =
        Coordinator::postgres(pool, scope, Limits::default(), OpenMode::Create, TTL).await?;
    let (mut peer, _nodes) = directory::link(leader.clone(), 1).await?;
    let owner = peer.assign(41).await?;
    let archive = RoomArchive::new(db.clone());
    archive
        .save(&mut peer, owner, 0, 37, vec![7; 90_000])
        .await?;
    peer.send(owner, 1, b"event-1").await?;
    let delayed = archive
        .stage(
            &mut peer,
            owner,
            1,
            Some((38, vec![0])),
            &[("marker", b"stale")],
        )
        .await?;
    let floor = leader.stats()?.revision;
    let proof = postcard::to_allocvec(&(owner, floor, mode)).map_err(io::Error::other)?;
    mark(&db, "seed", &proof).await?;
    println!("phase=seeded term=1 revision={floor} tick=37 pending=1");
    while db.get("armed").await?.is_none() {
        peer.heartbeat().await?;
        leader.renew_leadership().await?;
        sleep(Duration::from_millis(500)).await;
    }
    leader.renew_leadership().await?;
    peer.check(owner).await?;
    mark(&db, "cut", mode.as_bytes()).await?;
    if mode == "exit" {
        // No normal destructor, drain, release or successful shutdown code.
        std::process::exit(86);
    }
    wait(&db, "recovered").await?;
    match delayed.publish(&mut peer).await {
        Err(error)
            if error.kind() == ErrorKind::NotConnected
                || error.kind() == ErrorKind::UnexpectedEof => {}
        _ => return Err(io::Error::other("late publication did not fail closed")),
    }
    if leader.stats().is_ok() || leader.renew_leadership().await.is_ok() {
        return Err(io::Error::other("old term is still usable"));
    }
    mark(&db, "fenced", b"1").await?;
    wait(&db, "complete").await?;
    println!("phase=fenced term=1 late_write=rejected");
    Ok(())
}

async fn standby(pool: PgPool, db: Database, scope: &str) -> io::Result<()> {
    let seed = wait(&db, "seed").await?;
    let (owner, floor, mode): (Owner, u64, &str) =
        postcard::from_bytes(&seed).map_err(io::Error::other)?;
    if !matches!(mode, "pause" | "exit") || owner.room != 41 || owner.node != 1 {
        return Err(ErrorKind::InvalidData.into());
    }
    let controller = TakeoverController::new(
        pool,
        scope,
        Limits::default(),
        floor,
        TakeoverPolicy {
            ttl: TTL,
            poll: POLL,
            recovery_timeout: Duration::from_secs(15),
        },
    )?;
    // Start measurement before signalling A, so the bound includes barriers
    // and does not depend on wall clock agreement between the hosts.
    let armed = Instant::now();
    mark(&db, "armed", b"1").await?;
    if wait(&db, "cut").await? != mode.as_bytes() {
        return Err(ErrorKind::InvalidData.into());
    }
    let stop = CancellationToken::new();
    let run=controller.run(stop.clone(),|leader,owners|{
        let db=db.clone();
        let stop=stop.clone();
        async move {
            if leader.leadership_term()!=Some(2) || owners!=[owner]{return Err(ErrorKind::InvalidData.into());}
            let (mut node,nodes)=directory::link(leader,2).await?;
            let live=node.recover(owner).await?;
            let archive=RoomArchive::new(db.clone());
            let (revision,saved)=archive.load(&mut node,live,37).await?;
            if live.epoch<=owner.epoch || revision!=1 || saved.tick!=37 || saved.payload!=vec![7;90_000]{
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(async move {
                let _nodes=nodes;
                node.check(live).await?;
                let ready_ms=armed.elapsed().as_millis();
                mark(&db,"recovered",b"1").await?;
                if mode=="pause"{ wait(&db,"fenced").await?; }
                if archive.read_record(&mut node,live,"marker").await? != (1,None){
                    return Err(ErrorKind::InvalidData.into());
                }
                let event=node.poll(live).await?.ok_or(ErrorKind::NotFound)?;
                if event.sequence!=1 || event.payload!=b"event-1" {return Err(ErrorKind::InvalidData.into());}
                node.ack(live,event.receipt).await?;
                if node.poll(live).await?.is_some() || archive.save(&mut node,live,1,38,vec![8]).await?!=2
                    || archive.load(&mut node,live,38).await?.1.payload!=[8] {
                    return Err(ErrorKind::InvalidData.into());
                }
                mark(&db,"complete",b"1").await?;
                println!("phase=complete mode={mode} term=2 recovered_tick=37 committed_tick=38 acked=1 ready_upper_ms={ready_ms}");
                stop.cancel();
                std::future::pending::<io::Result<()>>().await
            })
        }
    });
    run.await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (scope, mode) = match args.as_slice() {
        [cmd, id, mode] if cmd == "primary" && matches!(mode.as_str(), "pause" | "exit") => {
            (id, Some(mode.as_str()))
        }
        [cmd, id] if cmd == "standby" => (id, None),
        _ => {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "primary RUN pause|exit or standby RUN",
            ));
        }
    };
    if !(1..=48).contains(&scope.len())
        || !scope
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    let scope = format!("drill_{scope}");
    let url = std::env::var("LILTWIRE_TEST_POSTGRES").map_err(|_| ErrorKind::InvalidInput)?;
    timeout(Duration::from_secs(90), async {
        let pool = PgPool::connect(&url)
            .await
            .map_err(|_| ErrorKind::NotConnected)?;
        // Only A may provision an empty database. Even CREATE TABLE IF NOT
        // EXISTS can race another uncommitted CREATE in PostgreSQL's catalog.
        if mode.is_none() {
            while !sqlx::query_scalar::<_, bool>("SELECT to_regclass('liltwire_kv') IS NOT NULL")
                .fetch_one(&pool)
                .await
                .map_err(|_| ErrorKind::NotConnected)?
            {
                sleep(POLL).await;
            }
        }
        let db = Database::postgres(
            &url,
            &scope,
            PoolConfig {
                create_table: mode.is_some(),
                ..Default::default()
            },
        )
        .await?;
        match mode {
            Some(mode) => primary(pool, db, &scope, mode).await,
            None => standby(pool, db, &scope).await,
        }
    })
    .await?
}
