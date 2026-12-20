use liltwire_matchmaking::*;
use std::{io, time::Duration};
fn policy() -> RatingPolicy {
    RatingPolicy::parse("revision=1\ninitial_gap=0\nexpand_per_second=8\nrelax_seconds=3\nexpire_seconds=6\npositions=[1,2]\ntiers=[0,1500]").unwrap()
}
fn user(n: u64) -> Player {
    (1, 1, n)
}
fn request(n: u64, role: u16) -> MatchRequest {
    MatchRequest {
        mode: 1,
        members: vec![(user(n), role)],
    }
}
#[tokio::test(start_paused = true)]
async fn expansion_and_replay() -> io::Result<()> {
    let store = MemoryRatings::default();
    let score = store.record(user(1), 1, 1500, Outcome::Won).await?;
    assert_eq!(score.elo, 1516);
    assert_eq!(score, store.record(user(1), 1, 1500, Outcome::Won).await?);
    let mut q = Matchmaker::new((1, 1), store, policy(), 1, 4)?;
    q.enqueue(request(1, 1)).await?;
    q.enqueue(request(2, 2)).await?;
    assert!(q.poll(1, 42)?.is_none());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(q.poll(1, 42)?.unwrap().members, [user(1), user(2)]);
    assert!(q.poll(1, 43)?.is_none());
    assert_eq!(q.status(user(1)), Status::Matched(42));
    q.enqueue(request(3, 1)).await?;
    q.enqueue(request(4, 1)).await?;
    assert!(q.poll(1, 44)?.is_none());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(q.poll(1, 44).unwrap_err().kind(), io::ErrorKind::WouldBlock);
    q.close(42)?;
    assert!(q.poll(1, 44)?.is_some());
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn party_and_expiry() -> io::Result<()> {
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 1, 2)?;
    q.enqueue(MatchRequest {
        mode: 1,
        members: vec![(user(1), 1), (user(2), 2)],
    })
    .await?;
    assert!(q.cancel(user(2)));
    q.enqueue(request(1, 1)).await?;
    assert!(q.enqueue(request(1, 2)).await.is_err());
    tokio::time::advance(Duration::from_secs(6)).await;
    assert_eq!(q.status(user(1)), Status::Absent);
    q.enqueue(request(1, 2)).await?;
    assert!(q.publish(policy()).is_err());
    Ok(())
}
#[tokio::test]
async fn real_directory() -> io::Result<()> {
    use liltwire::{Tcp, TcpConfig};
    use liltwire_cluster::{Client, Coordinator, Limits};
    let socket = Tcp::bind("127.0.0.1:0".parse().unwrap(), TcpConfig::plain()).await?;
    let addr = socket.local_addr()?;
    let directory = Coordinator::new(Limits::default())?;
    tokio::spawn(async move { directory.serve_as(socket.accept().await?, 1).await });
    let mut client = Client::register(Tcp::connect(addr, TcpConfig::plain()).await?, 1, 2).await?;
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 1, 4)?;
    q.enqueue(request(1, 1)).await?;
    q.enqueue(request(2, 2)).await?;
    let result = q.poll(1, 200)?.unwrap();
    let owner = result.assign(&mut client).await?;
    assert_eq!(owner.room, 200);
    assert!(result.assign(&mut client).await.is_err());
    client.release(owner).await
}
#[cfg(feature = "fjall")]
#[tokio::test]
async fn persistent() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = liltwire_storage::Database::fjall(dir.path(), "score", Default::default()).await?;
    db.record(user(1), 1, 1500, Outcome::Lost).await?;
    drop(db);
    let db = liltwire_storage::Database::fjall(dir.path(), "score", Default::default()).await?;
    assert_eq!(db.load(user(1)).await?.elo, 1484);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn whole_party_precedes_solo_and_policy_is_pinned() -> io::Result<()> {
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 1, 4)?;
    q.enqueue(request(1, 1)).await?;
    q.enqueue(MatchRequest {
        mode: 1,
        members: vec![(user(2), 1), (user(3), 2)],
    })
    .await?;
    // A two-member group cannot be split to fill the single spare position.
    assert!(q.poll(1, 40)?.is_none());
    let mut next = policy();
    next.revision = 2;
    next.positions = vec![1, 3];
    q.publish(next)?;
    q.enqueue(request(4, 3)).await?;
    let result = q.poll(1, 41)?.unwrap();
    assert_eq!(result.revision, 2);
    assert_eq!(result.members, [user(1), user(4)]);
    assert_eq!(q.status(user(2)), Status::Waiting);
    assert_eq!(q.status(user(3)), Status::Waiting);
    q.ratings().record(user(1), 41, 1500, Outcome::Won).await?;
    assert!(
        q.ratings()
            .record(user(1), 40, 1500, Outcome::Lost)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn replay_checks_all_rating_inputs() -> io::Result<()> {
    let store = MemoryRatings::default();
    let initial = store.record(user(1), 1, 1500, Outcome::Won).await?;
    assert_eq!(
        store
            .record(user(1), 1, 1500, Outcome::Lost)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(
        store
            .record(user(1), 1, 1600, Outcome::Won)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(store.load(user(1)).await?, initial);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shorter_deadlines_and_sparse_selection_keep_indexes_consistent() -> io::Result<()> {
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 2, 8)?;
    q.enqueue(request(1, 1)).await?;
    let mut next = policy();
    next.revision = 2;
    next.relax_seconds = 1;
    next.expire_seconds = 2;
    q.publish(next)?;
    q.enqueue(request(2, 2)).await?;
    tokio::time::advance(Duration::from_secs(2)).await;
    q.enqueue(request(2, 1)).await?;
    assert!(q.cancel(user(1)));
    q.enqueue(request(3, 1)).await?;
    q.enqueue(request(4, 2)).await?;
    let a = q.poll(1, 91)?.unwrap();
    assert_eq!(a.members, [user(2), user(4)]);
    assert_eq!(q.status(user(3)), Status::Waiting);
    q.enqueue(request(5, 2)).await?;
    assert!(q.poll(1, 91).is_err());
    assert_eq!(q.poll(1, 42)?.unwrap().members, [user(3), user(5)]);
    q.close(91)?;
    assert_eq!(q.status(user(3)), Status::Matched(42));
    assert_eq!(q.status(user(4)), Status::Absent);
    assert!(q.close(91).is_err());
    q.close(42)?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn rejected_party_releases_tentative_positions_and_keeps_fifo() -> io::Result<()> {
    let mut rules = policy();
    rules.positions = vec![1, 2, 2];
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), rules, 2, 8)?;
    q.enqueue(request(1, 1)).await?;
    q.enqueue(MatchRequest {
        mode: 1,
        members: vec![(user(2), 2), (user(3), 1)],
    })
    .await?;
    q.enqueue(request(4, 2)).await?;
    q.enqueue(request(5, 2)).await?;
    q.enqueue(request(6, 2)).await?;
    assert_eq!(q.poll(1, 1)?.unwrap().members, [user(1), user(4), user(5)]);
    assert_eq!(q.poll(1, 2)?.unwrap().members, [user(2), user(3), user(6)]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn full_roster_and_repeated_prefix_drains_preserve_order() -> io::Result<()> {
    let mut rules = policy();
    rules.positions = vec![1; 128];
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), rules, 1, 256)?;
    for n in 1..=256 {
        q.enqueue(request(n, 1)).await?;
    }
    for room in 1..=4 {
        let first = (room - 1) * 128 + 1;
        let team = q.poll(1, room)?.unwrap();
        assert_eq!(
            team.members,
            (first..first + 128).map(user).collect::<Vec<_>>()
        );
        q.close(room)?;
        for n in first + 256..first + 384 {
            q.enqueue(request(n, 1)).await?;
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn live_policy_replaces_the_position_index() -> io::Result<()> {
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 1, 2)?;
    q.enqueue(request(1, 7)).await?;
    q.enqueue(request(2, 7)).await?;
    assert!(q.poll(1, 1)?.is_none());
    let mut next = policy();
    next.positions = vec![7, 7];
    next.revision = 2;
    q.publish(next)?;
    assert_eq!(q.poll(1, 1)?.unwrap().revision, 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn matching_a_different_mode_preserves_the_entire_front() -> io::Result<()> {
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 2, 6)?;
    for (player, mode, role) in [(1, 1, 1), (2, 1, 2), (3, 2, 1), (4, 1, 1), (5, 2, 2)] {
        let mut ticket = request(player, role);
        ticket.mode = mode;
        q.enqueue(ticket).await?;
    }
    assert_eq!(q.poll(2, 9)?.unwrap().members, [user(3), user(5)]);
    assert_eq!(q.poll(1, 10)?.unwrap().members, [user(1), user(2)]);
    assert_eq!(q.status(user(4)), Status::Waiting);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn party_failure_does_not_steal_an_existing_reservation() -> io::Result<()> {
    let mut queue = Matchmaker::new((1, 1), MemoryRatings::default(), policy(), 1, 3)?;
    queue.enqueue(request(2, 2)).await?;
    let duplicate = MatchRequest {
        mode: 1,
        members: vec![(user(1), 1), (user(2), 2)],
    };
    assert_eq!(
        queue.enqueue(duplicate).await.unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(queue.status(user(1)), Status::Absent);
    assert_eq!(queue.status(user(2)), Status::Waiting);
    queue.enqueue(request(1, 1)).await?;
    assert_eq!(queue.poll(1, 9)?.unwrap().members, [user(2), user(1)]);
    Ok(())
}
