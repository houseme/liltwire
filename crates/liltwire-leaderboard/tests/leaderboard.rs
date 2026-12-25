use liltwire_economy::{Bank, Economy};
use liltwire_leaderboard::{Leaderboard, ScoreEntry, Season, SeasonState};
use std::io;
#[tokio::test]
async fn frozen_reward_replay() -> io::Result<()> {
    let a = Leaderboard::memory();
    let b = Leaderboard::memory();
    let season = Season {
        id: 7,
        revision: 1,
        start: 10,
        end: 40,
        currency: 1,
        rewards: vec![80, 40],
    };
    let entry = |p| ScoreEntry {
        player: (1, 2, p),
        score: 10,
        achieved_at: if p == 3 { 12 } else { 15 },
        revision: 1,
    };
    for (board, order) in [(&a, [1, 2, 3]), (&b, [3, 2, 1])] {
        board.publish(season.clone()).await?;
        for p in order {
            assert!(board.submit_score(7, entry(p)).await?);
        }
        assert!(!board.submit_score(7, entry(1)).await?);
        assert_eq!(board.rank_of(7, (1, 2, 1)).await?, Some(2));
        assert!(board.top_n(7, 0, 101).await.is_err());
    }
    assert_eq!(a.top_n(7, 0, 3).await?, b.top_n(7, 0, 3).await?);
    let bank = Bank::memory();
    assert!(a.settle(7, 1, 30, &bank).await.is_err());
    a.settle(7, 1, 40, &bank).await?;
    a.settle(7, 1, 41, &bank).await?;
    assert!(a.settle(7, 2, 41, &bank).await.is_err());
    assert!(a.submit_score(7, entry(4)).await.is_err());
    assert_eq!(bank.balance((1, 2, 3), 1).await?, 80);
    assert_eq!(a.season_state(7).await?, SeasonState::Settled(1));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_winner_per_revision() -> io::Result<()> {
    let board = Leaderboard::memory();
    let rules = Season {
        id: 1,
        revision: 2,
        start: 1,
        end: 5,
        currency: 1,
        rewards: vec![],
    };
    board.publish(rules.clone()).await?;
    assert!(
        board
            .publish(Season {
                revision: 1,
                ..rules
            })
            .await
            .is_err()
    );
    let a = ScoreEntry {
        player: (1, 2, 3),
        revision: 1,
        achieved_at: 2,
        score: 5,
    };
    let b = ScoreEntry { score: 7, ..a };
    let other = board.clone();
    let t = tokio::spawn(async move { other.submit_score(1, a).await });
    assert_ne!(board.submit_score(1, b).await?, t.await??);
    let current = board.score_of(1, a.player).await?.unwrap();
    assert!(
        board
            .submit_score(
                1,
                ScoreEntry {
                    score: current.score + 1,
                    revision: current.revision + 1,
                    ..current
                }
            )
            .await?
    );
    let page = board.top_n(1, 0, 10).await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].score, current.score + 1);
    Ok(())
}

#[tokio::test]
async fn pagination_after_reranking_and_freeze_preserves_tie_order() -> io::Result<()> {
    let b = Leaderboard::memory();
    let rules = Season {
        id: 4,
        revision: 1,
        start: 10,
        end: 100,
        currency: 1,
        rewards: vec![4, 2],
    };
    b.publish(rules.clone()).await?;
    for n in (1..=6).rev() {
        assert!(
            b.submit_score(
                4,
                ScoreEntry {
                    player: (1, 1, n),
                    achieved_at: 10,
                    score: 7,
                    revision: 1
                }
            )
            .await?
        );
    }
    let newest = ScoreEntry {
        player: (1, 1, 6),
        score: 10,
        revision: 2,
        achieved_at: 99,
    };
    assert!(b.submit_score(4, newest).await?);
    assert!(
        b.submit_score(
            4,
            ScoreEntry {
                revision: 3,
                achieved_at: 100,
                ..newest
            }
        )
        .await
        .is_err()
    );
    let mut pages = Vec::new();
    for offset in [0, 2, 4, 6] {
        pages.extend(b.top_n(4, offset, 2).await?.into_iter().map(|p| p.player.2));
    }
    assert_eq!(pages, [6, 1, 2, 3, 4, 5]);
    let bank = Bank::memory();
    b.settle(4, 1, 100, &bank).await?;
    assert!(
        b.publish(Season {
            revision: 2,
            ..rules
        })
        .await
        .is_err()
    );
    assert_eq!(bank.balance((1, 1, 6), 1).await?, 4);
    Ok(())
}

#[tokio::test]
async fn partitioned_grace_archive_and_global_awards() -> io::Result<()> {
    use liltwire_leaderboard::League;
    let s = liltwire_profile::Store::memory();
    let rules = Season {
        id: 20,
        revision: 1,
        start: 1,
        end: 10,
        currency: 7,
        rewards: vec![30, 10],
    };
    let league = League::open(s.clone(), rules.clone(), 2, 2, 5).await?;
    let entry = |id| ScoreEntry {
        player: (1, 1, id),
        score: id as i64,
        achieved_at: 8,
        revision: 1,
    };
    for n in 1..=4 {
        assert!(league.submit(entry(n), 12).await?);
    }
    assert_eq!(
        league.submit(entry(5), 13).await.unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    assert!(league.submit(entry(5), 15).await.is_err());
    assert_eq!(league.top(2).await?, [entry(4), entry(3)]);
    let bank = Bank::new(s.clone());
    assert!(league.settle(1, 14, &bank).await.is_err());
    league.settle(1, 15, &bank).await?;
    let again = League::open(s, rules, 2, 2, 5).await?;
    again.settle(1, 20, &bank).await?;
    assert!(again.settle(2, 30, &bank).await.is_err());
    assert_eq!(again.archive(0).await?, [entry(4), entry(2)]);
    assert_eq!(bank.balance((1, 1, 4), 7).await?, 30);
    assert_eq!(bank.balance((1, 1, 3), 7).await?, 10);
    Ok(())
}

#[tokio::test]
async fn archive_expansion_publishes_only_complete_frozen_results() -> io::Result<()> {
    use liltwire_leaderboard::{League, LeagueArchive};
    use liltwire_profile::Store;
    let rules = Season {
        id: 9,
        revision: 1,
        start: 1,
        end: 10,
        currency: 1,
        rewards: vec![3],
    };
    let source = League::open(Store::memory(), rules.clone(), 2, 8, 0).await?;
    let target = Store::memory();
    assert_eq!(
        source
            .export_archive(&target, 4)
            .await
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    let row = |n| ScoreEntry {
        player: (1, 2, n),
        score: n as i64,
        achieved_at: 3,
        revision: 1,
    };
    for n in [1, 2, 5, 6, 9] {
        source.submit(row(n), 4).await?;
    }
    let bank = Bank::memory();
    source.settle(7, 10, &bank).await?;
    for bad in [0, 1, 3, 258] {
        assert!(source.export_archive(&target, bad).await.is_err());
    }
    assert!(LeagueArchive::open(&target, 9, 4).await.is_err());
    let (a, b) = tokio::try_join!(
        source.export_archive(&target, 4),
        source.export_archive(&target, 4)
    )?;
    assert_eq!(a.settlement(), 7);
    assert_eq!(b.len(), 5);
    let reopened = LeagueArchive::open(&target, 9, 4).await?;
    assert!(reopened.season() == &rules);
    assert_eq!(reopened.partition(1).await?, [row(9), row(5), row(1)]);
    assert_eq!(reopened.partition(2).await?, [row(6), row(2)]);
    assert!(reopened.partition(3).await?.is_empty());
    assert!(reopened.partition(4).await.is_err());
    let conflict = League::open(Store::memory(), rules, 2, 8, 0).await?;
    conflict.settle(7, 10, &Bank::memory()).await?;
    assert_eq!(
        conflict
            .export_archive(&target, 4)
            .await
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(source.archive(1).await?, reopened.partition(1).await?);
    assert_eq!(bank.balance((1, 2, 9), 1).await?, 3);
    Ok(())
}

#[tokio::test]
async fn growing_a_live_season_preserves_revisions_and_fences_old_writers() -> io::Result<()> {
    use liltwire_leaderboard::League;
    use liltwire_profile::Store;
    let store = Store::memory();
    let rules = Season {
        id: 41,
        revision: 1,
        start: 1,
        end: 20,
        currency: 2,
        rewards: vec![10, 4],
    };
    let initial = League::open(store.clone(), rules.clone(), 2, 2, 2).await?;
    let row = |n| ScoreEntry {
        player: (1, 1, n),
        score: n as i64,
        achieved_at: 4,
        revision: 1,
    };
    for id in [1, 2, 3, 4] {
        assert!(initial.submit(row(id), 5).await?);
    }
    assert_eq!(
        initial.submit(row(5), 5).await.unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    for invalid in [0, 1, 3, 258] {
        assert!(initial.expand(invalid).await.is_err());
    }
    let before = initial.top(10).await?;
    let (expanded, retry) = tokio::try_join!(initial.expand(4), initial.expand(4))?;
    assert_eq!(retry.top(10).await?, before);
    assert_eq!(expanded.top(10).await?, before);
    assert!(initial.submit(row(7), 6).await.is_err());
    assert!(initial.top(10).await.is_err());
    assert!(initial.settle(1, 23, &Bank::memory()).await.is_err());
    assert!(
        League::open(store.clone(), rules.clone(), 2, 2, 2)
            .await
            .is_err()
    );
    assert!(expanded.submit(row(5), 6).await?);
    let updated = ScoreEntry {
        score: 10,
        revision: 2,
        ..row(1)
    };
    assert!(expanded.submit(updated, 6).await?);
    assert!(!expanded.submit(row(1), 6).await?);
    let final_league = expanded.expand(8).await?;
    let reopened = League::open(store, rules, 8, 2, 2).await?;
    assert_eq!(reopened.top(2).await?, [updated, row(5)]);
    let bank = Bank::memory();
    final_league.settle(1, 22, &bank).await?;
    reopened.settle(1, 23, &bank).await?;
    assert!(reopened.expand(16).await.is_err());
    assert_eq!(bank.balance(row(1).player, 2).await?, 10);
    assert_eq!(bank.balance(row(5).player, 2).await?, 4);
    let archive = reopened.export_archive(&Store::memory(), 16).await?;
    assert_eq!(archive.len(), 5);
    assert_eq!(archive.partition(1).await?, [updated]);
    Ok(())
}
