//! Freeze and settle a season.
use liltwire_economy::{Bank, Economy};
use liltwire_leaderboard::{Leaderboard, ScoreEntry, Season};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let board = Leaderboard::memory();
    let bank = Bank::memory();
    board
        .publish(Season {
            id: 5,
            revision: 1,
            start: 100,
            end: 200,
            currency: 2,
            rewards: vec![50, 20],
        })
        .await?;
    for (user, at) in [(1, 120), (2, 110)] {
        board
            .submit_score(
                5,
                ScoreEntry {
                    player: (1, 1, user),
                    score: 10,
                    achieved_at: at,
                    revision: 1,
                },
            )
            .await?;
    }
    // The earlier tie wins even if it was submitted later.
    assert_eq!(board.top_n(5, 0, 1).await?[0].player, (1, 1, 2));
    for now in [200, 201] {
        board.settle(5, 9, now, &bank).await?;
    }
    assert_eq!(bank.balance((1, 1, 2), 2).await?, 50);
    println!("season=5 settlement=9 replayed");
    Ok(())
}
