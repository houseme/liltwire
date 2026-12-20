//! Advance a daily goal.
use liltwire_economy::Bank;
use liltwire_eventbus::{EventEnvelope, Uuid};
use liltwire_profile::Store;
use liltwire_progression::{Activity, Period, Progression, Rules, TaskDefinition};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let player = (1, 1, 7);
    let goals = Progression::new(
        Store::memory(),
        Rules {
            revision: 1,
            tasks: vec![TaskDefinition {
                id: 2,
                metric: 3,
                target: 2,
                period: Period::Daily,
                currency: 1,
                amount: 10,
            }],
        },
    )?;
    let activity = Activity {
        player,
        metric: 3,
        amount: 2,
        revision: 1,
    };
    let event = EventEnvelope::new(Uuid::new_v4(), "arena", 1, 86399, &activity)?;
    goals.advance_event(&event).await?;
    // A delayed retry still belongs to the UTC day of occurrence.
    goals.advance_event(&event).await?;
    let receipt = goals
        .claim_reward(player, 2, 86399, &Bank::memory())
        .await?;
    assert_eq!(goals.query_progress(player, 2, 86400).await?.count, 0);
    println!("goal=2 receipt={receipt} next_day=0");
    Ok(())
}
