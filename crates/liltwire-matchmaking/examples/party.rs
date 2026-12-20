//! Place a party and a solo player.
use liltwire_matchmaking::{MatchRequest, Matchmaker, MemoryRatings, RatingPolicy};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let policy = RatingPolicy::parse(
        r#"
revision=1
initial_gap=100
expand_per_second=10
relax_seconds=15
expire_seconds=45
positions=[1,2,2]
tiers=[0,1500]
"#,
    )?;
    let mut queue = Matchmaker::new((1, 2), MemoryRatings::default(), policy, 2, 16)?;
    queue
        .enqueue(MatchRequest {
            mode: 1,
            members: vec![((1, 2, 1), 1), ((1, 2, 2), 2)],
        })
        .await?;
    assert!(queue.poll(1, 42)?.is_none());
    queue
        .enqueue(MatchRequest {
            mode: 1,
            members: vec![((1, 2, 3), 2)],
        })
        .await?;
    // In a cluster the host allocates this global ID and confirms placement.
    let result = queue.poll(1, 42)?.unwrap();
    assert_eq!(result.members.len(), 3);
    println!("room={} players={}", result.room, result.members.len());
    queue.close(result.room)?;
    Ok(())
}
