//! Dispatch one score exactly once in this process.
use liltwire_eventbus::{Event, EventEnvelope, Outcome, Subscriber, Subscription, Uuid};
use liltwire_profile::Store;
use std::{io, sync::Arc};
#[derive(serde::Serialize, serde::Deserialize)]
struct Score(u32);
impl Event for Score {
    const TOPIC: &'static str = "game.score";
    const VERSION: u32 = 1;
}
struct Display;
#[async_trait::async_trait]
impl Subscriber for Display {
    async fn consume(&self, event: &EventEnvelope) -> io::Result<()> {
        println!("score={}", event.read::<Score>()?.0);
        Ok(())
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    // A durable effect must also deduplicate the event ID at its commit point.
    let scores = Subscription::new(
        "display",
        Score::TOPIC,
        1,
        Store::memory(),
        Arc::new(Display),
    )?;
    let event = EventEnvelope::new(Uuid::new_v4(), "arena", 1, 100, &Score(17))?;
    assert_eq!(scores.dispatch(&event).await?, Outcome::Applied);
    assert_eq!(scores.dispatch(&event).await?, Outcome::Duplicate);
    Ok(())
}
