//! Record a bounded observation.
use liltwire_profile::Store;
use liltwire_trust::{
    Budget, Observation, RiskStore, Rules, TrustEvaluator,
    checks::{Movement, Visibility},
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let checks = Rules::new(1, 100, vec![Box::new(Movement(5)), Box::new(Visibility)])?;
    let mut budget = Budget::new(2);
    // All fields come from the simulation, including the visibility decision.
    let sample = Observation {
        player: (1, 1, 7),
        room: 3,
        epoch: 8,
        tick: 40,
        sequence: 12,
        displacement: [3, 4],
        inputs_in_window: 1,
        interacted: true,
        target_visible: false,
    };
    let event = checks.evaluate(sample, &mut budget).event().unwrap();
    // Persist after the tick. Human review is independent of scoring.
    let history = RiskStore(Store::memory());
    assert!(history.record(&event).await?);
    assert_eq!(history.lookup(&event.id()?).await?, Some(event));
    println!("review tick={} score={}", sample.tick, event.evidence.score);
    Ok(())
}
