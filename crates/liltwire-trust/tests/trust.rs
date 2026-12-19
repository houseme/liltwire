use liltwire_profile::Store;
use liltwire_trust::{checks::*, *};

#[tokio::test]
async fn bounded_deterministic_verdicts() -> std::io::Result<()> {
    let rules = Rules::new(
        2,
        100,
        vec![
            Box::new(Movement(5)),
            Box::new(Frequency(10)),
            Box::new(Visibility),
        ],
    )?;
    let mut sample = Observation {
        player: (1, 2, 3),
        room: 2,
        epoch: 7,
        tick: 100,
        sequence: 15,
        displacement: [3, 4],
        inputs_in_window: 10,
        interacted: false,
        target_visible: false,
    };
    let mut budget = Budget::new(15);
    assert_eq!(rules.evaluate(sample, &mut budget), Verdict::Clean);
    sample.displacement = [i32::MIN, i32::MIN];
    assert!(matches!(
        rules.evaluate(sample, &mut budget),
        Verdict::Suspicious(_)
    ));
    sample.inputs_in_window += 1;
    let v = rules.evaluate(sample, &mut budget);
    assert!(matches!(v, Verdict::Violation(_)));
    assert_eq!(rules.evaluate(sample, &mut budget), v);
    let store = RiskStore(Store::memory());
    let event = v.event().unwrap();
    assert!(store.record(&event).await?);
    assert!(!store.record(&event).await?);
    assert_eq!(store.lookup(&event.id()?).await?, Some(event));
    sample.displacement = [0, 0];
    sample.inputs_in_window = 1;
    sample.interacted = true;
    let hidden = rules.evaluate(sample, &mut budget);
    assert!(matches!(hidden, Verdict::Violation(_)));
    assert!(store.record(&hidden.event().unwrap()).await.is_err());
    assert_eq!(rules.evaluate(sample, &mut budget), Verdict::Skipped);
    assert_eq!(budget.skipped, 1);
    Ok(())
}
