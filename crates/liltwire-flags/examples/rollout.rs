//! Pin rules across a rollout.
use liltwire_flags::{FlagService, FlagSet, FlagValue, Snapshot};
fn main() -> std::io::Result<()> {
    let snapshot = |revision, on| {
        let mut values = FlagSet::default();
        values.flags.insert("ranked".into(), FlagValue::Enabled(on));
        Snapshot { revision, values }
    };
    let mut service = FlagService::new(snapshot(1, false))?;
    let pinned = service.current();
    let mut audit = Vec::new();
    for (revision, on) in [(2, true), (3, false)] {
        service.publish(snapshot(revision, on), |old, next| {
            audit.push((old.revision, next.revision));
            Ok(())
        })?;
        assert_eq!(service.current().values.evaluate("ranked"), on);
    }
    assert_eq!(pinned.revision, 1);
    println!("rollout and rollback {audit:?}");
    Ok(())
}
