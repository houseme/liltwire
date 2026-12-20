use liltwire_flags::*;
use std::{io, time::Duration};
fn input(version: u64, on: bool) -> String {
    format!(
        r#"
revision={version}
[values.flags]
play={on}
[values.experiments.damage]
variants=["baseline","test"]
weights=[7500,2500]
salt_version=1
enabled={on}
"#
    )
}
fn snapshot(version: u64, on: bool) -> Snapshot {
    toml::from_str(&input(version, on)).unwrap()
}
#[test]
fn stable_distribution() {
    let set = snapshot(1, true).values;
    let mut count = 0_u32;
    for player in 1..=20000 {
        let bucket = || {
            set.assign_variant("damage", (3, 1, player), &[3; 32])
                .unwrap()
        };
        assert_eq!(bucket(), bucket());
        if bucket() == "test" {
            count += 1
        }
    }
    // 25% of 20k has sigma ~61. Use a six-sigma margin.
    assert!(count.abs_diff(5000_u32) < 370);
}
#[test]
fn atomic_rollback() -> io::Result<()> {
    let mut service = FlagService::new(snapshot(2, true))?;
    let pinned = service.current();
    assert!(service.publish(snapshot(1, false), |_, _| Ok(())).is_err());
    assert!(service.publish(snapshot(2, false), |_, _| Ok(())).is_err());
    assert!(
        service
            .publish(snapshot(3, false), |_, _| Err(io::Error::other("audit")))
            .is_err()
    );
    assert_eq!(service.current().revision, 2);
    service.publish(snapshot(3, false), |_, _| Ok(()))?;
    assert!(pinned.values.evaluate("play"));
    assert!(!service.current().values.evaluate("play"));
    assert!(
        service
            .current()
            .values
            .assign_variant("damage", (1, 1, 1), &[2; 32])
            .is_none()
    );
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn remote_backoff() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("flags.toml");
    let source = Source::File(path.clone());
    let mut refresh = Refresh::default();
    let mut service = FlagService::new(snapshot(1, true))?;
    for wait in [1, 2, 4, 8, 60] {
        assert!(refresh.poll(&source, |_, _| panic!()).await.is_err());
        assert_eq!(
            refresh
                .poll(&source, |_, _| panic!())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        tokio::time::advance(Duration::from_secs(wait)).await;
    }
    assert_eq!(refresh.stats().failures, 5);
    assert_eq!(service.current().revision, 1);
    tokio::time::resume();
    std::fs::write(path, input(2, false))?;
    refresh
        .poll(&source, |revision, values| {
            service.publish(Snapshot { revision, values }, |_, _| Ok(()))
        })
        .await?;
    assert_eq!(refresh.stats().last_revision, 2);
    assert!(!service.current().values.evaluate("play"));
    Ok(())
}

#[test]
fn invalid_weights_and_duplicate_variants_leave_the_snapshot_unchanged() -> io::Result<()> {
    let mut service = FlagService::new(snapshot(1, true))?;
    let mut bad = snapshot(2, true);
    bad.values.experiments.get_mut("damage").unwrap().weights[0] = 1;
    assert!(service.publish(bad, |_, _| panic!()).is_err());
    let mut bad = snapshot(2, true);
    bad.values.experiments.get_mut("damage").unwrap().variants[1] = "baseline".into();
    assert!(service.publish(bad, |_, _| panic!()).is_err());
    assert_eq!(service.current().revision, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn oversized_file_preserves_revision_then_recovers() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("flags.toml");
    let source = Source::File(path.clone());
    let mut poll = Refresh::default();
    let mut center = FlagService::new(snapshot(1, false))?;
    std::fs::write(&path, vec![b' '; 256 * 1024 + 1])?;
    assert_eq!(
        poll.poll(&source, |_, _| panic!(
            "oversized input reached the publisher"
        ))
        .await
        .unwrap_err()
        .kind(),
        io::ErrorKind::FileTooLarge
    );
    assert_eq!(center.current().revision, 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    std::fs::write(&path, input(2, true))?;
    assert!(
        poll.poll(&source, |revision, values| center
            .publish(Snapshot { revision, values }, |_, _| Ok(())))
            .await?
    );
    assert!(center.current().values.evaluate("play"));
    assert_eq!(poll.stats().consecutive_failures, 0);
    Ok(())
}
