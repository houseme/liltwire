use liltwire_app::{config::Revision, prelude::*};
use serde::Deserialize;
use std::{fs, io, time::Duration};
use tokio::time::timeout;

#[derive(Deserialize, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
struct Rules {
    damage: u32,
}
fn valid(rules: &Rules) -> io::Result<()> {
    if (1..=100).contains(&rules.damage) {
        Ok(())
    } else {
        Err(io::ErrorKind::InvalidData.into())
    }
}

#[tokio::test]
async fn rule_changes_are_atomic_and_tick_readers_keep_their_view() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("rules.toml");
    let write = |revision, damage| {
        fs::write(
            &path,
            format!("revision={revision}\n[values]\ndamage={damage}"),
        )
    };
    write(2, 5)?;
    let mut center = ConfigCenter::load(&path, valid).await?;
    let mut reader = center.subscribe();
    let initial = reader.current();
    assert!(!center.reload(&path).await?);
    for (revision, damage) in [(0, 5), (1, 4), (2, 8), (3, 0), (4, 101)] {
        write(revision, damage)?;
        assert!(center.reload(&path).await.is_err());
    }
    for invalid in ["[values", "revision=5\n[values]\ndamage=5\nunknown=3"] {
        fs::write(&path, invalid)?;
        assert!(center.reload(&path).await.is_err());
    }
    fs::write(&path, vec![b' '; 256 * 1024 + 1])?;
    assert!(center.reload(&path).await.is_err());
    assert_eq!(reader.current(), initial);
    assert!(
        timeout(Duration::from_millis(10), reader.changed())
            .await
            .is_err()
    );
    write(6, 12)?;
    assert!(center.reload(&path).await?);
    assert!(center.publish(Revision {
        revision: 7,
        values: Rules { damage: 20 }
    })?);
    assert_eq!(reader.changed().await.unwrap().values.damage, 20);
    assert_eq!(initial.values.damage, 5);
    drop(center);
    assert!(reader.changed().await.is_none());
    Ok(())
}

#[tokio::test]
async fn pinned_reads_do_not_consume_the_last_notification_on_close() -> io::Result<()> {
    let revision = |n| Revision {
        revision: u64::from(n),
        values: Rules { damage: n },
    };
    let mut center = ConfigCenter::new(revision(1), valid)?;
    let mut early = center.subscribe();
    let late = center.subscribe();
    center.publish(revision(2))?;
    assert_eq!(early.changed().await.unwrap().revision, 2);
    center.publish(revision(3))?;
    let pinned = late.current();
    drop(center);

    // Each cursor must deliver its last unseen value before signalling EOF.
    for mut reader in [early, late] {
        let final_view = reader.changed().await.expect("unseen revision");
        assert!(std::sync::Arc::ptr_eq(&final_view, &pinned));
        assert_eq!(final_view.values.damage, 3);
        assert!(reader.changed().await.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn poller_recovers_after_rejected_file_and_stops_on_drop() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("rules.toml");
    let mut center = ConfigCenter::new(
        Revision {
            revision: 1,
            values: Rules { damage: 1 },
        },
        valid,
    )?;
    let reader = center.subscribe();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        center
            .watch(path, Duration::from_millis(20), |change| {
                let _ = tx.send(change);
            })
            .await
    });
    timeout(Duration::from_secs(3), async {
        assert!(rx.recv().await.unwrap().is_err());
        assert_eq!(reader.current().revision, 1);
        fs::write(
            dir.path().join("rules.toml"),
            "revision=3\n[values]\ndamage=4",
        )?;
        loop {
            if let Ok(rev) = rx.recv().await.unwrap() {
                assert_eq!(rev, 3);
                break;
            }
        }
        assert_eq!(reader.current().values.damage, 4);
        io::Result::Ok(())
    })
    .await??;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    Ok(())
}

#[cfg(feature = "flags")]
#[tokio::test]
async fn flag_source_publishes_only_valid_new_snapshots() -> std::io::Result<()> {
    use liltwire_app::{
        ConfigCenter,
        config::Revision,
        flags::{FlagSet, Refresh, Source},
    };
    let mut center = ConfigCenter::new(
        Revision {
            revision: 1,
            values: FlagSet::default(),
        },
        FlagSet::validate,
    )?;
    let reader = center.subscribe();
    let pinned = reader.current();
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("flags.toml");
    let source = Source::File(path.clone());
    let mut refresh = Refresh::default();
    for (revision, enabled) in [(2, true), (3, false), (1, true)] {
        tokio::fs::write(
            &path,
            format!("revision={revision}\n[values.flags]\nranked={enabled}\n"),
        )
        .await?;
        let applied = refresh
            .poll(&source, |revision, values| {
                center.publish(Revision { revision, values })
            })
            .await;
        if revision == 1 {
            assert!(applied.is_err());
        } else {
            assert!(applied?);
        }
        assert_eq!(reader.current().values.evaluate("ranked"), revision == 2);
    }
    assert_eq!(reader.current().revision, 3);
    assert_eq!(pinned.revision, 1);
    Ok(())
}
