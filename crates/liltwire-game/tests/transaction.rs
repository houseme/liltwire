use liltwire_game::transaction::{Change, Event, Ledger, Limits};
use std::{
    fs,
    io::{self, ErrorKind},
    sync::Barrier,
    thread,
};

fn put(key: &str, value: u8) -> Change {
    Change::Put(key.into(), vec![value])
}

#[test]
fn purchase_and_outbox_commit_together_and_replay_after_restart() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let open = || Ledger::open(dir.path(), 7, Limits::default());
    let db = open()?;
    db.commit(1, 0, &[put("gold", 90)], None)?;
    let purchase = [put("gold", 40), put("sword", 1)];
    let receipt = db.commit(2, 1, &purchase, Some(b"sword-granted"))?;
    assert_eq!(receipt.version, 2);
    assert_eq!(receipt.event_id, Some(1));
    assert!(!receipt.replayed);
    drop(db);
    let db = open()?;
    let view = db.read()?;
    assert_eq!(view.get("gold"), Some([40].as_slice()));
    assert_eq!(view.get("sword"), Some([1].as_slice()));
    let event = Event {
        id: 1,
        operation_id: 2,
        payload: b"sword-granted".to_vec(),
    };
    assert_eq!(db.pending()?, Some(event));
    assert_eq!(db.pending()?, open()?.pending()?);
    assert!(db.ack(1)?);
    assert!(!open()?.ack(1)?);
    assert_eq!(db.read()?.version, view.version);
    db.commit(
        3,
        view.version,
        &[Change::Delete("sword".into())],
        Some(b"sold"),
    )?;
    let replay = db.commit(2, 1, &purchase, Some(b"sword-granted"))?;
    assert!(replay.replayed);
    assert_eq!(replay.version, receipt.version);
    assert_eq!(replay.event_id, receipt.event_id);
    assert_eq!(
        db.commit(2, 1, &purchase, Some(b"other"))
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(db.read()?.get("sword"), None);
    assert_eq!(db.pending()?.unwrap().id, 2);
    assert!(db.ack(2)?);
    assert!(open()?.pending()?.is_none());
    Ok(())
}

#[test]
fn event_only_commits_survive_receipt_eviction_and_acknowledge_in_order() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let limits = Limits {
        max_receipts: 1,
        max_outbox: 2,
        ..Default::default()
    };
    let db = Ledger::open(dir.path(), 12, limits)?;
    let first = db.commit(10, 0, &[], Some(b"open"))?;
    let second = db.commit(11, 1, &[], Some(b"close"))?;
    let a = first.event_id.unwrap();
    let b = second.event_id.unwrap();
    assert!(db.ack(b).is_err());
    assert_eq!(db.pending()?.unwrap().operation_id, 10);
    assert!(db.ack(a)?);
    drop(db);

    let db = Ledger::open(dir.path(), 12, limits)?;
    assert!(!db.ack(a)?);
    assert_eq!(db.pending()?.unwrap().payload, b"close");
    assert!(db.commit(11, 1, &[], Some(b"close"))?.replayed);
    assert!(db.ack(b)?);
    assert!(db.pending()?.is_none());
    assert_eq!(db.read()?.version, 2);
    Ok(())
}

#[test]
fn rejected_batch_and_full_outbox_leave_data_and_id_available() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Ledger::open(
        dir.path(),
        1,
        Limits {
            max_outbox: 1,
            max_keys: 1,
            ..Default::default()
        },
    )?;
    db.commit(3, 0, &[put("wallet", 5)], Some(b"start"))?;
    let op = [put("wallet", 0), Change::Delete("missing".into())];
    assert_eq!(
        db.commit(4, 1, &op, None).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        db.commit(4, 1, &[put("wallet", 0)], Some(b"paid"))
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        db.commit(4, 1, &[put("bonus", 9)], None)
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert!(
        db.commit(4, 1, &[put("wallet", 0), put("wallet", 9)], None)
            .is_err()
    );
    assert!(db.commit(4, 0, &[put("wallet", 1)], None).is_err());
    assert!(db.ack(2).is_err());
    let view = db.read()?;
    assert_eq!(view.version, 1);
    assert_eq!(view.get("wallet"), Some([5].as_slice()));
    assert!(db.ack(1)?);
    let receipt = db.commit(4, 1, &[put("wallet", 0)], Some(b"paid"))?;
    assert_eq!(receipt.event_id, Some(2));
    assert_eq!(db.read()?.version, 2);
    Ok(())
}

#[test]
fn bounded_history_keeps_a_permanent_sequence_floor() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let limits = Limits {
        max_receipts: 1,
        ..Default::default()
    };
    let db = Ledger::open(dir.path(), 1, limits)?;
    db.commit(10, 0, &[put("points", 1)], None)?;
    db.commit(20, 1, &[put("points", 2)], None)?;
    let db = Ledger::open(dir.path(), 1, limits)?;
    for id in [0, 10, 15] {
        assert!(db.commit(id, 2, &[put("points", 1)], None).is_err());
    }
    assert_eq!(db.read()?.version, 2);
    assert_eq!(db.read()?.get("points"), Some([2].as_slice()));
    Ok(())
}

#[test]
fn competing_handles_cannot_lose_updates_or_emit_duplicate_events() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Ledger::open(dir.path(), 1, Limits::default())?;
    let gate = Barrier::new(8);
    for same_request in [true, false] {
        let version = db.read()?.version;
        let results = thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|worker| {
                    let gate = &gate;
                    let db = Ledger::open(dir.path(), 1, Limits::default()).unwrap();
                    scope.spawn(move || {
                        gate.wait();
                        let id = if same_request { 1 } else { worker + 2 };
                        db.commit(id, version, &[put("claim", id as u8)], Some(b"reward"))
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        let successes: Vec<_> = results.iter().filter_map(|r| r.as_ref().ok()).collect();
        assert_eq!(successes.len(), if same_request { 8 } else { 1 });
        assert_eq!(successes.iter().filter(|r| !r.replayed).count(), 1);
        assert_eq!(db.read()?.version, version + 1);
        let event = db.pending()?.unwrap();
        assert_eq!(
            db.read()?.get("claim"),
            Some([event.operation_id as u8].as_slice())
        );
        db.ack(event.id)?;
        assert!(db.pending()?.is_none());
    }
    Ok(())
}

#[test]
fn storage_failure_and_torn_head_never_reauthorize_a_previous_state() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Ledger::open(
        dir.path(),
        8,
        Limits {
            max_bytes: 160,
            ..Default::default()
        },
    )?;
    let path = dir.path().join("transactions");
    db.commit(1, 0, &[put("xp", 3)], None)?;
    let too_large = Change::Put("xp".into(), vec![0; 100]);
    assert_eq!(
        db.commit(2, 1, &[too_large], None).unwrap_err().kind(),
        ErrorKind::FileTooLarge
    );
    fs::create_dir(path.join("8.pending"))?;
    assert!(db.commit(2, 1, &[put("xp", 9)], Some(b"reward")).is_err());
    assert_eq!(db.read()?.version, 1);
    assert!(db.pending()?.is_none());
    fs::remove_dir(path.join("8.pending"))?;
    db.commit(2, 1, &[put("xp", 9)], Some(b"reward"))?;
    fs::write(path.join("8.room"), b"truncated")?;
    assert_eq!(db.read().unwrap_err().kind(), ErrorKind::InvalidData);
    assert!(db.pending().is_err());
    assert!(db.ack(1).is_err());
    assert!(db.commit(2, 1, &[put("xp", 9)], Some(b"reward")).is_err());
    Ok(())
}

#[test]
fn missing_reply_after_process_exit_does_not_duplicate_the_award() -> io::Result<()> {
    const CHILD: &str = "LILTWIRE_AWARD_TEST_CHILD";
    let award = |db: &Ledger| db.commit(13, 0, &[put("gem", 7)], Some(b"award"));
    if let Some(directory) = std::env::var_os(CHILD) {
        let db = Ledger::open(directory, 6, Limits::default())?;
        assert!(!award(&db)?.replayed);
        // The client never receives the reply or an acknowledgement.
        std::process::exit(31);
    }

    let dir = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "missing_reply_after_process_exit_does_not_duplicate_the_award",
        ])
        .env(CHILD, dir.path())
        .status()?;
    assert_eq!(status.code(), Some(31));
    let db = Ledger::open(dir.path(), 6, Limits::default())?;
    let retry = award(&db)?;
    assert!(retry.replayed);
    assert_eq!(retry.version, 1);
    assert_eq!(db.read()?.get("gem"), Some([7].as_slice()));
    assert!(db.ack(retry.event_id.unwrap())?);
    assert!(db.pending()?.is_none());
    Ok(())
}
