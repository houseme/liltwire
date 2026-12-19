//! Verify registry capacity, ticket rotation and the ordering of concurrent submissions.
use liltwire_gateway::identity::{PlayerSession, SessionRegistry};
use std::{
    io::{self, ErrorKind},
    sync::{Arc, Barrier, mpsc},
    thread,
    time::Duration,
};

const GRACE: Duration = Duration::from_secs(20);
fn new_registry() -> SessionRegistry {
    SessionRegistry::new(2, GRACE).unwrap()
}
fn login(registry: &SessionRegistry, player: u64) -> io::Result<PlayerSession> {
    registry.login(
        b"valid",
        |input| {
            assert_eq!(input, b"valid");
            Ok(player)
        },
        4,
    )
}

#[test]
fn validates_limits_and_redacts_verifier_failures() {
    for (players, ttl) in [(0, GRACE), (1, Duration::ZERO), (1, Duration::MAX)] {
        assert!(SessionRegistry::new(players, ttl).is_err());
    }
    let registry = new_registry();
    let rejected = registry.login(
        b"invalid",
        |_| Err(io::Error::other("sensitive verifier details")),
        1,
    );
    let error = rejected.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert!(!error.to_string().contains("sensitive"));
    assert!(registry.login(b"", |_| panic!(), 1).is_err());
    assert!(registry.login(b"valid", |_| Ok(7), 0).is_err());
    assert!(login(&registry, 0).is_err());
    let first = login(&registry, 7).unwrap();
    assert_eq!(
        login(&registry, 7).err().unwrap().kind(),
        ErrorKind::AlreadyExists
    );
    let _second = login(&registry, 8).unwrap();
    assert_eq!(
        login(&registry, 9).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    let ticket = *first.ticket();
    first.logout();
    assert!(registry.resume(7, &ticket).is_err());
    let _third = login(&registry, 9).unwrap();
}

#[test]
fn takeover_preserves_only_admitted_inputs_and_fences_old_handle() {
    let registry = new_registry();
    let old = login(&registry, 1).unwrap();
    let ticket = *old.ticket();
    assert!(!old.submit(0, || panic!()).unwrap());
    assert!(old.submit(5, || Ok(())).unwrap());
    assert!(old.submit(6, || Err(ErrorKind::WouldBlock.into())).is_err());
    assert_eq!(old.last_sequence(), 5);
    assert!(registry.resume_in_room(1, &ticket, 3).is_err());
    assert!(registry.resume(1, &ticket[..31]).is_err());
    let other = login(&registry, 2).unwrap();
    assert!(registry.resume(2, &ticket).is_err());
    assert!(registry.resume(1, other.ticket()).is_err());
    assert!(old.is_current() && other.is_current());
    let current = registry.resume_in_room(1, &ticket, 4).unwrap();
    assert!(current.generation() > old.generation());
    assert_eq!(
        (current.player(), current.room(), current.last_sequence()),
        (1, 4, 5)
    );
    assert!(!old.is_current());
    assert!(old.submit(6, || panic!()).is_err());
    old.logout();
    assert!(current.is_current());
    assert!(registry.resume(1, &ticket).is_err());
    assert!(!current.submit(4, || panic!()).unwrap());
    assert!(!current.submit(5, || panic!()).unwrap());
    assert!(current.submit(6, || Ok(())).unwrap());
    let rotated = *current.ticket();
    drop(current);
    assert_eq!(registry.resume(1, &rotated).unwrap().last_sequence(), 6);
}

#[tokio::test(start_paused = true)]
async fn deadline_is_measured_from_disconnect_and_cannot_be_refreshed_by_a_stale_drop() {
    let registry = SessionRegistry::new(1, GRACE).unwrap();
    let old = login(&registry, 1).unwrap();
    tokio::time::advance(GRACE * 2).await;
    let active = registry.resume(1, old.ticket()).unwrap();
    let ticket = *active.ticket();
    drop(active);
    tokio::time::advance(GRACE - Duration::from_millis(1)).await;
    drop(old);
    assert!(registry.resume_in_room(1, &ticket, 5).is_err());
    assert_eq!(
        login(&registry, 2).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(registry.resume(1, &ticket).is_err());
    let next = login(&registry, 1).unwrap();
    assert!(registry.resume(1, &ticket).is_err());
    assert!(next.is_current());
}

#[tokio::test(start_paused = true)]
async fn successful_resume_removes_old_deadline() {
    let registry = SessionRegistry::new(1, GRACE).unwrap();
    let first = login(&registry, 1).unwrap();
    let ticket = *first.ticket();
    drop(first);
    tokio::time::advance(GRACE / 2).await;
    let second = registry.resume(1, &ticket).unwrap();
    tokio::time::advance(GRACE).await;
    assert_eq!(
        login(&registry, 2).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    assert!(second.is_current());
    drop(second);
    tokio::time::advance(GRACE).await;
    assert!(login(&registry, 2).is_ok());
}

#[test]
fn only_one_concurrent_redemption_wins() {
    let registry = new_registry();
    let first = login(&registry, 1).unwrap();
    let ticket = *first.ticket();
    let start = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let registry = registry.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                registry.resume(1, &ticket)
            })
        })
        .collect();
    let winners: Vec<_> = handles
        .into_iter()
        .filter_map(|h| h.join().unwrap().ok())
        .collect();
    assert_eq!(winners.len(), 1);
    assert!(!first.is_current());
    assert!(winners[0].is_current());
}

#[test]
fn takeover_and_successful_enqueue_have_a_single_order() {
    let registry = new_registry();
    let first = login(&registry, 1).unwrap();
    let ticket = *first.ticket();
    let (tx, rx) = mpsc::channel();
    let (release, waiting) = mpsc::channel();
    let writer = thread::spawn(move || {
        first.submit(1, || {
            tx.send(()).unwrap();
            waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
    });
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let other = login(&registry, 2).unwrap();
    let reader = thread::spawn(move || registry.resume(1, &ticket));
    release.send(()).unwrap();
    assert!(writer.join().unwrap().unwrap());
    let second = reader.join().unwrap().unwrap();
    assert_eq!(second.last_sequence(), 1);
    assert!(other.is_current());
}
