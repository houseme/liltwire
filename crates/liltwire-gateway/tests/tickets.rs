use liltwire_gateway::identity::{DuplicateLogin, Identity, SessionRegistry, TicketPolicy};
use std::{
    io::{self, ErrorKind},
    sync::{Arc, Barrier},
    thread,
    time::Duration,
};
use tokio::time::advance;

const ROOM: u64 = 7;
const GRACE: Duration = Duration::from_secs(120);
fn identity(user_id: u64) -> Identity {
    Identity {
        account_id: 4,
        user_id,
        region_id: 1,
        realm_id: 1,
        generation: 2,
    }
}
fn registry(capacity: usize) -> SessionRegistry {
    SessionRegistry::ticketed(capacity, GRACE, TicketPolicy::default()).unwrap()
}

#[test]
fn ticket_policy_and_scope_are_checked_before_issuance() -> io::Result<()> {
    for bad in [
        Duration::ZERO,
        Duration::from_millis(1250),
        Duration::from_secs(3601),
    ] {
        for policy in [
            TicketPolicy {
                login_ttl: bad,
                ..Default::default()
            },
            TicketPolicy {
                reconnect_ttl: bad,
                ..Default::default()
            },
        ] {
            assert!(SessionRegistry::ticketed(1, GRACE, policy).is_err());
        }
    }
    let r = registry(1);
    assert!(r.login(b"credential", |_| Ok(1), ROOM).is_err());
    assert!(r.issue_login(identity(0), ROOM, 0).is_err());
    assert!(r.issue_login(identity(1), 0, 0).is_err());
    assert!(
        r.issue_login(
            Identity {
                region_id: 2,
                ..identity(1)
            },
            ROOM,
            0
        )
        .is_err()
    );
    assert!(
        r.issue_login(
            Identity {
                realm_id: 2,
                ..identity(1)
            },
            ROOM,
            0
        )
        .is_err()
    );
    let ticket = r.issue_login(identity(1), ROOM, 4)?;
    assert!(r.login_ticket(ticket.as_bytes(), ROOM + 1).is_err());
    assert!(r.resume(1, ticket.as_bytes()).is_err());
    assert!(registry(1).login_ticket(ticket.as_bytes(), ROOM).is_err());
    let player = r.login_ticket(ticket.as_bytes(), ROOM)?;
    assert_eq!(player.identity(), Some(identity(1)));
    assert_eq!(player.last_sequence(), 4);
    assert!(r.login_ticket(player.ticket(), ROOM).is_err());
    player.logout();
    assert!(r.login_ticket(ticket.as_bytes(), ROOM).is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn expiry_capacity_and_duplicate_rejection_do_not_burn_tickets() -> io::Result<()> {
    let r = registry(1);
    let expired = r.issue_login(identity(1), ROOM, 0)?;
    assert!(
        matches!(r.issue_login(identity(2), ROOM, 0), Err(e) if e.kind() == ErrorKind::WouldBlock)
    );
    advance(Duration::from_secs(60)).await;
    assert!(r.login_ticket(expired.as_bytes(), ROOM).is_err());
    let a = r.issue_login(identity(1), ROOM, 0)?;
    let current = r.login_ticket(a.as_bytes(), ROOM)?;
    let b = r.issue_login(identity(2), ROOM, 0)?;
    assert!(
        matches!(r.login_ticket(b.as_bytes(), ROOM), Err(e) if e.kind() == ErrorKind::WouldBlock)
    );
    current.logout();
    let current = r.login_ticket(b.as_bytes(), ROOM)?;
    let second = r.issue_login(identity(2), ROOM, 0)?;
    assert!(
        matches!(r.login_ticket(second.as_bytes(), ROOM), Err(e) if e.kind() == ErrorKind::AlreadyExists)
    );
    current.logout();
    r.login_ticket(second.as_bytes(), ROOM)?.logout();
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn renewal_is_independent_of_the_writer_and_disconnect_deadlines() -> io::Result<()> {
    let r = SessionRegistry::ticketed(
        1,
        GRACE,
        TicketPolicy {
            reconnect_ttl: Duration::from_secs(10),
            ..Default::default()
        },
    )?;
    let login = r.issue_login(identity(1), ROOM, 8)?;
    let mut session = r.login_ticket(login.as_bytes(), ROOM)?;
    let old = *session.ticket();
    let generation = session.generation();
    advance(Duration::from_secs(9)).await;
    assert!(session.renew_ticket(login.as_bytes()).is_err());
    assert_eq!(session.renew_ticket(&old)?, 10);
    assert!(session.renew_ticket(&old).is_err());
    assert!(r.resume(1, &old).is_err());
    assert_eq!(session.generation(), generation);
    assert_eq!(session.last_sequence(), 8);
    let new = *session.ticket();
    advance(Duration::from_secs(2)).await;
    let mut resumed = r.resume(1, &new)?;
    session.revoked().await;
    assert!(session.renew_ticket(&new).is_err());
    let latest = *resumed.ticket();
    advance(Duration::from_secs(10)).await;
    assert!(resumed.renew_ticket(&latest).is_err());
    assert!(r.resume(1, &latest).is_err());
    assert!(resumed.submit(9, || Ok(()))?);
    drop(resumed);
    let next = r.issue_login(identity(2), ROOM, 0)?;
    r.login_ticket(next.as_bytes(), ROOM)?.logout();
    Ok(())
}

#[test]
fn concurrent_login_ticket_redemption_has_one_winner() -> io::Result<()> {
    let r = registry(2);
    let login = Arc::new(r.issue_login(identity(1), ROOM, 0)?);
    let barrier = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let (r, ticket, gate) = (r.clone(), login.clone(), barrier.clone());
            thread::spawn(move || {
                gate.wait();
                if let Ok(session) = r.login_ticket(ticket.as_bytes(), ROOM) {
                    session.logout();
                    true
                } else {
                    false
                }
            })
        })
        .collect();
    assert_eq!(
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|ok| *ok)
            .count(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn replacement_fences_older_accounts_and_preserves_progress() -> io::Result<()> {
    let r = SessionRegistry::ticketed(
        2,
        GRACE,
        TicketPolicy {
            duplicate: DuplicateLogin::KickExisting,
            ..Default::default()
        },
    )?;
    let login = r.issue_login(identity(1), ROOM, 0)?;
    let a = r.login_ticket(login.as_bytes(), ROOM)?;
    a.submit(12, || Ok(()))?;
    let other = r.issue_login(
        Identity {
            account_id: 5,
            ..identity(1)
        },
        ROOM,
        0,
    )?;
    assert!(r.login_ticket(other.as_bytes(), ROOM).is_err());
    let replacement = r.issue_login(identity(1), ROOM, 1)?;
    let b = r.login_ticket(replacement.as_bytes(), ROOM)?;
    a.revoked().await;
    assert!(!a.is_current());
    assert!(a.submit(13, || panic!()).is_err());
    assert!(r.resume(1, a.ticket()).is_err());
    drop(a);
    assert_eq!(b.last_sequence(), 12);
    assert!(b.is_current());
    Ok(())
}

#[test]
fn account_floor_fences_active_disconnected_and_unredeemed_credentials() -> io::Result<()> {
    let r = registry(3);
    let active = r.issue_login(identity(1), ROOM, 0)?;
    let player = r.login_ticket(active.as_bytes(), ROOM)?;
    let offline = r.issue_login(identity(2), ROOM, 0)?;
    let disconnected = r.login_ticket(offline.as_bytes(), ROOM)?;
    let key = *disconnected.ticket();
    drop(disconnected);
    let pending = r.issue_login(identity(3), ROOM, 0)?;
    let next = Identity {
        generation: 3,
        ..identity(4)
    };
    let valid = r.issue_login(next, ROOM, 0)?;
    let current = r.login_ticket(valid.as_bytes(), ROOM)?;
    assert_eq!(r.revoke_before(4, 3)?, 2);
    assert_eq!(r.revoke_before(4, 2)?, 0);
    assert!(!player.is_current());
    assert!(r.resume(2, &key).is_err());
    assert!(r.login_ticket(pending.as_bytes(), ROOM).is_err());
    assert!(r.issue_login(identity(1), ROOM, 0).is_err());
    assert!(current.is_current());
    Ok(())
}

#[test]
fn a_new_grant_reclaims_a_disconnected_seat_without_rewinding_progress() -> io::Result<()> {
    let r = registry(1);
    let original = r.issue_login(identity(1), ROOM, 3)?;
    let writer = r.login_ticket(original.as_bytes(), ROOM)?;
    assert!(writer.submit(15, || Ok(()))?);
    let stale = *writer.ticket();
    let grant = r.issue_login(identity(1), ROOM, 4)?;
    assert!(
        matches!(r.login_ticket(grant.as_bytes(), ROOM), Err(e) if e.kind() == ErrorKind::AlreadyExists)
    );
    drop(writer);
    assert_eq!(r.online_generation(1), None);
    let replacement = r.login_ticket(grant.as_bytes(), ROOM)?;
    assert_eq!(replacement.last_sequence(), 15);
    assert!(r.resume(1, &stale).is_err());
    assert_eq!(r.online_generation(1), Some(replacement.generation()));
    Ok(())
}

#[test]
fn inspecting_reconnect_never_renews_or_accepts_a_rotated_ticket() -> io::Result<()> {
    let r = registry(1);
    let login = r.issue_login(identity(1), ROOM, 0)?;
    let mut current = r.login_ticket(login.as_bytes(), ROOM)?;
    let old = *current.ticket();
    assert!(r.inspect_ticket(&old, ROOM, None).is_err());
    assert!(r.inspect_ticket(&old, ROOM + 1, Some(1)).is_err());
    assert!(r.inspect_ticket(&old, ROOM, Some(2)).is_err());
    assert_eq!(r.inspect_ticket(&old, ROOM, Some(1))?.0, identity(1));
    current.renew_ticket(&old)?;
    assert!(r.inspect_ticket(&old, ROOM, Some(1)).is_err());
    assert!(r.inspect_ticket(current.ticket(), ROOM, Some(1)).is_ok());
    current.logout();
    Ok(())
}

#[test]
fn revocation_capacity_never_evicts_an_existing_floor() -> io::Result<()> {
    let r = SessionRegistry::ticketed(
        1,
        GRACE,
        TicketPolicy {
            max_account_versions: 1,
            ..Default::default()
        },
    )?;
    r.revoke_before(1, 0)?;
    r.revoke_before(4, 3)?;
    assert_eq!(
        r.revoke_before(7, 2).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    r.revoke_before(4, 4)?;
    assert!(
        r.issue_login(
            Identity {
                generation: 3,
                ..identity(1)
            },
            ROOM,
            0
        )
        .is_err()
    );
    Ok(())
}
