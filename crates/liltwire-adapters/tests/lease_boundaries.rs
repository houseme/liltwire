//! Quota and ownership checks using the public in-memory implementations.
use liltwire_adapters::{
    Identity, SessionId,
    online::{MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory},
    outbox::{MemoryOutbox, OutboxEvent, OutboxStore},
};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};

#[tokio::test(start_paused = true)]
async fn renewing_at_the_group_limit_keeps_membership_and_fences_old_updates() -> io::Result<()> {
    let directory = MemoryOnlineDirectory::new();
    let player = Identity {
        region_id: 1,
        realm_id: 12,
        user_id: 7,
        account_id: 18,
        generation: 0,
    };
    let ttl = Duration::from_secs(10);
    let OnlineAdmission::Accepted { lease, .. } = directory
        .acquire(
            SessionId::new_v4(),
            "gateway-a",
            player,
            ttl,
            OnlineAdmissionPolicy::default(),
        )
        .await?
    else {
        panic!("an empty directory must admit its first player");
    };

    for id in 0..64 {
        assert!(directory.track_group(&lease, &format!("room-{id}")).await?);
    }
    assert!(directory.track_group(&lease, "room-0").await?);
    assert_eq!(
        directory
            .track_group(&lease, "extra")
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );

    tokio::time::advance(ttl / 2).await;
    let renewed = directory.renew(&lease, ttl).await?.expect("live lease");
    assert!(!directory.untrack_group(&lease, "room-0").await?);
    assert_eq!(
        directory.group_sessions(1, 12, "room-0").await?,
        std::slice::from_ref(&renewed)
    );
    assert!(directory.untrack_group(&renewed, "room-0").await?);
    assert!(directory.track_group(&renewed, "extra").await?);
    assert!(directory.group_sessions(1, 12, "room-0").await?.is_empty());
    assert_eq!(directory.group_sessions(1, 12, "extra").await?, [renewed]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replay_keeps_the_event_slot_until_the_new_claim_is_acknowledged() -> io::Result<()> {
    let queue = MemoryOutbox::with_capacity(1)?;
    let ttl = Duration::from_secs(5);
    queue
        .append(OutboxEvent::new("quest.finished", [1])?)
        .await?;
    let initial = queue.claim("worker", ttl).await?.expect("new event");
    assert!(queue.dead_letter(&initial).await?);
    let stats = queue.stats().await?;
    assert_eq!((stats.pending, stats.dead), (0, 1));

    let next = OutboxEvent::new("quest.finished", [2])?;
    assert_eq!(
        queue.append(next.clone()).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert!(queue.replay(initial.event.id).await?);
    let replay = queue.claim("worker", ttl).await?.expect("replayed event");
    assert_eq!(replay.event, initial.event);
    assert_ne!(replay.token, initial.token);
    assert!(!queue.ack(&initial).await?);
    assert_eq!(
        queue.append(next.clone()).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert!(queue.ack(&replay).await?);
    queue.append(next.clone()).await?;
    assert_eq!(
        queue.claim("worker", ttl).await?.expect("next event").event,
        next
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn tied_claims_keep_order_and_renewal_replaces_deadline() -> io::Result<()> {
    let queue = MemoryOutbox::new();
    let ttl = Duration::from_secs(1);
    for i in 0..32 {
        queue.append(OutboxEvent::new("event", [i])?).await?;
    }
    let first = queue.claim("a", ttl).await?.unwrap();
    assert_eq!(first.event.payload, [0]);
    assert!(queue.renew(&first, ttl * 3).await?);
    tokio::time::advance(ttl).await;
    for i in 1..32 {
        let claim = queue.claim("b", ttl).await?.unwrap();
        assert_eq!(claim.event.payload, [i]);
        assert!(queue.ack(&claim).await?);
    }
    assert!(queue.claim("b", ttl).await?.is_none());
    tokio::time::advance(ttl * 2).await;
    let retry = queue.claim("b", ttl).await?.unwrap();
    assert_eq!(retry.event, first.event);
    assert!(!queue.ack(&first).await?);
    assert!(queue.ack(&retry).await?);
    assert_eq!(queue.stats().await?.pending, 0);
    Ok(())
}
