//! Verify the high and low halves of realm-scoped identities across real TCP links.
use liltwire::{Tcp, TcpConfig, TcpSession};
use liltwire_cluster::{
    Client, Limits,
    realm::{Realm, WorldClient, WorldNode},
};
use std::{
    io::{self, ErrorKind::*},
    time::Duration,
};
use tokio::time::{advance, pause, resume};

fn world(id: u32, capacity: u32) -> WorldNode {
    WorldNode {
        id,
        capacity,
        backend: format!("world-{id}"),
    }
}

async fn link() -> io::Result<(TcpSession, TcpSession)> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let client = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    Ok((client, listener.accept().await?))
}

async fn socket(realm: &Realm, verified: u32) -> io::Result<TcpSession> {
    let (client, server) = link().await?;
    let realm = realm.clone();
    tokio::spawn(async move { realm.serve_as(server, verified).await });
    Ok(client)
}

async fn node(realm: &Realm, id: u32, local: u32) -> io::Result<WorldClient> {
    WorldClient::register(socket(realm, local).await?, id, local).await
}

#[test]
fn roster_must_be_unambiguous_and_fit_one_packet() {
    for nodes in [
        vec![],
        vec![world(0, 1)],
        vec![world(1, 0)],
        vec![world(1, 1), world(1, 2)],
        vec![
            world(1, 1),
            WorldNode {
                backend: "world-1".into(),
                ..world(2, 1)
            },
        ],
        vec![WorldNode {
            backend: " ".into(),
            ..world(1, 1)
        }],
        vec![
            WorldNode {
                backend: "x".repeat(16384),
                ..world(1, 1)
            },
            WorldNode {
                backend: "y".repeat(1024),
                ..world(2, 1)
            },
        ],
    ] {
        assert!(Realm::new(8, Limits::default(), nodes).is_err());
    }
    assert!(Realm::new(0, Limits::default(), [world(1, 1)]).is_err());
    assert!(
        Realm::new(
            8,
            Limits {
                max_nodes: 1,
                ..Default::default()
            },
            [world(1, 1), world(2, 1)]
        )
        .is_err()
    );
}

#[tokio::test]
async fn registration_checks_realm_world_and_capacity_at_the_authority() -> io::Result<()> {
    let realm = Realm::new(7, Limits::default(), [world(3, 2)])?;
    let (_sender, server) = link().await?;
    assert_eq!(
        realm.serve_as(server, 4).await.unwrap_err().kind(),
        PermissionDenied
    );
    for (scope, world) in [(7, 4), (8, 3)] {
        let stream = socket(&realm, 3).await?;
        assert_eq!(
            WorldClient::register(stream, scope, world)
                .await
                .err()
                .unwrap()
                .kind(),
            PermissionDenied
        );
    }
    // Even using the base transport, registration cannot override the roster.
    for (global_id, capacity) in [((7u64 << 32) | 3, 4), ((8u64 << 32) | 3, 2)] {
        let mut stream = socket(&realm, 3).await?;
        assert!(stream.recv().await?.is_some());
        assert_eq!(
            Client::register(stream, global_id, capacity)
                .await
                .err()
                .unwrap()
                .kind(),
            PermissionDenied
        );
    }
    let mut registered = node(&realm, 7, 3).await?;
    assert_eq!(registered.assign(0).await.unwrap_err().kind(), InvalidInput);
    assert_eq!(registered.assign(1).await?.backend, "world-3");
    assert_eq!(
        node(&realm, 7, 3).await.err().unwrap().kind(),
        AlreadyExists
    );
    Ok(())
}

#[tokio::test]
async fn same_numbers_have_distinct_ownership_storage_and_mailboxes() -> io::Result<()> {
    let left = Realm::new(1, Limits::default(), [world(1, 2), world(2, 1)])?;
    let right = Realm::new(2, Limits::default(), [world(1, 2)])?;
    let mut a = node(&left, 1, 1).await?;
    let mut b = node(&left, 1, 2).await?;
    let mut other = node(&right, 2, 1).await?;
    let first = b.assign(9).await?;
    let second = other.assign(9).await?;
    assert_eq!(first.epoch, second.epoch);
    assert_eq!(first.node, second.node);
    assert_eq!(first.room, second.room);
    assert_ne!(first.owner().room, second.owner().room);
    assert_ne!(first.owner().node, second.owner().node);
    assert_eq!(first.owner().room, (1u64 << 32) | 9);
    assert_eq!(
        other.send(&first, 1, b"foreign").await.unwrap_err().kind(),
        PermissionDenied
    );
    assert_eq!(a.check(&second).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(
        a.client_mut()
            .assign(second.owner().room)
            .await
            .unwrap_err()
            .kind(),
        PermissionDenied
    );
    let mut wrong = first.clone();
    wrong.backend = "world-2".into();
    assert_eq!(
        a.release(&wrong).await.unwrap_err().kind(),
        PermissionDenied
    );
    assert!(b.send(&first, 1, b"blue").await?);
    assert!(!b.send(&first, 1, b"blue").await?);
    assert!(other.poll(&second).await?.is_none());
    let delivery = a.poll(&first).await?.unwrap();
    assert_eq!(delivery.sender, (1u64 << 32) | 2);
    assert_eq!(delivery.payload, b"blue");
    assert_eq!(a.prepare(&first, 2).await.unwrap_err().kind(), WouldBlock);
    a.ack(&first, delivery.receipt).await?;
    a.release(&first).await?;
    assert_eq!(other.lookup(9).await?, second);
    Ok(())
}

#[tokio::test]
async fn scheduling_weights_capacity_and_honors_transfer_reservations() -> io::Result<()> {
    let realm = Realm::new(1, Limits::default(), [world(1, 2), world(2, 4)])?;
    let mut a = node(&realm, 1, 1).await?;
    let mut b = node(&realm, 1, 2).await?;
    let first = a.assign(1).await?;
    assert_eq!(first.node, 1);
    assert_eq!(b.assign(2).await?.node, 2);
    assert_eq!(a.assign(3).await?.node, 2);
    let pending = a.prepare(&first, 2).await?;
    assert_eq!(b.lookup(1).await.unwrap_err().kind(), WouldBlock);
    assert_eq!(b.assign(4).await?.node, 1);
    assert_eq!(b.assign(5).await?.node, 2);
    assert_eq!(b.assign(6).await.unwrap_err().kind(), WouldBlock);
    b.client_mut().ready(pending).await?;
    a.client_mut().commit(pending).await?;
    let active = b.lookup(1).await?;
    assert_eq!(active.backend, "world-2");
    assert_eq!(active.owner(), pending.to);
    b.check(&active).await?;
    assert_eq!(a.check(&first).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(
        b.send(&first, 1, b"old").await.unwrap_err().kind(),
        PermissionDenied
    );
    assert_eq!(a.assign(6).await?.node, 1);
    Ok(())
}

#[tokio::test]
async fn maximum_realm_and_local_ids_survive_a_transfer_without_truncation() -> io::Result<()> {
    let scope = u32::MAX;
    let realm = Realm::new(scope, Limits::default(), [world(1, 1), world(u32::MAX, 1)])?;
    let mut source = node(&realm, scope, 1).await?;
    let mut target = node(&realm, scope, u32::MAX).await?;
    let first = source.assign(u32::MAX).await?;
    assert_eq!(first.owner().room, u64::MAX);
    assert_eq!(first.owner().node, 0xffff_ffff_0000_0001);
    let transfer = source.prepare(&first, u32::MAX).await?;
    assert_eq!(transfer.to.node, u64::MAX);
    target.client_mut().ready(transfer).await?;
    let committed = source.client_mut().commit(transfer).await?;
    let route = target.lookup(u32::MAX).await?;
    assert_eq!(route.owner(), committed);
    assert_eq!(route.backend, "world-4294967295");
    target.check(&route).await?;
    target.release(&route).await
}

#[tokio::test]
async fn expired_owner_is_unroutable_until_explicit_recovery() -> io::Result<()> {
    let realm = Realm::new(5, Limits::default(), [world(1, 1), world(2, 1)])?;
    let mut a = node(&realm, 5, 1).await?;
    let first = a.assign(12).await?;
    let mut b = node(&realm, 5, 2).await?;
    drop(a);
    pause();
    advance(Duration::from_secs(20)).await;
    resume();
    b.heartbeat().await?;
    pause();
    advance(Duration::from_secs(11)).await;
    resume();
    assert_eq!(b.lookup(12).await.unwrap_err().kind(), NotConnected);
    assert_eq!(b.inspect(12).await?, first);
    let mut replacement = node(&realm, 5, 1).await?;
    assert_eq!(
        replacement.check(&first).await.unwrap_err().kind(),
        NotConnected
    );
    let restored = b.recover(&first).await?;
    assert_eq!(restored.node, 2);
    assert!(restored.epoch > first.epoch);
    assert_eq!(
        replacement
            .send(&first, 1, b"old")
            .await
            .unwrap_err()
            .kind(),
        PermissionDenied
    );
    b.check(&restored).await
}

#[tokio::test]
async fn sealed_roster_must_restore_with_the_same_scope_and_known_owners() -> io::Result<()> {
    let realm = Realm::new(7, Limits::default(), [world(1, 2)])?;
    let mut old = node(&realm, 7, 1).await?;
    let route = old.assign(42).await?;
    let snapshot = realm.seal()?;
    let limits = Limits {
        first_epoch: 100,
        ..Default::default()
    };
    assert!(liltwire_cluster::Coordinator::restore(limits, &snapshot).is_err());
    assert!(Realm::restore(8, limits, [world(1, 2)], &snapshot).is_err());
    assert!(Realm::restore(7, limits, [world(2, 2)], &snapshot).is_err());
    let fresh = Realm::restore(7, limits, [world(1, 2), world(2, 2)], &snapshot)?;
    let mut current = node(&fresh, 7, 2).await?;
    assert_eq!(current.inspect(42).await?, route);
    let replacement = current.recover(&route).await?;
    assert_eq!((replacement.epoch, replacement.node), (100, 2));
    current.check(&replacement).await
}

#[tokio::test]
async fn incremental_realm_keeps_scope_and_fences_reused_node_ids() -> io::Result<()> {
    use liltwire_cluster::OpenMode;
    let tmp = tempfile::tempdir()?;
    let open =
        |id, mode| Realm::incremental(id, Limits::default(), [world(1, 3)], tmp.path(), mode);
    let r = open(7, OpenMode::Create)?;
    let (client, server) = link().await?;
    let service = r.clone();
    let task = tokio::spawn(async move { service.serve_as(server, 1).await });
    let mut c = WorldClient::register(client, 7, 1).await?;
    let route = c.assign(5).await?;
    c.client_mut()
        .write_value(route.owner(), 0, b"state")
        .await?;
    let at = r.stats()?.revision;
    drop(c);
    task.await??;
    drop(r);
    assert!(open(8, OpenMode::Resume(at)).is_err());
    let restored = open(7, OpenMode::Resume(at))?;
    let mut fresh = node(&restored, 7, 1).await?;
    assert!(fresh.check(&route).await.is_err());
    let assignment = fresh.recover(&route).await?;
    assert_eq!(
        fresh.client_mut().read_value(assignment.owner()).await?,
        (1, b"state".to_vec())
    );
    Ok(())
}
