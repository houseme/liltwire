//! Loopback RPC tests. Expiry tests advance only Tokio's monotonic clock.
use liltwire::{Tcp, TcpConfig, TcpSession};
use liltwire_cluster::{Client, Coordinator, Limits, MAX_PAYLOAD};
use std::{
    io::{self, ErrorKind::*},
    time::Duration,
};
use tokio::time::{advance, pause, resume};

async fn sockets() -> io::Result<(TcpSession, TcpSession)> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let client = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    Ok((client, listener.accept().await?))
}

async fn node(directory: &Coordinator, id: u64, capacity: u32) -> io::Result<Client> {
    let (client, server) = sockets().await?;
    let directory = directory.clone();
    tokio::spawn(async move { directory.serve_as(server, id).await });
    Client::register(client, id, capacity).await
}

async fn advance_seconds(seconds: u64) {
    pause();
    advance(Duration::from_secs(seconds)).await;
    resume();
}

#[tokio::test]
async fn authenticated_node_registration_and_placement() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        max_nodes: 2,
        ..Limits::default()
    })?;
    let (client, server) = sockets().await?;
    let clone = directory.clone();
    tokio::spawn(async move { clone.serve_as(server, 8).await });
    assert_eq!(
        Client::register(client, 7, 1).await.err().unwrap().kind(),
        PermissionDenied
    );
    let mut a = node(&directory, 1, 2).await?;
    let mut b = node(&directory, 2, 3).await?;
    assert_eq!(
        node(&directory, 2, 2).await.err().unwrap().kind(),
        AlreadyExists
    );
    assert_eq!(
        node(&directory, 3, 2).await.err().unwrap().kind(),
        WouldBlock
    );
    let r = a.assign(1).await?;
    assert_eq!(r.node, 1);
    assert_eq!(b.assign(2).await?.node, 2);
    assert_eq!(a.assign(3).await?.node, 2);
    assert_eq!(b.assign(4).await?.node, 1);
    assert_eq!(a.assign(5).await?.node, 2);
    assert_eq!(b.assign(6).await.unwrap_err().kind(), WouldBlock);
    assert_eq!(b.release(r).await.unwrap_err().kind(), PermissionDenied);
    a.release(r).await?;
    let fresh = b.assign(1).await?;
    assert!(fresh.epoch > r.epoch);
    assert_eq!(a.check(r).await.unwrap_err().kind(), PermissionDenied);
    a.check(fresh).await
}

#[tokio::test]
async fn commit_requires_destination_ready_and_rejects_stale_reservations() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut a = node(&directory, 1, 1).await?;
    let mut b = node(&directory, 2, 1).await?;
    let r = a.assign(8).await?;
    let t = a.prepare(r, 2).await?;
    b.validate_transfer(t).await?;
    assert_eq!(
        a.validate_transfer(t).await.unwrap_err().kind(),
        PermissionDenied
    );
    assert_eq!(b.lookup(8).await.unwrap_err().kind(), WouldBlock);
    assert_eq!(
        a.send(r, 1, b"frozen").await.unwrap_err().kind(),
        WouldBlock
    );
    assert_eq!(a.commit(t).await.unwrap_err().kind(), WouldBlock);
    assert_eq!(a.ready(t).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(b.assign(9).await.unwrap_err().kind(), WouldBlock);
    b.ready(t).await?;
    assert_eq!(b.commit(t).await.unwrap_err().kind(), PermissionDenied);
    a.abort(t).await?;
    assert_eq!(b.validate_transfer(t).await.unwrap_err().kind(), NotFound);
    assert_eq!(a.lookup(8).await?, r);
    let next = a.prepare(r, 2).await?;
    assert!(next.to.epoch > t.to.epoch);
    assert_eq!(b.ready(t).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(a.abort(t).await.unwrap_err().kind(), PermissionDenied);
    b.ready(next).await?;
    assert_eq!(a.commit(next).await?, next.to);
    assert_eq!(b.lookup(8).await?, next.to);
    assert_eq!(a.check(r).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(
        a.send(r, 1, b"old").await.unwrap_err().kind(),
        PermissionDenied
    );
    b.check(next.to).await?;
    assert_eq!(a.assign(9).await?.node, 1);
    Ok(())
}

#[tokio::test]
async fn expired_lease_cannot_be_resurrected_by_reusing_a_node_id() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        max_queued_bytes: 4,
        ..Limits::default()
    })?;
    let mut a = node(&directory, 1, 1).await?;
    let mut b = node(&directory, 2, 1).await?;
    let old = a.assign(3).await?;
    assert!(b.send(old, 1, b"lost").await?);
    advance_seconds(18).await;
    b.heartbeat().await?;
    advance_seconds(15).await;
    assert!(a.heartbeat().await.is_err());
    let mut replacement = node(&directory, 1, 1).await?;
    assert_eq!(b.lookup(3).await.unwrap_err().kind(), NotConnected);
    assert_eq!(replacement.inspect(3).await?, old);
    assert_eq!(
        replacement.assign(3).await.unwrap_err().kind(),
        AlreadyExists
    );
    let new = replacement.recover(old).await?;
    assert!(new.epoch > old.epoch);
    assert!(replacement.poll(new).await?.is_none());
    assert_eq!(b.recover(old).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(b.recover(new).await.unwrap_err().kind(), WouldBlock);
    assert!(b.send(new, 1, b"live").await?);
    Ok(())
}

#[tokio::test]
async fn prepare_expiry_and_lease_expiry_release_reserved_capacity() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        transfer_timeout: Duration::from_secs(20),
        ..Limits::default()
    })?;
    let mut a = node(&directory, 1, 1).await?;
    let mut b = node(&directory, 2, 1).await?;
    let r = a.assign(3).await?;
    let first = a.prepare(r, 2).await?;
    advance_seconds(21).await;
    assert_eq!(b.ready(first).await.unwrap_err().kind(), NotFound);
    a.heartbeat().await?;
    let second = a.prepare(r, 2).await?;
    b.ready(second).await?;
    advance_seconds(10).await;
    assert_eq!(a.commit(second).await.unwrap_err().kind(), NotFound);
    a.check(r).await?;
    let mut b = node(&directory, 2, 1).await?;
    let third = a.prepare(r, 2).await?;
    b.ready(third).await?;
    advance_seconds(12).await;
    b.heartbeat().await?;
    advance_seconds(9).await;
    assert_eq!(b.lookup(3).await.unwrap_err().kind(), NotConnected);
    assert!(b.recover(r).await?.epoch > third.to.epoch);
    Ok(())
}

#[tokio::test]
async fn renewed_nodes_and_replaced_transfers_keep_their_own_deadlines() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        lease_duration: Duration::from_secs(30),
        transfer_timeout: Duration::from_secs(20),
        ..Limits::default()
    })?;
    let mut source = node(&directory, 1, 2).await?;
    let first = source.assign(1).await?;
    let second = source.assign(2).await?;
    let mut target = node(&directory, 2, 2).await?;
    let cancelled = source.prepare(first, 2).await?;
    let committed = source.prepare(second, 2).await?;
    target.ready(committed).await?;
    source.commit(committed).await?;
    source.abort(cancelled).await?;

    advance_seconds(15).await;
    source.heartbeat().await?;
    target.heartbeat().await?;
    let replacement = source.prepare(first, 2).await?;
    advance_seconds(16).await;
    // Both original reservations and both original node deadlines have passed.
    target.ready(replacement).await?;
    assert_eq!(source.lookup(1).await.unwrap_err().kind(), WouldBlock);
    target.check(committed.to).await?;
    advance_seconds(5).await;
    assert_eq!(
        source.commit(replacement).await.unwrap_err().kind(),
        NotFound
    );
    source.check(first).await?;
    let retry = source.prepare(first, 2).await?;
    target.ready(retry).await?;
    assert_eq!(source.commit(retry).await?, retry.to);
    assert_eq!(target.assign(3).await?.node, 1);
    Ok(())
}

#[tokio::test]
async fn per_epoch_mail_is_bounded_deduplicated_and_acknowledged_in_order() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        messages_per_room: 2,
        max_queued_bytes: 6,
        ..Limits::default()
    })?;
    let mut a = node(&directory, 1, 1).await?;
    let mut b = node(&directory, 2, 1).await?;
    let r = a.assign(9).await?;
    assert_eq!(
        b.send(r, 1, &[0; MAX_PAYLOAD + 1])
            .await
            .unwrap_err()
            .kind(),
        InvalidInput
    );
    assert!(b.send(r, 1, b"abc").await?);
    assert!(!b.send(r, 1, b"abc").await?);
    assert_eq!(b.send(r, 2, b"defg").await.unwrap_err().kind(), WouldBlock);
    assert!(b.send(r, 2, b"de").await?);
    assert_eq!(b.send(r, 3, b"f").await.unwrap_err().kind(), WouldBlock);
    assert_eq!(b.poll(r).await.unwrap_err().kind(), PermissionDenied);
    assert_eq!(a.prepare(r, 2).await.unwrap_err().kind(), WouldBlock);
    assert_eq!(a.release(r).await.unwrap_err().kind(), WouldBlock);
    let head = a.poll(r).await?.unwrap();
    assert_eq!(head.sender, 2);
    assert_eq!(head.payload, b"abc");
    assert_eq!(
        a.ack(r, head.receipt + 1).await.unwrap_err().kind(),
        PermissionDenied
    );
    assert_eq!(a.poll(r).await?.unwrap(), head);
    a.ack(r, head.receipt).await?;
    assert!(!b.send(r, 1, b"abc").await?);
    let next = a.poll(r).await?.unwrap();
    assert_eq!(next.payload, b"de");
    a.ack(r, next.receipt).await?;
    assert!(a.poll(r).await?.is_none());
    assert!(b.send(r, 3, b"f").await?);
    Ok(())
}

#[tokio::test]
async fn reused_sender_id_starts_a_new_sequence_without_losing_older_mail() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut receiver = node(&directory, 1, 1).await?;
    let mut sender = node(&directory, 2, 1).await?;
    let owner = receiver.assign(10).await?;
    assert!(sender.send(owner, 99, b"old").await?);
    let original = receiver.poll(owner).await?.unwrap();
    drop(sender);

    // Keep the room alive while the old sender's registration expires.
    advance_seconds(20).await;
    receiver.heartbeat().await?;
    advance_seconds(11).await;
    let mut replacement = node(&directory, 2, 1).await?;
    assert!(replacement.send(owner, 1, b"new").await?);
    assert!(!replacement.send(owner, 1, b"duplicate").await?);
    assert_eq!(receiver.poll(owner).await?.unwrap(), original);
    receiver.ack(owner, original.receipt).await?;
    let next = receiver.poll(owner).await?.unwrap();
    assert_eq!(next.sender, original.sender);
    assert_ne!(next.sender_lease, original.sender_lease);
    assert_eq!(next.payload, b"new");
    assert_eq!(
        receiver
            .ack(owner, original.receipt)
            .await
            .unwrap_err()
            .kind(),
        PermissionDenied
    );
    receiver.ack(owner, next.receipt).await?;
    receiver.release(owner).await
}

#[tokio::test]
async fn abort_preserves_the_sequence_watermark_but_commit_starts_a_new_epoch() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut source = node(&directory, 1, 1).await?;
    let mut target = node(&directory, 2, 1).await?;
    let mut sender = node(&directory, 3, 1).await?;
    let owner = source.assign(42).await?;
    assert!(sender.send(owner, 7, b"complete").await?);
    let delivery = source.poll(owner).await?.unwrap();
    source.ack(owner, delivery.receipt).await?;

    let cancelled = source.prepare(owner, 2).await?;
    target.ready(cancelled).await?;
    source.abort(cancelled).await?;
    assert!(!sender.send(owner, 7, b"replayed").await?);
    assert!(source.poll(owner).await?.is_none());

    let retry = source.prepare(owner, 2).await?;
    target.ready(retry).await?;
    let moved = source.commit(retry).await?;
    assert_eq!(
        sender.send(owner, 8, b"stale").await.unwrap_err().kind(),
        PermissionDenied
    );
    assert!(sender.send(moved, 1, b"fresh").await?);
    let fresh = target.poll(moved).await?.unwrap();
    assert_eq!(fresh.sender_lease, delivery.sender_lease);
    assert_eq!(fresh.payload, b"fresh");
    target.ack(moved, fresh.receipt).await
}

#[tokio::test]
async fn epoch_exhaustion_cannot_roll_over_or_leak_slots() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        first_epoch: u64::MAX,
        last_epoch: u64::MAX,
        ..Limits::default()
    })?;
    let mut a = node(&directory, 1, 1).await?;
    let _b = node(&directory, 2, 1).await?;
    let r = a.assign(4).await?;
    assert_eq!(r.epoch, u64::MAX);
    assert_eq!(a.prepare(r, 2).await.unwrap_err().kind(), StorageFull);
    a.check(r).await?;
    a.release(r).await?;
    assert_eq!(a.assign(4).await.unwrap_err().kind(), StorageFull);
    Ok(())
}

#[tokio::test]
async fn invalid_request_cannot_allocate_a_lease_or_exceed_the_wire_budget() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    for packet in [
        vec![0, 0, 1, 1],
        vec![1, 0, 1, 1, 0],
        vec![1; MAX_PAYLOAD + 129],
    ] {
        let (mut client, server) = sockets().await?;
        client.try_send(packet.into(), liltwire::Policy::Required)?;
        assert_eq!(
            directory.serve(server).await.unwrap_err().kind(),
            InvalidData
        );
    }
    let mut a = node(&directory, 1, 1).await?;
    let r = a.assign(1).await?;
    let payload = vec![255; MAX_PAYLOAD];
    assert!(a.send(r, 1, &payload).await?);
    assert_eq!(a.poll(r).await?.unwrap().payload, payload);
    Ok(())
}

#[tokio::test]
async fn cancelled_rpc_cannot_corrupt_the_next_request() -> io::Result<()> {
    let (socket, mut server) = sockets().await?;
    // Emulate the successful registration response, then withhold the heartbeat.
    let peer = async {
        assert!(server.recv().await?.is_some());
        server.try_send(vec![1, 0, 0].into(), liltwire::Policy::Required)?;
        io::Result::Ok(())
    };
    let (mut client, ()) = tokio::try_join!(Client::register(socket, 7, 1), peer)?;
    tokio::select! {
        result = client.heartbeat() => panic!("unexpected heartbeat result: {result:?}"),
        packet = server.recv() => assert!(packet?.is_some()),
    }
    assert_eq!(client.heartbeat().await.unwrap_err().kind(), NotConnected);
    Ok(())
}

#[tokio::test]
async fn conflicting_network_writers_cannot_both_win() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut a = node(&directory, 1, 1).await?;
    let mut b = node(&directory, 2, 1).await?;
    let (left, right) = tokio::join!(a.assign(73), b.assign(73));
    let owner = match (left, right) {
        (Ok(grant), Err(error)) | (Err(error), Ok(grant)) => {
            assert_eq!(error.kind(), AlreadyExists);
            grant
        }
        _ => panic!("expected a single owner"),
    };
    assert_eq!(owner.node, 1);

    // A migration cannot skip an in-flight accepted delivery. Conversely a
    // message racing with a successful reservation must be rejected.
    let (reservation, delivery) = tokio::join!(a.prepare(owner, 2), b.send(owner, 1, b"race"));
    match (reservation, delivery) {
        (Ok(transfer), Err(error)) => {
            assert_eq!(error.kind(), WouldBlock);
            a.abort(transfer).await?;
            assert!(a.poll(owner).await?.is_none());
        }
        (Err(error), Ok(true)) => {
            assert_eq!(error.kind(), WouldBlock);
            assert_eq!(a.poll(owner).await?.unwrap().payload, b"race");
        }
        _ => panic!("expected one of admission or transfer to win"),
    }
    Ok(())
}

#[tokio::test]
async fn seal_requires_drain_and_restore_never_revives_old_leases() -> io::Result<()> {
    use liltwire_cluster::DirectorySnapshot;
    let directory = Coordinator::new(Limits::default())?;
    let mut a = node(&directory, 1, 3).await?;
    let mut b = node(&directory, 2, 2).await?;
    let old = a.assign(42).await?;
    let other = b.assign(3).await?;
    let transfer = a.prepare(old, 2).await?;
    assert_eq!(directory.seal().unwrap_err().kind(), WouldBlock);
    a.abort(transfer).await?;
    b.send(old, 1, b"settle").await?;
    assert_eq!(directory.seal().unwrap_err().kind(), WouldBlock);
    let receipt = a.poll(old).await?.unwrap().receipt;
    a.ack(old, receipt).await?;

    let snapshot = directory.clone().seal()?;
    assert_eq!(snapshot.owners(), &[other, old]);
    assert_eq!(snapshot.last_epoch(), transfer.to.epoch);
    assert_eq!(a.check(old).await.unwrap_err().kind(), NotConnected);
    assert_eq!(b.heartbeat().await.unwrap_err().kind(), NotConnected);
    assert_eq!(
        node(&directory, 3, 1).await.err().unwrap().kind(),
        NotConnected
    );
    let bytes = snapshot.encode()?;
    assert_eq!(directory.seal()?.encode()?, bytes);
    assert!(DirectorySnapshot::decode(&bytes, 1).is_err());
    for end in 0..bytes.len() {
        assert!(DirectorySnapshot::decode(&bytes[..end], 2).is_err());
    }
    let mut corrupt = bytes.clone();
    corrupt[5] ^= 1;
    assert_eq!(
        DirectorySnapshot::decode(&corrupt, 2).unwrap_err().kind(),
        InvalidData
    );
    let saved = DirectorySnapshot::decode(&bytes, 2)?;
    let limits = Limits {
        first_epoch: saved.last_epoch() + 1,
        ..Default::default()
    };
    // A successful startup must leave at least one new epoch per restored room.
    let short = Limits {
        last_epoch: limits.first_epoch,
        ..limits
    };
    assert_eq!(
        Coordinator::restore(short, &saved).err().unwrap().kind(),
        InvalidInput
    );
    assert!(
        Coordinator::restore(
            Limits {
                first_epoch: transfer.to.epoch,
                ..limits
            },
            &saved
        )
        .is_err()
    );
    assert!(
        Coordinator::restore(
            Limits {
                max_rooms: 1,
                ..limits
            },
            &saved
        )
        .is_err()
    );
    let replacement = Coordinator::restore(limits, &saved)?;
    let mut current = node(&replacement, 1, 1).await?;
    assert_eq!(current.inspect(42).await?, old);
    assert_eq!(current.lookup(42).await.unwrap_err().kind(), NotConnected);
    assert_eq!(current.check(old).await.unwrap_err().kind(), NotConnected);
    assert_eq!(current.assign(42).await.unwrap_err().kind(), AlreadyExists);
    let new = current.recover(old).await?;
    assert_eq!(new.epoch, limits.first_epoch);
    assert_eq!(current.recover(other).await.unwrap_err().kind(), WouldBlock);
    assert_eq!(
        current.check(old).await.unwrap_err().kind(),
        PermissionDenied
    );
    current.send(new, 1, b"new").await?;
    assert!(current.poll(new).await?.unwrap().receipt > receipt);
    Ok(())
}

#[test]
fn valid_checksum_does_not_override_invalid_directory_records() -> io::Result<()> {
    use liltwire_cluster::{DirectorySnapshot, Owner};
    let first = Owner {
        room: 1,
        node: 2,
        epoch: 3,
    };
    for owners in [
        vec![first, first],
        vec![first, Owner { room: 2, ..first }],
        vec![Owner { node: 0, ..first }],
        vec![Owner { epoch: 0, ..first }],
        vec![Owner { epoch: 4, ..first }],
    ] {
        let mut data = postcard::to_allocvec(&(*b"LWD1", 0u32, 3u64, 2u64, owners)).unwrap();
        data.extend_from_slice(blake3::hash(&data).as_bytes());
        assert_eq!(
            DirectorySnapshot::decode(&data, 2).unwrap_err().kind(),
            InvalidData
        );
    }
    let snapshot = Coordinator::new(Limits::default())?.seal()?;
    let bytes = snapshot.encode()?;
    assert!(DirectorySnapshot::decode(&bytes, 1)?.owners().is_empty());
    Ok(())
}

#[tokio::test]
async fn persistent_directory_survives_an_abrupt_exit() -> io::Result<()> {
    use liltwire_cluster::OpenMode;
    if let Some(path) = std::env::var_os("LILTWIRE_CRASH_CHILD") {
        let directory = Coordinator::persistent(&path, Limits::default(), OpenMode::Create)?;
        assert!(Coordinator::persistent(&path, Limits::default(), OpenMode::Resume(1)).is_err());
        let mut a = node(&directory, 1, 4).await?;
        let mut b = node(&directory, 2, 4).await?;
        let old = a.assign(10).await?;
        assert_eq!(a.write_value(old, 0, b"first").await?, 1);
        assert!(b.write_value(old, 1, b"other").await.is_err());
        assert!(a.write_value(old, 0, b"late").await.is_err());
        let t = a.prepare(old, 2).await?;
        assert!(a.write_value(old, 1, b"frozen").await.is_err());
        b.ready(t).await?;
        let moved = a.commit(t).await?;
        assert!(a.write_value(old, 1, b"stale").await.is_err());
        assert_eq!(b.write_value(moved, 1, b"confirmed").await?, 2);
        a.send(moved, 1, b"unacked").await?;
        let unfinished = a.assign(11).await?;
        let t = a.prepare(unfinished, 2).await?;
        b.ready(t).await?;
        assert_eq!(t.to.epoch, 4);
        // Exit with open leases and no Drop, seal or graceful-shutdown path.
        std::process::exit(0);
    }
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("directory");
    let status = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "persistent_directory_survives_an_abrupt_exit"])
        .env("LILTWIRE_CRASH_CHILD", &path)
        .status()?;
    assert!(status.success());
    assert!(Coordinator::persistent(&path, Limits::default(), OpenMode::Create).is_err());
    assert!(Coordinator::persistent(&path, Limits::default(), OpenMode::Resume(u64::MAX)).is_err());
    let directory = Coordinator::persistent(&path, Limits::default(), OpenMode::Resume(1))?;
    let mut current = node(&directory, 2, 4).await?;
    let old = current.inspect(10).await?;
    assert_eq!((old.node, old.epoch), (2, 2));
    assert_eq!(current.inspect(11).await?.node, 1);
    assert!(current.write_value(old, 2, b"stale").await.is_err());
    let fresh = current.recover(old).await?;
    assert_eq!(fresh.epoch, 5);
    assert_eq!(current.read_value(fresh).await?, (2, b"confirmed".to_vec()));
    let delivery = current.poll(fresh).await?.unwrap();
    assert_eq!(delivery.payload, b"unacked");
    current.ack(fresh, delivery.receipt).await?;
    assert!(current.poll(fresh).await?.is_none());
    assert!(directory.stats()?.revision > 1);
    Ok(())
}

#[tokio::test]
async fn incremental_reopen_keeps_only_committed_values_and_unacked_messages() -> io::Result<()> {
    use liltwire_cluster::OpenMode;
    if let Some(path) = std::env::var_os("LW_OVERLAY_CHILD") {
        let d = Coordinator::incremental(&path, Limits::default(), OpenMode::Create)?;
        let mut client = node(&d, 1, 64).await?;
        let a = client.assign(1).await?;
        let b = client.assign(2).await?;
        client.write_value(a, 0, b"before").await?;
        client.send(b, 1, b"done").await?;
        client.send(b, 2, b"pending").await?;
        let ack = client.poll(b).await?.unwrap();
        client.ack(b, ack.receipt).await?;
        client.write_value(a, 1, b"after").await?;
        assert_eq!(d.stats()?.revision, 9);
        std::process::exit(0);
    }
    let tmp = tempfile::tempdir()?;
    assert!(
        std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "incremental_reopen_keeps_only_committed_values_and_unacked_messages"
            ])
            .env("LW_OVERLAY_CHILD", tmp.path())
            .status()?
            .success()
    );
    assert!(Coordinator::persistent(tmp.path(), Limits::default(), OpenMode::Resume(1)).is_err());
    assert!(Coordinator::incremental(tmp.path(), Limits::default(), OpenMode::Resume(10)).is_err());
    let d = Coordinator::incremental(tmp.path(), Limits::default(), OpenMode::Resume(9))?;
    let mut current = node(&d, 1, 64).await?;
    let a = current.inspect(1).await?;
    let b = current.inspect(2).await?;
    let first = current.recover(a).await?;
    assert!(current.write_value(a, 2, b"stale").await.is_err());
    assert_eq!(current.read_value(first).await?, (2, b"after".to_vec()));
    let second = current.recover(b).await?;
    let head = current.poll(second).await?.unwrap();
    assert_eq!(&head.payload, b"pending");
    current.ack(second, head.receipt).await?;
    assert!(current.poll(second).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn incremental_rollover_and_release_do_not_resurrect_dirty_rooms() -> io::Result<()> {
    use liltwire::{Role, TcpConfig};
    use liltwire_cluster::OpenMode;
    let tmp = tempfile::tempdir()?;
    let mut revision = 0;
    for pass in 0..2 {
        let d = Coordinator::incremental(
            tmp.path(),
            Limits::default(),
            if pass == 0 {
                OpenMode::Create
            } else {
                OpenMode::Resume(revision)
            },
        )?;
        let (a, b) = tokio::io::duplex(65536);
        let server = TcpSession::from_io(a, TcpConfig::plain(), Role::Server)?;
        let peer = TcpSession::from_io(b, TcpConfig::plain(), Role::Client)?;
        let service = d.clone();
        let task = tokio::spawn(async move { service.serve_as(server, 1).await });
        let mut c = Client::register(peer, 1, 64).await?;
        if pass == 0 {
            let mut owners = vec![];
            for id in 1..=34 {
                owners.push(c.assign(id).await?);
            }
            for owner in &owners {
                c.write_value(*owner, 0, &owner.room.to_le_bytes()).await?;
            }
            c.release(owners[33]).await?;
            c.write_value(owners[0], 1, b"new").await?;
            revision = d.stats()?.revision;
        } else {
            assert_eq!(d.owners()?.len(), 33);
            assert_eq!(c.inspect(34).await.unwrap_err().kind(), NotFound);
            for room in [1, 2, 32, 33] {
                let old = c.inspect(room).await?;
                let holder = c.recover(old).await?;
                let expected = if room == 1 {
                    (2, b"new".to_vec())
                } else {
                    (1, room.to_le_bytes().to_vec())
                };
                assert_eq!(c.read_value(holder).await?, expected);
            }
        }
        drop(c);
        task.await??;
    }
    // An unreadable second head must not silently restore the old base.
    std::fs::write(tmp.path().join("2.room"), b"bad")?;
    assert!(Coordinator::incremental(tmp.path(), Limits::default(), OpenMode::Resume(1)).is_err());
    Ok(())
}

#[tokio::test]
async fn independent_floor_covers_acknowledged_overlay_writes() -> io::Result<()> {
    use liltwire_cluster::OpenMode;
    let data = tempfile::tempdir()?;
    let guard = tempfile::tempdir()?;
    let open = |mode| Coordinator::incremental(data.path(), Limits::default(), mode);
    let authority = open(OpenMode::Create)?.with_revision_floor(guard.path(), OpenMode::Create)?;
    let (stream, peer) = sockets().await?;
    let server = tokio::spawn(async move { authority.serve_as(peer, 1).await });
    let mut writer = Client::register(stream, 1, 2).await?;
    let owner = writer.assign(1).await?;
    let delta = data.path().join("2.room");
    let old = std::fs::read(&delta)?;
    writer.write_value(owner, 0, b"committed").await?;
    drop(writer);
    server.await??;
    let current = std::fs::read(&delta)?;
    std::fs::write(&delta, old)?;
    let resume =
        || open(OpenMode::Resume(1))?.with_revision_floor(guard.path(), OpenMode::Resume(1));
    assert_eq!(resume().err().unwrap().kind(), InvalidData);
    std::fs::write(&delta, current)?;
    assert_eq!(resume()?.stats()?.revision, 4);
    assert!(
        open(OpenMode::Resume(1))?
            .with_revision_floor(guard.path(), OpenMode::Create)
            .is_err()
    );
    assert!(
        open(OpenMode::Resume(1))?
            .with_revision_floor(guard.path().join("missing"), OpenMode::Resume(1))
            .is_err()
    );
    Ok(())
}
