use liltwire_app::{
    Bytes, RoomFull,
    network::{Policy, Role, Tcp, TcpConfig, TcpSession},
    prelude::*,
    providers::Source,
};
use serde::{Deserialize, Serialize};
use std::{io, time::Duration};
use tokio::{
    sync::oneshot,
    time::{advance, timeout},
};

const IDLE: Duration = Duration::from_secs(10);
const GRACE: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
struct Notice(u64);
impl Event for Notice {
    const ID: u16 = 1;
}

struct Notify;
impl Route for Notify {
    const ID: u16 = 5;
    const NAME: &'static str = "notify";
    type Request = u64;
    type Response = u64;
}

impl Module for Notify {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Self, _, _>(|ctx, to| async move {
            ctx.push(to, &Notice(ctx.player))?;
            Ok(ctx.sequence)
        })
    }
}

fn world(capacity: usize) -> io::Result<World> {
    World::ticketed(7, TicketPolicy::default())
        .idle_timeout(IDLE)
        .mount(Notify)?
        .build(capacity, GRACE)
}

fn identity(user_id: u64) -> Identity {
    Identity {
        user_id,
        account_id: user_id,
        region_id: 1,
        realm_id: 1,
        generation: 1,
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeat_refreshes_idle_but_outgoing_pushes_do_not() -> io::Result<()> {
    let w = world(2)?;
    let mut a = w
        .local_client(w.issue_login(identity(1), 3)?.as_bytes())
        .await?;
    let mut b = w
        .local_client(w.issue_login(identity(2), 0)?.as_bytes())
        .await?;
    advance(IDLE / 2).await;
    a.heartbeat().await?;
    assert_eq!(a.sequence(), 3);
    assert_eq!(a.call::<Notify>(2).await?, 4);
    assert_eq!(b.next_event().await?.decode::<Notice>().unwrap().0, 1);
    advance(IDLE / 2).await;
    assert!(
        timeout(Duration::from_secs(1), b.next_event())
            .await?
            .is_err()
    );
    a.heartbeat().await?;
    // The previous command is now at least one idle window old. Only the
    // heartbeat at half a window kept this connection alive.
    advance(IDLE / 2).await;
    a.heartbeat().await?;
    assert_eq!(w.stats().online, 1);
    assert_eq!(w.stats().calls, 1);
    a.logout().await?;
    Client::resume(w.local_stream()?, b.disconnect())
        .await?
        .logout()
        .await
}

#[tokio::test(start_paused = true)]
async fn ticket_expiry_does_not_revoke_an_active_connection() -> io::Result<()> {
    let w = World::ticketed(7, TicketPolicy::default())
        .idle_timeout(Duration::from_secs(3000))
        .mount(Notify)?
        .build(1, GRACE)?;
    let mut a = w
        .local_client(w.issue_login(identity(1), 0)?.as_bytes())
        .await?;
    assert_eq!(a.ticket_ttl(), Some(Duration::from_secs(1800)));
    advance(a.ticket_ttl().unwrap()).await;
    assert_eq!(
        a.renew_ticket().await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    a.heartbeat().await?;
    assert_eq!(a.call::<Notify>(1).await?, 1);
    a.logout().await
}

#[tokio::test(start_paused = true)]
async fn renewal_consumes_the_presented_ticket_and_resume_wakes_the_idle_owner() -> io::Result<()> {
    let w = world(1)?;
    let grant = w.issue_login(identity(1), 6)?;
    let mut active = w.local_stream()?;
    let mut login = vec![1];
    login.extend_from_slice(grant.as_bytes());
    active.try_send(login.into(), Policy::Required)?;
    let welcome = active.recv().await?.unwrap();
    assert_eq!(welcome.len(), 69);
    let mut renew = vec![0; 10];
    renew.push(5);
    renew.extend_from_slice(&welcome[33..65]);
    active.try_send(Bytes::copy_from_slice(&renew), Policy::Required)?;
    let updated = active.recv().await?.unwrap();
    assert_eq!(updated.len(), 37);
    assert_eq!(updated[0], 0x86);

    active.try_send(renew.into(), Policy::Required)?;
    let denial = active.recv().await?.unwrap();
    assert_eq!(denial.as_ref(), [0x87]);
    let mut reconnect = vec![2];
    reconnect.extend_from_slice(&1u64.to_le_bytes());
    reconnect.extend_from_slice(&updated[5..]);
    let mut fresh = w.local_stream()?;
    fresh.try_send(reconnect.into(), Policy::Required)?;
    let resumed = fresh.recv().await?.unwrap();
    assert_eq!(&resumed[25..33], &6u64.to_le_bytes());
    assert!(
        timeout(Duration::from_secs(1), active.recv())
            .await??
            .is_none()
    );
    assert_eq!(w.stats().online, 1);
    assert_eq!(w.stats().calls, 0);
    Ok(())
}

#[tokio::test]
async fn legacy_welcome_keeps_commands_and_heartbeat_without_a_ticket_deadline() -> io::Result<()> {
    let w = World::builder(7, |_| {
        Ok(VerifiedPlayer {
            player: 1,
            last_sequence: 4,
        })
    })
    .mount(Notify)?
    .build(1, GRACE)?;
    let mut c = w.local_client(b"test").await?;
    assert_eq!(c.ticket_ttl(), None);
    assert_eq!(
        c.renew_ticket().await.unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    c.heartbeat().await?;
    assert_eq!(c.call::<Notify>(1).await?, 5);
    c.logout().await
}

#[tokio::test]
async fn split_gateway_uses_dns_for_admission_renewal_resume_and_pushes() -> io::Result<()> {
    let addr = "127.0.0.1:0".parse().unwrap();
    let config = AppConfig {
        listen: addr,
        world: addr,
        gateway_admin: addr,
        world_admin: addr,
        capacity: 8,
    };
    let w = world(1)?;
    let backend = Server::world(&config, w.clone()).await?;
    // Leave the static World port at zero so only discovery can reach it.
    let source = Source::dns(
        "game",
        "127.0.0.1",
        backend.local_addr()?.port(),
        config.capacity,
    )?;
    let gateway = Server::gateway_with_source(&config, source).await?;
    let listen = gateway.local_addr()?;
    let (stop_world, done) = oneshot::channel();
    let world_task =
        tokio::spawn(backend.run_until(async { done.await.map_err(io::Error::other) }));
    let (stop_gateway, done) = oneshot::channel();
    let gateway_task =
        tokio::spawn(gateway.run_until(async { done.await.map_err(io::Error::other) }));
    let connect = || Tcp::connect(listen, TcpConfig::plain());
    let mut a = Client::login(connect().await?, w.issue_login(identity(1), 0)?.as_bytes()).await?;
    let waiting = w.issue_login(identity(2), 0)?;
    let error = Client::login(connect().await?, waiting.as_bytes())
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    let full = error.get_ref().unwrap().downcast_ref::<RoomFull>().unwrap();
    assert_eq!(full.retry_after, Duration::from_secs(1));

    let initial = a.generation();
    a.call::<Notify>(1).await?;
    a.heartbeat().await?;
    a.call::<Notify>(1).await?;
    a.renew_ticket().await?;
    assert_eq!(a.generation(), initial);
    assert_eq!(a.sequence(), 2);
    assert_eq!(a.ticket_ttl(), Some(Duration::from_secs(1800)));
    for _ in 0..2 {
        assert_eq!(
            timeout(Duration::from_secs(1), a.next_event())
                .await??
                .decode::<Notice>()
                .unwrap()
                .0,
            1
        );
    }
    let a = Client::resume(connect().await?, a.disconnect()).await?;
    assert!(a.generation() > initial);
    assert_eq!(a.sequence(), 2);
    a.logout().await?;
    Client::login(connect().await?, waiting.as_bytes())
        .await?
        .logout()
        .await?;
    stop_gateway.send(()).unwrap();
    gateway_task.await.unwrap()?;
    stop_world.send(()).unwrap();
    world_task.await.unwrap()
}

async fn scripted() -> io::Result<(Client, TcpSession)> {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let link = TcpSession::from_io(a, TcpConfig::plain(), Role::Client)?;
    let mut peer = TcpSession::from_io(b, TcpConfig::plain(), Role::Server)?;
    let welcome = async {
        peer.recv().await?;
        let mut response = [1; 69];
        response[0] = 0x81;
        response[65..].copy_from_slice(&60u32.to_le_bytes());
        peer.try_send(Bytes::copy_from_slice(&response), Policy::Required)?;
        io::Result::Ok(())
    };
    let (client, ()) = tokio::try_join!(Client::login(link, b"test"), welcome)?;
    Ok((client, peer))
}

#[tokio::test(start_paused = true)]
async fn cancelled_or_malformed_renewal_retires_the_connection() -> io::Result<()> {
    let (mut client, mut peer) = scripted().await?;
    let bad_reply = async {
        let request = peer.recv().await?.unwrap();
        assert_eq!(&request[..10], &[0; 10]);
        assert_eq!(request[10], 5);
        assert_eq!(request.len(), 43);
        peer.try_send(Bytes::from_static(&[0x86]), Policy::Required)?;
        io::Result::Ok(())
    };
    let (result, sent) = tokio::join!(client.renew_ticket(), bad_reply);
    sent?;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        client.heartbeat().await.unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );

    let (mut client, _peer) = scripted().await?;
    assert!(
        timeout(Duration::from_secs(1), client.renew_ticket())
            .await
            .is_err()
    );
    assert_eq!(
        client.heartbeat().await.unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    Ok(())
}

#[tokio::test]
async fn heartbeat_enforces_the_same_pending_push_limit_as_a_command() -> io::Result<()> {
    let (mut client, mut peer) = scripted().await?;
    let send = async {
        assert_eq!(peer.recv().await?.as_deref(), Some([4u8].as_slice()));
        for _ in 0..33 {
            peer.try_send(Bytes::from_static(&[0x84, 1, 0, 7]), Policy::Required)?;
        }
        io::Result::Ok(())
    };
    let (result, sent) = tokio::join!(client.heartbeat(), send);
    sent?;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    for _ in 0..32 {
        assert_eq!(client.next_event().await?.decode::<Notice>().unwrap().0, 7);
    }
    assert_eq!(
        client.heartbeat().await.unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    Ok(())
}

#[tokio::test]
async fn reconnect_refuses_scope_generation_or_watermark_regressions() -> io::Result<()> {
    for mismatch in ["room", "writer", "sequence", "expiry"] {
        let (client, _old_peer) = scripted().await?;
        let (a, b) = tokio::io::duplex(1024);
        let link = TcpSession::from_io(a, TcpConfig::plain(), Role::Client)?;
        let mut peer = TcpSession::from_io(b, TcpConfig::plain(), Role::Server)?;
        let mut response = vec![0x81];
        for value in [
            client.player(),
            client.room() + u64::from(mismatch == "room"),
            client.generation() + u64::from(mismatch != "writer"),
            client.sequence() - u64::from(mismatch == "sequence"),
        ] {
            response.extend_from_slice(&value.to_le_bytes());
        }
        response.extend_from_slice(&[2; 32]);
        if mismatch != "expiry" {
            response.extend_from_slice(&60u32.to_le_bytes());
        }
        let issue = async {
            assert_eq!(peer.recv().await?.unwrap().len(), 41);
            peer.try_send(response.into(), Policy::Required)?;
            io::Result::Ok(())
        };
        let (result, sent) = tokio::join!(Client::resume(link, client.disconnect()), issue);
        sent?;
        assert!(
            matches!(result,Err(e) if e.kind() == io::ErrorKind::InvalidData),
            "{mismatch}"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn mobile_background_resume_or_relogin_at_the_grace_boundary() -> io::Result<()> {
    for gap in [5, 29, 31, 120] {
        let w = world(1)?;
        let mut player = w
            .local_client(w.issue_login(identity(1), 0)?.as_bytes())
            .await?;
        assert_eq!(player.call::<Notify>(1).await?, 1);
        let old = player.generation();
        let ticket = player.disconnect();
        while w.stats().online != 0 {
            tokio::task::yield_now().await;
        }
        advance(Duration::from_secs(gap)).await;
        let resumed = Client::resume(w.local_stream()?, ticket).await;
        let mut next = if gap < 30 {
            let c = resumed?;
            assert!(c.generation() > old);
            c
        } else {
            assert!(resumed.is_err());
            w.local_client(w.issue_login(identity(1), 1)?.as_bytes())
                .await?
        };
        assert_eq!(next.call::<Notify>(1).await?, 2);
        next.logout().await?;
        w.stop().await?;
    }
    Ok(())
}

// Exercise expiration and generation changes across three simulated days.
// Virtual time validates protocol clocks, not wall-clock resource usage.
#[tokio::test(start_paused = true)]
async fn simulated_three_days_renew_and_resume_without_losing_the_watermark() -> io::Result<()> {
    let w = World::ticketed(7, TicketPolicy::default())
        .idle_timeout(Duration::from_secs(1200))
        .mount(Notify)?
        .build(1, GRACE)?;
    let mut player = w
        .local_client(w.issue_login(identity(1), 0)?.as_bytes())
        .await?;
    for quarter in 1..=72 * 4 {
        advance(Duration::from_secs(900)).await;
        player.renew_ticket().await?;
        if quarter % 4 == 0 {
            let old = player.generation();
            player = Client::resume(w.local_stream()?, player.disconnect()).await?;
            assert!(player.generation() > old);
        }
        assert_eq!(player.call::<Notify>(1).await?, quarter);
        assert_eq!(player.next_event().await?.decode::<Notice>().unwrap().0, 1);
        assert_eq!(w.stats().online, 1);
    }
    player.logout().await?;
    w.stop().await
}
