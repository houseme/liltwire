//! Exercise the authenticated backend over its trusted, framed gateway link.
use bytes::{BufMut, Bytes, BytesMut};
use liltwire::{Policy, Tcp, TcpConfig, TcpSession};
use liltwire_game::{Game, Room, RoomConfig, Snapshot, aoi::Grid, router::Router};
use liltwire_gateway::{
    authenticated::{self, Input},
    identity::{SessionRegistry, VerifiedPlayer},
    wire::Message,
};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};

struct Arena {
    beacon_x: i32,
}

struct World {
    grid: Grid,
    coins: BTreeMap<u64, u8>,
}

impl Game for Arena {
    type Command = Input<u8>;
    type Snapshot = World;

    fn apply(&mut self, input: Self::Command) {
        assert_eq!(input.player, 10);
        self.beacon_x = input.command.into();
    }

    fn tick(&mut self, _: u64) {}

    fn snapshot(&self) -> World {
        let mut grid = Grid::new(3, 3).unwrap();
        grid.upsert(10, 0, 0).unwrap();
        grid.upsert(20, 6, 0).unwrap();
        grid.upsert(30, self.beacon_x, 0).unwrap();
        World {
            grid,
            coins: [(10, 111), (20, 222)].into(),
        }
    }
}

// Each connection remembers only its own last complete view.
fn player_view() -> impl FnMut(u64, &Snapshot<World>) -> io::Result<Option<Bytes>> {
    let mut previous = Bytes::new();
    move |player, snapshot| {
        assert!(snapshot.tick > 0);
        let mut body = BytesMut::new();
        body.put_u8(snapshot.state.coins[&player]);
        for id in snapshot.state.grid.visible(player, 2)? {
            body.put_u8(u8::try_from(id).unwrap());
        }
        if body == previous {
            return Ok(None);
        }
        previous = body.freeze();
        Ok(Some(previous.clone()))
    }
}

async fn connect(
    room: &Room<Arena>,
    registry: &SessionRegistry,
    request: Bytes,
    view: impl FnMut(u64, &Snapshot<World>) -> io::Result<Option<Bytes>> + Send + 'static,
) -> io::Result<(TcpSession, JoinHandle<io::Result<()>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut link = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let (stream, _) = listener.accept().await?;
    let registry = registry.clone();
    let room = room.clone();
    let backend = tokio::spawn(async move {
        let mut router = Router::new(1, 1)?;
        router.register(1, |_, body| match body {
            [x] => Ok(*x),
            _ => Err(ErrorKind::InvalidData.into()),
        })?;
        authenticated::serve_with_view(
            stream,
            7,
            &room,
            &registry,
            &router,
            |credential| {
                let player = match credential {
                    b"alice" => 10,
                    b"bob" => 20,
                    _ => return Err(ErrorKind::PermissionDenied.into()),
                };
                Ok(VerifiedPlayer {
                    player,
                    last_sequence: 0,
                })
            },
            view,
        )
        .await
    });
    link.try_send(
        Message::Attach { id: 1, epoch: 1 }.encode()?,
        Policy::Required,
    )?;
    assert_eq!(
        Message::decode(link.recv().await?.unwrap())?,
        Message::Attached
    );
    link.try_send(Message::Data(request).encode()?, Policy::Required)?;
    Ok((link, backend))
}

async fn data(link: &mut TcpSession) -> io::Result<Bytes> {
    let body = link.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
    let Message::Data(payload) = Message::decode(body)? else {
        panic!("expected application data");
    };
    Ok(payload)
}

#[tokio::test]
async fn each_player_receives_only_their_inventory_and_visible_entities() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let (room, owner) = Room::spawn(Arena { beacon_x: 1 }, RoomConfig::default())?;
        let registry = SessionRegistry::new(2, Duration::from_secs(30))?;
        let (mut alice, a) = connect(
            &room,
            &registry,
            Bytes::from_static(b"\x01alice"),
            player_view(),
        )
        .await?;
        let (mut bob, b) = connect(
            &room,
            &registry,
            Bytes::from_static(b"\x01bob"),
            player_view(),
        )
        .await?;
        let login = data(&mut alice).await?;
        assert_eq!(login[0], 0x81);
        assert_eq!(data(&mut bob).await?[0], 0x81);
        assert_eq!(&data(&mut alice).await?[..], &[111, 30]);
        assert_eq!(&data(&mut bob).await?[..], &[222]);

        let mut input = BytesMut::new();
        input.put_u64_le(1);
        input.put_u16_le(1);
        input.put_u8(5);
        alice.try_send(Message::Data(input.freeze()).encode()?, Policy::Required)?;
        assert_eq!(&data(&mut alice).await?[..], &[111]);
        assert_eq!(&data(&mut bob).await?[..], &[222, 30]);

        let mut resume = BytesMut::new();
        resume.put_u8(2);
        resume.put_u64_le(10);
        resume.extend_from_slice(&login[33..]);
        let (mut next, c) = connect(&room, &registry, resume.freeze(), player_view()).await?;
        assert_eq!(data(&mut next).await?[0], 0x81);
        assert_eq!(&data(&mut next).await?[..], &[111]);
        a.await.unwrap()?;
        assert!(alice.recv().await?.is_none());
        room.shutdown();
        owner.await.unwrap();
        b.await.unwrap()?;
        c.await.unwrap()?;
        io::Result::Ok(())
    })
    .await?
}

#[tokio::test]
async fn rejected_login_and_failed_projection_never_send_a_room_snapshot() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let (room, owner) = Room::spawn(Arena { beacon_x: 1 }, RoomConfig::default())?;
        let registry = SessionRegistry::new(1, Duration::from_secs(30))?;
        let (mut denied, task) = connect(
            &room,
            &registry,
            Bytes::from_static(b"\x01unknown"),
            |_, _| panic!("view called before authorization"),
        )
        .await?;
        assert_eq!(
            task.await.unwrap().unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert!(denied.recv().await?.is_none());

        let (mut link, task) = connect(
            &room,
            &registry,
            Bytes::from_static(b"\x01alice"),
            |_, _| Err(ErrorKind::InvalidData.into()),
        )
        .await?;
        assert_eq!(data(&mut link).await?[0], 0x81);
        assert_eq!(
            task.await.unwrap().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert!(link.recv().await?.is_none());
        room.shutdown();
        owner.await.unwrap();
        io::Result::Ok(())
    })
    .await?
}

#[tokio::test]
async fn reconnect_during_projection_discards_the_old_connections_view() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let (room, owner) = Room::spawn(Arena { beacon_x: 1 }, RoomConfig::default())?;
        let registry = SessionRegistry::new(1, Duration::from_secs(30))?;
        let next = registry.clone();
        let (send, mut ticket) = tokio::sync::oneshot::channel::<Bytes>();
        let (mut link, task) = connect(
            &room,
            &registry,
            Bytes::from_static(b"\x01alice"),
            move |player, _| {
                let Ok(ticket) = ticket.try_recv() else {
                    return Ok(None);
                };
                // Rotate between the outbound lease check and the actual write.
                let _replacement = next.resume_in_room(player, &ticket, 7)?;
                Ok(Some(Bytes::from_static(b"stale")))
            },
        )
        .await?;
        let login = data(&mut link).await?;
        send.send(login.slice(33..)).unwrap();
        task.await.unwrap()?;
        assert!(link.recv().await?.is_none());
        room.shutdown();
        owner.await.unwrap();
        io::Result::Ok(())
    })
    .await?
}
