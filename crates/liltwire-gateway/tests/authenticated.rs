//! Real TLS frontend, Gateway relay, and a trusted loopback room backend.
use bytes::{Buf, BufMut, Bytes, BytesMut};
use liltwire::{
    Policy, TcpConfig, TcpSession,
    tls::{TlsClient, TlsListener, server_config_builder},
};
use liltwire_cluster::{Client, Coordinator, Limits, transfer};
use liltwire_game::{Game, Room, RoomConfig, lobby::Lobby, router::Router, storage::SnapshotStore};
use liltwire_gateway::{
    Backend, Config, Gateway, Placement, authenticated, identity::SessionRegistry,
};
use rustls::{RootCertStore, pki_types::PrivatePkcs8KeyDer};
use std::{
    io::{self, ErrorKind},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};

const PLAYER: u64 = 91;
const OPCODE: u16 = 42;
const DEADLINE: Duration = Duration::from_secs(5);

#[test]
fn handshake_bounds_credentials_before_invoking_the_host() -> io::Result<()> {
    let registry = SessionRegistry::new(1, DEADLINE)?;
    for len in [0, 4097] {
        let login = Bytes::from(vec![1; len + 1]);
        let result = authenticated::handshake(login, 7, &registry, |_| {
            panic!("invalid credential length reached the verifier")
        });
        assert!(matches!(result, Err(e) if e.kind() == ErrorKind::PermissionDenied));
    }
    for len in [1, 4096] {
        let login = Bytes::from(vec![1; len + 1]);
        let (session, mut reply) = authenticated::handshake(login, 7, &registry, |credential| {
            assert_eq!(credential.len(), len);
            Ok(liltwire_gateway::identity::VerifiedPlayer {
                player: PLAYER,
                last_sequence: 123,
            })
        })?;
        assert_eq!(reply.len(), 65);
        assert_eq!(reply.get_u8(), 0x81);
        assert_eq!(reply.get_u64_le(), PLAYER);
        assert_eq!(reply.get_u64_le(), 7);
        assert_eq!(reply.get_u64_le(), session.generation());
        assert_eq!(reply.get_u64_le(), 123);
        assert!(reply.as_ref() == session.ticket());
        session.logout();
    }
    Ok(())
}

#[test]
fn malformed_resume_frames_do_not_replace_the_live_session() -> io::Result<()> {
    let registry = SessionRegistry::new(1, DEADLINE)?;
    let original = registry.login(b"member", |_| Ok(PLAYER), 7)?;
    let valid = resume(original.ticket());
    let mut extra = valid.to_vec();
    extra.push(0);
    for frame in [valid.slice(..40), Bytes::from(extra)] {
        let result = authenticated::handshake(frame, 7, &registry, |_| {
            panic!("resume must never run the login verifier")
        });
        assert!(matches!(result, Err(e) if e.kind() == ErrorKind::PermissionDenied));
        assert!(original.is_current());
    }
    let (next, _) = authenticated::handshake(valid, 7, &registry, |_| unreachable!())?;
    assert!(next.is_current() && !original.is_current());
    Ok(())
}

struct Score {
    points: u64,
    sequence: u64,
}

impl Game for Score {
    type Command = authenticated::Input<u8>;
    type Snapshot = Bytes;
    fn apply(&mut self, input: Self::Command) {
        assert_eq!(input.player, PLAYER);
        assert!(input.sequence > self.sequence);
        self.sequence = input.sequence;
        self.points += u64::from(input.command);
    }
    fn tick(&mut self, _: u64) {}
    fn snapshot(&self) -> Bytes {
        let mut state = BytesMut::with_capacity(16);
        state.put_u64_le(self.points);
        state.put_u64_le(self.sequence);
        state.freeze()
    }
}

struct BackendState {
    lobby: Lobby,
    room: Room<Score>,
    id: u64,
    registry: SessionRegistry,
    router: Router<u8>,
}

struct Connection {
    client: TcpSession,
    relay: JoinHandle<io::Result<()>>,
    backend: JoinHandle<io::Result<()>>,
}

impl Connection {
    async fn reject(mut self, message: Bytes) -> io::Result<()> {
        self.client.try_send(message, Policy::Required)?;
        assert_eq!(
            self.backend.await.unwrap().unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        // A denied backend closes the link. TLS can signal EOF or a transport error.
        assert!(!matches!(self.client.recv().await, Ok(Some(_))));
        assert!(self.relay.await.unwrap().is_err());
        Ok(())
    }

    async fn authorize(
        &mut self,
        request: Bytes,
        room: u64,
        sequence: u64,
    ) -> io::Result<(u64, Bytes)> {
        self.client.try_send(request, Policy::Required)?;
        let mut reply = self.client.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
        assert_eq!(reply.len(), 65);
        assert_eq!(reply.get_u8(), 0x81);
        assert_eq!(reply.get_u64_le(), PLAYER);
        assert_eq!(reply.get_u64_le(), room);
        let generation = reply.get_u64_le();
        assert_eq!(reply.get_u64_le(), sequence);
        Ok((generation, reply))
    }

    fn command(&mut self, seq: u64, value: u8) -> io::Result<()> {
        let mut data = BytesMut::with_capacity(11);
        data.put_u64_le(seq);
        data.put_u16_le(OPCODE);
        data.put_u8(value);
        self.client.try_send(data.freeze(), Policy::Required)?;
        Ok(())
    }

    async fn wait_score(&mut self, expected: u64) -> io::Result<()> {
        loop {
            let mut body = self.client.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
            assert_eq!(body.len(), 16);
            let score = body.get_u64_le();
            assert!(score <= expected);
            if score == expected {
                return Ok(());
            }
        }
    }

    async fn disconnect(self) {
        drop(self.client);
        // An abrupt TLS close may end the relay with an error. Wait for both
        // ends to release their registration before reconnecting.
        let _ = self.relay.await.unwrap();
        let _ = self.backend.await.unwrap();
    }
}

fn resume(ticket: &[u8]) -> Bytes {
    let mut data = BytesMut::with_capacity(41);
    data.put_u8(2);
    data.put_u64_le(PLAYER);
    data.extend_from_slice(ticket);
    data.freeze()
}

#[tokio::test]
async fn tls_room_admits_only_verified_players_and_rotates_reconnect_tickets() {
    timeout(Duration::from_secs(15), exercise())
        .await
        .unwrap()
        .unwrap();
}

async fn node(directory: &Coordinator, id: u64) -> io::Result<Client> {
    let listener = liltwire::Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let client = liltwire::Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let server = listener.accept().await?;
    let coordinator = directory.clone();
    tokio::spawn(async move { coordinator.serve_as(server, id).await });
    Client::register(client, id, 1).await
}

async fn exercise() -> io::Result<()> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let der = cert.cert.der().clone();
    let mut roots = RootCertStore::empty();
    roots.add(der.clone()).unwrap();
    let server = server_config_builder()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![der],
            PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let mut listener = TlsListener::bind(
        "127.0.0.1:0",
        Arc::new(server),
        TcpConfig::plain(),
        NonZeroUsize::new(2).unwrap(),
        DEADLINE,
    )
    .await?;
    let addr = listener.local_addr()?;
    let tls = TlsClient::new(roots, "localhost".try_into().unwrap(), DEADLINE, None).unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await?;
    let destination = TcpListener::bind("127.0.0.1:0").await?;
    let gateway = Gateway::new(Config {
        service: "arena".into(),
        revision: 1,
        target: "match".into(),
        backends: [
            (
                "match".into(),
                Backend {
                    addr: upstream.local_addr()?,
                    capacity: 2,
                },
            ),
            (
                "next".into(),
                Backend {
                    addr: destination.local_addr()?,
                    capacity: 2,
                },
            ),
        ]
        .into(),
        window_ms: 2000,
        max_pause_ms: 1000,
        parallelism: 1,
    })?;

    let mut lobby = Lobby::new(1, 2, 2)?;
    lobby.enqueue(PLAYER, 7)?;
    lobby.enqueue(92, 7)?;
    let id = lobby.match_room(7)?.unwrap();
    let directory = Coordinator::new(Limits::default())?;
    let mut source = node(&directory, 1).await?;
    let mut target = node(&directory, 2).await?;
    let original = source.assign(id).await?;
    assert_eq!(original.node, 1);
    let mut router = Router::new(1, 1)?;
    router.register(OPCODE, |_, data| match data {
        [value] => Ok(*value),
        _ => Err(ErrorKind::InvalidData.into()),
    })?;
    let config = RoomConfig {
        tick_period: Duration::from_millis(10),
        ..Default::default()
    };
    let (room, mut owner) = Room::spawn(
        Score {
            points: 0,
            sequence: 0,
        },
        config,
    )?;
    let state = Arc::new(BackendState {
        lobby,
        id,
        router,
        room,
        registry: SessionRegistry::new(2, Duration::from_secs(30))?,
    });
    let mut connect = async |state: &Arc<BackendState>, node: u64| -> io::Result<Connection> {
        let (client, front) =
            tokio::try_join!(tls.connect(addr, TcpConfig::plain()), listener.accept())?;
        let g = gateway.clone();
        let (backend, listener) = match node {
            1 => ("match", &upstream),
            2 => ("next", &destination),
            _ => return Err(ErrorKind::NotFound.into()),
        };
        let relay = tokio::spawn(async move {
            g.serve_session_on(
                front,
                Placement {
                    backend,
                    revision: 1,
                },
            )
            .await
        });
        let (socket, _) = listener.accept().await?;
        let state = state.clone();
        let backend = tokio::spawn(async move {
            authenticated::serve(
                socket,
                state.id,
                &state.room,
                &state.registry,
                &state.router,
                |credential| {
                    if credential == b"sample-member"
                        && state.lobby.room_of(PLAYER) == Some(state.id)
                    {
                        let snapshot = state.room.subscribe().latest();
                        Ok(liltwire_gateway::identity::VerifiedPlayer {
                            player: PLAYER,
                            last_sequence: u64::from_le_bytes(
                                snapshot.state[8..].try_into().unwrap(),
                            ),
                        })
                    } else {
                        Err(ErrorKind::PermissionDenied.into())
                    }
                },
            )
            .await
        });
        Ok(Connection {
            client,
            relay,
            backend,
        })
    };

    let mut invalid = connect(&state, original.node).await?;
    assert!(
        timeout(Duration::from_millis(100), invalid.client.recv())
            .await
            .is_err()
    );
    invalid.reject(Bytes::from_static(b"\x01invalid")).await?;
    assert_eq!(gateway.stats().server_messages, 0);

    let mut first = connect(&state, original.node).await?;
    let (generation, ticket) = first
        .authorize(Bytes::from_static(b"\x01sample-member"), id, 0)
        .await?;
    first.command(1, 3)?;
    first.wait_score(3).await?;
    first.disconnect().await;
    assert_eq!(gateway.stats().active_sessions, 0);

    let mut second = connect(&state, original.node).await?;
    let (next, rotated) = second.authorize(resume(&ticket), id, 1).await?;
    assert!(next > generation && ticket != rotated);
    second.wait_score(3).await?;
    connect(&state, original.node)
        .await?
        .reject(resume(&ticket))
        .await?;
    second.command(1, 100)?;
    second.command(2, 4)?;
    second.wait_score(7).await?;
    second.disconnect().await;

    let mut third = connect(&state, original.node).await?;
    let (last, old_ticket) = third.authorize(resume(&rotated), id, 2).await?;
    assert!(last > next);
    third.wait_score(7).await?;
    // The old game is stopped before the destination can obtain ownership.
    let frozen = state.room.freeze(&mut owner).await?;
    third.disconnect().await;
    let movement = source.prepare(original, 2).await?;
    let dir = tempfile::tempdir()?;
    let old = SnapshotStore::open(dir.path().join("a"), 1024)?;
    let new = SnapshotStore::open(dir.path().join("b"), 1024)?;
    let (tx, rx) = tokio::io::duplex(512);
    let (sent, staged) = tokio::join!(
        transfer::send(tx, &old, movement, &frozen, |game| Ok(game
            .snapshot()
            .to_vec())),
        transfer::receive(rx, &mut target, &new, movement, config, |mut data| {
            if data.len() != 16 {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(Score {
                points: data.get_u64_le(),
                sequence: data.get_u64_le(),
            })
        }),
    );
    sent?;
    let moved = source.commit(movement).await?;
    let (room, task) = staged?.start(&mut target).await?;
    let resolved = target.lookup(id).await?;
    assert_eq!(resolved, moved);
    // The lobby is a separate service. Never copy a bearer ticket to disk.
    let BackendState { router, lobby, .. } = Arc::into_inner(state).unwrap();
    let state = Arc::new(BackendState {
        room,
        id,
        lobby,
        router,
        registry: SessionRegistry::new(2, Duration::from_secs(30))?,
    });
    connect(&state, resolved.node)
        .await?
        .reject(resume(&old_ticket))
        .await?;
    let mut fresh = connect(&state, resolved.node).await?;
    fresh
        .authorize(Bytes::from_static(b"\x01sample-member"), id, 2)
        .await?;
    fresh.command(2, 100)?;
    fresh.command(3, 1)?;
    fresh.wait_score(8).await?;
    fresh.disconnect().await;
    state.room.shutdown();
    assert_eq!(task.await.unwrap().points, 8);
    assert_eq!(gateway.stats().active_sessions, 0);
    Ok(())
}
