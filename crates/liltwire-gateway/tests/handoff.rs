//! Script both ends of a live session to check handoff barriers and failure recovery.
use std::{io, time::Duration};

use bytes::Bytes;
use liltwire::{
    Admission, FrameReader, FrameWriter, Policy, Tcp, TcpConfig, TcpListener as FrontListener,
    TcpSession,
};
use liltwire_gateway::{
    Backend, Config, Gateway, GatewayLimits, GatewayStats,
    wire::{MAX_TOTAL, Message},
};
use tokio::{
    net::{
        TcpListener,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn number(value: u64) -> Bytes {
    Bytes::copy_from_slice(&value.to_le_bytes())
}

struct Peer {
    reader: FrameReader<OwnedReadHalf>,
    writer: FrameWriter<OwnedWriteHalf>,
}

impl Peer {
    async fn accept(listener: &TcpListener) -> Self {
        let (stream, _) = timeout(IO_TIMEOUT, listener.accept())
            .await
            .expect("gateway opens a backend connection")
            .unwrap();
        let (reader, writer) = stream.into_split();
        Self {
            reader: FrameReader::new(reader, MAX_TOTAL, IO_TIMEOUT).unwrap(),
            writer: FrameWriter::new(writer, MAX_TOTAL, IO_TIMEOUT).unwrap(),
        }
    }

    async fn recv(&mut self) -> Option<Message> {
        timeout(IO_TIMEOUT, self.reader.recv())
            .await
            .expect("gateway sends a backend frame or closes the connection")
            .unwrap()
            .map(|body| Message::decode(body).unwrap())
    }

    async fn expect(&mut self, message: Message) {
        assert_eq!(self.recv().await, Some(message));
    }

    async fn send(&mut self, message: Message) {
        self.writer.send(&message.encode().unwrap()).await.unwrap();
    }
}

struct Counter {
    peer: Peer,
    id: u64,
    epoch: u64,
    value: u64,
}

impl Counter {
    async fn attach(listener: &TcpListener) -> Self {
        let mut peer = Peer::accept(listener).await;
        let Some(Message::Attach { id, epoch }) = peer.recv().await else {
            panic!("gateway must attach a new frontend");
        };
        peer.send(Message::Attached).await;
        Self {
            peer,
            id,
            epoch,
            value: 0,
        }
    }

    async fn reserve(listener: &TcpListener) -> Self {
        let mut peer = Peer::accept(listener).await;
        let Some(Message::Reserve { id, epoch }) = peer.recv().await else {
            panic!("gateway must reserve the target before freezing the source");
        };
        peer.send(Message::Ready).await;
        Self {
            peer,
            id,
            epoch,
            value: 0,
        }
    }

    async fn count(&mut self, increment: u64) -> u64 {
        self.peer.expect(Message::Data(number(increment))).await;
        self.value += increment;
        self.value
    }

    async fn reply(&mut self) {
        self.peer.send(Message::Data(number(self.value))).await;
    }
}

struct Client {
    front: TcpSession,
    backend: Counter,
    task: JoinHandle<io::Result<()>>,
}

impl Client {
    async fn connect(gateway: &Gateway, listener: &FrontListener, backend: &TcpListener) -> Self {
        let (front, accepted) = timeout(IO_TIMEOUT, async {
            tokio::try_join!(
                Tcp::connect(listener.local_addr().unwrap(), TcpConfig::plain()),
                listener.accept()
            )
        })
        .await
        .expect("frontend connects to the gateway")
        .unwrap();
        let gateway = gateway.clone();
        let task = tokio::spawn(async move { gateway.serve_session(accepted).await });
        Self {
            front,
            backend: Counter::attach(backend).await,
            task,
        }
    }

    fn send(&mut self, increments: &[u64]) {
        for &increment in increments {
            assert_eq!(
                self.front
                    .try_send(number(increment), Policy::Required)
                    .unwrap(),
                Admission::Queued
            );
        }
    }

    async fn read(&mut self, expected: u64) {
        assert_eq!(
            timeout(IO_TIMEOUT, self.front.recv())
                .await
                .expect("existing frontend receives the next count")
                .unwrap(),
            Some(number(expected))
        );
    }

    async fn answer(&mut self, increments: &[u64]) {
        for &increment in increments {
            let expected = self.backend.count(increment).await;
            self.backend.reply().await;
            self.read(expected).await;
        }
    }

    async fn increment(&mut self, increment: u64) {
        self.send(&[increment]);
        self.answer(&[increment]).await;
    }

    async fn prepare_target(&mut self, target: &mut Counter) {
        assert_eq!(target.id, self.backend.id);
        assert_eq!(target.epoch, self.backend.epoch + 1);
        target
            .peer
            .expect(Message::Restore(number(self.backend.value)))
            .await;
        target.value = self.backend.value;
        target.peer.send(Message::Restored).await;
        target.peer.expect(Message::Activate).await;
    }

    async fn activate(&mut self, mut target: Counter) {
        self.prepare_target(&mut target).await;
        target.peer.send(Message::Active).await;
        self.backend.peer.expect(Message::Release).await;
        self.backend.peer.send(Message::Released).await;
        self.backend = target;
    }

    async fn close(self) {
        drop(self.front);
        timeout(IO_TIMEOUT, self.task)
            .await
            .expect("gateway completes after frontend closure")
            .unwrap()
            .unwrap();
    }
}

fn config(
    a: &TcpListener,
    b: &TcpListener,
    revision: u64,
    target: &str,
    b_capacity: usize,
) -> Config {
    Config {
        service: "counter".into(),
        revision,
        target: target.into(),
        backends: [
            (
                "a".into(),
                Backend {
                    addr: a.local_addr().unwrap(),
                    capacity: 8,
                },
            ),
            (
                "b".into(),
                Backend {
                    addr: b.local_addr().unwrap(),
                    capacity: b_capacity,
                },
            ),
        ]
        .into(),
        window_ms: 4_000,
        max_pause_ms: 2_000,
        parallelism: 1,
    }
}

async fn listeners() -> (FrontListener, TcpListener, TcpListener) {
    let addr = "127.0.0.1:0".parse().unwrap();
    let front = Tcp::bind(addr, TcpConfig::plain()).await.unwrap();
    let a = TcpListener::bind(addr).await.unwrap();
    let b = TcpListener::bind(addr).await.unwrap();
    (front, a, b)
}

fn assert_binding(gateway: &Gateway, client: &Client, backend: &str) {
    let binding = gateway
        .sessions()
        .into_iter()
        .find(|binding| binding.id == client.backend.id)
        .expect("frontend remains registered");
    assert_eq!(binding.backend, backend);
    assert_eq!(binding.epoch, client.backend.epoch);
}

async fn assert_move_refused_before_connect(
    gateway: &Gateway,
    id: u64,
    epoch: u64,
    target: &str,
    listener: &TcpListener,
) {
    let result = timeout(IO_TIMEOUT, async {
        tokio::select! {
            biased;
            connection = listener.accept() => panic!("unexpected connection to {target}: {connection:?}"),
            result = gateway.move_session(id, epoch, target) => result,
        }
    })
    .await
    .expect("gateway rejects an invalid move without a backend response");
    assert!(result.is_err());
}

async fn request_drain(
    gateway: &Gateway,
    source: &TcpListener,
) -> (Peer, JoinHandle<io::Result<usize>>) {
    let gateway = gateway.clone();
    let task = tokio::spawn(async move { gateway.watch_backend("a", "b").await });
    let mut watch = Peer::accept(source).await;
    watch.expect(Message::Watch).await;
    watch.send(Message::Drain).await;
    (watch, task)
}

#[tokio::test]
async fn backend_notice_moves_two_live_clients_before_confirming_stop() {
    let (front, a, b) = listeners().await;
    let gateway = Gateway::with_limits(
        config(&a, &b, 1, "a", 8),
        GatewayLimits {
            max_sessions: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let mut first = Client::connect(&gateway, &front, &a).await;
    let mut second = Client::connect(&gateway, &front, &a).await;
    first.increment(10).await;
    second.increment(50).await;
    assert_ne!(first.backend.id, second.backend.id);
    first.send(&[1]);
    first.backend.count(1).await;
    second.send(&[1]);
    second.backend.count(1).await;

    // A full, closing gateway can still transfer existing registrations.
    gateway.clone().close_admissions();
    let (mut watch, drain_task) = request_drain(&gateway, &a).await;

    let target = Counter::reserve(&b).await;
    let (moving, waiting) = if target.id == first.backend.id {
        (&mut first, &mut second)
    } else {
        (&mut second, &mut first)
    };
    moving.backend.peer.expect(Message::Freeze).await;
    assert_eq!(gateway.stats().moving_sessions, 2);
    moving.send(&[5, 7]);
    waiting.backend.reply().await;
    waiting.read(waiting.backend.value).await;
    waiting.increment(11).await;
    moving.backend.reply().await;
    moving
        .backend
        .peer
        .send(Message::Snapshot(number(moving.backend.value)))
        .await;
    moving.activate(target).await;
    moving.read(moving.backend.value).await;
    moving.answer(&[5, 7]).await;

    let target = Counter::reserve(&b).await;
    waiting.backend.peer.expect(Message::Freeze).await;
    waiting.send(&[13, 17]);
    waiting
        .backend
        .peer
        .send(Message::Snapshot(number(waiting.backend.value)))
        .await;
    waiting.activate(target).await;
    waiting.answer(&[13, 17]).await;

    watch.expect(Message::SafeToStop).await;
    assert_binding(&gateway, &first, "b");
    assert_binding(&gateway, &second, "b");
    watch.send(Message::StopAccepted).await;
    assert_eq!(
        timeout(IO_TIMEOUT, drain_task)
            .await
            .expect("watch completes after StopAccepted")
            .unwrap()
            .unwrap(),
        2
    );
    first.increment(19).await;
    second.increment(23).await;
    first.close().await;
    second.close().await;
    assert_eq!(
        gateway.stats(),
        GatewayStats {
            admissions_closed: true,
            admitted_sessions: 2,
            client_messages: 11,
            server_messages: 11,
            client_bytes: 88,
            server_bytes: 88,
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn reload_redirects_only_new_clients_and_full_target_keeps_source_live() {
    let (front, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 1)).unwrap();
    let mut existing = Client::connect(&gateway, &front, &a).await;
    existing.increment(4).await;

    gateway.reload(config(&a, &b, 2, "b", 1)).unwrap();
    let mut new = Client::connect(&gateway, &front, &b).await;
    new.increment(20).await;
    existing.increment(9).await;
    assert_binding(&gateway, &existing, "a");
    assert_binding(&gateway, &new, "b");

    assert_move_refused_before_connect(
        &gateway,
        existing.backend.id,
        existing.backend.epoch,
        "b",
        &b,
    )
    .await;
    assert_binding(&gateway, &existing, "a");
    existing.increment(8).await;
    new.increment(12).await;
    existing.close().await;
    new.close().await;
}

#[tokio::test]
async fn restore_rejection_resumes_source_and_retry_fences_old_epoch() {
    let (front, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 1)).unwrap();
    let mut client = Client::connect(&gateway, &front, &a).await;
    client.increment(30).await;
    let id = client.backend.id;
    let epoch = client.backend.epoch;

    let (result, ()) = timeout(IO_TIMEOUT, async {
        tokio::join!(gateway.move_session(id, epoch, "b"), async {
            let mut target = Counter::reserve(&b).await;
            assert_eq!((target.id, target.epoch), (id, epoch + 1));
            client.backend.peer.expect(Message::Freeze).await;
            client.send(&[2, 4]);
            client
                .backend
                .peer
                .send(Message::Snapshot(number(30)))
                .await;
            target.peer.expect(Message::Restore(number(30))).await;
            target.peer.send(Message::Rejected).await;
            client.backend.peer.expect(Message::Resume).await;
            client.backend.peer.send(Message::Resumed).await;
            assert_eq!(target.peer.recv().await, None);
        })
    })
    .await
    .expect("restore rejection resumes the source");
    assert!(result.is_err());
    assert_binding(&gateway, &client, "a");
    client.answer(&[2, 4]).await;

    let (result, ()) = timeout(IO_TIMEOUT, async {
        tokio::join!(gateway.move_session(id, epoch, "b"), async {
            let target = Counter::reserve(&b).await;
            client.backend.peer.expect(Message::Freeze).await;
            client
                .backend
                .peer
                .send(Message::Snapshot(number(36)))
                .await;
            client.activate(target).await;
        })
    })
    .await
    .expect("retry can reuse the target's sole slot");
    result.unwrap();
    assert_binding(&gateway, &client, "b");

    assert_move_refused_before_connect(&gateway, id, epoch, "a", &a).await;
    assert_binding(&gateway, &client, "b");
    client.increment(8).await;
    client.close().await;
}

#[tokio::test]
async fn lost_release_ack_denies_stop_while_target_keeps_serving() {
    let (front, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 8)).unwrap();
    let mut moving = Client::connect(&gateway, &front, &a).await;
    moving.increment(10).await;
    gateway.reload(config(&a, &b, 2, "b", 8)).unwrap();
    let mut resident = Client::connect(&gateway, &front, &b).await;
    resident.increment(20).await;

    let (mut watch, task) = request_drain(&gateway, &a).await;
    let mut target = Counter::reserve(&b).await;
    moving.backend.peer.expect(Message::Freeze).await;
    moving
        .backend
        .peer
        .send(Message::Snapshot(number(10)))
        .await;
    moving.prepare_target(&mut target).await;
    target.peer.send(Message::Active).await;
    moving.backend.peer.expect(Message::Release).await;

    moving.send(&[3]);
    let count = target.count(3).await;
    target.reply().await;
    moving.read(count).await;
    // Dropping the source TCP connection loses the release acknowledgment.
    moving.backend = target;

    assert_eq!(watch.recv().await, None);
    assert!(
        timeout(IO_TIMEOUT, task)
            .await
            .expect("drain returns after the source closes")
            .unwrap()
            .is_err()
    );
    assert!(gateway.drain("a", "b").await.is_err());
    assert_binding(&gateway, &moving, "b");
    moving.increment(5).await;
    resident.increment(7).await;

    let mut newcomer = Client::connect(&gateway, &front, &b).await;
    newcomer.increment(30).await;
    moving.close().await;
    resident.close().await;
    newcomer.close().await;
}

#[tokio::test]
async fn lost_active_ack_closes_session_within_pause_budget() {
    const CLOSE_TIMEOUT: Duration = Duration::from_millis(1_500);

    let (front, a, b) = listeners().await;
    let mut config = config(&a, &b, 1, "a", 8);
    config.max_pause_ms = 300;
    config.window_ms = 10_000;
    let gateway = Gateway::new(config).unwrap();
    let mut client = Client::connect(&gateway, &front, &a).await;
    client.increment(10).await;
    let (mut watch, task) = request_drain(&gateway, &a).await;
    let mut target = Counter::reserve(&b).await;
    client.backend.peer.expect(Message::Freeze).await;
    // The target has a reservation even though the source still owns the session.
    let stats = gateway.backend_stats(None);
    assert_eq!((stats[0].occupied, stats[1].occupied), (1, 1));
    assert!(stats[0].sealed && !stats[0].eligible && stats[1].eligible);
    client
        .backend
        .peer
        .send(Message::Snapshot(number(10)))
        .await;
    client.prepare_target(&mut target).await;

    // The target holds the connection open after Activate without acknowledging it.
    let (session, source, candidate, control, drain) = timeout(CLOSE_TIMEOUT, async {
        tokio::join!(
            client.task,
            client.backend.peer.recv(),
            target.peer.recv(),
            watch.recv(),
            task,
        )
    })
    .await
    .expect("lost Active must fail near the pause budget and before the batch deadline");
    assert!(session.unwrap().is_err());
    assert_eq!(
        source, None,
        "source must receive neither Resume nor Release"
    );
    assert_eq!(candidate, None);
    assert_eq!(control, None, "source must receive no stop authorization");
    assert!(drain.unwrap().is_err());
    assert!(gateway.sessions().is_empty());
    assert_eq!(gateway.stats().uncertain_backends, 2);
    assert!(
        gateway
            .backend_stats(None)
            .iter()
            .all(|b| b.uncertain && !b.eligible && b.occupied == 0)
    );
    assert!(
        !matches!(
            timeout(CLOSE_TIMEOUT, client.front.recv()).await.unwrap(),
            Ok(Some(_))
        ),
        "frontend must close"
    );
}

#[tokio::test]
async fn reserve_rejection_keeps_source_live_without_freeze() {
    let (front, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 8)).unwrap();
    let mut client = Client::connect(&gateway, &front, &a).await;
    client.increment(10).await;

    let id = client.backend.id;
    let epoch = client.backend.epoch;
    let (result, ()) = timeout(IO_TIMEOUT, async {
        tokio::join!(gateway.move_session(id, epoch, "b"), async {
            let mut target = Peer::accept(&b).await;
            target
                .expect(Message::Reserve {
                    id,
                    epoch: epoch + 1,
                })
                .await;
            client.increment(20).await;
            target.send(Message::Rejected).await;
            assert_eq!(target.recv().await, None);
        })
    })
    .await
    .expect("reserve rejection returns an error without freezing the source");
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::ConnectionRefused);
    assert_binding(&gateway, &client, "a");
    client.increment(30).await;
    client.close().await;
}

#[tokio::test]
async fn negotiated_legacy_stream_keeps_its_key_and_serial_across_move() {
    let (_, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 1)).unwrap();
    let initial = [0x32; 8];
    let adopted = [0xa7; 8];
    let listener = Tcp::bind("127.0.0.1:0".parse().unwrap(), TcpConfig::new(initial))
        .await
        .unwrap();
    let (mut front, mut session) = tokio::try_join!(
        Tcp::connect(listener.local_addr().unwrap(), TcpConfig::new(initial)),
        listener.accept()
    )
    .unwrap();
    // An empty encoded KEY request is still a valid frame with its serial.
    front.try_send(Bytes::new(), Policy::Required).unwrap();
    assert_eq!(session.recv().await.unwrap(), Some(Bytes::new()));
    let key_reply = Bytes::from_static(b"synthetic-key-reply");
    session
        .reply_and_switch(key_reply.clone(), adopted)
        .unwrap();
    assert_eq!(front.recv().await.unwrap(), Some(key_reply));
    front.adopt_key(adopted).unwrap();
    let worker = gateway.clone();
    let task = tokio::spawn(async move { worker.serve_session(session).await });
    let mut client = Client {
        front,
        backend: Counter::attach(&a).await,
        task,
    };
    client.increment(3).await;
    let id = client.backend.id;
    let (result, ()) = tokio::join!(gateway.move_session(id, 1, "b"), async {
        let target = Counter::reserve(&b).await;
        client.backend.peer.expect(Message::Freeze).await;
        // Six mismatches would close the connection if the serial were reset.
        client.send(&[1, 2, 3, 4, 5, 6, 7]);
        client.backend.peer.send(Message::Snapshot(number(3))).await;
        client.activate(target).await;
    });
    result.unwrap();
    client.answer(&[1, 2, 3, 4, 5, 6, 7]).await;
    assert_binding(&gateway, &client, "b");
    client.close().await;
}

#[tokio::test(start_paused = true)]
async fn replaying_retirement_does_not_extend_its_original_deadline() {
    let (_, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 1)).unwrap();
    assert_eq!(gateway.drain("a", "b").await.unwrap(), 0);
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(
        gateway.drain("a", "b").await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert!(gateway.reload(config(&a, &b, 2, "a", 1)).is_err());
    assert_eq!(gateway.config().target, "b");
}

#[tokio::test]
async fn bad_or_stale_route_snapshot_is_never_partly_installed() {
    let (_, a, b) = listeners().await;
    let original = config(&a, &b, 12, "a", 1);
    let gateway = Gateway::new(original.clone()).unwrap();
    for mut bad in [
        config(&a, &b, 12, "b", 1),
        config(&a, &b, 13, "b", 1),
        config(&a, &b, 14, "b", 1),
    ] {
        match bad.revision {
            13 => bad.backends.get_mut("b").unwrap().addr = a.local_addr().unwrap(),
            14 => bad.max_pause_ms = bad.window_ms + 1,
            _ => {}
        }
        assert!(gateway.reload(bad).is_err());
        assert_eq!(gateway.config().revision, original.revision);
        assert_eq!(gateway.config().target, original.target);
    }
}

#[test]
fn limits_are_optional_strict_and_nonzero() {
    assert_eq!(
        toml::from_str::<GatewayLimits>("").unwrap(),
        GatewayLimits::default()
    );
    assert!(toml::from_str::<GatewayLimits>("max_clients = 42").is_err());
    for field in ["max_sessions", "bytes_per_second", "messages_per_second"] {
        let limits: GatewayLimits = toml::from_str(&format!("{field} = 0")).unwrap();
        assert_eq!(
            limits.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

async fn expect_admission_refused(gateway: &Gateway) {
    let (_client, incoming) = mpsc::channel(1);
    let (outgoing, _replies) = mpsc::channel(1);
    let result = timeout(
        Duration::from_secs(1),
        gateway.serve_messages(incoming, outgoing),
    )
    .await
    .expect("admission refusal must not wait on the backend");
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
}

#[tokio::test]
async fn registrations_include_pending_attaches_and_close_survives_reload() {
    let (front, a, b) = listeners().await;
    let gateway = Gateway::with_limits(
        config(&a, &b, 1, "a", 8),
        GatewayLimits {
            max_sessions: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let copy = gateway.clone();
    let (_client, incoming) = mpsc::channel(1);
    let (outgoing, _replies) = mpsc::channel(1);
    let attaching = tokio::spawn(async move { copy.serve_messages(incoming, outgoing).await });
    let mut peer = Peer::accept(&a).await;
    peer.expect(Message::Attach { id: 1, epoch: 1 }).await;
    assert_eq!(gateway.stats().active_sessions, 1);
    gateway.reload(config(&a, &b, 2, "b", 8)).unwrap();
    expect_admission_refused(&gateway).await;

    attaching.abort();
    assert!(attaching.await.unwrap_err().is_cancelled());
    assert_eq!(gateway.stats().active_sessions, 0);
    let client = Client::connect(&gateway, &front, &b).await;
    client.close().await;
    gateway.clone().close_admissions();
    gateway.close_admissions();
    gateway.reload(config(&a, &b, 3, "a", 8)).unwrap();
    expect_admission_refused(&gateway).await;
    assert_eq!(
        gateway.stats(),
        GatewayStats {
            admissions_closed: true,
            admitted_sessions: 2,
            rejected_sessions: 2,
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn message_and_byte_budgets_disconnect_before_excess_reaches_backend() {
    let (_, a, b) = listeners().await;
    for limits in [
        GatewayLimits {
            messages_per_second: Some(1),
            ..Default::default()
        },
        GatewayLimits {
            bytes_per_second: Some(8),
            ..Default::default()
        },
    ] {
        let gateway = Gateway::with_limits(config(&a, &b, 1, "a", 8), limits).unwrap();
        let (client, incoming) = mpsc::channel(2);
        let (outgoing, mut replies) = mpsc::channel(1);
        let copy = gateway.clone();
        let task = tokio::spawn(async move { copy.serve_messages(incoming, outgoing).await });
        let mut backend = Counter::attach(&a).await;
        client.send(number(1)).await.unwrap();
        backend.count(1).await;
        backend.reply().await;
        assert_eq!(
            timeout(IO_TIMEOUT, replies.recv()).await.unwrap(),
            Some(number(1))
        );
        client.send(number(2)).await.unwrap();
        let result = timeout(IO_TIMEOUT, task).await.unwrap().unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        assert_eq!(backend.peer.recv().await, None);
        assert_eq!(
            gateway.stats(),
            GatewayStats {
                admitted_sessions: 1,
                rate_limited_sessions: 1,
                client_messages: 1,
                client_bytes: 8,
                server_messages: 1,
                server_bytes: 8,
                ..Default::default()
            }
        );
    }
}

#[tokio::test]
async fn rollout_cutover_keeps_established_sessions_and_rollback_fences_a_prepared_move() {
    use liltwire_gateway::rollout::{Rollout, SplitBy, Variant};
    let (front, a, b) = listeners().await;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 1))
        .unwrap()
        .with_rollout(Rollout {
            by: SplitBy::Connection,
            experiment: "test".into(),
            candidate_bps: 0,
            stable: ["a".into()].into(),
            candidate: ["b".into()].into(),
            include_accounts: Default::default(),
            exclude_accounts: Default::default(),
        })
        .unwrap();
    let mut old = Client::connect(&gateway, &front, &a).await;
    old.increment(11).await;
    let id = old.backend.id;
    gateway.set_share(1, 500).unwrap();
    assert_move_refused_before_connect(&gateway, id, 1, "b", &b).await;
    assert!(gateway.drain("a", "b").await.is_err());
    assert!(!gateway.backend_stats(Some("a"))[0].sealed);
    gateway.cutover(2, Variant::Candidate).unwrap();
    let mut new = Client::connect(&gateway, &front, &b).await;
    new.increment(7).await;
    assert!(gateway.check_admission(None).is_err());
    assert_binding(&gateway, &old, "a");
    assert_binding(&gateway, &new, "b");
    assert_eq!(gateway.backend_stats(Some("b"))[0].admitted_sessions, 1);
    new.close().await;
    let (result, ()) = tokio::join!(gateway.move_session(id, 1, "b"), async {
        let mut target = Counter::reserve(&b).await;
        old.backend.peer.expect(Message::Freeze).await;
        old.backend.peer.send(Message::Snapshot(number(11))).await;
        target.peer.expect(Message::Restore(number(11))).await;
        gateway.cutover(3, Variant::Stable).unwrap();
        target.peer.send(Message::Restored).await;
        old.backend.peer.expect(Message::Resume).await;
        old.backend.peer.send(Message::Resumed).await;
        assert_eq!(target.peer.recv().await, None);
    });
    assert!(result.is_err());
    assert_binding(&gateway, &old, "a");
    old.increment(1).await;
    old.close().await;
    assert_eq!(gateway.stats().active_sessions, 0);
}

#[tokio::test]
async fn verified_backend_tls_rotates_without_a_plaintext_fallback() -> io::Result<()> {
    use liltwire::tls::{TlsClient, TlsListener, server_config_builder};
    use rustls::{RootCertStore, pki_types::PrivatePkcs8KeyDer};
    let id = rcgen::generate_simple_self_signed(vec!["world.test".into()]).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(id.cert.der().clone()).unwrap();
    let server = server_config_builder()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![id.cert.der().clone()],
            PrivatePkcs8KeyDer::from(id.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await?;
    let b = TcpListener::bind("127.0.0.1:0").await?;
    let gateway = Gateway::new(config(&a, &b, 1, "a", 2))?;
    let addr = a.local_addr()?;
    let mut listener = TlsListener::from_listener(
        a,
        server.into(),
        TcpConfig::plain(),
        2.try_into().unwrap(),
        IO_TIMEOUT,
    )?;
    let client =
        |roots| TlsClient::new(roots, "world.test".try_into().unwrap(), IO_TIMEOUT, None).unwrap();
    gateway.set_backend_tls(client(RootCertStore::empty()));
    let (_, bad) = tokio::join!(listener.accept(), gateway.connect_backend(addr));
    assert!(bad.is_err());
    gateway.set_backend_tls(client(roots));
    let (accepted, mut connected) =
        tokio::try_join!(listener.accept(), gateway.connect_backend(addr))?;
    connected.try_send(Bytes::from_static(b"probe"), Policy::Required)?;
    let mut accepted = accepted;
    assert_eq!(accepted.recv().await?.unwrap(), b"probe"[..]);
    Ok(())
}
