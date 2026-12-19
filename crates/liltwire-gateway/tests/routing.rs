//! Scoped admission over both frontend APIs and a real gateway-to-World link.
use bytes::Bytes;
use liltwire::{Policy, TcpConfig, TcpSession, tcp::Role};
use liltwire_gateway::{
    Backend, Config, Gateway, GatewayLimits, Placement,
    discovery::Discovery,
    routing::{RouteKey, WorldRoutes},
    wire::Message,
};
use std::{io::ErrorKind, time::Duration};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};

const WAIT: Duration = Duration::from_secs(5);
const KEY: RouteKey = RouteKey {
    region_id: 1,
    realm_id: 7,
    route: 100,
};

fn health(names: &[&str]) -> Discovery {
    Discovery {
        healthy: names.iter().map(|name| name.to_string()).collect(),
        failure_threshold: 1,
        cooldown_ms: 60_000,
    }
}

fn routes() -> WorldRoutes {
    [
        (RouteKey { route: 0, ..KEY }, ["a".into()].into()),
        (KEY, ["b".into()].into()),
        (RouteKey { route: 101, ..KEY }, Default::default()),
    ]
    .into()
}

async fn setup() -> (Gateway, TcpListener, TcpListener) {
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        service: "game".into(),
        revision: 1,
        target: "a".into(),
        backends: [("a", &a), ("b", &b)]
            .map(|(name, listener)| {
                (
                    name.into(),
                    Backend {
                        addr: listener.local_addr().unwrap(),
                        capacity: 1,
                    },
                )
            })
            .into(),
        window_ms: 10_000,
        max_pause_ms: 1_000,
        parallelism: 1,
    };
    (
        Gateway::with_routes(
            config,
            GatewayLimits::default(),
            health(&["a", "b"]),
            routes(),
        )
        .unwrap(),
        a,
        b,
    )
}

async fn rejected(g: &Gateway, key: RouteKey, owner: Option<Placement<'_>>) -> ErrorKind {
    let (_input, rx) = mpsc::channel(1);
    let (tx, _output) = mpsc::channel(1);
    timeout(WAIT, g.serve_messages_for(rx, tx, key, owner))
        .await
        .unwrap()
        .unwrap_err()
        .kind()
}

async fn expect(peer: &mut TcpSession, message: Message) {
    assert_eq!(
        Message::decode(peer.recv().await.unwrap().unwrap()).unwrap(),
        message
    );
}

fn send(peer: &mut TcpSession, message: Message) {
    peer.try_send(message.encode().unwrap(), Policy::Required)
        .unwrap();
}

async fn accept(listener: &TcpListener, first: Message) -> TcpSession {
    let (socket, _) = listener.accept().await.unwrap();
    let mut peer = TcpSession::from_io(socket, TcpConfig::plain(), Role::Server).unwrap();
    expect(&mut peer, first).await;
    peer
}

#[tokio::test]
async fn readiness_probes_follow_the_service_route_in_each_realm() {
    let (g, a, b) = setup().await;
    let a = a.local_addr().unwrap();
    let b = b.local_addr().unwrap();
    // Empty overrides pause a route even if a responsive default exists.
    assert_eq!(g.probe_targets(Some(101)), (1, vec![]));
    assert_eq!(g.probe_targets(Some(100)), (1, vec![b]));
    assert_eq!(g.probe_targets(Some(102)), (1, vec![a]));
    let mut config = g.config();
    config.revision = 2;
    let mut groups = routes();
    groups.insert(
        RouteKey {
            realm_id: 9,
            route: 0,
            ..KEY
        },
        ["a".into()].into(),
    );
    g.reload_routes(config, health(&["a", "b"]), groups)
        .unwrap();
    assert_eq!(g.probe_targets(Some(100)), (2, vec![a, b]));
    assert_eq!(g.probe_targets(Some(101)), (2, vec![a]));
    assert_eq!(g.stats().admitted_sessions, 0);
    g.close_admissions();
    assert_eq!(g.probe_targets(Some(100)), (2, vec![]));
}

#[tokio::test]
async fn expired_attach_budget_never_opens_a_backend_or_signals_success() {
    let (g, _a, b) = setup().await;
    let (_input, rx) = mpsc::channel(1);
    let (tx, _output) = mpsc::channel(1);
    let (signal, attached) = tokio::sync::oneshot::channel();
    let err = g
        .serve_messages_with_attach(rx, tx, Some(KEY), tokio::time::Instant::now(), signal)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TimedOut);
    assert!(attached.await.is_err());
    assert!(g.sessions().is_empty());
    assert_eq!(g.backend_stats(Some("b"))[0].attach_failures, 0);
    assert!(
        timeout(Duration::from_millis(25), b.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn attachment_signal_requires_confirmation_and_an_interested_receiver() {
    timeout(WAIT, async {
        let (scoped, a, _b) = setup().await;
        let g = Gateway::new(scoped.config()).unwrap();
        g.check_admission(None).unwrap();
        assert!(g.sessions().is_empty());
        assert_eq!(
            g.check_admission(Some(KEY)).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let (input, rx) = mpsc::channel(1);
        let (tx, _output) = mpsc::channel(1);
        let (signal, mut attached) = tokio::sync::oneshot::channel();
        let gateway = g.clone();
        let task = tokio::spawn(async move {
            gateway
                .serve_messages_with_attach(
                    rx,
                    tx,
                    None,
                    tokio::time::Instant::now() + WAIT,
                    signal,
                )
                .await
        });
        let mut peer = accept(&a, Message::Attach { id: 1, epoch: 1 }).await;
        assert_eq!(
            g.check_admission(None).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        assert_eq!(
            attached.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
        drop(attached);
        input.try_send(Bytes::from_static(b"unsent")).unwrap();
        send(&mut peer, Message::Attached);
        assert_eq!(
            task.await.unwrap().unwrap_err().kind(),
            ErrorKind::ConnectionAborted
        );
        assert!(!matches!(peer.recv().await, Ok(Some(_))));
        assert!(g.sessions().is_empty());
        g.check_admission(None).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn exact_route_survives_reload_and_never_spills_into_the_default() {
    timeout(WAIT, async {
        let (g, _a, b) = setup().await;
        g.check_route(KEY).unwrap();
        assert_eq!(
            g.check_route(RouteKey { route: 101, ..KEY })
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
        assert_eq!(
            g.check_route(RouteKey { realm_id: 8, ..KEY })
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );
        assert!(g.sessions().is_empty());
        let (input, rx) = mpsc::channel(1);
        let (tx, _output) = mpsc::channel(1);
        let gateway = g.clone();
        let task = tokio::spawn(async move { gateway.serve_messages_for(rx, tx, KEY, None).await });
        let mut peer = accept(&b, Message::Attach { id: 1, epoch: 1 }).await;
        assert_eq!(
            g.check_route(KEY).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        send(&mut peer, Message::Attached);
        assert_eq!(rejected(&g, KEY, None).await, ErrorKind::WouldBlock);
        assert_eq!(
            g.move_session(1, 1, "a").await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            g.drain("b", "a").await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert!(!g.backend_stats(Some("b"))[0].sealed);
        let mut next = g.config();
        next.revision = 2;
        g.reload_routes(next, health(&["a"]), routes()).unwrap();
        let cmd = Bytes::from_static(b"action");
        input.send(cmd.clone()).await.unwrap();
        expect(&mut peer, Message::Data(cmd)).await;
        drop(input);
        task.await.unwrap().unwrap();
        assert_eq!(rejected(&g, KEY, None).await, ErrorKind::WouldBlock);
        assert_eq!(
            rejected(&g, RouteKey { route: 101, ..KEY }, None).await,
            ErrorKind::WouldBlock
        );
        assert_eq!(g.stats().admitted_sessions, 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stream_uses_same_realm_default_and_respects_open_circuits() {
    timeout(WAIT, async {
        let (g, a, _b) = setup().await;
        let key = RouteKey { route: 102, ..KEY };
        let (local, remote) = tokio::io::duplex(64);
        let front = TcpSession::from_io(local, TcpConfig::plain(), Role::Server).unwrap();
        let mut client = TcpSession::from_io(remote, TcpConfig::plain(), Role::Client).unwrap();
        client
            .try_send(Bytes::from_static(b"join"), Policy::Required)
            .unwrap();
        let gateway = g.clone();
        let task = tokio::spawn(async move { gateway.serve_session_for(front, key, None).await });
        drop(accept(&a, Message::Attach { id: 1, epoch: 1 }).await);
        assert!(task.await.unwrap().is_err());
        assert_eq!(g.backend_stats(Some("a"))[0].circuit_trips, 1);
        assert_eq!(rejected(&g, key, None).await, ErrorKind::WouldBlock);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scope_and_placement_are_mandatory_preconditions_when_specified() {
    let (g, _a, _b) = setup().await;
    for key in [
        RouteKey {
            region_id: 2,
            ..KEY
        },
        RouteKey { realm_id: 8, ..KEY },
    ] {
        assert_eq!(rejected(&g, key, None).await, ErrorKind::NotFound);
    }
    for placement in [
        Placement {
            backend: "a",
            revision: 1,
        },
        Placement {
            backend: "b",
            revision: 2,
        },
    ] {
        assert_eq!(
            rejected(&g, KEY, Some(placement)).await,
            ErrorKind::InvalidInput
        );
    }
    let (_input, rx) = mpsc::channel(1);
    let (tx, _output) = mpsc::channel(1);
    assert_eq!(
        g.serve_messages(rx, tx).await.unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let mut next = g.config();
    next.revision = 2;
    assert!(g.reload_discovery(next.clone(), health(&["a"])).is_err());
    for invalid in [
        [(KEY, ["missing".into()].into())].into(),
        [(RouteKey { realm_id: 0, ..KEY }, ["b".into()].into())].into(),
    ] {
        assert!(
            g.reload_routes(next.clone(), health(&["b"]), invalid)
                .is_err()
        );
    }
    assert_eq!(g.config().revision, 1);
    assert_eq!(g.stats().rejected_sessions, 5);
    assert_eq!(g.stats().admitted_sessions, 0);
    g.drain("b", "a").await.unwrap();
    assert_eq!(rejected(&g, KEY, None).await, ErrorKind::WouldBlock);
}

#[tokio::test]
async fn pinned_owner_cannot_be_evacuated_even_to_a_healthy_peer_in_the_group() {
    timeout(WAIT, async {
        let (g, _a, b) = setup().await;
        let mut next = g.config();
        next.revision = 2;
        let group = [(KEY, ["a".into(), "b".into()].into())].into();
        g.reload_routes(next, health(&["a", "b"]), group).unwrap();
        let owner = Placement {
            backend: "b",
            revision: 2,
        };
        let (input, rx) = mpsc::channel(1);
        let (tx, _output) = mpsc::channel(1);
        let gateway = g.clone();
        let task =
            tokio::spawn(async move { gateway.serve_messages_for(rx, tx, KEY, Some(owner)).await });
        let mut peer = accept(&b, Message::Attach { id: 1, epoch: 1 }).await;
        send(&mut peer, Message::Attached);
        assert_eq!(rejected(&g, KEY, Some(owner)).await, ErrorKind::WouldBlock);
        assert_eq!(
            g.move_session(1, 1, "a").await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            g.drain("b", "a").await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert!(!g.backend_stats(Some("b"))[0].sealed);
        drop(input);
        task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn removing_destination_before_commit_resumes_the_source() {
    timeout(WAIT, async {
        let (g, a, b) = setup().await;
        let (input, rx) = mpsc::channel(1);
        let (tx, _output) = mpsc::channel(1);
        let gateway = g.clone();
        let task = tokio::spawn(async move { gateway.serve_messages_for(rx, tx, KEY, None).await });
        let mut source = accept(&b, Message::Attach { id: 1, epoch: 1 }).await;
        send(&mut source, Message::Attached);
        let mut next = g.config();
        next.revision = 2;
        let group = [(KEY, ["a".into(), "b".into()].into())].into();
        g.reload_routes(next.clone(), health(&["a", "b"]), group)
            .unwrap();
        let gateway = g.clone();
        let change = tokio::spawn(async move { gateway.move_session(1, 1, "a").await });
        let mut target = accept(&a, Message::Reserve { id: 1, epoch: 2 }).await;
        send(&mut target, Message::Ready);
        expect(&mut source, Message::Freeze).await;
        send(&mut source, Message::Snapshot(Bytes::new()));
        expect(&mut target, Message::Restore(Bytes::new())).await;
        next.revision = 3;
        g.reload_routes(next, health(&["a", "b"]), routes())
            .unwrap();
        send(&mut target, Message::Restored);
        expect(&mut source, Message::Resume).await;
        send(&mut source, Message::Resumed);
        assert_eq!(
            change.await.unwrap().unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let binding = &g.sessions()[0];
        assert_eq!(binding.epoch, 1);
        assert_eq!(binding.backend, "b");
        assert_eq!(g.stats().uncertain_backends, 0);
        drop(input);
        task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scoped_selection_intersects_the_group_with_current_health() {
    timeout(WAIT, async {
        let (g, a, _b) = setup().await;
        let mut next = g.config();
        next.revision = 2;
        let group = [(KEY, ["a".into(), "b".into()].into())].into();
        g.reload_routes(next.clone(), health(&["a"]), group)
            .unwrap();
        let owner = Placement {
            backend: "b",
            revision: 2,
        };
        assert_eq!(rejected(&g, KEY, Some(owner)).await, ErrorKind::WouldBlock);
        let (input, rx) = mpsc::channel(1);
        let (tx, _output) = mpsc::channel(1);
        let gateway = g.clone();
        let task = tokio::spawn(async move { gateway.serve_messages_for(rx, tx, KEY, None).await });
        let mut peer = accept(&a, Message::Attach { id: 1, epoch: 1 }).await;
        send(&mut peer, Message::Attached);
        drop(input);
        task.await.unwrap().unwrap();
        next.revision = 3;
        g.reload_routes(
            next,
            health(&["a", "b"]),
            [(KEY, ["b".into()].into())].into(),
        )
        .unwrap();
        assert!(!g.backend_stats(Some("a"))[0].eligible);
        assert!(g.backend_stats(Some("b"))[0].eligible);
    })
    .await
    .unwrap();
}
