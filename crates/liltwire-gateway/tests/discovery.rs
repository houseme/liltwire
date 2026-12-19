//! Exercise discovery revisions, pinned placement and circuit transitions on loopback.
use bytes::Bytes;
use liltwire::{FrameReader, FrameWriter};
use liltwire_gateway::{
    Backend, Config, Gateway, GatewayLimits,
    discovery::{CircuitState, Discovery},
    wire::{MAX_TOTAL, Message},
};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::{advance, pause, resume, timeout},
};

const WAIT: Duration = Duration::from_secs(5);

fn policy(names: &[&str]) -> Discovery {
    Discovery {
        healthy: names.iter().map(|name| name.to_string()).collect(),
        failure_threshold: 1,
        cooldown_ms: 10_000,
    }
}

fn gateway(backends: &[(&str, &TcpListener, usize)]) -> Gateway {
    let config = Config {
        service: "game".into(),
        revision: 1,
        target: backends[0].0.into(),
        backends: backends
            .iter()
            .map(|(name, listener, capacity)| {
                (
                    name.to_string(),
                    Backend {
                        addr: listener.local_addr().unwrap(),
                        capacity: *capacity,
                    },
                )
            })
            .collect(),
        window_ms: 10_000,
        max_pause_ms: 1_000,
        parallelism: 1,
    };
    let policy = policy(&backends.iter().map(|b| b.0).collect::<Vec<_>>());
    Gateway::with_discovery(config, GatewayLimits::default(), policy).unwrap()
}

// A queued payload makes an observed Data proof that Attach completed.
fn connect(gateway: &Gateway) -> (mpsc::Sender<Bytes>, JoinHandle<io::Result<()>>) {
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"action")).unwrap();
    let gateway = gateway.clone();
    let task = tokio::spawn(async move {
        let (out, _replies) = mpsc::channel(1);
        gateway.serve_messages(rx, out).await
    });
    (tx, task)
}

async fn request(listener: &TcpListener) -> FrameReader<TcpStream> {
    let (stream, _) = listener.accept().await.unwrap();
    let mut reader = FrameReader::new(stream, MAX_TOTAL, WAIT).unwrap();
    let msg = Message::decode(reader.recv().await.unwrap().unwrap()).unwrap();
    assert!(matches!(msg, Message::Attach { epoch: 1, .. }));
    reader
}

async fn finish(task: JoinHandle<io::Result<()>>) -> ErrorKind {
    task.await.unwrap().unwrap_err().kind()
}

#[tokio::test]
async fn discovery_weights_load_and_replaces_health_without_moving_owners() {
    timeout(WAIT, async {
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let g = gateway(&[("a", &a, 2), ("b", &b, 4)]);
        let mut live = Vec::new();
        for listener in [&a, &b, &b, &a] {
            live.push((connect(&g), request(listener).await));
        }
        let old = g.sessions();
        let stats = g.backend_stats(None);
        assert_eq!((stats[0].occupied, stats[1].occupied), (2, 2));
        assert!(!stats[0].eligible && stats[1].eligible);
        let mut config = g.config();
        config.revision = 2;
        assert!(g.reload(config.clone()).is_err());
        assert!(
            g.reload_discovery(config.clone(), policy(&["unknown"]))
                .is_err()
        );
        assert_eq!(g.config().revision, 1);
        g.reload_discovery(config.clone(), policy(&[])).unwrap();
        assert!(g.backend_stats(None).iter().all(|b| {
            b.revision == 2 && b.healthy == Some(false) && !b.eligible && b.occupied == 2
        }));
        assert!(g.reload_discovery(config.clone(), policy(&["b"])).is_err());
        assert_eq!(finish(connect(&g).1).await, ErrorKind::WouldBlock);
        assert_eq!(g.sessions(), old);
        assert_eq!(
            g.move_session(old[0].id, 1, "b").await.unwrap_err().kind(),
            ErrorKind::WouldBlock
        );

        let c = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.revision = 3;
        config.backends.insert(
            "c".into(),
            Backend {
                addr: c.local_addr().unwrap(),
                capacity: 1,
            },
        );
        g.reload_discovery(config, policy(&["c"])).unwrap();
        let pending = connect(&g);
        let _peer = request(&c).await;
        assert_eq!(finish(connect(&g).1).await, ErrorKind::WouldBlock);
        assert_eq!(g.stats().active_sessions, 5);
        assert_eq!(g.stats().rejected_sessions, 2);
        pending.1.abort();
        for ((_, task), _) in live {
            task.abort();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn transport_failure_opens_the_circuit_and_only_one_half_open_attach_may_run() {
    timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let g = gateway(&[("a", &listener, 5)]);
        let rejected = connect(&g);
        let (stream, _) = listener.accept().await.unwrap();
        let (read, write) = stream.into_split();
        let mut reader = FrameReader::new(read, MAX_TOTAL, WAIT).unwrap();
        reader.recv().await.unwrap().unwrap();
        let mut writer = FrameWriter::new(write, MAX_TOTAL, WAIT).unwrap();
        writer
            .send(&Message::Rejected.encode().unwrap())
            .await
            .unwrap();
        assert_eq!(finish(rejected.1).await, ErrorKind::ConnectionRefused);
        assert!(
            g.prometheus()
                .contains("backend_attach_failures_total{backend=\"a\"} 0\n")
        );
        let failed = connect(&g);
        drop(request(&listener).await);
        assert_ne!(finish(failed.1).await, ErrorKind::WouldBlock);
        let stats = &g.backend_stats(Some("a"))[0];
        assert_eq!(stats.circuit, CircuitState::Open);
        assert!(!stats.eligible);
        assert_eq!((stats.attach_failures, stats.circuit_trips), (1, 1));
        assert!(
            g.prometheus()
                .contains("backend_circuit_open{backend=\"a\"} 1\n")
        );
        assert_eq!(finish(connect(&g).1).await, ErrorKind::WouldBlock);
        let mut config = g.config();
        config.revision += 1;
        g.reload_discovery(config, policy(&["a"])).unwrap();
        assert_eq!(finish(connect(&g).1).await, ErrorKind::WouldBlock);

        pause();
        advance(Duration::from_secs(11)).await;
        resume();
        let stats = &g.backend_stats(Some("a"))[0];
        assert_eq!(stats.circuit, CircuitState::HalfOpen);
        assert!(stats.eligible);
        assert!(
            g.prometheus()
                .contains("backend_circuit_half_open{backend=\"a\"} 1\n")
        );
        let probe = connect(&g);
        let _peer = request(&listener).await;
        let stats = &g.backend_stats(Some("a"))[0];
        assert_eq!(stats.circuit, CircuitState::Probing);
        assert!(!stats.eligible);
        assert!(
            g.prometheus()
                .contains("backend_circuit_half_open{backend=\"a\"} 1\n")
        );
        assert_eq!(finish(connect(&g).1).await, ErrorKind::WouldBlock);
        probe.1.abort();
        assert!(probe.1.await.unwrap_err().is_cancelled());

        let live = connect(&g);
        let (stream, _) = listener.accept().await.unwrap();
        let (read, write) = stream.into_split();
        let mut reader = FrameReader::new(read, MAX_TOTAL, WAIT).unwrap();
        reader.recv().await.unwrap().unwrap();
        let mut writer = FrameWriter::new(write, MAX_TOTAL, WAIT).unwrap();
        writer
            .send(&Message::Attached.encode().unwrap())
            .await
            .unwrap();
        let body = Message::decode(reader.recv().await.unwrap().unwrap()).unwrap();
        assert_eq!(body, Message::Data(Bytes::from_static(b"action")));
        let text = g.prometheus();
        assert!(text.contains("backend_circuit_trips_total{backend=\"a\"} 1\n"));
        assert!(text.contains("backend_circuit_half_open{backend=\"a\"} 0\n"));
        assert!(text.contains("backend_eligible{backend=\"a\"} 1\n"));
        assert!(text.contains("liltwire_gateway_client_bytes_total 6\n"));
        drop(live.0);
        live.1.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn snapshot_defaults_and_metric_escaping() {
    let discovery: Discovery = toml::from_str("healthy = []").unwrap();
    assert_eq!(
        (discovery.failure_threshold, discovery.cooldown_ms),
        (3, 5000)
    );
    let config = Config {
        service: "game".into(),
        revision: 1,
        target: "a\n\"\\".into(),
        backends: [(
            "a\n\"\\".into(),
            Backend {
                addr: "127.0.0.1:1".parse().unwrap(),
                capacity: 2,
            },
        )]
        .into(),
        window_ms: 2000,
        max_pause_ms: 100,
        parallelism: 2,
    };
    let mut bad = discovery.clone();
    bad.failure_threshold = 0;
    assert!(bad.validate(&config).is_err());
    bad.failure_threshold = 1;
    bad.cooldown_ms = 0;
    assert!(bad.validate(&config).is_err());
    let text = Gateway::new(config).unwrap().prometheus();
    assert!(text.contains(r#"liltwire_gateway_backend_capacity{backend="a\n\"\\"} 2"#));
    assert!(!text.contains("127.0.0.1"));
}

#[tokio::test]
async fn pinned_rooms_never_fall_back_to_another_backend() {
    use liltwire_gateway::Placement;
    timeout(WAIT, async {
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let g = gateway(&[("a", &a, 10), ("b", &b, 1)]);
        let pinned = |revision| {
            let g = g.clone();
            tokio::spawn(async move {
                let (_input, rx) = mpsc::channel(1);
                let (tx, _output) = mpsc::channel(1);
                g.serve_messages_on(
                    rx,
                    tx,
                    Placement {
                        backend: "b",
                        revision,
                    },
                )
                .await
            })
        };
        let task = pinned(1);
        let _peer = request(&b).await;
        assert_eq!(finish(pinned(1)).await, ErrorKind::WouldBlock);
        task.abort();
        let _ = task.await;
        let mut config = g.config();
        config.revision = 2;
        g.reload_discovery(config, policy(&["a"])).unwrap();
        assert_eq!(finish(pinned(1)).await, ErrorKind::InvalidInput);
        assert_eq!(finish(pinned(2)).await, ErrorKind::WouldBlock);
        assert_eq!(g.stats().active_sessions, 0);
    })
    .await
    .unwrap();
}
