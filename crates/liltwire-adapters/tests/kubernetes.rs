#![cfg(feature = "kubernetes")]

use liltwire_adapters::{
    discovery::{WorldDiscovery, WorldTarget},
    kubernetes::{
        EndpointWatcherConfig, KubernetesClient, KubernetesWorldDiscovery, LeaderElectionConfig,
        OwnershipCoordinator, OwnershipObserver, run_leader_elected,
    },
};
use serde_json::{Value, json};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::watch,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

// Drive the REST client through loopback, with a fresh TCP connection per request.
async fn respond(server: &TcpListener, status: u16, reply: Value) -> io::Result<(String, Value)> {
    let (socket, _) = timeout(Duration::from_secs(3), server.accept()).await??;
    let mut socket = BufReader::new(socket);
    let mut request = String::new();
    socket.read_line(&mut request).await?;
    let mut len = 0;
    loop {
        let mut header = String::new();
        socket.read_line(&mut header).await?;
        if header.trim().is_empty() {
            break;
        }
        assert!(!header.to_ascii_lowercase().starts_with("authorization:"));
        if let Some(n) = header.to_ascii_lowercase().strip_prefix("content-length:") {
            len = n.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; len];
    socket.read_exact(&mut body).await?;
    let body = if len > 0 {
        serde_json::from_slice(&body)?
    } else {
        Value::Null
    };
    let reply = if !body.is_null() && (200..300).contains(&status) {
        let mut saved = body.clone();
        saved["metadata"]["resourceVersion"] = reply["metadata"]["resourceVersion"].clone();
        saved
    } else {
        reply
    };
    let json = format!("{reply}\n");
    let response = format!(
        "HTTP/1.1 {status} Mock\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{json}",
        json.len()
    );
    socket.write_all(response.as_bytes()).await?;
    Ok((request, body))
}

fn endpoints() -> Value {
    json!({
        "metadata":{"resourceVersion":"42"},
        "items":[{"addressType":"IPv4",
            "ports":[{"name":"other","port":7777},{"name":"world","port":18000}],
            "endpoints":[
                {"addresses":["10.0.0.1"],"conditions":{"ready":true}},
                {"addresses":["10.0.0.2"],"conditions":{"ready":false}},
                {"addresses":["10.0.0.3"],"conditions":{"terminating":true}},
                {"addresses":["10.0.0.1"]}
            ]}]
    })
}

#[tokio::test]
async fn list_watch_recovers_without_publishing_partial_results() -> io::Result<()> {
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let client = KubernetesClient::local_proxy("game", server.local_addr()?)?;
    let discovery =
        KubernetesWorldDiscovery::new(client, EndpointWatcherConfig::new("service", "world", 12))?;
    let (tx, mut rx) = watch::channel(Vec::new());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let worker = discovery.clone();
    let task = tokio::spawn(async move { worker.run(tx, stop).await });
    let (list, _) = respond(&server, 200, endpoints()).await?;
    assert!(list.contains("/apis/discovery.k8s.io/v1/namespaces/game/endpointslices?"));
    assert!(list.contains("kubernetes.io%2Fservice-name%3Dservice"));
    timeout(Duration::from_secs(2), rx.changed())
        .await?
        .unwrap();
    let first = rx.borrow().clone();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].addr, "10.0.0.1:18000".parse().unwrap());
    assert_eq!(first[0].capacity, 12);
    let (request, _) = respond(&server, 410, json!({})).await?;
    assert!(request.contains("watch=true") && request.contains("resourceVersion=42"));
    respond(&server, 503, json!({})).await?;
    assert_eq!(*rx.borrow(), first);
    respond(
        &server,
        200,
        json!({"metadata":{"resourceVersion":"45"}, "items":[]}),
    )
    .await?;
    timeout(Duration::from_secs(2), rx.changed())
        .await?
        .unwrap();
    assert!(rx.borrow().is_empty());
    shutdown.cancel();
    timeout(Duration::from_secs(2), task).await???;
    assert!(discovery.stats().failures >= 2);
    Ok(())
}

#[tokio::test]
async fn invalid_api_inputs_and_incomplete_lists_fail_closed() -> io::Result<()> {
    assert!(KubernetesClient::local_proxy("game", "203.0.113.1:80".parse().unwrap()).is_err());
    assert!(KubernetesClient::local_proxy("../", "127.0.0.1:80".parse().unwrap()).is_err());
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let client = KubernetesClient::local_proxy("game", server.local_addr()?)?;
    let discovery =
        KubernetesWorldDiscovery::new(client, EndpointWatcherConfig::new("svc", "world", 3))?;
    let mut list = endpoints();
    list["metadata"]["continue"] = "page2".into();
    let (result, sent) = tokio::join!(discovery.discover(), respond(&server, 200, list));
    sent?;
    assert!(result.is_err());
    Ok(())
}

fn election() -> LeaderElectionConfig {
    let mut config = LeaderElectionConfig::new("zone-1", "coord-1");
    config.renew_interval = Duration::from_millis(150);
    config
}

#[tokio::test]
async fn lost_lease_cancels_the_elected_task() -> io::Result<()> {
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let client = KubernetesClient::local_proxy("game", server.local_addr()?)?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_leader_elected(
        client,
        election(),
        CancellationToken::new(),
        |lost| async move {
            lost.cancelled().await;
            tx.send(()).unwrap();
            Ok(())
        },
    ));
    let (get, _) = respond(&server, 404, json!({})).await?;
    assert!(get.starts_with("GET /apis/coordination.k8s.io/v1/namespaces/game/leases/zone-1 "));
    let (post, payload) =
        respond(&server, 201, json!({"metadata":{"resourceVersion":"2"}})).await?;
    assert!(post.starts_with("POST "));
    assert_eq!(payload["spec"]["holderIdentity"], "coord-1");
    let (put, renewal) = respond(&server, 409, json!({})).await?;
    assert!(put.starts_with("PUT "));
    assert_eq!(renewal["metadata"]["resourceVersion"], "2");
    timeout(Duration::from_secs(1), rx).await?.unwrap();
    assert!(task.await?.is_err());
    Ok(())
}

#[tokio::test]
async fn assignments_share_the_leader_cas_and_advance_on_rebalance() -> io::Result<()> {
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let client = KubernetesClient::local_proxy("game", server.local_addr()?)?;
    let observer = OwnershipObserver::new(client.clone(), "zone-1")?;
    let stop = CancellationToken::new();
    let mut world = WorldTarget {
        world_id: "blue".into(),
        addr: "127.0.0.1:7777".parse().unwrap(),
        capacity: 16,
    };
    let (tx, rx) = watch::channel(vec![world.clone()]);
    let coordinator = OwnershipCoordinator::new(2)?;
    let task = tokio::spawn(coordinator.run(client, election(), rx, stop.clone()));
    respond(&server, 404, json!({})).await?;
    let (_, mut initial) =
        respond(&server, 201, json!({"metadata":{"resourceVersion":"3"}})).await?;
    initial["metadata"]["resourceVersion"] = "3".into();
    world.world_id = "green".into();
    tx.send(vec![world]).unwrap();
    let (_, next) = respond(&server, 200, json!({"metadata":{"resourceVersion":"4"}})).await?;
    stop.cancel();
    task.await??;
    let (old, served) = tokio::join!(observer.read(), respond(&server, 200, initial));
    served?;
    let old = old?;
    assert_eq!(old.owner(1)?, "blue");
    let (new, served) = tokio::join!(observer.read(), respond(&server, 200, next.clone()));
    served?;
    let new = new?;
    assert!(new.epoch > old.epoch);
    assert_eq!(new.owner(1)?, "green");
    assert!(new.owner(2).is_err());
    let mut stale = next;
    stale["spec"]["renewTime"] = "2000-01-01T00:00:00.000000Z".into();
    let (expired, served) = tokio::join!(observer.read(), respond(&server, 200, stale));
    served?;
    assert!(expired.is_err());
    Ok(())
}

#[tokio::test]
async fn takeover_observes_the_previous_version_for_a_full_lease() -> io::Result<()> {
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let client = KubernetesClient::local_proxy("game", server.local_addr()?)?;
    // Even a wildly stale wall clock on the old holder cannot force immediate takeover.
    let lease = json!({
        "metadata":{"resourceVersion":"17"},
        "spec":{
            "holderIdentity":"coord-2",
            "leaseDurationSeconds":1,
            "leaseTransitions":3,
            "renewTime":"2000-01-01T00:00:00.000000Z"
        }
    });
    let start = tokio::time::Instant::now();
    let task = tokio::spawn(run_leader_elected(
        client,
        election(),
        CancellationToken::new(),
        |_| async { Ok(()) },
    ));
    timeout(Duration::from_secs(5), async {
        loop {
            let (request, body) = respond(&server, 200, lease.clone()).await?;
            if request.starts_with("GET ") {
                continue;
            }
            assert!(request.starts_with("PUT "));
            assert!(start.elapsed() >= Duration::from_secs(1));
            assert_eq!(body["metadata"]["resourceVersion"], "17");
            assert_eq!(body["spec"]["leaseTransitions"], 4);
            assert_eq!(body["spec"]["holderIdentity"], "coord-1");
            return task.await?;
        }
    })
    .await?
}
