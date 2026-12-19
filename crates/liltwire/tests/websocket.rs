#![cfg(feature = "websocket")]
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use liltwire::websocket::{MAX_PAYLOAD, accept_origin};
use std::{io, time::Duration};
use tokio::{io::duplex, time::timeout};
use tokio_tungstenite::{
    client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[tokio::test]
async fn browser_origin_and_binary_boundaries() {
    timeout(Duration::from_secs(3), async {
        for origin in ["https://other.test", "https://game.test"] {
            let (client, server) = duplex(4096);
            let mut request = "ws://localhost/".into_client_request().unwrap();
            request
                .headers_mut()
                .insert("origin", origin.parse().unwrap());
            let (client, server) = tokio::join!(
                client_async(request, client),
                accept_origin(server, Some("https://game.test"))
            );
            if origin != "https://game.test" {
                assert!(client.is_err() && server.is_err());
                continue;
            }
            let (mut client, _) = client.unwrap();
            let mut server = server.unwrap();
            assert!(server.send(Bytes::new()).await.is_err());
            assert!(server.send(vec![0; MAX_PAYLOAD + 1].into()).await.is_err());
            let body = Bytes::from_static(b"test");
            client.send(Message::Ping(body.clone())).await.unwrap();
            client.send(Message::Binary(body.clone())).await.unwrap();
            assert_eq!(server.recv().await.unwrap(), Some(body.clone()));
            assert_eq!(client.next().await.unwrap().unwrap(), Message::Pong(body));
            client.send(Message::Text("no".into())).await.unwrap();
            assert_eq!(
                server.recv().await.unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn close_is_acknowledged() {
    let (client, server) = duplex(4096);
    let (client, server) = tokio::join!(
        client_async("ws://localhost/", client),
        accept_origin(server, None)
    );
    let (mut client, _) = client.unwrap();
    let mut server = server.unwrap();
    client.close(None).await.unwrap();
    assert!(server.recv().await.unwrap().is_none());
    assert!(matches!(client.next().await, Some(Ok(Message::Close(_)))));
}

use liltwire::websocket::WebSocketConfig;
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn invalid_limits_and_stalled_upgrade_fail_before_admission() {
    let (_client, server) = duplex(4096);
    let config = WebSocketConfig {
        max_payload: 0,
        ..Default::default()
    };
    assert_eq!(
        config.accept(server).await.err().unwrap().kind(),
        io::ErrorKind::InvalidInput
    );

    let (_client, server) = duplex(4096);
    let config = WebSocketConfig {
        handshake_timeout: Duration::from_secs(2),
        ..Default::default()
    };
    let start = Instant::now();
    assert_eq!(
        config
            .accept_origin(server, None)
            .await
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(start.elapsed(), config.handshake_timeout);
}

#[tokio::test(start_paused = true)]
async fn ping_and_cancelled_recv_do_not_extend_idle_deadline() {
    let (client, server) = duplex(4096);
    let config = WebSocketConfig {
        idle_timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let (client, server) = tokio::join!(
        client_async("ws://localhost/", client),
        config.accept(server)
    );
    let (mut client, _) = client.unwrap();
    let mut server = server.unwrap();
    let start = Instant::now();
    assert!(
        timeout(Duration::from_secs(2), server.recv())
            .await
            .is_err()
    );
    client.send(Message::Ping(Bytes::new())).await.unwrap();
    assert_eq!(
        server.recv().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(start.elapsed(), config.idle_timeout);
    assert!(server.recv().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn stalled_or_cancelled_write_is_terminal() {
    for cancel in [false, true] {
        let (client, server) = duplex(1024);
        let config = WebSocketConfig {
            write_timeout: Duration::from_secs(3),
            ..Default::default()
        };
        let (client, server) = tokio::join!(
            client_async("ws://localhost/", client),
            config.accept(server)
        );
        let (_client, _) = client.unwrap();
        let mut server = server.unwrap();
        let write = server.send(vec![42; 4096].into());
        if cancel {
            assert!(timeout(Duration::from_secs(1), write).await.is_err());
        } else {
            assert_eq!(write.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        }
        assert_eq!(
            server
                .send(Bytes::from_static(b"retry"))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }
}

#[tokio::test]
async fn configured_message_cap_applies_in_both_directions_without_limiting_ping() {
    let (client, server) = duplex(4096);
    let config = WebSocketConfig {
        max_payload: 4,
        ..Default::default()
    };
    let (client, server) = tokio::join!(
        client_async("ws://localhost/", client),
        config.accept(server)
    );
    let (mut client, _) = client.unwrap();
    let mut server = server.unwrap();
    let big = Bytes::from_static(b"12345");
    assert_eq!(
        server.send(big.clone()).await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    client.send(Message::Ping(big.clone())).await.unwrap();
    client.send(Message::Binary(big.slice(..4))).await.unwrap();
    assert_eq!(server.recv().await.unwrap(), Some(big.slice(..4)));
    assert_eq!(
        client.next().await.unwrap().unwrap(),
        Message::Pong(big.clone())
    );
    client.send(Message::Binary(big)).await.unwrap();
    assert!(server.recv().await.is_err());
    assert!(server.recv().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn binary_payload_refreshes_idle_deadline_once() {
    let (client, server) = duplex(4096);
    let config = WebSocketConfig {
        idle_timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let (client, server) = tokio::join!(
        client_async("ws://localhost/", client),
        config.accept(server)
    );
    let (mut client, _) = client.unwrap();
    let mut server = server.unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    client
        .send(Message::Binary(Bytes::from_static(b"data")))
        .await
        .unwrap();
    let start = Instant::now();
    assert_eq!(server.recv().await.unwrap().unwrap(), &b"data"[..]);
    assert_eq!(
        server.recv().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(start.elapsed(), config.idle_timeout);
}
