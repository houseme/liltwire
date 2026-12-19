#![cfg(feature = "udp")]

use std::{io::ErrorKind, time::Duration};

use liltwire::udp::{RawUdp, UdpConfig, UdpRateLimit};
use tokio::{net::UdpSocket, time::timeout};

const LOOPBACK: &str = "127.0.0.1:0";

#[tokio::test]
async fn a_rate_window_must_admit_at_least_one_maximum_packet() {
    for (packets_per_second, bytes_per_second) in [(0, 1200), (1, 1199)] {
        let config = UdpConfig {
            max_datagram_size: 1200,
            rate_limit: Some(UdpRateLimit {
                packets_per_second,
                bytes_per_second,
            }),
        };
        assert!(
            matches!(
                RawUdp::bind(LOOPBACK, config).await,
                Err(e) if e.kind() == ErrorKind::InvalidInput
            ),
            "{config:?}"
        );
    }
}

#[tokio::test]
async fn multi_peer_and_fixed_peer_preserve_datagram_boundaries() {
    let mut server = RawUdp::bind(LOOPBACK, UdpConfig::default()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = RawUdp::bind(LOOPBACK, UdpConfig::default()).await.unwrap();
    let other = UdpSocket::bind(LOOPBACK).await.unwrap();
    other
        .send_to(b"pre-connect", client.local_addr().unwrap())
        .await
        .unwrap();
    let mut client = client.connect(server_addr).await.unwrap();

    assert_eq!(client.peer_addr(), server_addr);
    client.send(b"one").await.unwrap();
    let (data, peer) = timeout(Duration::from_secs(2), server.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, &b"one"[..]);
    assert_eq!(peer, client.local_addr().unwrap());

    other.send_to(b"", server_addr).await.unwrap();
    let (data, other_peer) = timeout(Duration::from_secs(2), server.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert!(data.is_empty());
    assert_eq!(other_peer, other.local_addr().unwrap());

    other.send_to(b"unexpected", peer).await.unwrap();
    server.send_to(b"reply", peer).await.unwrap();
    let reply = timeout(Duration::from_secs(2), client.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, &b"reply"[..]);
}

#[tokio::test]
async fn drops_oversized_datagrams_instead_of_delivering_the_prefix() {
    let config = UdpConfig {
        max_datagram_size: 8,
        ..UdpConfig::default()
    };
    let mut receiver = RawUdp::bind(LOOPBACK, config).await.unwrap();
    let sender = UdpSocket::bind(LOOPBACK).await.unwrap();
    let addr = receiver.local_addr().unwrap();

    sender.send_to(&[0; 9], addr).await.unwrap();
    sender.send_to(&[0; 1_024], addr).await.unwrap();
    sender.send_to(&[1; 8], addr).await.unwrap();
    let (data, _) = timeout(Duration::from_secs(2), receiver.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, &[1; 8][..]);
    assert_eq!(receiver.stats().oversized_dropped, 2);
    assert_eq!(
        receiver.try_send_to(&[0; 9], addr).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[tokio::test]
async fn enforces_rate_limits_without_a_user_space_send_queue() {
    let config = UdpConfig {
        max_datagram_size: 8,
        rate_limit: Some(UdpRateLimit {
            packets_per_second: 2,
            bytes_per_second: 8,
        }),
    };
    let mut receiver = RawUdp::bind(LOOPBACK, config).await.unwrap();
    let mut sender = RawUdp::bind(LOOPBACK, config)
        .await
        .unwrap()
        .connect(receiver.local_addr().unwrap())
        .await
        .unwrap();

    sender.send(&[1; 8]).await.unwrap();
    assert_eq!(
        sender.try_send(b"x").unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    sender.send(b"").await.unwrap();
    assert_eq!(
        sender.try_send(b"").unwrap_err().kind(),
        ErrorKind::WouldBlock
    );

    for expected in [&[1; 8][..], &[]] {
        let (data, _) = timeout(Duration::from_secs(2), receiver.recv_from())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(data, expected);
    }
    let unbounded = UdpSocket::bind(LOOPBACK).await.unwrap();
    unbounded
        .send_to(b"excess", receiver.local_addr().unwrap())
        .await
        .unwrap();

    assert!(
        timeout(Duration::from_millis(30), receiver.recv_from())
            .await
            .is_err()
    );
    assert_eq!(receiver.stats().rate_limited_dropped, 1);
}

#[tokio::test]
async fn ipv6_loopback_preserves_zero_length_datagrams() {
    let mut receiver = match RawUdp::bind("[::1]:0", UdpConfig::default()).await {
        Ok(receiver) => receiver,
        Err(err)
            if matches!(
                err.kind(),
                ErrorKind::AddrNotAvailable
                    | ErrorKind::Unsupported
                    | ErrorKind::NetworkUnreachable
            ) =>
        {
            return;
        }
        Err(err) => panic!("IPv6 bind failed: {err}"),
    };
    let mut sender = RawUdp::bind("[::1]:0", UdpConfig::default()).await.unwrap();
    let addr = receiver.local_addr().unwrap();

    sender.send_to(b"", addr).await.unwrap();
    let (data, peer) = timeout(Duration::from_secs(2), receiver.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert!(data.is_empty());
    assert_eq!(peer, sender.local_addr().unwrap());
}
