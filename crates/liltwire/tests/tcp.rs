#![cfg(feature = "tcp")]

use std::io;
use std::time::Duration;

use bytes::Bytes;
use liltwire::tcp::{Admission, Policy, Role, Tcp, TcpConfig, TcpLimits, TcpSession};
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::time::{Instant, timeout};

const TIMEOUT: Duration = Duration::from_secs(2);

#[tokio::test(start_paused = true)]
async fn session_writes_header_and_body_together_and_handles_short_writes() -> io::Result<()> {
    use std::{
        pin::Pin,
        sync::{Arc, Mutex},
        task::{Context, Poll},
    };
    use tokio::io::AsyncWrite;

    struct Recorder {
        vectored: bool,
        limit: usize,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    impl AsyncWrite for Recorder {
        fn is_write_vectored(&self) -> bool {
            self.vectored
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            assert!(self.vectored);
            let data: Vec<_> = bufs
                .iter()
                .flat_map(|b| b.iter().copied())
                .take(self.limit)
                .collect();
            let n = data.len();
            self.writes.lock().unwrap().push(data);
            Poll::Ready(Ok(n))
        }

        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let n = self.limit.min(buf.len());
            self.writes.lock().unwrap().push(buf[..n].to_vec());
            Poll::Ready(Ok(n))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    for (vectored, limit, expected) in [(true, 8, 1), (true, 3, 3), (false, 8, 2)] {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let writer = Recorder {
            vectored,
            limit,
            writes: writes.clone(),
        };
        let stream = tokio::io::join(tokio::io::empty(), writer);
        let mut session = TcpSession::from_io(stream, TcpConfig::plain(), Role::Client)?;
        session.try_send(Bytes::from_static(b"test"), Policy::Required)?;
        session.drain_until(Instant::now() + TIMEOUT).await?;
        let writes = writes.lock().unwrap();
        assert_eq!(writes.concat(), b"\x08\0\0\0test");
        assert_eq!(writes.len(), expected);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn invalid_required_payloads_leave_the_only_slot_available() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: 8,
        write_slots: 1,
        write_bytes_per_connection: 8,
        shared_write_bytes: 8,
        ..Default::default()
    })?;
    let (stream, mut peer) = duplex(8);
    let mut session = TcpSession::from_io(stream, config, Role::Client)?;
    for body in [Bytes::new(), Bytes::from_static(b"12345")] {
        let err = session.try_send(body, Policy::Required).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    // The exact-limit message must own the entire budget and be first on the wire.
    assert_eq!(
        session.try_send(Bytes::from_static(b"1234"), Policy::Required)?,
        Admission::Queued
    );
    session.drain_until(Instant::now() + TIMEOUT).await?;
    let mut bytes = Vec::new();
    peer.read_to_end(&mut bytes).await?;
    assert_eq!(bytes, b"\x08\0\0\x001234");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn abort_releases_partial_frame_credit_and_connection_slot_together() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: 8,
        connections: 1,
        shared_read_bytes: 8,
        ..Default::default()
    })?;
    let (stream, mut peer) = duplex(8);
    let mut first = TcpSession::from_io(stream, config.clone(), Role::Server)?;
    peer.write_all(b"\x08\0\0\0a").await?;
    assert!(timeout(TIMEOUT, first.recv()).await.is_err());
    let (extra, _peer) = duplex(8);
    assert!(matches!(
        TcpSession::from_io(extra, config.clone(), Role::Server),
        Err(e) if e.kind() == io::ErrorKind::OutOfMemory
    ));
    first.abort();

    // Start the replacement without yielding to the original writer task.
    let (stream, mut peer) = duplex(8);
    let mut second = TcpSession::from_io(stream, config, Role::Server)?;
    peer.write_all(b"\x08\0\0\0next").await?;
    assert_eq!(second.recv().await?, Some(Bytes::from_static(b"next")));
    assert_eq!(
        first.recv().await.unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn partial_eof_is_terminal_even_when_half_close_is_enabled() -> io::Result<()> {
    for partial in [b"\x06\0".as_slice(), b"\x06\0\0\0a"] {
        let (stream, mut peer) = duplex(8);
        let config = TcpConfig::plain().with_half_close(true);
        let mut session = TcpSession::from_io(stream, config, Role::Server)?;
        peer.write_all(partial).await?;
        peer.shutdown().await?;
        assert_eq!(
            session.recv().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        let error = session
            .try_send(Bytes::from_static(b"reply"), Policy::Try)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(
            peer.read_u8().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
    Ok(())
}

#[tokio::test]
async fn plain_loopback_preserves_order() -> io::Result<()> {
    let listener = Tcp::bind("127.0.0.1:0".parse().unwrap(), TcpConfig::plain()).await?;
    let client = Tcp::connect(listener.local_addr()?, TcpConfig::plain());
    let (mut client, mut server) = timeout(TIMEOUT, async {
        tokio::try_join!(client, listener.accept())
    })
    .await??;
    let first = Bytes::from_static(b"first");
    let second = Bytes::from_static(b"second");
    assert_eq!(
        client.try_send(first.clone(), Policy::Required)?,
        Admission::Queued
    );
    assert_eq!(
        client.try_send(second.clone(), Policy::Required)?,
        Admission::Queued
    );
    assert_eq!(timeout(TIMEOUT, server.recv()).await??, Some(first));
    assert_eq!(timeout(TIMEOUT, server.recv()).await??, Some(second));
    client.drain_until(Instant::now() + TIMEOUT).await?;
    assert_eq!(timeout(TIMEOUT, server.recv()).await??, None);
    Ok(())
}

#[cfg(feature = "legacy-rc4")]
#[tokio::test(start_paused = true)]
async fn legacy_key_reply_uses_old_snapshot_with_a_blocked_writer() -> io::Result<()> {
    let config = TcpConfig::new(*b"old-key!").with_limits(TcpLimits {
        handshake_timeout: Duration::from_secs(1),
        ..TcpLimits::default()
    })?;
    let (left, right) = duplex(8);
    let mut client = TcpSession::from_io(left, config.clone(), Role::Client)?;
    let mut server = TcpSession::from_io(right, config, Role::Server)?;
    let next_key = *b"new-key!";
    let reply = Bytes::from_static(b"verified key exchange reply");
    let next = Bytes::from_static(b"message under the new key");

    client.try_send(Bytes::new(), Policy::Required)?;
    assert_eq!(timeout(TIMEOUT, server.recv()).await??, Some(Bytes::new()));
    server.reply_and_switch(reply.clone(), next_key)?;
    server.try_send(next.clone(), Policy::Required)?;

    assert_eq!(timeout(TIMEOUT, client.recv()).await??, Some(reply));
    client.adopt_key(next_key)?;
    assert_eq!(timeout(TIMEOUT, client.recv()).await??, Some(next.clone()));
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    client.try_send(next.clone(), Policy::Required)?;
    assert_eq!(timeout(TIMEOUT, server.recv()).await??, Some(next));
    assert_eq!(
        client.adopt_key(next_key).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    Ok(())
}

#[tokio::test]
async fn shared_pressure_skips_broadcast_and_releases_failed_reservations() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: 16,
        shared_write_bytes: 16,
        write_bytes_per_connection: 16,
        write_slots: 1,
        ..TcpLimits::default()
    })?;
    let (first, mut first_peer) = duplex(1);
    let (second, mut second_peer) = duplex(1);
    let mut first = TcpSession::from_io(first, config.clone(), Role::Server)?;
    let mut second = TcpSession::from_io(second, config, Role::Server)?;
    let body = Bytes::from_static(b"123456789012");
    assert_eq!(
        first.try_send(body.clone(), Policy::Try)?,
        Admission::Queued
    );

    // A byte on the wire proves the frame left the wait queue. Its remaining
    // bytes cannot make progress with a one-byte duplex write buffer.
    let mut wire = [0; 16];
    timeout(TIMEOUT, first_peer.read_exact(&mut wire[..1])).await??;
    assert_eq!(
        first
            .try_send(body.clone(), Policy::Try)
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        second.try_send(body.clone(), Policy::Broadcast)?,
        Admission::Skipped
    );
    assert_eq!(
        second
            .try_send(body.clone(), Policy::Try)
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );

    timeout(TIMEOUT, first_peer.read_exact(&mut wire[1..])).await??;
    first.drain_until(Instant::now() + TIMEOUT).await?;
    assert_eq!(&wire[4..], body.as_ref());
    assert_eq!(
        second.try_send(body.clone(), Policy::Required)?,
        Admission::Queued
    );
    timeout(TIMEOUT, second_peer.read_exact(&mut wire)).await??;
    assert_eq!(&wire[4..], body.as_ref());
    second.drain_until(Instant::now() + TIMEOUT).await?;
    Ok(())
}

#[tokio::test]
async fn per_connection_broadcast_pressure_closes_the_slow_session() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: 16,
        write_slots: 1,
        ..TcpLimits::default()
    })?;
    let (stream, _peer) = duplex(1);
    let mut session = TcpSession::from_io(stream, config, Role::Server)?;
    session.try_send(Bytes::from_static(b"first"), Policy::Required)?;
    assert_eq!(
        session
            .try_send(Bytes::from_static(b"second"), Policy::Broadcast)
            .unwrap_err()
            .kind(),
        io::ErrorKind::OutOfMemory
    );
    assert_eq!(
        session.recv().await.unwrap_err().kind(),
        io::ErrorKind::OutOfMemory
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn writer_failure_reaches_the_reader() -> io::Result<()> {
    let (stream, mut peer) = duplex(1);
    let mut session = TcpSession::from_io(stream, TcpConfig::plain(), Role::Server)?;
    session.try_send(Bytes::from_static(b"blocked"), Policy::Required)?;
    let error = session.recv().await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let mut received = Vec::new();
    peer.read_to_end(&mut received).await?;
    assert_eq!(received, [11]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn canceled_receive_preserves_progress_and_partial_deadline() -> io::Result<()> {
    let (stream, mut peer) = duplex(32);
    let mut session = TcpSession::from_io(stream, TcpConfig::plain(), Role::Server)?;
    peer.write_all(&[7, 0, 0, 0, b'a']).await?;
    assert!(
        timeout(Duration::from_secs(1), session.recv())
            .await
            .is_err()
    );
    peer.write_all(b"bc").await?;
    assert_eq!(session.recv().await?, Some(Bytes::from_static(b"abc")));

    peer.write_all(&[7, 0]).await?;
    assert!(
        timeout(Duration::from_secs(6), session.recv())
            .await
            .is_err()
    );
    let start = Instant::now();
    assert_eq!(
        session.recv().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(start.elapsed(), Duration::from_secs(4));
    Ok(())
}

#[tokio::test]
async fn inbound_credits_follow_returned_bytes_and_their_slices() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: 8,
        shared_read_bytes: 8,
        ..TcpLimits::default()
    })?;
    let (first, mut first_peer) = duplex(16);
    let (second, mut second_peer) = duplex(16);
    let mut first = TcpSession::from_io(first, config.clone(), Role::Server)?;
    let mut second = TcpSession::from_io(second, config, Role::Server)?;
    let wire = [8, 0, 0, 0, b'a', b'b', b'c', b'd'];
    first_peer.write_all(&wire).await?;
    let received = timeout(TIMEOUT, first.recv()).await??.unwrap();
    let subset = received.slice(1..3);
    drop(received);
    second_peer.write_all(&wire).await?;
    assert_eq!(
        timeout(TIMEOUT, second.recv()).await?.unwrap_err().kind(),
        io::ErrorKind::OutOfMemory
    );
    assert_eq!(&subset[..], b"bc");
    drop(subset);
    first_peer.write_all(&wire).await?;
    assert_eq!(
        timeout(TIMEOUT, first.recv()).await??,
        Some(Bytes::from_static(b"abcd"))
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn explicit_half_close_allows_a_final_write_and_drain() -> io::Result<()> {
    let (stream, mut peer) = duplex(4);
    let config = TcpConfig::plain()
        .with_limits(TcpLimits {
            idle_timeout: Duration::from_secs(1),
            ..TcpLimits::default()
        })?
        .with_half_close(true);
    let mut session = TcpSession::from_io(stream, config, Role::Server)?;
    peer.shutdown().await?;
    assert_eq!(timeout(TIMEOUT, session.recv()).await??, None);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    session.try_send(Bytes::from_static(b"final"), Policy::Required)?;
    let read = async {
        let mut wire = Vec::new();
        peer.read_to_end(&mut wire).await?;
        Ok::<_, io::Error>(wire)
    };
    let ((), wire) = timeout(TIMEOUT, async {
        tokio::try_join!(session.drain_until(Instant::now() + TIMEOUT), read)
    })
    .await??;
    assert_eq!(&wire, b"\x09\0\0\0final");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn drain_timeout_aborts_without_waiting_for_write_timeout() -> io::Result<()> {
    let (stream, mut peer) = duplex(1);
    let mut session = TcpSession::from_io(stream, TcpConfig::plain(), Role::Server)?;
    session.try_send(Bytes::from_static(b"blocked"), Policy::Required)?;
    let now = Instant::now();
    let error = session
        .drain_until(now + Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(now.elapsed(), Duration::from_secs(1));
    let mut received = Vec::new();
    peer.read_to_end(&mut received).await?;
    assert_eq!(received, [11]);
    Ok(())
}

#[tokio::test]
async fn shared_byte_pressure_takes_priority_over_full_wait_queue() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: 16,
        shared_write_bytes: 16,
        write_bytes_per_connection: 32,
        write_slots: 1,
        ..TcpLimits::default()
    })?;
    let (stream, mut peer) = duplex(16);
    let mut session = TcpSession::from_io(stream, config, Role::Server)?;
    let body = Bytes::from_static(b"123456789012");
    assert_eq!(
        session.try_send(body.clone(), Policy::Required)?,
        Admission::Queued
    );
    // No await between admissions, so the sole queue slot is still occupied.
    assert_eq!(
        session.try_send(Bytes::from_static(b"x"), Policy::Broadcast)?,
        Admission::Skipped
    );
    let mut wire = [0; 16];
    timeout(TIMEOUT, peer.read_exact(&mut wire)).await??;
    session.drain_until(Instant::now() + TIMEOUT).await?;
    assert_eq!(&wire[4..], body.as_ref());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn idle_timeout_reclaims_permit_without_receiving() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        connections: 1,
        idle_timeout: Duration::from_secs(1),
        ..TcpLimits::default()
    })?;
    let (stream, mut peer) = duplex(16);
    let mut session = TcpSession::from_io(stream, config.clone(), Role::Server)?;
    assert_eq!(
        timeout(TIMEOUT, peer.read_u8()).await?.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    let (replacement, _peer) = duplex(16);
    let _replacement = TcpSession::from_io(replacement, config, Role::Server)?;
    assert_eq!(
        session
            .try_send(Bytes::from_static(b"late"), Policy::Try)
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn received_message_extends_idle_deadline() -> io::Result<()> {
    let config = TcpConfig::plain().with_limits(TcpLimits {
        idle_timeout: Duration::from_secs(2),
        ..TcpLimits::default()
    })?;
    let (stream, mut peer) = duplex(16);
    let mut session = TcpSession::from_io(stream, config, Role::Server)?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    peer.write_all(&[5, 0, 0, 0, b'a']).await?;
    assert_eq!(session.recv().await?, Some(Bytes::from_static(b"a")));
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        session.try_send(Bytes::from_static(b"b"), Policy::Required)?,
        Admission::Queued
    );
    let mut wire = [0; 5];
    peer.read_exact(&mut wire).await?;
    assert_eq!(wire, [5, 0, 0, 0, b'b']);
    Ok(())
}

#[cfg(feature = "legacy-rc4")]
#[tokio::test(start_paused = true)]
async fn key_deadline_closes_session_without_receiving() -> io::Result<()> {
    let config = TcpConfig::new(*b"old-key!").with_limits(TcpLimits {
        handshake_timeout: Duration::from_secs(1),
        ..TcpLimits::default()
    })?;
    let (stream, mut peer) = duplex(16);
    let mut session = TcpSession::from_io(stream, config, Role::Server)?;
    assert_eq!(
        timeout(TIMEOUT, peer.read_u8()).await?.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    let error = session
        .try_send(Bytes::from_static(b"late"), Policy::Required)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(error.to_string(), "TCP key exchange timed out");
    assert_eq!(
        session
            .reply_and_switch(Bytes::from_static(b"reply"), *b"new-key!")
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut
    );
    Ok(())
}
