//! Bounded length framing over Tokio streams. Reads keep partial progress on
//! cancellation. A write interrupted after it starts permanently closes the writer.
//!
//! # Examples
//!
//! A frame with four payload bytes needs a total budget of eight bytes. Closing
//! the writer at a frame boundary lets the reader distinguish EOF from truncation.
//!
//! ```
//! use liltwire::{FrameReader, FrameWriter};
//! use std::time::Duration;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> std::io::Result<()> {
//! let (tx, rx) = tokio::io::duplex(8);
//! let limit = Duration::from_secs(1);
//! let mut writer = FrameWriter::new(tx, 8, limit)?;
//! let mut reader = FrameReader::new(rx, 8, limit)?;
//! writer.send(b"join").await?;
//! writer.shutdown().await?;
//! assert_eq!(reader.recv().await?.as_deref(), Some(b"join".as_slice()));
//! assert!(reader.recv().await?.is_none());
//! # Ok(())
//! # }
//! ```

use std::{
    future::Future,
    io::{self, ErrorKind},
    sync::Arc,
    time::Duration,
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until},
};

const HEADER_LEN: usize = size_of::<u32>();
const MIN_TOTAL: usize = HEADER_LEN + 1;
#[cfg(any(feature = "legacy-rc4", test))]
const MAX_RETAINED_SCRATCH: usize = 16 * 1024;

struct Incoming {
    bytes: BytesMut,
    body_len: usize,
    permit: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for Incoming {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Reads messages with a little-endian length prefix that includes the prefix itself.
pub struct FrameReader<R> {
    stream: R,
    max_total: usize,
    partial_timeout: Duration,
    budget: Option<Arc<Semaphore>>,
    header: [u8; HEADER_LEN],
    header_len: usize,
    started: Option<Instant>,
    incoming: Option<Incoming>,
    failed: bool,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    /// Configure the maximum total bytes per frame, including the four-byte prefix.
    /// The partial-frame deadline starts on the first byte, so an application
    /// that also needs an idle timeout must bound the wait for that first byte.
    pub fn new(stream: R, max_total: usize, partial_timeout: Duration) -> io::Result<Self> {
        validate_limits(max_total, partial_timeout)?;
        Ok(Self {
            stream,
            max_total,
            partial_timeout,
            budget: None,
            header: [0; HEADER_LEN],
            header_len: 0,
            started: None,
            incoming: None,
            failed: false,
        })
    }

    /// Charges the full wire length once the prefix is validated. Returned bytes retain the permit.
    pub fn with_byte_budget(mut self, budget: Arc<Semaphore>) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Receives one message, or returns `None` at a frame boundary on EOF.
    ///
    /// Cancelling a pending receive preserves partial progress and its original deadline.
    pub async fn recv(&mut self) -> io::Result<Option<Bytes>> {
        self.recv_with(|_| Ok(())).await
    }

    pub(crate) async fn recv_with<F>(&mut self, transform: F) -> io::Result<Option<Bytes>>
    where
        F: FnOnce(&mut BytesMut) -> io::Result<()>,
    {
        if self.failed {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "frame reader has failed",
            ));
        }

        let result = async {
            let Some(mut frame) = self.read_frame().await? else {
                return Ok(None);
            };
            transform(&mut frame.bytes)?;
            if frame.bytes.len() > frame.body_len {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "frame body expanded",
                ));
            }
            // The owner carries the permit through clones and slices of the returned Bytes.
            let bytes = if frame.permit.is_some() {
                Bytes::from_owner(frame)
            } else {
                frame.bytes.freeze()
            };
            Ok(Some(bytes))
        }
        .await;
        if result.is_err() {
            self.failed = true;
            self.incoming = None;
        }
        result
    }

    async fn read_frame(&mut self) -> io::Result<Option<Incoming>> {
        if self.incoming.is_none() {
            while self.header_len < HEADER_LEN {
                let read = self.stream.read(&mut self.header[self.header_len..]);
                let count = match self.started {
                    Some(started) => before_deadline(started, self.partial_timeout, read).await?,
                    None => read.await?,
                };
                if count == 0 {
                    return if self.header_len == 0 {
                        Ok(None)
                    } else {
                        Err(truncated_frame())
                    };
                }
                self.started.get_or_insert_with(Instant::now);
                self.header_len += count;
            }

            let started = self.started.expect("received frame prefix");
            deadline(started, self.partial_timeout)?;
            let wire_len = u32::from_le_bytes(self.header);
            let total = wire_len as usize;
            if !(MIN_TOTAL..=self.max_total).contains(&total) {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid frame length",
                ));
            }
            let permit = self
                .budget
                .as_ref()
                .map(|budget| {
                    if total > Semaphore::MAX_PERMITS {
                        return Err(io::Error::new(
                            ErrorKind::WouldBlock,
                            "frame exceeds byte budget",
                        ));
                    }
                    Arc::clone(budget)
                        .try_acquire_many_owned(wire_len)
                        .map_err(|error| io::Error::new(ErrorKind::WouldBlock, error))
                })
                .transpose()?;
            self.incoming = Some(Incoming {
                bytes: BytesMut::with_capacity(total),
                body_len: total - HEADER_LEN,
                permit,
            });
        }

        let frame = self.incoming.as_mut().expect("validated frame length");
        let started = self.started.expect("received frame prefix");
        while frame.bytes.len() < frame.body_len {
            // Read at most one extra prefix. Those bytes start the next frame's clock.
            let remaining = frame.body_len + HEADER_LEN - frame.bytes.len();
            let mut target = (&mut frame.bytes).limit(remaining);
            let read = self.stream.read_buf(&mut target);
            if before_deadline(started, self.partial_timeout, read).await? == 0 {
                return Err(truncated_frame());
            }
        }

        let tail = &frame.bytes[frame.body_len..];
        self.header_len = tail.len();
        self.header[..self.header_len].copy_from_slice(tail);
        self.started = (!tail.is_empty()).then(Instant::now);
        frame.bytes.truncate(frame.body_len);
        Ok(self.incoming.take())
    }
}

/// Writes messages with a little-endian length prefix that includes the prefix itself.
pub struct FrameWriter<W> {
    stream: W,
    max_total: usize,
    write_timeout: Duration,
    #[cfg(any(feature = "legacy-rc4", test))]
    transformed: BytesMut,
    writable: bool,
}

impl<W: AsyncWrite + Unpin> FrameWriter<W> {
    /// Set a total wire limit of at least five bytes and a positive per-write timeout.
    /// A message has one deadline for its prefix, body and flush.
    pub fn new(stream: W, max_total: usize, write_timeout: Duration) -> io::Result<Self> {
        validate_limits(max_total, write_timeout)?;
        Ok(Self {
            stream,
            max_total,
            write_timeout,
            #[cfg(any(feature = "legacy-rc4", test))]
            transformed: BytesMut::new(),
            writable: true,
        })
    }

    /// Writes and flushes a complete message under a single deadline.
    ///
    /// Once I/O starts, a failed or cancelled send invalidates the writer.
    pub async fn send(&mut self, body: &[u8]) -> io::Result<()> {
        self.validate_writable()?;
        let total = checked_total(body.len(), 0, self.max_total)?;
        write_frame(
            &mut self.stream,
            self.write_timeout,
            &mut self.writable,
            total,
            body,
        )
        .await
    }

    #[cfg(any(feature = "legacy-rc4", test))]
    pub(crate) async fn send_with<F>(
        &mut self,
        body: &[u8],
        extra: usize,
        transform: F,
    ) -> io::Result<()>
    where
        F: FnOnce(&mut BytesMut) -> io::Result<()>,
    {
        self.validate_writable()?;
        let total = checked_total(body.len(), extra, self.max_total)?;
        let transformed_len = total - HEADER_LEN;
        let mut transformed = if transformed_len <= MAX_RETAINED_SCRATCH {
            std::mem::take(&mut self.transformed)
        } else {
            BytesMut::new()
        };
        transformed.clear();
        transformed.reserve(transformed_len);
        transformed.extend_from_slice(body);
        transform(&mut transformed)?;
        if transformed.len() != transformed_len {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "transformed frame length differs from declared length",
            ));
        }
        let result = write_frame(
            &mut self.stream,
            self.write_timeout,
            &mut self.writable,
            total,
            &transformed,
        )
        .await;
        if transformed.capacity() <= MAX_RETAINED_SCRATCH {
            self.transformed = transformed;
        }
        result
    }

    /// Shuts down the underlying write side under the write deadline.
    pub async fn shutdown(&mut self) -> io::Result<()> {
        self.validate_writable()?;
        self.writable = false;
        before_deadline(Instant::now(), self.write_timeout, self.stream.shutdown()).await
    }

    fn validate_writable(&self) -> io::Result<()> {
        if self.writable {
            Ok(())
        } else {
            Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "frame writer is closed or interrupted",
            ))
        }
    }
}

async fn write_frame<W: AsyncWrite + Unpin>(
    stream: &mut W,
    timeout: Duration,
    writable: &mut bool,
    total: usize,
    body: &[u8],
) -> io::Result<()> {
    let header = (total as u32).to_le_bytes();
    let mut frame = Buf::chain(header.as_slice(), body);
    // Dropping the future at either await must leave the writer unusable:
    // the peer may already be expecting the rest of this frame.
    *writable = false;
    before_deadline(Instant::now(), timeout, async {
        stream.write_all_buf(&mut frame).await?;
        stream.flush().await
    })
    .await?;
    *writable = true;
    Ok(())
}

fn validate_limits(max_total: usize, timeout: Duration) -> io::Result<()> {
    if max_total < MIN_TOTAL || max_total > isize::MAX as usize || u32::try_from(max_total).is_err()
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid maximum frame length",
        ));
    }
    if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid frame timeout",
        ));
    }
    Ok(())
}

async fn before_deadline<T>(
    started: Instant,
    timeout: Duration,
    operation: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    let deadline = deadline(started, timeout)?;
    tokio::select! {
        biased;
        _ = sleep_until(deadline) => Err(frame_timeout()),
        result = operation => result,
    }
}

fn deadline(started: Instant, timeout: Duration) -> io::Result<Instant> {
    let deadline = started
        .checked_add(timeout)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "frame deadline overflow"))?;
    if Instant::now() >= deadline {
        return Err(frame_timeout());
    }
    Ok(deadline)
}

fn frame_timeout() -> io::Error {
    io::Error::new(ErrorKind::TimedOut, "frame deadline elapsed")
}

fn truncated_frame() -> io::Error {
    io::Error::new(ErrorKind::UnexpectedEof, "incomplete frame")
}

pub(crate) fn checked_total(body_len: usize, extra: usize, max_total: usize) -> io::Result<usize> {
    let limit = max_total.min(u32::MAX as usize).min(isize::MAX as usize);
    body_len
        .checked_add(extra)
        .and_then(|len| len.checked_add(HEADER_LEN))
        .filter(|total| (MIN_TOTAL..=limit).contains(total))
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "invalid frame length"))
}

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll, ready},
    };

    use tokio::{
        io::{duplex, empty, sink},
        time::{Sleep, advance, sleep},
    };

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[test]
    fn validates_limits_and_wire_length() {
        assert!(FrameReader::new(empty(), 4, TIMEOUT).is_err());
        assert!(FrameWriter::new(sink(), usize::MAX, TIMEOUT).is_err());
        assert!(FrameWriter::new(sink(), 5, Duration::ZERO).is_err());
        assert!(checked_total(usize::MAX, 1, 8).is_err());
        assert!(checked_total(usize::MAX, 0, 8).is_err());
        assert_eq!(checked_total(0, 1, 5).unwrap(), 5);
    }

    #[tokio::test]
    async fn round_trip_and_clean_eof() {
        let (sender, receiver) = duplex(64);
        let mut writer = FrameWriter::new(sender, 8, TIMEOUT).unwrap();
        let mut reader = FrameReader::new(receiver, 8, TIMEOUT).unwrap();
        writer.send(b"a").await.unwrap();
        writer.send(b"1234").await.unwrap();
        writer.shutdown().await.unwrap();

        assert_eq!(reader.recv().await.unwrap().unwrap().as_ref(), b"a");
        assert_eq!(reader.recv().await.unwrap().unwrap().as_ref(), b"1234");
        assert!(reader.recv().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn rejects_invalid_length_and_truncated_frames() {
        for (wire, kind) in [
            (&b"\x04\0\0\0"[..], ErrorKind::InvalidData),
            (&b"\x09\0\0\0"[..], ErrorKind::InvalidData),
            (&b"\x05\0"[..], ErrorKind::UnexpectedEof),
            (&b"\x06\0\0\0a"[..], ErrorKind::UnexpectedEof),
        ] {
            let permits = Arc::new(Semaphore::new(8));
            let mut reader = FrameReader::new(wire, 8, TIMEOUT)
                .unwrap()
                .with_byte_budget(Arc::clone(&permits));
            assert_eq!(reader.recv().await.unwrap_err().kind(), kind);
            assert_eq!(
                reader.recv().await.unwrap_err().kind(),
                ErrorKind::BrokenPipe
            );
            assert_eq!(permits.available_permits(), 8);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_receive_keeps_prefix_body_and_permit() {
        let (mut sender, receiver) = duplex(16);
        let permits = Arc::new(Semaphore::new(8));
        let mut reader = FrameReader::new(receiver, 8, TIMEOUT)
            .unwrap()
            .with_byte_budget(Arc::clone(&permits));

        advance(TIMEOUT).await;
        sender.write_all(b"\x07").await.unwrap();
        poll_pending(reader.recv()).await;
        assert_eq!(permits.available_permits(), 8);

        sender.write_all(b"\0\0\0a").await.unwrap();
        poll_pending(reader.recv()).await;
        assert_eq!(permits.available_permits(), 1);

        sender.write_all(b"b").await.unwrap();
        poll_pending(reader.recv()).await;
        assert_eq!(permits.available_permits(), 1);

        sender.write_all(b"c").await.unwrap();
        let body = reader.recv().await.unwrap().unwrap();
        assert_eq!(body.as_ref(), b"abc");
        let cloned = body.clone();
        let sliced = body.slice(1..);
        drop(body);
        drop(cloned);
        assert_eq!(permits.available_permits(), 1);
        assert_eq!(sliced.as_ref(), b"bc");
        drop(sliced);
        assert_eq!(permits.available_permits(), 8);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_read_does_not_refresh_deadline_even_if_body_arrived() {
        let (mut sender, receiver) = duplex(16);
        let permits = Arc::new(Semaphore::new(8));
        let mut reader = FrameReader::new(receiver, 8, TIMEOUT)
            .unwrap()
            .with_byte_budget(Arc::clone(&permits));
        sender.write_all(b"\x06\0\0\0a").await.unwrap();
        poll_pending(reader.recv()).await;
        assert_eq!(permits.available_permits(), 2);

        advance(Duration::from_secs(3)).await;
        poll_pending(reader.recv()).await;
        advance(Duration::from_secs(3)).await;
        sender.write_all(b"b").await.unwrap();
        assert_eq!(reader.recv().await.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(permits.available_permits(), 8);
    }

    #[tokio::test(start_paused = true)]
    async fn prefetched_next_prefix_starts_deadline_when_received() {
        let (mut sender, receiver) = duplex(16);
        let mut reader = FrameReader::new(receiver, 8, TIMEOUT).unwrap();
        sender.write_all(b"\x05\0\0\0a\x05\0").await.unwrap();
        assert_eq!(reader.recv().await.unwrap().unwrap().as_ref(), b"a");

        advance(TIMEOUT).await;
        sender.write_all(b"\0\0b").await.unwrap();
        assert_eq!(reader.recv().await.unwrap_err().kind(), ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_budget_rejects_before_waiting_for_body() {
        let (mut sender, receiver) = duplex(16);
        let permits = Arc::new(Semaphore::new(5));
        let mut reader = FrameReader::new(receiver, 8, TIMEOUT)
            .unwrap()
            .with_byte_budget(Arc::clone(&permits));
        sender.write_all(b"\x06\0\0\0").await.unwrap();

        let started = Instant::now();
        assert_eq!(
            reader.recv().await.unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        assert_eq!(Instant::now(), started);
        assert_eq!(permits.available_permits(), 5);
    }

    #[tokio::test]
    async fn transform_preserves_empty_message_and_wire_budget() {
        let (sender, receiver) = duplex(16);
        let permits = Arc::new(Semaphore::new(5));
        let mut writer = FrameWriter::new(sender, 5, TIMEOUT).unwrap();
        let mut reader = FrameReader::new(receiver, 5, TIMEOUT)
            .unwrap()
            .with_byte_budget(Arc::clone(&permits));

        assert_eq!(
            writer.send(b"").await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            writer
                .send_with(b"", 1, |_| Ok(()))
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        writer
            .send_with(b"", 1, |body| {
                body.extend_from_slice(b"x");
                Ok(())
            })
            .await
            .unwrap();
        let body = reader
            .recv_with(|body| {
                assert_eq!(body.as_ref(), b"x");
                body.clear();
                Ok(())
            })
            .await
            .unwrap()
            .unwrap();
        assert!(body.is_empty());
        assert_eq!(permits.available_permits(), 0);
        drop(body);
        assert_eq!(permits.available_permits(), 5);
    }

    #[tokio::test]
    async fn transformed_writes_only_retain_small_scratch() {
        let large = vec![0; MAX_RETAINED_SCRATCH + 1];
        let mut writer = FrameWriter::new(sink(), large.len() + HEADER_LEN, TIMEOUT).unwrap();

        writer.send_with(b"abcd", 0, |_| Ok(())).await.unwrap();
        let retained = writer.transformed.capacity();
        assert!(retained >= 4);
        let allocation = writer.transformed.as_ptr();

        writer.send_with(b"ab", 0, |_| Ok(())).await.unwrap();
        assert_eq!(writer.transformed.as_ptr(), allocation);

        writer.send_with(&large, 0, |_| Ok(())).await.unwrap();
        assert_eq!(writer.transformed.capacity(), retained);
        assert_eq!(writer.transformed.as_ptr(), allocation);
    }

    #[tokio::test]
    async fn cancelling_large_transformed_write_does_not_retain_scratch() {
        let large = vec![0; MAX_RETAINED_SCRATCH + 1];
        let (sender, _receiver) = duplex(1);
        let mut writer = FrameWriter::new(sender, large.len() + HEADER_LEN, TIMEOUT).unwrap();

        poll_pending(writer.send_with(&large, 0, |_| Ok(()))).await;

        assert_eq!(writer.transformed.capacity(), 0);
        assert_eq!(
            writer.send(b"a").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_partial_write_cannot_be_reused() {
        let (sender, mut receiver) = duplex(5);
        let mut writer = FrameWriter::new(sender, 8, TIMEOUT).unwrap();
        poll_pending(writer.send(b"abcd")).await;
        assert_eq!(
            writer.send(b"z").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        let mut wire = [0; 5];
        receiver.read_exact(&mut wire).await.unwrap();
        assert_eq!(&wire, b"\x08\0\0\0a");
    }

    #[tokio::test(start_paused = true)]
    async fn writing_and_flushing_share_a_deadline() {
        let mut writer = FrameWriter::new(
            SlowFlush {
                delay: Some(Box::pin(sleep(Duration::from_secs(3)))),
            },
            8,
            TIMEOUT,
        )
        .unwrap();
        let started = Instant::now();
        assert_eq!(
            writer.send(b"abcd").await.unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(Instant::now() - started, TIMEOUT);
        assert_eq!(
            writer.send(b"a").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
    }

    async fn poll_pending(operation: impl Future) {
        tokio::select! {
            biased;
            _ = operation => panic!("operation completed instead of waiting for I/O"),
            () = std::future::ready(()) => {}
        }
    }

    struct SlowFlush {
        delay: Option<Pin<Box<Sleep>>>,
    }

    impl AsyncWrite for SlowFlush {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if let Some(delay) = self.delay.as_mut() {
                ready!(delay.as_mut().poll(cx));
                self.delay = None;
            }
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
}
