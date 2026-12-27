//! Sequential typed client. No command is retried automatically.
use crate::{
    DEADLINE, Event, Failure, LOGOUT, MAX_BODY, PUSH, REPLY, Route, World, decode, encode, invalid,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use liltwire::{Policy, Role, TcpConfig, TcpSession};
use std::{
    collections::VecDeque,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::timeout;
use zeroize::Zeroizing;

const REPLY_TIMEOUT: Duration = Duration::from_secs(8);
pub(super) const HEARTBEAT: &[u8] = &[4];
pub(super) const HEARTBEAT_ACK: &[u8] = &[0x85];
// Reserve both sequence and route zero so an arbitrary command body can
// never be mistaken for a control message of the same length.
pub(super) const RENEW: &[u8] = &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5];
pub(super) const RENEWED: u8 = 0x86;
pub(super) const RENEW_DENIED: &[u8] = &[0x87];
pub(super) const ROOM_FULL: u8 = 0x88;

/// A World has no free player slots. For [ErrorKind::WouldBlock], downcast
/// the value returned by [io::Error::get_ref] to obtain the retry hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoomFull {
    /// Suggested minimum wait before retrying. A seat is not reserved.
    pub retry_after: Duration,
}

impl std::fmt::Display for RoomFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "room full, retry after {:?}", self.retry_after)
    }
}
impl std::error::Error for RoomFull {}

/// A one-use bearer credential. Do not log or persist this value.
pub struct Resume {
    player: u64,
    ticket: Zeroizing<[u8; 32]>,
    ticket_ttl: Option<Duration>,
    room: u64,
    generation: u64,
    sequence: u64,
}

/// Decode an unsolicited message using its application-defined event type.
pub struct Push {
    /// Event type on the wire, independent of the request route namespace.
    pub id: u16,
    data: Bytes,
}

impl Push {
    fn parse(mut data: Bytes) -> io::Result<Self> {
        if !(3..=MAX_BODY + 3).contains(&data.len()) || data.get_u8() != PUSH {
            return Err(ErrorKind::InvalidData.into());
        }
        let id = data.get_u16_le();
        if id == 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(Self { id, data })
    }

    /// Verify the event ID before deserializing the payload into the requested type.
    pub fn decode<E: Event>(&self) -> Result<E, Failure> {
        if self.id != E::ID {
            return Err(Failure::Invalid);
        }
        decode(&self.data)
    }
}

/// A single authenticated stream with ordered calls and a bounded buffer of interleaved events.
pub struct Client {
    link: Option<TcpSession>,
    resume: Resume,
    events: VecDeque<Push>,
}

async fn receive(link: &mut TcpSession) -> io::Result<Bytes> {
    link.recv()
        .await?
        .ok_or_else(|| ErrorKind::UnexpectedEof.into())
}

fn read_ttl(reply: &mut Bytes) -> io::Result<Duration> {
    let seconds = reply.get_u32_le();
    if !(1..=3600).contains(&seconds) {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(Duration::from_secs(seconds.into()))
}

impl Client {
    /// Supply an established TLS, QUIC, WebTransport or trusted local session.
    /// A full World returns [ErrorKind::WouldBlock] containing [RoomFull].
    ///
    /// # Errors
    ///
    /// Credentials must occupy 1 to 4,096 bytes. A failed handshake consumes the
    /// stream. Open a new protected connection before retrying a valid grant.
    pub async fn login(stream: TcpSession, credential: &[u8]) -> io::Result<Self> {
        if !(1..=4096).contains(&credential.len()) {
            return Err(invalid("invalid credential length"));
        }
        let mut data = BytesMut::with_capacity(1 + credential.len());
        data.put_u8(1);
        data.extend_from_slice(credential);
        Self::open(stream, data.freeze()).await
    }

    /// Consume a reconnect ticket and recover the server's latest admitted sequence.
    /// A lost reply may leave the server ahead. A new room requires a new login.
    pub async fn resume(stream: TcpSession, resume: Resume) -> io::Result<Self> {
        let mut data = BytesMut::with_capacity(41);
        data.put_u8(2);
        data.put_u64_le(resume.player);
        data.extend_from_slice(&*resume.ticket);
        let client = Self::open(stream, data.freeze()).await?;
        if client.player() != resume.player
            || client.room() != resume.room
            || client.generation() <= resume.generation
            || client.sequence() < resume.sequence
            || client.ticket_ttl().is_some() != resume.ticket_ttl.is_some()
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(client)
    }

    async fn open(mut link: TcpSession, request: Bytes) -> io::Result<Self> {
        link.try_send(request, Policy::Required)?;
        let mut reply = timeout(DEADLINE, receive(&mut link)).await??;
        if reply.len() == 5 && reply[0] == ROOM_FULL {
            reply.advance(1);
            let retry_after = Duration::from_millis(reply.get_u32_le().into());
            if retry_after.is_zero() {
                return Err(ErrorKind::InvalidData.into());
            }
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                RoomFull { retry_after },
            ));
        }
        // Both formats share the same 65-byte prefix. Only the extended
        // welcome carries the reconnect ticket's lifetime in whole seconds.
        if !matches!(reply.len(), 65 | 69) || reply.get_u8() != 0x81 {
            return Err(ErrorKind::InvalidData.into());
        }
        let player = reply.get_u64_le();
        let room = reply.get_u64_le();
        let generation = reply.get_u64_le();
        let sequence = reply.get_u64_le();
        if player == 0 || room == 0 || generation == 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut ticket = Zeroizing::new([0; 32]);
        reply.copy_to_slice(&mut *ticket);
        let ticket_ttl = (!reply.is_empty())
            .then(|| read_ttl(&mut reply))
            .transpose()?;
        Ok(Self {
            link: Some(link),
            resume: Resume {
                player,
                ticket,
                ticket_ttl,
                room,
                generation,
                sequence,
            },
            events: VecDeque::new(),
        })
    }

    /// Player ID returned by the authoritative login or resume reply.
    pub fn player(&self) -> u64 {
        self.resume.player
    }
    /// Authentication scope assigned to this connection by the server.
    pub fn room(&self) -> u64 {
        self.resume.room
    }
    /// Connection generation to compare when replacing an older client.
    pub fn generation(&self) -> u64 {
        self.resume.generation
    }
    /// Last sequence learned from the handshake or a validated reply, including application errors.
    pub fn sequence(&self) -> u64 {
        self.resume.sequence
    }
    /// Close the transport while retaining the one-time ticket for a subsequent resume.
    pub fn disconnect(self) -> Resume {
        self.resume
    }

    /// Lifetime at the last login, resume or renewal. A legacy World advertises
    /// no deadline. Allow for network latency when scheduling renewal.
    pub fn ticket_ttl(&self) -> Option<Duration> {
        self.resume.ticket_ttl
    }

    /// Keep the session active without advancing the gameplay sequence.
    /// Schedule heartbeats before the server's idle deadline. They do not
    /// extend the reconnect credential's lifetime.
    pub async fn heartbeat(&mut self) -> io::Result<()> {
        let (link, reply) = self.exchange(Bytes::from_static(HEARTBEAT)).await?;
        if reply.as_ref() != HEARTBEAT_ACK {
            return Err(ErrorKind::InvalidData.into());
        }
        self.link = Some(link);
        Ok(())
    }

    /// Rotate the current reconnect ticket on this connection. A denial
    /// leaves the authenticated stream usable. If cancelled or interrupted,
    /// the old ticket may have been spent and a new login may be required.
    ///
    /// # Errors
    ///
    /// A welcome without a lifetime yields [ErrorKind::Unsupported] locally.
    /// An explicit refusal returns [ErrorKind::PermissionDenied]. A malformed
    /// response retires the stream because the outcome can no longer be verified.
    pub async fn renew_ticket(&mut self) -> io::Result<()> {
        if self.ticket_ttl().is_none() {
            return Err(ErrorKind::Unsupported.into());
        }
        let mut request = BytesMut::with_capacity(RENEW.len() + 32);
        request.extend_from_slice(RENEW);
        request.extend_from_slice(&*self.resume.ticket);
        let (link, mut reply) = self.exchange(request.freeze()).await?;
        if reply.as_ref() == RENEW_DENIED {
            self.link = Some(link);
            return Err(ErrorKind::PermissionDenied.into());
        }
        if reply.len() != 37 || reply.get_u8() != RENEWED {
            return Err(ErrorKind::InvalidData.into());
        }
        self.resume.ticket_ttl = Some(read_ttl(&mut reply)?);
        reply.copy_to_slice(&mut *self.resume.ticket);
        self.link = Some(link);
        Ok(())
    }

    // Hold the link outside self until the caller validates the entire reply.
    // Cancellation, overflow and malformed replies retire the stream.
    async fn exchange(&mut self, request: Bytes) -> io::Result<(TcpSession, Bytes)> {
        let mut link = self.link.take().ok_or(ErrorKind::NotConnected)?;
        link.try_send(request, Policy::Required)?;
        // The queue and the deadline span the whole exchange. Interleaved
        // events cannot postpone the reply timeout by resetting the clock.
        timeout(REPLY_TIMEOUT, async {
            loop {
                let packet = receive(&mut link).await?;
                if packet.first() != Some(&PUSH) {
                    return Ok((link, packet));
                }
                if self.events.len() >= 32 {
                    return Err(io::Error::new(
                        ErrorKind::WouldBlock,
                        "client event queue full",
                    ));
                }
                self.events.push_back(Push::parse(packet)?);
            }
        })
        .await?
    }

    /// Issue one typed request. Resume after a transport error or cancellation
    /// to learn the last admitted sequence before reconciling any side effects.
    ///
    /// While waiting for the reply, the client buffers up to 32 pushes.
    /// Drain them in arrival order with [`Self::next_event`]. Once an exchange
    /// starts, dropping the call future retires the stream. Use
    /// [`Self::disconnect`] and [`Self::resume`] on a fresh stream. The
    /// recovered sequence records admission, not business completion.
    ///
    /// # Errors
    ///
    /// Local validation errors leave the sequence unchanged. A valid server
    /// failure reply advances it and keeps the link usable. A malformed reply
    /// or an overflowing push buffer retires the link.
    ///
    /// A server rejection carries a typed [`Failure`] inside the I/O error.
    /// Inspect it without matching on error text.
    ///
    /// ```
    /// use liltwire_app::Failure;
    /// use std::io;
    ///
    /// fn server_failure(error: &io::Error) -> Option<Failure> {
    ///     error.get_ref()?.downcast_ref::<Failure>().copied()
    /// }
    ///
    /// let rejected = io::Error::other(Failure::Denied);
    /// assert_eq!(server_failure(&rejected), Some(Failure::Denied));
    /// let disconnected = io::Error::from(io::ErrorKind::UnexpectedEof);
    /// assert_eq!(server_failure(&disconnected), None);
    /// ```
    pub async fn call<R: Route>(&mut self, request: R::Request) -> io::Result<R::Response> {
        if R::ID == 0 {
            return Err(invalid("route zero is reserved"));
        }
        let body = encode(&request).map_err(io::Error::other)?;
        let sequence = self
            .sequence()
            .checked_add(1)
            .ok_or_else(|| invalid("sequence exhausted"))?;
        let mut frame = BytesMut::with_capacity(10 + body.len());
        frame.put_u64_le(sequence);
        frame.put_u16_le(R::ID);
        frame.extend_from_slice(&body);
        let (link, mut reply) = self.exchange(frame.freeze()).await?;
        if reply.len() < 12
            || reply.get_u8() != REPLY
            || reply.get_u64_le() != sequence
            || reply.get_u16_le() != R::ID
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let status = reply.get_u8();
        let response = if status == 0 {
            Ok(decode(&reply).map_err(|_| ErrorKind::InvalidData)?)
        } else {
            if !reply.is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            Err(io::Error::other(Failure::from_byte(status)?))
        };
        self.resume.sequence = sequence;
        self.link = Some(link);
        response
    }

    /// Consume the oldest buffered push or wait for the next event on the live connection.
    pub async fn next_event(&mut self) -> io::Result<Push> {
        if let Some(event) = self.events.pop_front() {
            return Ok(event);
        }
        Push::parse(receive(self.link.as_mut().ok_or(ErrorKind::NotConnected)?).await?)
    }

    /// Revoke the reconnect credential and wait for acknowledgement.
    pub async fn logout(mut self) -> io::Result<()> {
        let link = self.link.as_mut().ok_or(ErrorKind::NotConnected)?;
        link.try_send(Bytes::from_static(&[LOGOUT]), Policy::Required)?;
        timeout(DEADLINE, async {
            loop {
                let data = receive(link).await?;
                if data.as_ref() == [0x83] {
                    return Ok(());
                }
                Push::parse(data)?;
            }
        })
        .await?
    }
}

impl World {
    /// Exercise the actual authentication, codec, guards and dispatch path
    /// over a bounded Tokio duplex stream, without opening a listener.
    ///
    /// The client uses this World's live session capacity and shared handlers.
    /// Start lifecycle hooks with [`World::start`] first and call
    /// [`Client::logout`] to release the seat without a reconnect wait.
    /// This path bypasses the Gateway, TCP listener and TLS handshake.
    ///
    /// # Errors
    ///
    /// Propagates stream setup and [`Client::login`] errors, including
    /// rejection by the verifier or a full World.
    pub async fn local_client(&self, credential: &[u8]) -> io::Result<Client> {
        Client::login(self.local_stream()?, credential).await
    }

    /// Start a local server task and return an unauthenticated client stream for protocol tests.
    pub fn local_stream(&self) -> io::Result<TcpSession> {
        let (a, b) = tokio::io::duplex(64 * 1024);
        let client = TcpSession::from_io(a, TcpConfig::plain(), Role::Client)?;
        let server = TcpSession::from_io(b, TcpConfig::plain(), Role::Server)?;
        let world = self.clone();
        tokio::spawn(async move { world.serve(server).await });
        Ok(client)
    }
}
