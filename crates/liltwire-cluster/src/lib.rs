//! Single-authority room directory, leases and inter-server mailboxes.
//!
//! Use only with trusted nodes. Run one [Coordinator::serve] per accepted
//! loopback connection, or [Coordinator::serve_as] with a node identity checked
//! by the host (for example, via mutual TLS). Bound connections at the listener.
//! A [Client] is tied to one connection. Renew before expiry with its heartbeat.
//! Stop issuing writes on heartbeat failure and check the exact epoch at each
//! external write boundary. The coordinator fences its own operations only.
//!
//! State is in memory. This is not a consensus protocol or a durable queue.
//! A coordinator restart requires quiescing the old authority and using a new
//! non-overlapping epoch range from the host before restoring authoritative state.
//! Never start a second independent coordinator for the same live rooms.

use liltwire::{Policy, TcpSession};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, timeout};

mod directory;
pub mod transfer;

const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const VERSION: u8 = 1;
pub const MAX_PAYLOAD: usize = 16 * 1024;
const MAX_PACKET: usize = MAX_PAYLOAD + 128;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_nodes: usize,
    pub max_rooms: usize,
    pub lease_duration: Duration,
    pub transfer_timeout: Duration,
    pub messages_per_room: usize,
    pub max_queued_bytes: usize,
    /// Inclusive epoch allocation range for this coordinator's lifetime.
    pub first_epoch: u64,
    pub last_epoch: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_nodes: 64,
            max_rooms: 4096,
            lease_duration: Duration::from_secs(30),
            transfer_timeout: Duration::from_secs(10),
            messages_per_room: 64,
            max_queued_bytes: 8 * 1024 * 1024,
            first_epoch: 1,
            last_epoch: u64::MAX,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Owner {
    pub room: u64,
    pub node: u64,
    pub epoch: u64,
}

/// A reservation. The source is fenced until cancellation or commit. The
/// destination may stage the snapshot but has no authority until commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Transfer {
    pub from: Owner,
    pub to: Owner,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Delivery {
    pub sender: u64,
    pub sender_lease: u64,
    pub sequence: u64,
    pub receipt: u64,
    pub payload: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
enum Request {
    Register(u64, u32),
    Heartbeat,
    Assign(u64),
    Lookup(u64),
    Inspect(u64),
    Check(Owner),
    Release(Owner),
    Prepare(Owner, u64),
    Ready(Transfer),
    Commit(Transfer),
    Abort(Transfer),
    Recover(Owner),
    Send(Owner, u64, Vec<u8>),
    Poll(Owner),
    Ack(Owner, u64),
    ValidateTransfer(Transfer),
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Done,
    Owner(Owner),
    Transfer(Transfer),
    Queued(bool),
    Message(Option<Delivery>),
}

#[derive(Serialize, Deserialize)]
enum Failure {
    Invalid,
    Missing,
    Busy,
    Stale,
    Expired,
    Exhausted,
    Duplicate,
}

impl From<Failure> for io::Error {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Invalid => ErrorKind::InvalidInput,
            Failure::Missing => ErrorKind::NotFound,
            Failure::Busy => ErrorKind::WouldBlock,
            Failure::Stale => ErrorKind::PermissionDenied,
            Failure::Expired => ErrorKind::NotConnected,
            Failure::Exhausted => ErrorKind::StorageFull,
            Failure::Duplicate => ErrorKind::AlreadyExists,
        }
        .into()
    }
}

fn send<T: Serialize>(stream: &mut TcpSession, data: T) -> io::Result<()> {
    let packet = postcard::to_allocvec(&(VERSION, data)).map_err(|_| ErrorKind::InvalidData)?;
    if packet.len() > MAX_PACKET {
        return Err(ErrorKind::InvalidInput.into());
    }
    stream.try_send(packet.into(), Policy::Required)?;
    Ok(())
}

async fn recv<T: serde::de::DeserializeOwned>(stream: &mut TcpSession) -> io::Result<T> {
    let packet = stream.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
    if packet.len() > MAX_PACKET || packet.first() != Some(&VERSION) {
        return Err(ErrorKind::InvalidData.into());
    }
    let (data, trailing) =
        postcard::take_from_bytes(&packet[1..]).map_err(|_| ErrorKind::InvalidData)?;
    if !trailing.is_empty() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(data)
}

/// All clones serialize changes against the same directory. No network I/O
/// occurs while its mutex is held.
#[derive(Clone)]
pub struct Coordinator(Arc<Mutex<directory::Directory>>);

impl Coordinator {
    pub fn new(limits: Limits) -> io::Result<Self> {
        if limits.max_nodes == 0
            || limits.max_rooms == 0
            || limits.messages_per_room == 0
            || limits.max_queued_bytes == 0
            || limits.first_epoch == 0
            || limits.first_epoch > limits.last_epoch
            || [limits.lease_duration, limits.transfer_timeout]
                .iter()
                .any(|d| d.is_zero() || Instant::now().checked_add(*d).is_none())
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self(Arc::new(Mutex::new(directory::Directory::new(
            limits,
        )))))
    }

    /// Trusted test networks only. The connection declares its own node ID.
    pub async fn serve(&self, stream: TcpSession) -> io::Result<()> {
        self.run(stream, None).await
    }

    /// Bind registration to a host-verified node identity.
    pub async fn serve_as(&self, stream: TcpSession, node: u64) -> io::Result<()> {
        self.run(stream, Some(node)).await
    }

    async fn run(&self, mut stream: TcpSession, expected: Option<u64>) -> io::Result<()> {
        let mut lease = None;
        let mut deadline = Instant::now() + RPC_TIMEOUT;
        loop {
            let request = match tokio::time::timeout_at(deadline, recv(&mut stream)).await? {
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()),
                other => other?,
            };
            let result = self
                .0
                .lock()
                .map_err(|_| io::Error::other("directory poisoned"))?
                .apply(expected, &mut lease, &mut deadline, request);
            send(&mut stream, result)?;
            if lease.is_none() {
                return stream.drain_until(Instant::now() + RPC_TIMEOUT).await;
            }
        }
    }
}

/// One in-flight RPC per connection. A cancelled or timed out request poisons
/// this client to avoid misattributing a late response. Reconcile ambiguous
/// commits via another registered node's lookup before activating any owner.
pub struct Client(Option<TcpSession>);

impl Client {
    pub async fn register(stream: TcpSession, node: u64, capacity: u32) -> io::Result<Self> {
        let mut this = Self(Some(stream));
        this.done(Request::Register(node, capacity)).await?;
        Ok(this)
    }

    async fn call(&mut self, request: Request) -> io::Result<Reply> {
        let mut stream = self.0.take().ok_or(ErrorKind::NotConnected)?;
        send(&mut stream, request)?;
        let reply: Result<Reply, Failure> = timeout(RPC_TIMEOUT, recv(&mut stream)).await??;
        self.0 = Some(stream);
        reply.map_err(Into::into)
    }

    async fn done(&mut self, request: Request) -> io::Result<()> {
        match self.call(request).await? {
            Reply::Done => Ok(()),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    async fn owner(&mut self, request: Request) -> io::Result<Owner> {
        match self.call(request).await? {
            Reply::Owner(o) => Ok(o),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    /// Only explicit heartbeats extend the lease.
    pub async fn heartbeat(&mut self) -> io::Result<()> {
        self.done(Request::Heartbeat).await
    }

    /// Select the lowest occupied fraction (including reservations), then
    /// lowest node ID. The chosen node may differ from the requesting node.
    pub async fn assign(&mut self, room: u64) -> io::Result<Owner> {
        self.owner(Request::Assign(room)).await
    }

    /// WouldBlock during migration, NotConnected after lease expiry.
    pub async fn lookup(&mut self, room: u64) -> io::Result<Owner> {
        self.owner(Request::Lookup(room)).await
    }

    /// Administrative view only, including stale or frozen owners.
    pub async fn inspect(&mut self, room: u64) -> io::Result<Owner> {
        self.owner(Request::Inspect(room)).await
    }

    /// Verify the exact room, epoch, node and lease on the calling connection.
    pub async fn check(&mut self, owner: Owner) -> io::Result<()> {
        self.done(Request::Check(owner)).await
    }

    /// Destroy an owned room with no pending messages or reservations.
    pub async fn release(&mut self, owner: Owner) -> io::Result<()> {
        self.done(Request::Release(owner)).await
    }

    pub async fn prepare(&mut self, owner: Owner, target: u64) -> io::Result<Transfer> {
        match self.call(Request::Prepare(owner, target)).await? {
            Reply::Transfer(t) => Ok(t),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    /// Verify the current destination lease and reservation before staging.
    /// This does not extend the reservation or mark it as ready.
    pub async fn validate_transfer(&mut self, transfer: Transfer) -> io::Result<()> {
        self.done(Request::ValidateTransfer(transfer)).await
    }

    /// Destination confirms that it has staged the entire room.
    pub async fn ready(&mut self, transfer: Transfer) -> io::Result<()> {
        self.done(Request::Ready(transfer)).await
    }

    pub async fn commit(&mut self, transfer: Transfer) -> io::Result<Owner> {
        self.owner(Request::Commit(transfer)).await
    }

    pub async fn abort(&mut self, transfer: Transfer) -> io::Result<()> {
        self.done(Request::Abort(transfer)).await
    }

    /// Explicitly claim an expired room on this node after host recovery.
    /// Unacknowledged deliveries for the expired epoch are discarded.
    pub async fn recover(&mut self, expired: Owner) -> io::Result<Owner> {
        self.owner(Request::Recover(expired)).await
    }

    /// Monotonically increasing positive sequence per sending lease and
    /// destination epoch. Returns false for repeats or older sequences.
    pub async fn send(&mut self, owner: Owner, sequence: u64, payload: &[u8]) -> io::Result<bool> {
        if payload.is_empty() || payload.len() > MAX_PAYLOAD || sequence == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        match self
            .call(Request::Send(owner, sequence, payload.to_vec()))
            .await?
        {
            Reply::Queued(new) => Ok(new),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    /// Repeated polls return the same head until acknowledged.
    pub async fn poll(&mut self, owner: Owner) -> io::Result<Option<Delivery>> {
        match self.call(Request::Poll(owner)).await? {
            Reply::Message(message) => Ok(message),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    pub async fn ack(&mut self, owner: Owner, receipt: u64) -> io::Result<()> {
        self.done(Request::Ack(owner, receipt)).await
    }
}
