//! Single-authority room directory, leases and inter-server mailboxes.
//!
//! Use only with trusted nodes. Run one [Coordinator::serve] per accepted
//! loopback connection, or [Coordinator::serve_as] with a node identity checked
//! by the host (for example, via mutual TLS). Bound connections at the listener.
//! A [Client] is tied to one connection. Renew before expiry with its heartbeat.
//! Stop issuing writes on heartbeat failure and check the exact epoch at each
//! external write boundary. The coordinator fences its own operations only.
//!
//! [Coordinator::new] uses memory. [Coordinator::persistent] syncs ownership,
//! inboxes and a bounded room value before replying. Both use a single authority.
//! Fence the old process before restarting. For memory-only snapshots supply
//! a fresh disjoint epoch range. Persistent mode resumes the saved watermark.
//! For a planned restart, drain traffic and persist [Coordinator::seal]'s
//! snapshot alongside the corresponding authoritative room checkpoints.
//! Never start a second independent coordinator for the same live rooms.
//!
//! Choose [realm::Realm] for isolated World rosters and gateway backend names.
//! Use [transfer] to stage complete room state over a separate peer stream.
//! The directory carries only control messages and bounded mailbox payloads.

use liltwire::{Policy, TcpSession};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::time::{Instant, timeout};

mod directory;
pub use directory::journal::{DirectoryStats, OpenMode};
pub mod realm;
mod snapshot;
pub use snapshot::DirectorySnapshot;
#[cfg(feature = "postgres")]
mod takeover;
#[cfg(feature = "postgres")]
pub use takeover::{TakeoverController, TakeoverPolicy, TakeoverState};
#[cfg(feature = "postgres")]
pub use tokio_util::sync::CancellationToken;
pub mod transfer;

const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const VERSION: u8 = 1;
/// Maximum payload in one mailbox delivery. Protocol framing is accounted for separately.
pub const MAX_PAYLOAD: usize = 16 * 1024;
const MAX_PACKET: usize = MAX_PAYLOAD + 128;

/// Bounds and lease policy shared by every link to one coordinator.
///
/// Node and room limits count entries. The byte budget counts only queued
/// application payloads. Transport buffers and checkpoint storage have separate limits.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum registered nodes, including idle nodes with a live lease.
    pub max_nodes: usize,
    /// Maximum directory entries, including expired rooms awaiting reconciliation.
    pub max_rooms: usize,
    /// Validity period granted by registration or a successful heartbeat.
    pub lease_duration: Duration,
    /// Lifetime of a pending destination reservation before automatic reclamation.
    pub transfer_timeout: Duration,
    /// Maximum unacknowledged deliveries for one room.
    pub messages_per_room: usize,
    /// Global budget for queued payload bytes, excluding delivery metadata.
    pub max_queued_bytes: usize,
    /// Inclusive epoch allocation range for this coordinator's lifetime.
    pub first_epoch: u64,
    /// Inclusive upper bound. Allocate a disjoint range after replacing an authority.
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

/// Exact room assignment. Revalidate the complete value before activating a writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Owner {
    /// Nonzero room identifier in this directory.
    pub room: u64,
    /// Registered node currently named by the assignment.
    pub node: u64,
    /// Generation used to reject stale assignments even when a node ID is reused.
    pub epoch: u64,
}

/// A reservation. The source is fenced until cancellation or commit. The
/// destination may stage the snapshot but has no authority until commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Transfer {
    /// Existing assignment frozen by the reservation.
    pub from: Owner,
    /// Proposed destination assignment. Only a successful commit authorizes activation.
    pub to: Owner,
}

/// Head of a room mailbox. Repeated polls can return the same delivery until acknowledged.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Delivery {
    /// Node that submitted the message.
    pub sender: u64,
    /// Source lease incarnation used to scope sequence deduplication.
    pub sender_lease: u64,
    /// Monotonic sequence chosen by the sender for this destination generation.
    pub sequence: u64,
    /// Coordinator-assigned token required to acknowledge this exact queue head.
    pub receipt: u64,
    /// Application bytes to process idempotently before acknowledgement.
    pub payload: Vec<u8>,
}

// Postcard encodes enum variants by position. Keep the order stable for every
// request, reply and failure in this wire version.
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
    ReadValue(Owner),
    WriteValue(Owner, u64, Vec<u8>),
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Done,
    Owner(Owner),
    Transfer(Transfer),
    Queued(bool),
    Message(Option<Delivery>),
    Value(u64, Vec<u8>),
    Written(u64),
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
pub struct Coordinator(Arc<Mutex<directory::Directory>>, Backend);

#[derive(Clone)]
enum Backend {
    Memory,
    File(Arc<directory::journal::Journal>),
    #[cfg(feature = "postgres")]
    Postgres(Arc<directory::postgres::Authority>),
}

impl Coordinator {
    /// Create an independent in-memory authority after validating capacities and deadline ranges.
    ///
    /// # Errors
    /// Returns [ErrorKind::InvalidInput] for zero limits, unrepresentable deadlines,
    /// or an empty epoch range. Clone this coordinator for subsequent connections.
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
        Ok(Self(
            Arc::new(Mutex::new(directory::Directory::new(limits))),
            Backend::Memory,
        ))
    }

    /// Permanently stop all memory-only clones and take a snapshot for a planned restart.
    /// Persistent coordinators return [ErrorKind::Unsupported] and use their own head.
    ///
    /// Quiesce external writers and save their checkpoints first. Outstanding
    /// deliveries or transfers return [ErrorKind::WouldBlock] without sealing.
    /// On success even existing connections lose their authority. Retrying
    /// after a failed snapshot write yields the same state.
    pub fn seal(&self) -> io::Result<DirectorySnapshot> {
        self.lock()?.seal(0)
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, directory::Directory>> {
        #[cfg(feature = "postgres")]
        self.check_retired()?;
        self.0
            .lock()
            .map_err(|_| io::Error::other("directory poisoned"))
    }

    /// Rebuild a standalone directory with all owners expired and no live leases.
    ///
    /// Use only the latest trusted snapshot, after fencing the previous authority.
    /// Supply a fresh range starting above [DirectorySnapshot::last_epoch]
    /// with at least one new epoch per room. Recover before assigning new rooms.
    /// Reconcile each checkpoint with [transfer::recover_expired] before use.
    pub fn restore(limits: Limits, snapshot: &DirectorySnapshot) -> io::Result<Self> {
        let directory = Self::new(limits)?;
        directory.lock()?.install(0, snapshot)?;
        Ok(directory)
    }

    /// Trusted test networks only. The connection declares its own node ID.
    pub async fn serve(&self, stream: TcpSession) -> io::Result<()> {
        self.run_filtered(stream, None, |_| true).await
    }

    /// Bind registration to a host-verified node identity.
    /// The caller still declares its capacity. Use [realm::Realm::serve_as]
    /// to enforce a configured capacity as well as identity.
    pub async fn serve_as(&self, stream: TcpSession, node: u64) -> io::Result<()> {
        self.run_filtered(stream, Some(node), |_| true).await
    }

    async fn run_filtered(
        &self,
        stream: TcpSession,
        expected: Option<u64>,
        allow: impl Fn(&Request) -> bool,
    ) -> io::Result<()> {
        let run = self.serve_link(stream, expected, allow);
        #[cfg(feature = "postgres")]
        if let Backend::Postgres(a) = &self.1 {
            return tokio::select! {
                biased;
                () = a.retired.cancelled() => Err(ErrorKind::NotConnected.into()),
                result = run => result,
            };
        }
        run.await
    }

    async fn serve_link(
        &self,
        mut stream: TcpSession,
        expected: Option<u64>,
        allow: impl Fn(&Request) -> bool,
    ) -> io::Result<()> {
        let mut lease = None;
        let mut deadline = Instant::now() + RPC_TIMEOUT;
        loop {
            let request = match tokio::time::timeout_at(deadline, recv(&mut stream)).await? {
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()),
                other => other?,
            };
            let result = match &self.1 {
                _ if !allow(&request) => Err(Failure::Stale),
                Backend::Memory => self
                    .lock()?
                    .apply(expected, &mut lease, &mut deadline, request),
                #[cfg(feature = "postgres")]
                Backend::Postgres(authority) => {
                    authority
                        .dispatch(self, expected, &mut lease, &mut deadline, request)
                        .await?
                }
                Backend::File(journal) => {
                    let journal = journal.clone();
                    let coordinator = self.clone();
                    // Never block a runtime worker behind a disk sync. Cancellation
                    // can lose the reply, but cannot detach the sync from the change.
                    let (out, next, at) = tokio::task::spawn_blocking(move || {
                        let mut directory = coordinator.lock()?;
                        let out = directory.commit_request(
                            &journal,
                            expected,
                            &mut lease,
                            &mut deadline,
                            request,
                        )?;
                        io::Result::Ok((out, lease, deadline))
                    })
                    .await
                    .map_err(io::Error::other)??;
                    lease = next;
                    deadline = at;
                    out
                }
            };
            send(&mut stream, result)?;
            if lease.is_none() {
                // A rejected first request closes the link. Flush its error
                // response before releasing the session's queued writer.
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
    /// Read the persistent value of the exact room lease. Revision zero is empty.
    pub async fn read_value(&mut self, owner: Owner) -> io::Result<(u64, Vec<u8>)> {
        match self.call(Request::ReadValue(owner)).await? {
            Reply::Value(revision, value) => Ok((revision, value)),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    /// Compare and replace a room value at the same serialization point as
    /// ownership changes. Requires a persistent coordinator. Reconcile a lost
    /// reply by reading the revision and content. Release deletes this value.
    pub async fn write_value(
        &mut self,
        owner: Owner,
        expected: u64,
        value: &[u8],
    ) -> io::Result<u64> {
        if value.len() > MAX_PAYLOAD {
            return Err(ErrorKind::InvalidInput.into());
        }
        match self
            .call(Request::WriteValue(owner, expected, value.to_vec()))
            .await?
        {
            Reply::Written(revision) => Ok(revision),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
    /// Bind this connection to a nonzero node ID and its number of room slots.
    pub async fn register(stream: TcpSession, node: u64, capacity: u32) -> io::Result<Self> {
        let mut this = Self(Some(stream));
        this.done(Request::Register(node, capacity)).await?;
        Ok(this)
    }

    async fn call(&mut self, request: Request) -> io::Result<Reply> {
        // Take the session before sending. Cancellation drops this local handle,
        // so a delayed reply cannot satisfy a subsequent, unrelated request.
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

    /// Resolve the current routable assignment for any registered caller.
    /// Returns [ErrorKind::WouldBlock] during migration and
    /// [ErrorKind::NotConnected] after the holder's lease expires.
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

    /// Reserve target capacity and suspend normal access to the source assignment until resolution.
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

    /// Publish the ready destination. Reconcile through a separate link if the reply is lost.
    pub async fn commit(&mut self, transfer: Transfer) -> io::Result<Owner> {
        self.owner(Request::Commit(transfer)).await
    }

    /// Cancel an uncommitted transfer. Verify the original lease before resuming local processing.
    pub async fn abort(&mut self, transfer: Transfer) -> io::Result<()> {
        self.done(Request::Abort(transfer)).await
    }

    /// Explicitly claim an expired room on this node after host recovery.
    /// Memory-only recovery discards unacknowledged deliveries. Persistent
    /// recovery retains them for idempotent processing by the new holder.
    pub async fn recover(&mut self, expired: Owner) -> io::Result<Owner> {
        self.owner(Request::Recover(expired)).await
    }

    /// Monotonically increasing positive sequence per sending lease and
    /// destination epoch. Returns false for repeats or older sequences.
    /// A successful enqueue confirms admission only. On [ErrorKind::WouldBlock]
    /// the sequence remains available if no later message supersedes it.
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

    /// Remove only the matching head after handling it successfully under the current assignment.
    pub async fn ack(&mut self, owner: Owner, receipt: u64) -> io::Result<()> {
        self.done(Request::Ack(owner, receipt)).await
    }
}
