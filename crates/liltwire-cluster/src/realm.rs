//! Host-authorized, independent World pools for multiple game realms.
//!
//! Create one [Realm] per realm ID and share its clones across accepted links.
//! The host authenticates the *pair* of realm and node before [Realm::serve_as].
//! A realm's configured capacities are both placement weights and hard limits.
//! Keys sent to the directory and storage put the realm in the high 32 bits.
//!
//! Registration returns a fixed map of trusted Gateway backend names. Resolve
//! each placement with [WorldClient::lookup], then use the matching backend
//! from the Gateway's current trusted configuration. Check the room epoch,
//! Gateway routing revision and the player's membership independently.
//!
//! In-memory restarts require a disjoint epoch range. File-backed restarts
//! require exclusive storage. The postgres feature supports term-based takeover.
//! Hosts remain responsible for heartbeats and fencing external writes.

use super::{
    Client, Coordinator, Delivery, DirectorySnapshot, Limits, MAX_PACKET, Owner, RPC_TIMEOUT,
    Request, Transfer, VERSION, recv, send,
};
use liltwire::TcpSession;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
    sync::Arc,
};
use tokio::time::timeout;

const HELLO: [u8; 4] = *b"LWR1";

/// One immutable entry in the realm's trusted roster.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorldNode {
    /// Nonzero node identifier local to this realm.
    pub id: u32,
    /// Number of rooms the node may hold, including pending transfers.
    pub capacity: u32,
    /// Unique gateway backend name associated with this node by the trusted roster.
    pub backend: String,
}

/// A point-in-time placement. Local room and World numbers are scoped to the realm.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    /// Realm that scopes the local room and node numbers.
    pub realm: u32,
    /// Local room number, combined with the realm ID by `Route::owner`.
    pub room: u32,
    /// Local World node selected by the directory.
    pub node: u32,
    /// Room assignment generation used to reject stale routing decisions.
    pub epoch: u64,
    /// Gateway instance name obtained from the registered roster.
    pub backend: String,
}

impl Route {
    /// Global room and World keys suitable for checkpointing and migration.
    pub fn owner(&self) -> Owner {
        Owner {
            room: key(self.realm, self.room),
            node: key(self.realm, self.node),
            epoch: self.epoch,
        }
    }
}

// Packing both halves avoids collisions between identical local numbers in
// different realms, including when a shared store indexes by global room ID.
fn key(realm: u32, local: u32) -> u64 {
    u64::from(realm) << 32 | u64::from(local)
}

fn scoped(realm: u32, global: u64) -> bool {
    global >> 32 == u64::from(realm) && global as u32 != 0
}

type Roster = BTreeMap<u32, WorldNode>;

/// A private directory isolates placements, reservations, quotas and mailboxes.
#[derive(Clone)]
pub struct Realm {
    id: u32,
    nodes: Arc<Roster>,
    pub(crate) directory: Coordinator,
}

impl Realm {
    /// Attach a separate durable minimum revision before sharing the realm.
    /// See [Coordinator::with_revision_floor] for startup and storage requirements.
    ///
    /// # Errors
    ///
    /// Propagates exclusive lock, realm binding and revision checks from
    /// [`Coordinator::with_revision_floor`]. Attach before cloning the realm.
    pub fn with_revision_floor(
        mut self,
        path: impl AsRef<std::path::Path>,
        mode: super::OpenMode,
    ) -> io::Result<Self> {
        self.directory = self.directory.with_revision_floor(path, mode)?;
        Ok(self)
    }

    /// Open an exclusive persistent realm. Retain all historical owner IDs in
    /// the roster until their rooms have been reconciled. This performs blocking I/O.
    pub fn persistent(
        id: u32,
        limits: Limits,
        nodes: impl IntoIterator<Item = WorldNode>,
        path: impl AsRef<std::path::Path>,
        mode: super::OpenMode,
    ) -> io::Result<Self> {
        Self::new(id, limits, nodes)?.with_journal(path.as_ref(), mode, false)
    }

    /// Open a persistent realm with the bounded [Coordinator::incremental] format.
    pub fn incremental(
        id: u32,
        limits: Limits,
        nodes: impl IntoIterator<Item = WorldNode>,
        path: impl AsRef<std::path::Path>,
        mode: super::OpenMode,
    ) -> io::Result<Self> {
        Self::new(id, limits, nodes)?.with_journal(path.as_ref(), mode, true)
    }

    fn with_journal(
        mut self,
        path: &std::path::Path,
        mode: super::OpenMode,
        incremental: bool,
    ) -> io::Result<Self> {
        let id = self.id;
        self.directory = self.directory.with_journal(path, id, mode, incremental)?;
        Self::validate_owners(id, &self.nodes, &self.directory)?;
        Ok(self)
    }

    fn validate_owners(id: u32, nodes: &Roster, directory: &Coordinator) -> io::Result<()> {
        if directory.owners()?.iter().any(|owner| {
            !scoped(id, owner.room)
                || !scoped(id, owner.node)
                || !nodes.contains_key(&(owner.node as u32))
        }) {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    /// Claim one PostgreSQL-backed realm. A mismatched realm or a missing
    /// historical owner rolls back the claim. Retry Resume only on WouldBlock.
    #[cfg(feature = "postgres")]
    pub async fn postgres(
        id: u32,
        limits: Limits,
        nodes: impl IntoIterator<Item = WorldNode>,
        pool: sqlx::PgPool,
        name: &str,
        mode: super::OpenMode,
        ttl: std::time::Duration,
    ) -> io::Result<Self> {
        let mut realm = Self::new(id, limits, nodes)?;
        realm.directory = realm
            .directory
            .acquire_postgres(pool, name, id, mode, ttl, |d| {
                Self::validate_owners(id, &realm.nodes, d)
            })
            .await?;
        Ok(realm)
    }

    /// Run alongside the realm listeners. Stop serving on any renewal failure.
    #[cfg(feature = "postgres")]
    pub async fn maintain_leadership(&self) -> io::Result<()> {
        self.directory.maintain_leadership().await
    }

    /// Enumerate the realm's global ownership records for recovery.
    pub fn owners(&self) -> io::Result<Vec<Owner>> {
        self.directory.owners()
    }

    /// Aggregate directory metrics for this realm.
    pub fn stats(&self) -> io::Result<super::DirectoryStats> {
        self.directory.stats()
    }

    /// Validate the node roster and ensure it fits in one bounded registration frame.
    ///
    /// # Errors
    /// Rejects zero identifiers or capacities, empty or duplicate backend names,
    /// duplicate node IDs, invalid limits and rosters larger than the node limit.
    /// A combined handshake exceeding the packet budget returns [ErrorKind::FileTooLarge].
    pub fn new(
        id: u32,
        limits: Limits,
        nodes: impl IntoIterator<Item = WorldNode>,
    ) -> io::Result<Self> {
        let mut roster = Roster::new();
        let mut names = BTreeSet::new();
        for node in nodes {
            if node.id == 0
                || node.capacity == 0
                || node.backend.trim().is_empty()
                || node.backend.len() > MAX_PACKET
                || !names.insert(node.backend.clone())
                || roster.len() >= limits.max_nodes
                || roster.insert(node.id, node).is_some()
            {
                return Err(ErrorKind::InvalidInput.into());
            }
        }
        if id == 0 || roster.is_empty() {
            return Err(ErrorKind::InvalidInput.into());
        }
        // One bounded frame carries the complete roster, never a partial map.
        let bytes =
            postcard::experimental::serialized_size(&(VERSION, HELLO, id, u32::MAX, &roster))
                .map_err(|_| ErrorKind::InvalidInput)?;
        if bytes > MAX_PACKET {
            return Err(ErrorKind::FileTooLarge.into());
        }
        Ok(Self {
            id,
            nodes: Arc::new(roster),
            directory: Coordinator::new(limits)?,
        })
    }

    /// Permanently stop this realm after draining it. See [Coordinator::seal].
    pub fn seal(&self) -> io::Result<DirectorySnapshot> {
        self.directory.lock()?.seal(self.id)
    }

    /// Rebuild expired assignments from the latest trusted snapshot of this realm.
    /// Keep every previous owner's node ID in the roster for reconciliation.
    /// The fencing and epoch requirements of [Coordinator::restore] also apply.
    pub fn restore(
        id: u32,
        limits: Limits,
        nodes: impl IntoIterator<Item = WorldNode>,
        snapshot: &DirectorySnapshot,
    ) -> io::Result<Self> {
        let realm = Self::new(id, limits, nodes)?;
        if snapshot.owners().iter().any(|owner| {
            !scoped(id, owner.room)
                || !scoped(id, owner.node)
                || !realm.nodes.contains_key(&(owner.node as u32))
        }) {
            return Err(ErrorKind::InvalidInput.into());
        }
        realm.directory.lock()?.install(id, snapshot)?;
        Ok(realm)
    }

    /// Use an already authenticated channel. The caller cannot change its
    /// assigned capacity, register an unlisted node, or create a foreign key.
    pub async fn serve_as(&self, mut stream: TcpSession, verified_node: u32) -> io::Result<()> {
        let node = self
            .nodes
            .get(&verified_node)
            .ok_or(ErrorKind::PermissionDenied)?;
        send(&mut stream, (HELLO, self.id, node.id, &*self.nodes))?;
        let expected = key(self.id, node.id);
        self.directory
            .run_filtered(stream, Some(expected), |request| match request {
                Request::Register(_, capacity) => *capacity == node.capacity,
                Request::Assign(room) => scoped(self.id, *room),
                // All other operations need an existing room and an existing
                // target node. Neither kind of key can be inserted unscoped.
                _ => true,
            })
            .await
    }
}

/// One registered World, with exclusive ownership of the RPC stream.
pub struct WorldClient {
    realm: u32,
    nodes: Roster,
    client: Client,
}

impl WorldClient {
    /// Check the server's realm and node binding and adopt the configured capacity.
    pub async fn register(mut stream: TcpSession, realm: u32, node: u32) -> io::Result<Self> {
        let (hello, scope, peer, nodes): ([u8; 4], u32, u32, Roster) =
            timeout(RPC_TIMEOUT, recv(&mut stream)).await??;
        if hello != HELLO || realm == 0 || scope != realm || node == 0 || peer != node {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let entry = nodes.get(&node).ok_or(ErrorKind::InvalidData)?;
        let client = Client::register(stream, key(realm, node), entry.capacity).await?;
        Ok(Self {
            realm,
            nodes,
            client,
        })
    }

    fn global(&self, local: u32) -> io::Result<u64> {
        if local == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(key(self.realm, local))
    }

    fn route(&self, owner: Owner) -> io::Result<Route> {
        if !scoped(self.realm, owner.room) || !scoped(self.realm, owner.node) || owner.epoch == 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        let node = owner.node as u32;
        let backend = self
            .nodes
            .get(&node)
            .ok_or(ErrorKind::InvalidData)?
            .backend
            .clone();
        Ok(Route {
            realm: self.realm,
            node,
            room: owner.room as u32,
            epoch: owner.epoch,
            backend,
        })
    }

    fn validate(&self, route: &Route) -> io::Result<Owner> {
        // The roster can reject a mislabeled route locally. Only the directory
        // knows whether its epoch and current lease are still authorized.
        if route.realm != self.realm
            || route.room == 0
            || route.epoch == 0
            || self
                .nodes
                .get(&route.node)
                .is_none_or(|n| n.backend != route.backend)
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(route.owner())
    }

    /// Renew this connection's lease. Other requests do not extend it.
    pub async fn heartbeat(&mut self) -> io::Result<()> {
        self.client.heartbeat().await
    }

    /// Schedule by lowest occupied fraction. Includes pending reservations.
    pub async fn assign(&mut self, room: u32) -> io::Result<Route> {
        let owner = self.client.assign(self.global(room)?).await?;
        self.route(owner)
    }

    /// A transfer in progress or an expired holder prevents routing.
    pub async fn lookup(&mut self, room: u32) -> io::Result<Route> {
        let owner = self.client.lookup(self.global(room)?).await?;
        self.route(owner)
    }

    /// For recovery only. Does not grant authority to write or admit a player.
    pub async fn inspect(&mut self, room: u32) -> io::Result<Route> {
        let owner = self.client.inspect(self.global(room)?).await?;
        self.route(owner)
    }

    /// Verify that this World still holds the exact live lease and epoch.
    pub async fn check(&mut self, route: &Route) -> io::Result<()> {
        self.client.check(self.validate(route)?).await
    }

    /// Release the exact local assignment after completing its pending deliveries.
    pub async fn release(&mut self, route: &Route) -> io::Result<()> {
        self.client.release(self.validate(route)?).await
    }

    /// Begin a transfer within the realm. Pass the returned reservation and
    /// [Self::client_mut] to the existing whole-room transfer protocol.
    pub async fn prepare(&mut self, route: &Route, target: u32) -> io::Result<Transfer> {
        self.client
            .prepare(self.validate(route)?, self.global(target)?)
            .await
    }

    /// Claim an expired owner after reconciling its game state. As with
    /// [Client::recover], only persistent mode retains pending deliveries.
    pub async fn recover(&mut self, route: &Route) -> io::Result<Route> {
        let owner = self.client.recover(self.validate(route)?).await?;
        self.route(owner)
    }

    /// Queue a message for this placement. An already observed sequence returns false.
    pub async fn send(&mut self, route: &Route, sequence: u64, payload: &[u8]) -> io::Result<bool> {
        self.client
            .send(self.validate(route)?, sequence, payload)
            .await
    }

    /// Sender IDs in deliveries are global, including the high realm bits.
    pub async fn poll(&mut self, route: &Route) -> io::Result<Option<Delivery>> {
        self.client.poll(self.validate(route)?).await
    }

    /// Acknowledge the exact head receipt under a still-valid realm assignment.
    pub async fn ack(&mut self, route: &Route, receipt: u64) -> io::Result<()> {
        self.client.ack(self.validate(route)?, receipt).await
    }

    /// Borrow the registered connection for lower-level transfer calls.
    /// Use the global keys from [Route::owner] with this API.
    /// A successful commit changes the assignment. Call [Self::lookup] again
    /// to obtain the new backend name before admitting players.
    pub fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }
}
