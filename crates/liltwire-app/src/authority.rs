//! Tie a World to a specific directory lease. Each command rechecks the exact
//! holder before entering gameplay. External writes still need epoch fencing.
use crate::{
    Bytes, Context, Failure, Lifecycle, Middleware, Next, World, WorldBuilder,
    gateway::identity::{TicketPolicy, VerifiedPlayer},
};
use liltwire_cluster::realm::{Route, WorldClient};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, timeout},
};

/// A single room's assignment. Share the registered node connection when
/// one node hosts multiple rooms. Only one RPC runs at a time on that link.
#[derive(Clone)]
pub struct Authority {
    route: Route,
    node: Arc<Mutex<WorldClient>>,
}

impl Authority {
    /// Associate one assigned route with a shared node connection. Startup verifies ownership.
    pub fn new(node: Arc<Mutex<WorldClient>>, route: Route) -> Self {
        Self { node, route }
    }

    /// Bind a globally scoped room ID and install the lease check before
    /// application middleware. Membership is always verified by the host.
    pub fn world(
        &self,
        verify: impl Fn(&[u8]) -> io::Result<VerifiedPlayer> + Send + Sync + 'static,
    ) -> WorldBuilder {
        World::builder(self.route.owner().room, verify)
            .lifecycle(self.clone())
            .middleware(self.clone())
    }

    /// Bind ticket issuance and dispatch to this room's realm. The host still
    /// authorizes the region, account and character before issuing a grant.
    ///
    /// # Errors
    ///
    /// Rejects a policy for a different realm before starting the World.
    pub fn ticketed_world(&self, policy: TicketPolicy) -> io::Result<WorldBuilder> {
        if policy.realm_id != self.route.realm {
            return Err(crate::invalid("ticket realm does not match room owner"));
        }
        Ok(World::ticketed(self.route.owner().room, policy)
            .lifecycle(self.clone())
            .middleware(self.clone()))
    }

    /// Include this in the server stop future. Choose a period shorter than
    /// one third of the configured lease. A lost renewal stops the server.
    /// Cancellation during an RPC retires the node link; a node with multiple
    /// rooms should run one renewal loop and supervise all its rooms together.
    pub async fn maintain(&self, period: Duration) -> io::Result<()> {
        if period.is_zero() || Instant::now().checked_add(period).is_none() {
            return Err(crate::invalid("invalid heartbeat period"));
        }
        loop {
            timeout(period, async {
                let mut node = self.node.lock().await;
                node.heartbeat().await?;
                node.check(&self.route).await
            })
            .await??;
            tokio::time::sleep(period).await;
        }
    }
}

impl Lifecycle for Authority {
    async fn start(&self) -> io::Result<()> {
        self.node.lock().await.check(&self.route).await
    }
}

impl Middleware for Authority {
    async fn handle(
        &self,
        ctx: &Context,
        payload: Bytes,
        next: Next<'_>,
    ) -> Result<Bytes, Failure> {
        if ctx.room != self.route.owner().room
            || ctx
                .identity
                .is_some_and(|id| id.realm_id != self.route.realm)
        {
            return Err(Failure::Denied);
        }
        self.node
            .lock()
            .await
            .check(&self.route)
            .await
            .map_err(|e| match e.kind() {
                io::ErrorKind::WouldBlock => Failure::Busy,
                _ => Failure::Stale,
            })?;
        next.run(payload).await
    }
}
