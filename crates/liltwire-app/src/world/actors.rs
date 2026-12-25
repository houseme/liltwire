//! Required service actors follow module startup and reverse shutdown order.
use super::{Routes, World};
use crate::{
    DEADLINE, Failure, Lifecycle,
    actor::{self, Actor, ActorConfig, ActorError, ActorHandle, ActorRef, Monitor, Status},
    invalid,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{fmt::Write, io, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::timeout};

impl From<ActorError> for Failure {
    fn from(error: ActorError) -> Self {
        match error {
            ActorError::Full | ActorError::Unavailable => Self::Busy,
            ActorError::Timeout => Self::Timeout,
            ActorError::Closed | ActorError::Failed | ActorError::InvalidTimeout => Self::Internal,
        }
    }
}

pub(super) struct Managed {
    name: &'static str,
    monitor: Monitor,
    owner: Mutex<ActorHandle>,
}

impl Lifecycle for Arc<Managed> {
    async fn start(&self) -> io::Result<()> {
        self.owner.lock().await.start_ready().await
    }

    async fn stop(&self) -> io::Result<()> {
        let mut owner = self.owner.lock().await;
        owner.shutdown();
        // Leave time inside the lifecycle deadline to reap a cancelled task.
        match timeout(DEADLINE - Duration::from_secs(1), owner.join()).await {
            Ok(Status::Stopped) => Ok(()),
            Ok(status) => Err(io::Error::other(format!(
                "actor {} exited with {status:?}",
                self.name
            ))),
            Err(_) => {
                owner.abort();
                if !self.monitor.is_tellus() {
                    owner.join().await;
                }
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("actor {} drain timed out", self.name),
                ))
            }
        }
    }
}

impl Routes {
    /// Register a required local actor and capture the returned address in
    /// handlers. Keep at least one address alive until module shutdown.
    /// [World::start] runs the factory in lifecycle registration order.
    /// Names are static metric labels, unique per World and limited to 64
    /// ASCII letters, digits, underscores, dots or hyphens.
    pub fn actor<A: Actor>(
        &mut self,
        name: &'static str,
        config: ActorConfig,
        init: impl FnMut() -> io::Result<A> + Send + 'static,
    ) -> io::Result<ActorRef<A>> {
        let (address, owner) = actor::prepare(config, init)?;
        self.manage(name, address.monitor(), owner)?;
        Ok(address)
    }

    /// Register a native Tellus tree as a required World service. The bounded
    /// root starts with the World and stops on failure. Use the native context
    /// to configure children. A terminal root exit stops [crate::Server].
    /// See [Self::actor] for naming rules.
    #[cfg(feature = "tellus")]
    pub fn tellus<A>(
        &mut self,
        name: &'static str,
        capacity: usize,
        root: A,
    ) -> io::Result<actor::TellusRef<A::Message>>
    where
        A: crate::tellus::Actor + Send + 'static,
        A::State: Send + 'static,
        A::Message: Send + 'static,
    {
        let (address, owner) = actor::prepare_tellus(root, capacity)?;
        self.manage(name, address.monitor(), owner)?;
        Ok(address)
    }

    fn manage(
        &mut self,
        name: &'static str,
        monitor: Monitor,
        owner: ActorHandle,
    ) -> io::Result<()> {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
            || self.actors.contains_key(name)
        {
            return Err(invalid("invalid or duplicate actor name"));
        }
        let managed = Arc::new(Managed {
            name,
            monitor,
            owner: Mutex::new(owner),
        });
        self.actors.insert(name, managed.clone());
        self.lifecycle(managed);
        Ok(())
    }
}

impl World {
    /// Read a registered actor's status and counters without retaining its mailbox.
    pub fn actor(&self, name: &str) -> Option<&Monitor> {
        self.0
            .app
            .routes
            .actors
            .get(name)
            .map(|actor| &actor.monitor)
    }

    // Only started hooks participate in rollback. Retire the remaining
    // prepared mailboxes too, even if another World clone retains the table.
    pub(super) async fn close_pending_actors(&self) -> io::Result<()> {
        for actor in self.0.app.routes.actors.values() {
            if actor.monitor.status() == Status::Pending {
                actor.owner.lock().await.shutdown();
            }
            // An interrupted start is outside the completed lifecycle prefix.
            // Its guard already requested stop. Await the native child barrier.
            if actor.monitor.is_tellus() && actor.monitor.status() == Status::Draining {
                timeout(DEADLINE, actor.monitor.terminated()).await?;
            }
        }
        Ok(())
    }

    /// Started and all required actors running. This does not reserve capacity.
    pub fn is_ready(&self) -> bool {
        self.is_running() && !self.admissions_closed() && self.actors_ready()
    }

    pub(super) fn actors_ready(&self) -> bool {
        self.0
            .app
            .routes
            .actors
            .values()
            .all(|actor| actor.monitor.status() == Status::Running)
    }

    /// Resolve when the first required actor terminates, including an unexpected
    /// clean exit. With no actors this stays pending. [crate::Server] supervises
    /// this automatically. Custom runners should also stop their listeners.
    pub async fn actor_exit(&self) -> io::Error {
        let mut exits: FuturesUnordered<_> = self
            .0
            .app
            .routes
            .actors
            .iter()
            .map(|(name, actor)| async move { (name, actor.monitor.terminated().await) })
            .collect();
        match exits.next().await {
            Some((name, status)) => {
                io::Error::other(format!("required actor {name} exited with {status:?}"))
            }
            None => std::future::pending().await,
        }
    }

    pub(crate) fn append_actor_metrics(&self, output: &mut String) {
        for (name, actor) in &self.0.app.routes.actors {
            let stats = actor.monitor.stats();
            let common = [
                (
                    "ready",
                    u64::from(actor.monitor.status() == Status::Running),
                ),
                ("in_flight", u64::from(stats.in_flight)),
                ("completed_total", stats.completed),
                ("full_total", stats.full),
                ("ask_timeouts_total", stats.ask_timeouts),
                ("failures_total", stats.failures),
            ];
            let local = [
                ("queued", stats.queued as u64),
                ("discarded_total", stats.discarded),
                ("handler_timeouts_total", stats.handler_timeouts),
                ("restarts_total", stats.restarts),
            ];
            let extra = (!actor.monitor.is_tellus()).then_some(local);
            for (metric, value) in common.into_iter().chain(extra.into_iter().flatten()) {
                writeln!(
                    output,
                    "liltwire_actor_{metric}{{actor=\"{name}\"}} {value}"
                )
                .unwrap();
            }
        }
    }
}
