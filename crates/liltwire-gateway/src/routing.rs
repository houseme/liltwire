//! Scoped admission for one trusted service pool.
//!
//! The host authenticates the player, authorizes a [RouteKey] and optionally
//! resolves a [Placement] before passing the frontend to the gateway. The
//! gateway selects one upstream for the connection. It does not inspect each
//! command, transmit these keys, or enforce World membership. The World still
//! checks the authorized scope, allowed commands and current ownership epoch.
//!
//! Only an absent route can use route zero in the same region and realm.
//! An explicit empty target set pauses that route. Exhaustion, an unhealthy
//! target or a rejected placement never redirect traffic to a different group.
//!
//! ```
//! use liltwire_gateway::{Config, Gateway, GatewayLimits, discovery::Discovery};
//! use liltwire_gateway::routing::{RouteKey, WorldRoutes};
//!
//! fn build(config: Config, health: Discovery) -> std::io::Result<Gateway> {
//!     let default = RouteKey { region_id: 1, realm_id: 7, route: 0 };
//!     let chat = RouteKey { route: 100, ..default };
//!     let groups = WorldRoutes::from([
//!         (default, ["world".into()].into()),
//!         (chat, ["chat-a".into(), "chat-b".into()].into()),
//!     ]);
//!     Gateway::with_routes(config, GatewayLimits::default(), health, groups)
//! }
//! ```

use crate::{
    Config, Entry, Gateway, GatewayLimits, Placement, discovery::Discovery, invalid, session::Front,
};
use bytes::Bytes;
use liltwire::TcpSession;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};
use tokio::sync::mpsc;

/// A service group selected by the trusted host at connection admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RouteKey {
    /// Nonzero infrastructure region.
    pub region_id: u32,
    /// Nonzero game realm within the region.
    pub realm_id: u32,
    /// Application route, or zero for the default group in this realm.
    pub route: u16,
}

/// Backend names authorized for each key, independent of discovery health.
/// All names must exist in the same [Config] revision.
pub type WorldRoutes = BTreeMap<RouteKey, BTreeSet<String>>;

fn validate(config: &Config, routes: &WorldRoutes) -> io::Result<()> {
    for (key, names) in routes {
        if key.region_id == 0
            || key.realm_id == 0
            || names.iter().any(|name| !config.backends.contains_key(name))
        {
            return Err(invalid("zero region or realm, or unknown route backend"));
        }
    }
    Ok(())
}

pub(super) fn targets(
    routes: Option<&WorldRoutes>,
    key: Option<RouteKey>,
) -> io::Result<Option<&BTreeSet<String>>> {
    match (routes, key) {
        (None, None) => Ok(None),
        (Some(routes), Some(key)) => routes
            .get(&key)
            .or_else(|| routes.get(&RouteKey { route: 0, ..key }))
            .map(Some)
            .ok_or_else(|| io::ErrorKind::NotFound.into()),
        _ => Err(invalid(
            "route key and scoped gateway must be used together",
        )),
    }
}

impl Entry {
    pub(super) fn check_move(&self, routes: Option<&WorldRoutes>, target: &str) -> io::Result<()> {
        if self.pinned || targets(routes, self.route)?.is_some_and(|names| !names.contains(target))
        {
            return Err(invalid("cannot move a pinned owner or leave its route"));
        }
        Ok(())
    }
}

impl Gateway {
    /// Check a verified scope before reserving a ticket or replacing a directory
    /// lease. This does not consume capacity, advance rotation or start a probe.
    /// The subsequent admission checks the live configuration again.
    ///
    /// # Errors
    ///
    /// Returns NotFound for an absent group, WouldBlock for an unavailable
    /// group or full gateway, and InvalidInput on an unscoped gateway.
    pub fn check_route(&self, key: RouteKey) -> io::Result<()> {
        self.check_admission(Some(key))
    }

    /// Check a static target, discovery pool or authorized route without
    /// reserving a slot. Pass a key exactly when the gateway is scoped.
    /// A successful check is advisory until the backend actually attaches.
    pub fn check_admission(&self, route: Option<RouteKey>) -> io::Result<()> {
        let state = self.lock();
        if state.admissions_closed || state.sessions.len() >= self.0.limits.max_sessions {
            return Err(crate::busy("gateway cannot accept a session"));
        }
        let target = state.select_backend(route, None, state.anonymous_variant()?)?;
        if state.pool.is_none() && state.available_slots(target, tokio::time::Instant::now()) == 0 {
            return Err(crate::busy("static backend unavailable"));
        }
        Ok(())
    }

    /// Build a discovery gateway requiring a trusted route key on every admission.
    /// Unscoped entry points reject sessions on this gateway.
    ///
    /// # Errors
    ///
    /// Rejects zero region or realm IDs, unknown backend names, invalid pool
    /// settings and invalid discovery policies. Empty target sets are valid.
    pub fn with_routes(
        config: Config,
        limits: GatewayLimits,
        discovery: Discovery,
        routes: WorldRoutes,
    ) -> io::Result<Self> {
        validate(&config, &routes)?;
        let gateway = Self::with_discovery(config, limits, discovery)?;
        gateway.lock().routes = Some(routes);
        Ok(gateway)
    }

    /// Replace all scoped routes and discovery health at one newer config revision.
    /// Existing links stay bound. Handoffs recheck the route before committing.
    ///
    /// # Errors
    ///
    /// Returns an error without publishing any changes if the gateway is
    /// unscoped, the revision is stale, an existing backend changes identity
    /// or the new table fails validation.
    pub fn reload_routes(
        &self,
        config: Config,
        discovery: Discovery,
        routes: WorldRoutes,
    ) -> io::Result<()> {
        validate(&config, &routes)?;
        discovery.validate(&config)?;
        self.install(config, Some(discovery), Some(routes), None)
    }

    /// Relay an admitted stream through a scoped gateway. For stateful rooms
    /// supply a directory-resolved owner at the current gateway revision.
    /// Pinned scoped sessions cannot be moved by individual session handoff.
    ///
    /// # Errors
    ///
    /// A missing group and missing realm default return [io::ErrorKind::NotFound].
    /// An empty group or exhausted capacity returns [io::ErrorKind::WouldBlock].
    /// A stale owner revision, an owner outside the group or an unscoped gateway
    /// returns [io::ErrorKind::InvalidInput]. Relay and attachment errors propagate.
    pub async fn serve_session_for(
        &self,
        front: TcpSession,
        key: RouteKey,
        owner: Option<Placement<'_>>,
    ) -> io::Result<()> {
        self.serve_front(Front::Stream(Box::new(front)), Some(key), owner)
            .await
    }

    /// Message-transport equivalent of [Gateway::serve_session_for].
    ///
    /// # Errors
    ///
    /// Applies the same admission checks as [Gateway::serve_session_for].
    /// A closed or full outbound channel ends this relay.
    pub async fn serve_messages_for(
        &self,
        incoming: mpsc::Receiver<Bytes>,
        outgoing: mpsc::Sender<Bytes>,
        key: RouteKey,
        owner: Option<Placement<'_>>,
    ) -> io::Result<()> {
        self.serve_front(
            Front::Messages {
                incoming,
                outgoing,
                attached: None,
            },
            Some(key),
            owner,
        )
        .await
    }
}
