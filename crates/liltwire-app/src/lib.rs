//! Application layer for authoritative games. A [World] owns the typed command
//! table for one authentication scope. The host owns room assignment and persistence.
//! The same handlers run in the in-memory test client, monolith and split server.
//!
//! # A typed command without a listener
//!
//! This test verifier accepts one local fixture. A deployed game must verify
//! credentials and membership and recover the last applied input from trusted state.
//!
//! ```
//! use liltwire_app::prelude::*;
//! use std::{io, time::Duration};
//!
//! struct WhoAmI;
//! impl Route for WhoAmI {
//!     const ID: u16 = 10;
//!     const NAME: &'static str = "profile.identity";
//!     type Request = ();
//!     type Response = (u64, u64);
//! }
//!
//! struct Profile;
//! impl Module for Profile {
//!     fn register(self, routes: &mut Routes) -> io::Result<()> {
//!         routes.register::<WhoAmI, _, _>(|ctx, ()| async move {
//!             Ok((ctx.player, ctx.room))
//!         })
//!     }
//! }
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> io::Result<()> {
//!     let world = World::builder(7, |credential| {
//!         if credential != b"fixture" {
//!             return Err(io::ErrorKind::PermissionDenied.into());
//!         }
//!         Ok(VerifiedPlayer { player: 42, last_sequence: 5 })
//!     })
//!     .mount(Profile)?
//!     .build(16, Duration::from_secs(30))?;
//!     let mut client = world.local_client(b"fixture").await?;
//!     assert_eq!(client.call::<WhoAmI>(()).await?, (42, 7));
//!     assert_eq!(client.sequence(), 6);
//!     client.logout().await
//! }
//! ```

mod authority;
#[cfg(feature = "profile")]
pub mod business;
#[cfg(feature = "adapters")]
pub mod capacity;
#[cfg(feature = "commerce")]
pub mod commerce;
#[cfg(all(feature = "ops", feature = "eventbus"))]
pub mod repair;
#[cfg(feature = "social")]
pub mod social;
pub use authority::Authority;
#[cfg(feature = "analytics")]
pub use liltwire_analytics as analytics;
#[cfg(feature = "api")]
pub use liltwire_api as api;
#[cfg(feature = "economy")]
pub use liltwire_economy as economy;
#[cfg(feature = "eventbus")]
pub use liltwire_eventbus as eventbus;
#[cfg(feature = "flags")]
pub use liltwire_flags as flags;
#[cfg(feature = "leaderboard")]
pub use liltwire_leaderboard as leaderboard;
#[cfg(feature = "mailbox")]
pub use liltwire_mailbox as mailbox;
#[cfg(feature = "matchmaking")]
pub use liltwire_matchmaking as matchmaking;
#[cfg(feature = "moderation")]
pub use liltwire_moderation as moderation;
#[cfg(feature = "ops")]
pub use liltwire_ops as ops;
#[cfg(feature = "profile")]
pub use liltwire_profile as profile;
#[cfg(feature = "progression")]
pub use liltwire_progression as progression;
#[cfg(feature = "scheduler")]
pub use liltwire_scheduler as scheduler;
#[cfg(feature = "trust")]
pub use liltwire_trust as trust;
mod client;
pub mod config;
#[cfg(feature = "adapters")]
pub mod infrastructure;
#[cfg(all(feature = "adapters", feature = "profile"))]
pub mod maintenance;
#[cfg(all(
    feature = "adapters",
    any(
        feature = "postgres",
        feature = "mysql",
        feature = "redis",
        feature = "fjall"
    )
))]
pub mod rollout;
pub use config::ConfigCenter;
#[cfg(feature = "adapters")]
pub use liltwire_adapters as adapters;
pub use liltwire_providers as providers;
#[cfg(feature = "identity")]
pub mod login;
pub use liltwire_tables as tables;
mod middleware;
pub use middleware::{Lifecycle, Middleware, Next, PlayerInfo};
mod server;
mod world;

pub use client::{Client, Push, Resume, RoomFull};
pub use liltwire as network;
pub use liltwire_actor as actor;
#[cfg(feature = "tellus")]
pub use liltwire_actor::tellus;
pub use liltwire_cluster as cluster;
pub use liltwire_game as game;
pub use liltwire_gateway as gateway;
pub use liltwire_observability as observability;
#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "redis",
    feature = "fjall"
))]
pub mod recovery;
#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "redis",
    feature = "fjall"
))]
pub use liltwire_storage as storage;
pub use server::{AppConfig, Server};
pub use world::{
    Context, Event, Module, Route, Routes, SessionEvent, SessionPhase, World, WorldBuilder,
    WorldStats,
};

/// Types needed to implement a game module.
pub mod prelude {
    pub use crate::game::{Game, Room, RoomConfig};
    pub use crate::gateway::identity::{
        DuplicateLogin, Identity, LoginTicket, TicketPolicy, VerifiedPlayer,
    };
    pub use crate::{
        AppConfig, Authority, Client, ConfigCenter, Context, Event, Failure, Lifecycle, Middleware,
        Module, Next, PlayerInfo, Route, Routes, Server, World,
    };
}

pub use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use std::{io, time::Duration};

const MAX_BODY: usize = 32 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);
const REPLY: u8 = 0x82;
const LOGOUT: u8 = 3;
const PUSH: u8 = 0x84;

/// Stable application errors. Internal diagnostics do not cross the wire.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Failure {
    /// The request or encoded payload failed validation.
    Invalid = 1,
    /// No handler is registered for the requested route ID.
    UnknownRoute = 2,
    /// The caller lacks permission for this operation.
    Denied = 3,
    /// A bounded queue or required resource is temporarily unavailable.
    Busy = 4,
    /// The dispatch deadline elapsed. Reconcile possible side effects before retrying.
    Timeout = 5,
    /// The handler or service could not produce a valid response.
    Internal = 6,
    /// A newer generation, input sequence or ownership assignment superseded this one.
    Stale = 7,
}

impl Failure {
    fn from_byte(code: u8) -> io::Result<Self> {
        Ok(match code {
            1 => Self::Invalid,
            2 => Self::UnknownRoute,
            3 => Self::Denied,
            4 => Self::Busy,
            5 => Self::Timeout,
            6 => Self::Internal,
            7 => Self::Stale,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        })
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Failure {}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn encode<T: Serialize>(value: &T) -> Result<Bytes, Failure> {
    // The budget covers the entire Postcard representation, including length
    // prefixes. Check the size before allocating any payload storage.
    let len = postcard::experimental::serialized_size(value).map_err(|_| Failure::Invalid)?;
    if len > MAX_BODY {
        return Err(Failure::Invalid);
    }
    let mut buffer = vec![0; len];
    let encoded = postcard::to_slice(value, &mut buffer).map_err(|_| Failure::Invalid)?;
    let used = encoded.len();
    buffer.truncate(used);
    Ok(Bytes::from(buffer))
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Failure> {
    if body.len() > MAX_BODY {
        return Err(Failure::Invalid);
    }
    let (value, tail) = postcard::take_from_bytes(body).map_err(|_| Failure::Invalid)?;
    // A route must consume the entire frame. Otherwise an old decoder might
    // silently accept a request encoded for a different schema.
    if !tail.is_empty() {
        return Err(Failure::Invalid);
    }
    Ok(value)
}
