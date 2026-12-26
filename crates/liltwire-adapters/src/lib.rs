//! Infrastructure contracts for Liltwire. Compose one implementation per capability.
//! The default build runs without external services. See the crate README for
//! lease, delivery, failure and shutdown semantics.
//!
//! # Examples
//!
//! Use a fresh session ID for every authenticated connection. The caller
//! supplies verified claims and owns the reconnect and heartbeat policy.
//!
//! ```
//! use liltwire_adapters::{
//!     Identity, SessionId,
//!     online::{MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory},
//! };
//! use std::{io, time::Duration};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> io::Result<()> {
//! let directory = MemoryOnlineDirectory::new();
//! let claims = Identity {
//!     region_id: 1, realm_id: 12, user_id: 7, account_id: 18, generation: 1,
//! };
//! let result = directory.acquire(
//!     SessionId::new_v4(), "gateway-a", claims,
//!     Duration::from_secs(30), OnlineAdmissionPolicy::default(),
//! ).await?;
//! let OnlineAdmission::Accepted { lease, .. } = result else {
//!     return Err(io::Error::other("admission denied"));
//! };
//! assert!(directory.track_group(&lease, "party-8").await?);
//! assert_eq!(directory.group_sessions(1, 12, "party-8").await?.len(), 1);
//! assert!(directory.unregister(&lease).await?);
//! # Ok(())
//! # }
//! ```

pub mod admission;
pub mod discovery;
#[cfg(feature = "kubernetes")]
pub mod kubernetes;
pub mod messaging;
pub mod online;
pub mod outbox;
#[cfg(feature = "redis")]
pub mod redis;
pub mod state;

pub use liltwire_gateway::identity::Identity;

/// Unique for a single live connection, including across gateway restarts.
pub type SessionId = uuid::Uuid;

/// Check an adapter name, including a gateway control-queue destination.
pub fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}
