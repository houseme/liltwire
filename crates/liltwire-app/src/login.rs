//! Exchange external credentials for a one-use [World] login ticket.
//!
//! Call [World::provider_login] from the trusted HTTPS host. Bound request sizes
//! and login rates before decoding credentials. Keep raw tokens, provider errors
//! and ticket bytes out of logs. Return only a generic failure to the client.
//! Deliver the ticket over a protected channel and use [crate::Client::login]
//! against the issuing World. Reconnects use [crate::Client::resume] instead.

use crate::{
    World,
    gateway::identity::{Identity, LoginTicket},
    providers::{
        ProviderError, ProviderResult,
        identity::{IdentityService, Principal},
    },
};
use serde::Serialize;
use std::io::ErrorKind;

/// Character and input progress authorized by the host for a particular room.
///
/// Resolve these fields from trusted state. The account and its revocation
/// generation come directly from the authenticated [Principal].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GameAdmission {
    /// Character belonging to this account in the selected realm.
    pub user_id: u64,
    /// Authorized region served by the World.
    pub region_id: u32,
    /// Authorized realm within the region.
    pub realm_id: u32,
    /// Highest input applied by the room, or zero for a new character.
    pub last_sequence: u64,
}

impl World {
    /// Resolve an existing account once and authorize its first ticket.
    ///
    /// The host can bind the returned principal to its own HTTP session.
    /// Registration and linking require explicit calls to [IdentityService].
    ///
    /// # Errors
    ///
    /// Requires a [Self::ticketed] World. Propagates provider and
    /// [Self::issue_for_principal] errors. A one-time
    /// credential may be spent even if authorization or ticket issuance fails.
    pub async fn provider_login(
        &self,
        service: &IdentityService,
        provider: &str,
        credential: impl Serialize,
        authorize: impl AsyncFnOnce(Principal, u64) -> ProviderResult<GameAdmission>,
    ) -> ProviderResult<(Principal, LoginTicket)> {
        // A code exchange or phone challenge may be irreversible.
        if self.ticket_room().is_none() {
            return Err(ProviderError::Unsupported);
        }
        let principal = service.login(provider, credential).await?;
        let ticket = self.issue_for_principal(principal, authorize).await?;
        Ok((principal, ticket))
    }

    /// Issue a fresh login ticket for an authenticated HTTP session.
    ///
    /// Supply a principal from a verified session, never a client-supplied
    /// account ID. The policy receives the account and the target room ID.
    /// It must check the current account generation, character ownership,
    /// region, realm and room membership on every call. On account revocation,
    /// raise the floor with [Self::revoke_before] in every issuing World.
    ///
    /// # Errors
    ///
    /// Rejects invalid principals, policy denials and ticket scope mismatches.
    /// Capacity and internal issuer failures return [ProviderError::Unavailable].
    pub async fn issue_for_principal(
        &self,
        principal: Principal,
        authorize: impl AsyncFnOnce(Principal, u64) -> ProviderResult<GameAdmission>,
    ) -> ProviderResult<LoginTicket> {
        principal
            .validate()
            .map_err(|_| ProviderError::InvalidCredentials)?;
        let room = self.ticket_room().ok_or(ProviderError::Unsupported)?;
        let admission = authorize(principal, room).await?;
        let identity = Identity {
            account_id: principal.account_id as u64,
            generation: principal.generation,
            user_id: admission.user_id,
            region_id: admission.region_id,
            realm_id: admission.realm_id,
        };
        self.issue_checked(identity, admission.last_sequence)
            .await
            .map_err(|error| match error.kind() {
                ErrorKind::PermissionDenied => ProviderError::InvalidCredentials,
                _ => ProviderError::Unavailable,
            })
    }
}
