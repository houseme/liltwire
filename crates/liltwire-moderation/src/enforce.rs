use super::*;
use async_trait::async_trait;
use liltwire_adapters::{
    Identity,
    admission::{AdmissionController, AdmissionDecision, AdmissionReason, AdmissionStage},
    messaging::{SessionControl, SessionControlTransport},
    online::SessionLease,
    state::MutableAccountVersionStore,
};

/// A stale session ID never targets a replacement writer.
pub async fn kick(bus: &dyn SessionControlTransport, lease: &SessionLease) -> io::Result<()> {
    bus.send_control(
        &lease.gateway_id,
        SessionControl::Kick {
            session_id: lease.session_id,
        },
    )
    .await
}
impl ModerationService {
    /// Reject an account ban, scoped player ban or region freeze before admission.
    pub async fn check_identity(&self, id: Identity) -> io::Result<()> {
        id.validate()?;
        for (subject, kind) in [
            (Subject::Account(id.account_id), PenaltyKind::Ban),
            (
                Subject::Player(id.region_id, id.realm_id, id.user_id),
                PenaltyKind::Ban,
            ),
            (Subject::Region(id.region_id), PenaltyKind::RegionFreeze),
        ] {
            if self.is_restricted(&subject, kind).await? {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
        }
        Ok(())
    }
    /// Call with a host-verified pseudonymous device identifier before issuance.
    pub async fn check_device(&self, device: [u8; 32]) -> io::Result<()> {
        if self
            .is_restricted(&Subject::Device(device), PenaltyKind::DeviceLimit)
            .await?
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }
    /// Persist a fixed revocation floor first. Supply World::revoke_before as
    /// callback, repeated across all issuers, then notify each active gateway.
    pub async fn revoke(
        &self,
        account: u64,
        generation: u64,
        versions: &dyn MutableAccountVersionStore,
        world: impl FnOnce(u64, u64) -> io::Result<usize>,
        bus: &dyn SessionControlTransport,
        gateways: &[String],
    ) -> io::Result<()> {
        if generation == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let min_generation = versions.raise(account, generation).await?;
        world(account, min_generation)?;
        for gateway in gateways {
            bus.send_control(
                gateway,
                SessionControl::Revoke {
                    account_id: account,
                    min_generation,
                },
            )
            .await?;
        }
        Ok(())
    }
}
#[async_trait]
impl AdmissionController for ModerationService {
    async fn check(&self, stage: AdmissionStage) -> io::Result<AdmissionDecision> {
        let denied = match stage {
            AdmissionStage::Connect(ip) => {
                self.is_restricted(&Subject::Ip(ip), PenaltyKind::IpThrottle)
                    .await?
            }
            AdmissionStage::Authenticated(id) => match self.check_identity(id).await {
                Ok(()) => false,
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => true,
                Err(e) => return Err(e),
            },
        };
        Ok(if denied {
            AdmissionDecision::Deny {
                reason: AdmissionReason::Banned,
                retry_after: None,
                message: None,
            }
        } else {
            AdmissionDecision::Allow
        })
    }
}
