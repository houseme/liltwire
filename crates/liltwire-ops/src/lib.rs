//! Authenticated, loopback-only operator commands with durable intent and outcome.
mod actions;
mod audit;
mod http;
pub use actions::{Action, Domains, HostActions, OpsService};
pub use audit::{AuditRecord, AuditSink, Outcome};
pub use http::serve;
use liltwire_profile::Store;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

/// Role assigned by the trusted operator verifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Permission {
    /// Deny every action.
    None,
    /// Inspect and send approved mail.
    Support,
    /// Support actions plus level changes and grants.
    Operations,
    /// All operations including sanctions and room control.
    Admin,
}

/// Trusted operator and current role.
#[derive(Clone, Copy)]
pub struct OperatorIdentity {
    /// Nonzero staff identifier.
    pub id: u64,
    /// Authorization checked before preview and execution.
    pub permission: Permission,
}

/// Typed request used for both previews and writes.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    /// Globally unique positive ID retained across retries.
    pub request_id: u64,
    /// Requested operation and parameters.
    pub action: Action,
    /// Preview the target count without applying effects.
    #[serde(default)]
    pub dry_run: bool,
    /// Preview token for a dangerous operation.
    pub confirmation: Option<Confirmation>,
}
/// Short-lived proof bound to the operator, request ID and action.
#[derive(Serialize, Deserialize)]
pub struct Confirmation {
    expires: u64,
    mac: [u8; 32],
}
/// Result returned to the authorized caller.
#[derive(Serialize, Deserialize)]
pub enum Reply {
    /// No side effect was requested.
    Preview {
        /// Estimated number of affected targets.
        targets: u32,
        /// Proof required for confirmation.
        token: Confirmation,
    },
    /// Recorded outcome including replayed writes.
    Applied(Outcome),
    /// Read-only character view.
    Profile {
        /// Version for a subsequent conditional update.
        revision: u64,
        /// Configured level when present.
        level: Option<i64>,
    },
}
/// Authorization, preview and audit boundary for GM actions.
pub struct ControlPlane {
    /// Persistent audit reader for reconciliation.
    pub audit: AuditSink,
    service: Arc<dyn OpsService>,
    key: [u8; 32],
}
fn timestamp() -> io::Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_secs())
}
impl ControlPlane {
    /// Use a dedicated random confirmation key supplied by a trusted host.
    pub fn new(store: Store, service: Arc<dyn OpsService>, key: [u8; 32]) -> Self {
        Self {
            audit: AuditSink(store),
            service,
            key,
        }
    }
    /// Identity must come from the operator authenticator, never command fields.
    ///
    /// Preview first, then submit the unchanged action and request ID with
    /// its confirmation within 60 seconds. On an ambiguous result, check
    /// the audit record and refresh an expired preview before retrying.
    pub async fn execute(&self, operator: OperatorIdentity, command: Command) -> io::Result<Reply> {
        let Command {
            request_id,
            action,
            dry_run,
            confirmation,
        } = command;
        if operator.id == 0 || !action.allowed(operator.permission) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if request_id == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let targets = action.targets()?;
        let bytes =
            postcard::to_allocvec(&(operator.id, request_id, &action)).map_err(io::Error::other)?;
        let digest = *blake3::hash(&bytes).as_bytes();
        let sign = |expires: u64| {
            let mut h = blake3::Hasher::new_keyed(&self.key);
            h.update(&digest).update(&expires.to_le_bytes()).finalize()
        };
        let now = timestamp()?;
        if dry_run {
            let expires = now + 60;
            return Ok(Reply::Preview {
                targets,
                token: Confirmation {
                    expires,
                    mac: *sign(expires).as_bytes(),
                },
            });
        }
        if let Action::Inspect { player } = action {
            let (revision, level) = self.service.inspect(player).await?;
            return Ok(Reply::Profile { revision, level });
        }
        if action.dangerous()
            && !confirmation
                .is_some_and(|c| c.expires > now && sign(c.expires) == blake3::Hash::from(c.mac))
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let record = self
            .audit
            .begin(operator.id, request_id, &action, digest, now)
            .await?;
        if let Some(result) = self.audit.outcome(request_id).await? {
            return Ok(Reply::Applied(result));
        }
        // A timeout can land after the effect. Preserve intent and use the same
        // effect key on retries, including simultaneous callers on other nodes.
        let outcome = match self.service.apply(&record, &action).await {
            Ok(outcome) => outcome,
            Err(error) => {
                self.audit
                    .failure(request_id, timestamp()?, error.kind())
                    .await?;
                return Err(error);
            }
        };
        self.audit.finish(request_id, outcome, timestamp()?).await?;
        Ok(Reply::Applied(outcome))
    }
}
