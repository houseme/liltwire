//! Write the recovery intent before advancing an account floor. Notifications
//! are idempotent hints. A shared generation check remains mandatory.
use super::{AccountFloors, DEADLINE, SessionControlTransport, revoke_account_report};
use crate::{
    World,
    adapters::{state::MutableAccountVersionStore, valid_name},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
    ops::Bound::{Excluded, Unbounded},
};
use tokio::time::timeout;

const KEY: &str = "auth:revocations:v1";
const MAX_PENDING: usize = 512;
const MAX_TARGETS: usize = 64;

#[derive(Default, Serialize, Deserialize)]
struct Queue {
    serial: u64,
    entries: BTreeMap<u64, Intent>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Intent {
    serial: u64,
    minimum: u64,
    gateways: BTreeSet<String>,
}

/// Outcome of a single attempt. A concurrent request can supersede this
/// attempt. Check the durable pending list before declaring the queue empty.
#[derive(Debug)]
#[must_use = "inspect the failures and retry outstanding notifications"]
pub struct RevocationAttempt {
    /// Authoritative floor confirmed before any notification was sent.
    pub floor: u64,
    /// Failed indexes in the supplied local World slice.
    pub world_failures: Vec<(usize, ErrorKind)>,
    /// Failed gateway names, including any outstanding earlier destinations.
    pub gateway_failures: Vec<(String, ErrorKind)>,
}

impl AccountFloors {
    /// Supervise durable notification retries until shutdown. Supply all
    /// current local issuers. Confirmed destinations drop out of the journal.
    /// Queue acceptance does not attest actual session closure. The observer
    /// must be nonblocking and keep failed account IDs private.
    ///
    /// # Errors
    /// Rejects invalid timing or paging. Store and per-target failures are
    /// reported and retried without lowering the shared generation.
    pub async fn run_revocation_retries(
        &self,
        worlds: &[World],
        bus: &dyn SessionControlTransport,
        policy: crate::maintenance::SweepPolicy,
        stop: crate::maintenance::CancellationToken,
        report: impl FnMut(crate::maintenance::SweepReport) + Send,
    ) -> io::Result<()> {
        policy
            .run(
                &stop,
                |after, limit| self.pending_revocations(after, limit),
                |account| async move {
                    if let Some(attempt) = self.retry_revocation(account, worlds, bus).await?
                        && let Some(kind) = attempt
                            .world_failures
                            .first()
                            .map(|x| x.1)
                            .or_else(|| attempt.gateway_failures.first().map(|x| x.1))
                    {
                        return Err(kind.into());
                    }
                    Ok(crate::maintenance::Outcome::Complete)
                },
                report,
            )
            .await
    }

    /// Record a revocation, raise the shared floor and notify current issuers
    /// and gateway queues. A new request merges unresolved targets and never
    /// reduces the minimum. Use one protected non-evicting store for the group.
    ///
    /// # Errors
    /// Supply up to 64 distinct trusted gateway names. On queue failure
    /// (including 512 pending accounts or over 64 merged destinations), still
    /// attempt the floor write and return an error. Check the shared floor
    /// and resubmit all targets. A recorded intent survives cancellation.
    pub async fn revoke_and_notify(
        &self,
        account: u64,
        minimum: u64,
        worlds: &[World],
        bus: &dyn SessionControlTransport,
        gateways: &[&str],
    ) -> io::Result<RevocationAttempt> {
        if account == 0
            || minimum == 0
            || gateways.len() > MAX_TARGETS
            || gateways.iter().any(|name| !valid_name(name))
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let targets: BTreeSet<_> = gateways.iter().map(|name| (*name).to_owned()).collect();
        if targets.len() != gateways.len() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let queued = timeout(
            DEADLINE,
            self.0.update(KEY, |queue: &mut Queue| {
                if queue.entries.len() >= MAX_PENDING && !queue.entries.contains_key(&account) {
                    return Err(ErrorKind::StorageFull.into());
                }
                queue.serial = queue.serial.checked_add(1).ok_or(ErrorKind::StorageFull)?;
                let mut intent = Intent {
                    serial: queue.serial,
                    minimum,
                    gateways: targets.clone(),
                };
                if let Some(previous) = queue.entries.get(&account) {
                    intent.minimum = intent.minimum.max(previous.minimum);
                    intent.gateways.extend(previous.gateways.iter().cloned());
                    if intent.gateways.len() > MAX_TARGETS {
                        return Err(ErrorKind::StorageFull.into());
                    }
                }
                queue.entries.insert(account, intent.clone());
                Ok(intent)
            }),
        )
        .await
        .map_err(io::Error::from)
        .and_then(|result| result);
        let intent = match queued {
            Ok(intent) => intent,
            Err(error) => {
                // A full notification queue must not prevent revocation.
                timeout(DEADLINE, self.raise(account, minimum)).await??;
                return Err(error);
            }
        };
        self.deliver_revocation(account, intent, worlds, bus).await
    }

    /// List up to 64 pending account IDs in ascending order. Start every sweep
    /// at zero. An entry can be waiting for its first floor write.
    ///
    /// # Errors
    /// Rejects invalid page sizes and unreadable queues.
    pub async fn pending_revocations(&self, after: u64, limit: usize) -> io::Result<Vec<u64>> {
        if !(1..=64).contains(&limit) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let queue: Queue = timeout(DEADLINE, self.0.read(KEY)).await??;
        Ok(queue
            .entries
            .range((Excluded(after), Unbounded))
            .take(limit)
            .map(|(&account, _)| account)
            .collect())
    }

    /// Retry unresolved gateway names and reapply the floor to all local
    /// Worlds supplied by the host. Returns None if another worker finished.
    ///
    /// # Errors
    /// Check the durable state after an error. A retry can duplicate a queued
    /// notice when the previous acknowledgement was lost.
    pub async fn retry_revocation(
        &self,
        account: u64,
        worlds: &[World],
        bus: &dyn SessionControlTransport,
    ) -> io::Result<Option<RevocationAttempt>> {
        if account == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut queue: Queue = timeout(DEADLINE, self.0.read(KEY)).await??;
        let Some(intent) = queue.entries.remove(&account) else {
            return Ok(None);
        };
        self.deliver_revocation(account, intent, worlds, bus)
            .await
            .map(Some)
    }

    async fn deliver_revocation(
        &self,
        account: u64,
        intent: Intent,
        worlds: &[World],
        bus: &dyn SessionControlTransport,
    ) -> io::Result<RevocationAttempt> {
        let names: Vec<_> = intent.gateways.iter().map(String::as_str).collect();
        let report =
            revoke_account_report(self, account, intent.minimum, worlds, bus, &names).await?;
        let failures: Vec<_> = report
            .gateway_failures
            .into_iter()
            .map(|(index, kind)| (names[index].to_owned(), kind))
            .collect();
        timeout(
            DEADLINE,
            self.0.update(KEY, |queue: &mut Queue| {
                let Some(current) = queue.entries.get_mut(&account) else {
                    return Ok(());
                };
                // Never acknowledge a new request, even if the same account was
                // drained and re-enqueued with exactly the same minimum and names.
                if current.serial == intent.serial {
                    current
                        .gateways
                        .retain(|name| failures.iter().any(|(failed, _)| failed == name));
                    if current.gateways.is_empty() && report.world_failures.is_empty() {
                        queue.entries.remove(&account);
                    }
                }
                Ok(())
            }),
        )
        .await??;
        Ok(RevocationAttempt {
            floor: report.floor,
            world_failures: report.world_failures,
            gateway_failures: failures,
        })
    }
}
