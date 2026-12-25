//! Shared account rollout for a fixed gateway topology. Publish complete
//! policies from an authorized controller. Read-only followers use watch.
//! Acknowledging followers additionally need their own receipt key.
//! Use a dedicated non-evicting namespace with atomic compare-and-swap.
//! Approved publications bind their history to the head through immutable records.

use crate::{
    Server,
    gateway::{
        Config, Gateway,
        rollout::{Rollout, SplitBy},
    },
    invalid,
    storage::Database,
};
use std::{
    io::{self, ErrorKind},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout_at};

const MAX_BYTES: usize = 1024 * 1024;
const FORMAT: &[u8; 4] = b"LWR1";

const AUDITED: &[u8; 4] = b"LWR2";

/// Read-only attribution. Historical metadata cannot authorize a publication.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ApprovalRecord {
    requester: u64,
    reviewer: u64,
    ticket: u64,
    at: u64,
}

/// Two distinct, independently authenticated operators and their change ticket.
#[derive(Clone, Copy)]
pub struct Approval(ApprovalRecord);

impl Approval {
    /// Host authentication must bind both decisions to this exact deployment,
    /// expected revision, policy and ticket. Never accept roles from a request body.
    #[cfg(feature = "ops")]
    pub fn new(
        requester: crate::ops::OperatorIdentity,
        reviewer: crate::ops::OperatorIdentity,
        ticket: u64,
        at: u64,
    ) -> io::Result<Self> {
        use crate::ops::Permission;
        if !matches!(
            requester.permission,
            Permission::Operations | Permission::Admin
        ) || reviewer.permission != Permission::Admin
            || requester.id == reviewer.id
            || [requester.id, reviewer.id, ticket, at].contains(&0)
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(Self(ApprovalRecord {
            requester: requester.id,
            reviewer: reviewer.id,
            ticket,
            at,
        }))
    }
}

impl ApprovalRecord {
    /// Requesting operator.
    pub fn requester(self) -> u64 {
        self.requester
    }
    /// Approving administrator.
    pub fn reviewer(self) -> u64 {
        self.reviewer
    }
    /// External change request ID.
    pub fn ticket(self) -> u64 {
        self.ticket
    }
    /// Approval time in Unix seconds.
    pub fn timestamp(self) -> u64 {
        self.at
    }
}

/// Immutable revision with the policy and its approval metadata.
pub struct RolloutChange {
    /// Published revision.
    pub revision: u64,
    /// Complete policy including explicit cohorts.
    pub policy: Rollout,
    /// Absent only for legacy publications.
    pub approval: Option<ApprovalRecord>,
    previous: Option<[u8; 32]>,
}

/// Trusted counters covering exactly one revision and sampling window.
#[derive(Clone, Copy, Debug)]
pub struct FailureWindow {
    /// The observed rollout revision.
    pub revision: u64,
    /// Total requests.
    pub requests: u64,
    /// Failed requests.
    pub failures: u64,
    /// Minimum samples before deciding.
    pub minimum: u64,
    /// Inclusive failure threshold in basis points.
    pub threshold_bps: u16,
}

/// One durable rollout head. Clones share the database pool. The integrity
/// check binds the record to its key, service, base revision and backend
/// definitions. Storage permissions are still required for authenticity.
#[derive(Clone)]
pub struct RolloutStore {
    db: Database,
    key: String,
    base: Arc<Config>,
    binding: blake3::Hash,
}

impl RolloutStore {
    /// Use the same initial gateway configuration on all replicas. Choose a
    /// new key and a higher base revision when changing the topology.
    pub fn new(db: Database, key: impl Into<String>, base: Config) -> io::Result<Self> {
        base.validate()?;
        let key = key.into();
        if !(1..=128).contains(&key.len()) {
            return Err(invalid("invalid rollout key"));
        }
        let bytes = postcard::to_allocvec(&(&key, &base)).map_err(io::Error::other)?;
        Ok(Self {
            db,
            key,
            base: Arc::new(base),
            binding: blake3::hash(&bytes),
        })
    }

    fn validate(&self, policy: &Rollout) -> io::Result<()> {
        if policy.by != SplitBy::Account {
            return Err(invalid("expected account rollout"));
        }
        policy.validate(&self.base, true)
    }

    fn checksum(&self, bytes: &[u8]) -> blake3::Hash {
        blake3::Hasher::new()
            .update(self.binding.as_bytes())
            .update(bytes)
            .finalize()
    }

    fn decode(&self, bytes: &[u8]) -> io::Result<RolloutChange> {
        let corrupt = || {
            io::Error::new(
                ErrorKind::InvalidData,
                "invalid or mismatched rollout snapshot",
            )
        };
        if !(FORMAT.len() + blake3::OUT_LEN..=MAX_BYTES).contains(&bytes.len())
            || !(bytes.starts_with(FORMAT) || bytes.starts_with(AUDITED))
        {
            return Err(corrupt());
        }
        let (body, digest) = bytes.split_at(bytes.len() - blake3::OUT_LEN);
        if digest != self.checksum(body).as_bytes() {
            return Err(corrupt());
        }
        let ((revision, policy), tail) =
            postcard::take_from_bytes::<(u64, Rollout)>(&body[FORMAT.len()..])
                .map_err(|_| corrupt())?;
        let (approval, previous, tail) = if bytes.starts_with(AUDITED) {
            let ((requester, reviewer, ticket, at, previous), tail) =
                postcard::take_from_bytes::<(u64, u64, u64, u64, Option<[u8; 32]>)>(tail)
                    .map_err(|_| corrupt())?;
            if [requester, reviewer, ticket, at].contains(&0)
                || requester == reviewer
                || previous.is_some() != (revision > self.base.revision)
            {
                return Err(corrupt());
            }
            (
                Some(ApprovalRecord {
                    requester,
                    reviewer,
                    ticket,
                    at,
                }),
                previous,
                tail,
            )
        } else {
            (None, None, tail)
        };
        if revision < self.base.revision || !tail.is_empty() {
            return Err(corrupt());
        }
        self.validate(&policy).map_err(|_| corrupt())?;
        Ok(RolloutChange {
            revision,
            policy,
            approval,
            previous,
        })
    }

    /// Read one validated head. An absent or damaged record is an error.
    pub async fn load(&self) -> io::Result<(u64, Rollout)> {
        let bytes = self.db.get(&self.key).await?.ok_or(ErrorKind::NotFound)?;
        let change = self.decode(&bytes)?;
        Ok((change.revision, change.policy))
    }

    /// Create at the base revision with `None`, otherwise advance exactly one
    /// revision from `expected`. A byte-identical retry of the current head
    /// succeeds without another write. After a timeout, reconcile by reading
    /// the head. A rollback publishes previous values at a higher revision.
    pub async fn publish(&self, expected: Option<u64>, policy: Rollout) -> io::Result<u64> {
        self.commit(expected, policy, None).await
    }

    /// Switch to audited publications. Upgrade all readers before enabling this
    /// format. A legacy writer cannot overwrite an audited head.
    pub async fn publish_approved(
        &self,
        expected: Option<u64>,
        policy: Rollout,
        approval: Approval,
    ) -> io::Result<u64> {
        self.commit(expected, policy, Some(approval.0)).await
    }

    async fn commit(
        &self,
        expected: Option<u64>,
        policy: Rollout,
        approval: Option<ApprovalRecord>,
    ) -> io::Result<u64> {
        self.validate(&policy)?;
        let revision = match expected {
            None => self.base.revision,
            Some(prev) => prev
                .checked_add(1)
                .ok_or_else(|| invalid("rollout revision exhausted"))?,
        };
        let old = self.db.get(&self.key).await?;
        let observed = old.as_deref().map(|bytes| self.decode(bytes)).transpose()?;
        if let Some(head) = &observed {
            if head.revision == revision && head.policy == policy && head.approval == approval {
                return Ok(revision);
            }
            if head.approval.is_some() && approval.is_none() {
                return Err(ErrorKind::PermissionDenied.into());
            }
        }
        if observed.as_ref().map(|h| h.revision) != expected {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let mut next = if approval.is_some() {
            AUDITED.to_vec()
        } else {
            FORMAT.to_vec()
        };
        next.extend(postcard::to_allocvec(&(revision, policy)).map_err(io::Error::other)?);
        if let Some(a) = approval {
            let previous = old.as_deref().map(|bytes| *self.checksum(bytes).as_bytes());
            next.extend(
                postcard::to_allocvec(&(a.requester, a.reviewer, a.ticket, a.at, previous))
                    .map_err(io::Error::other)?,
            );
            if let (Some(hash), Some(bytes)) = (previous, old.as_deref()) {
                // Content-addressed, so a losing CAS cannot poison the winner's history.
                let key = format!("rollout:history:{}", blake3::Hash::from(hash));
                if !self.db.compare_exchange(&key, None, bytes).await?
                    && self.db.get(&key).await?.as_deref() != Some(bytes)
                {
                    return Err(ErrorKind::InvalidData.into());
                }
            }
        }
        if next.len() > MAX_BYTES - blake3::OUT_LEN {
            return Err(ErrorKind::FileTooLarge.into());
        }
        next.extend_from_slice(self.checksum(&next).as_bytes());
        if !self
            .db
            .compare_exchange(&self.key, old.as_deref(), &next)
            .await?
            && self.db.get(&self.key).await?.as_ref() != Some(&next)
        {
            return Err(ErrorKind::AlreadyExists.into());
        }
        Ok(revision)
    }

    /// Inspect up to 64 entries, newest first, verifying each link.
    pub async fn history(&self, limit: usize) -> io::Result<Vec<RolloutChange>> {
        if !(1..=64).contains(&limit) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut bytes = self.db.get(&self.key).await?.ok_or(ErrorKind::NotFound)?;
        let mut history = vec![self.decode(&bytes)?];
        while history.len() < limit {
            let last = history.last().expect("history includes current head");
            let Some(hash) = last.previous else { break };
            let key = format!("rollout:history:{}", blake3::Hash::from(hash));
            bytes = self.db.get(&key).await?.ok_or(ErrorKind::InvalidData)?;
            if *self.checksum(&bytes).as_bytes() != hash {
                return Err(ErrorKind::InvalidData.into());
            }
            let prior = self.decode(&bytes)?;
            if prior.revision.checked_add(1) != Some(last.revision) {
                return Err(ErrorKind::InvalidData.into());
            }
            history.push(prior);
        }
        Ok(history)
    }

    /// Republish the previous policy only if the sampled revision is still
    /// current and the approved failure threshold has been reached.
    pub async fn rollback_if_unhealthy(
        &self,
        w: FailureWindow,
        approval: Approval,
    ) -> io::Result<Option<u64>> {
        if w.minimum == 0 || w.failures > w.requests || !(1..=10000).contains(&w.threshold_bps) {
            return Err(ErrorKind::InvalidInput.into());
        }
        if w.requests < w.minimum
            || u128::from(w.failures) * 10000 < u128::from(w.requests) * u128::from(w.threshold_bps)
        {
            return Ok(None);
        }
        let mut history = self.history(2).await?;
        if history[0].revision != w.revision {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if history.len() != 2 {
            return Err(ErrorKind::NotFound.into());
        }
        let prior = history.remove(1);
        self.publish_approved(Some(w.revision), prior.policy, approval)
            .await
            .map(Some)
    }

    /// Load before serving the first connection. Requires a fixed gateway
    /// with verified login adapters. Use the returned handle for ticket
    /// routing and [Self::watch]. Keep the store as the sole policy writer.
    pub async fn bind(&self, server: Server) -> io::Result<(Server, Gateway)> {
        let (revision, policy) = self.load().await?;
        let (server, gateway) = server.with_account_rollout(policy.clone())?;
        if &gateway.config() != self.base.as_ref() {
            return Err(invalid(
                "rollout store requires the original pool configuration",
            ));
        }
        gateway.apply_rollout_snapshot(&self.base, revision, policy)?;
        Ok((server, gateway))
    }

    /// Apply a complete newer policy. Existing sessions stay with their owners.
    pub async fn refresh(&self, gateway: &Gateway) -> io::Result<bool> {
        let (revision, policy) = self.load().await?;
        gateway.apply_rollout_snapshot(&self.base, revision, policy)
    }

    fn receipt_key(&self, instance: &str) -> io::Result<String> {
        if instance.is_empty()
            || instance.len() > 96
            || !instance
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            return Err(invalid("invalid gateway instance"));
        }
        Ok(format!(
            "rollout:ack:{}",
            self.checksum(instance.as_bytes())
        ))
    }

    /// Apply the current policy and durably confirm this exact head. Use an
    /// authenticated, unique boot ID for each running gateway. A receipt is
    /// evidence of installation only. It does not attest continued readiness.
    /// Returns whether the local gateway changed. Retry ambiguous results.
    pub async fn refresh_and_ack(&self, gateway: &Gateway, instance: &str) -> io::Result<bool> {
        let key = self.receipt_key(instance)?;
        let head = self.db.get(&self.key).await?.ok_or(ErrorKind::NotFound)?;
        let change = self.decode(&head)?;
        if gateway.stats().admissions_closed {
            return Err(ErrorKind::NotConnected.into());
        }
        let revision = change.revision;
        let changed = gateway.apply_rollout_snapshot(&self.base, revision, change.policy)?;
        let digest = self.checksum(&head);
        let mut receipt = [0u8; 40];
        receipt[..8].copy_from_slice(&revision.to_le_bytes());
        receipt[8..].copy_from_slice(digest.as_bytes());
        let previous = self.db.get(&key).await?;
        if previous.as_deref() == Some(&receipt) {
            return Ok(changed);
        }
        if let Some(old) = &previous {
            let (prefix, rest) = old.split_first_chunk::<8>().ok_or(ErrorKind::InvalidData)?;
            if rest.len() != 32 || u64::from_le_bytes(*prefix) >= revision {
                return Err(ErrorKind::InvalidData.into());
            }
        }
        if gateway.revision() != revision || gateway.stats().admissions_closed {
            return Err(ErrorKind::NotConnected.into());
        }
        if !self
            .db
            .compare_exchange(&key, previous.as_deref(), &receipt)
            .await?
            && self.db.get(&key).await?.as_deref() != Some(&receipt)
        {
            return Err(ErrorKind::AlreadyExists.into());
        }
        Ok(changed)
    }

    /// Return the missing installations in roster order. A changed publication
    /// invalidates the whole check. Pass the same expected revision to the
    /// following conditional publication. Check health independently.
    pub async fn missing_replicas(
        &self,
        expected: u64,
        instances: &[&str],
    ) -> io::Result<Vec<String>> {
        if !(1..=64).contains(&instances.len()) {
            return Err(invalid("expected 1 to 64 gateway instances"));
        }
        let head = self.db.get(&self.key).await?.ok_or(ErrorKind::NotFound)?;
        if self.decode(&head)?.revision != expected {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let digest = self.checksum(&head);
        let mut missing = Vec::new();
        for (i, &name) in instances.iter().enumerate() {
            if instances[..i].contains(&name) {
                return Err(invalid("duplicate gateway instance"));
            }
            if let Some(row) = self.db.get(&self.receipt_key(name)?).await? {
                let (prefix, hash) = row.split_first_chunk::<8>().ok_or(ErrorKind::InvalidData)?;
                let revision = u64::from_le_bytes(*prefix);
                if hash.len() != 32 || revision > expected {
                    return Err(ErrorKind::InvalidData.into());
                }
                if revision == expected {
                    if hash != digest.as_bytes() {
                        return Err(ErrorKind::InvalidData.into());
                    }
                    continue;
                }
            }
            missing.push(name.to_owned());
        }
        if self.db.get(&self.key).await?.as_ref() != Some(&head) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        Ok(missing)
    }

    /// Supervise alongside the server stop signal. A transient read or
    /// validation failure preserves the last good snapshot. If no valid head
    /// has been confirmed within `max_stale`, permanently close admissions and
    /// return TimedOut. Start a fresh gateway after reconciling the head.
    pub async fn watch(
        &self,
        gateway: &Gateway,
        period: Duration,
        max_stale: Duration,
    ) -> io::Result<()> {
        self.follow(gateway, None, period, max_stale).await
    }

    /// Like [Self::watch], with acknowledgements for every installed revision.
    /// A failed receipt also consumes the staleness budget.
    pub async fn watch_replica(
        &self,
        gateway: &Gateway,
        instance: &str,
        period: Duration,
        max_stale: Duration,
    ) -> io::Result<()> {
        self.receipt_key(instance)?;
        self.follow(gateway, Some(instance), period, max_stale)
            .await
    }

    async fn follow(
        &self,
        gateway: &Gateway,
        instance: Option<&str>,
        period: Duration,
        max_stale: Duration,
    ) -> io::Result<()> {
        if period.is_zero() || period >= max_stale || max_stale > Duration::from_secs(86400) {
            return Err(invalid(
                "expected 0 < rollout interval < stale deadline <= 24h",
            ));
        }
        let mut expires = Instant::now() + max_stale;
        loop {
            if Instant::now() >= expires {
                gateway.close_admissions();
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    "rollout source expired",
                ));
            }
            let refresh = async {
                match instance {
                    Some(name) => self.refresh_and_ack(gateway, name).await,
                    None => self.refresh(gateway).await,
                }
            };
            match timeout_at(expires, refresh).await {
                Ok(Ok(_)) if Instant::now() < expires => expires = Instant::now() + max_stale,
                Ok(Err(error)) => tracing::warn!(kind = ?error.kind(), "rollout refresh rejected"),
                _ => continue,
            }
            sleep_until(expires.min(Instant::now() + period)).await;
        }
    }
}
