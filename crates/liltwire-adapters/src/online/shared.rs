//! Coordinate online presence across replicas. Session leases fence stale operations so an
//! old connection cannot remove a replacement.

use super::{
    DuplicateLoginMode, MAX_GROUPS, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory,
    OnlineStats, OnlineStatsReader, SessionLease, require, ttl_ms, validate_group, validate_login,
    validate_realm,
};
use crate::{Identity, SessionId, redis::RedisBackend};
use async_trait::async_trait;
use redis::Cmd;
use std::{
    io::{self, ErrorKind},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Shared directory using one atomic Redis script per operation. Keep the
/// namespace dedicated, with eviction disabled. Group and statistics queries
/// scan the realm inside Redis, so size realms accordingly.
#[derive(Clone)]
pub struct RedisOnlineDirectory(RedisBackend);

type Row = (String, u64);

fn owner(id: SessionId, gateway: &str, identity: Identity) -> io::Result<String> {
    Ok(serde_json::to_string(&(id, gateway, identity))?)
}

fn deadline(ms: u64) -> io::Result<SystemTime> {
    UNIX_EPOCH
        .checked_add(Duration::from_millis(ms))
        .ok_or_else(|| ErrorKind::InvalidData.into())
}

fn decode(rows: Vec<Row>) -> io::Result<Vec<SessionLease>> {
    rows.into_iter()
        .map(|(value, ms)| {
            let (session_id, gateway_id, identity) = serde_json::from_str(&value)?;
            Ok(SessionLease {
                session_id,
                gateway_id,
                identity,
                expires_at: deadline(ms)?,
            })
        })
        .collect()
}

impl RedisOnlineDirectory {
    /// Share a standalone or cluster backend. All keys use its hash tag.
    pub fn new(backend: RedisBackend) -> Self {
        Self(backend)
    }

    fn command(&self, op: &str, realm: Option<(u32, u32)>, user: Option<u64>) -> Cmd {
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(include_str!("leases.lua"))
            .arg(2 + usize::from(realm.is_some()) + usize::from(user.is_some()))
            .arg(self.0.key("online:records"))
            .arg(self.0.key("online:expiry"));
        if let Some((region, realm)) = realm {
            let key = format!("online:realm:{region}:{realm}");
            cmd.arg(self.0.key(&key));
            if let Some(user) = user {
                cmd.arg(self.0.key(&format!("{key}:{user}")));
            }
        }
        cmd.arg(op);
        cmd
    }

    fn mutation(&self, op: &str, lease: &SessionLease) -> io::Result<Cmd> {
        require(crate::valid_name(&lease.gateway_id) && !lease.session_id.is_nil())?;
        let identity = lease.identity;
        identity.validate()?;
        let mut cmd = self.command(
            op,
            Some((identity.region_id, identity.realm_id)),
            Some(identity.user_id),
        );
        let elapsed = lease
            .expires_at
            .duration_since(UNIX_EPOCH)
            .map_err(|_| ErrorKind::InvalidInput)?;
        require(elapsed.subsec_nanos().is_multiple_of(1_000_000))?;
        cmd.arg(lease.session_id.to_string())
            .arg(owner(lease.session_id, &lease.gateway_id, identity)?)
            .arg(u64::try_from(elapsed.as_millis()).map_err(|_| ErrorKind::InvalidInput)?);
        Ok(cmd)
    }
}

#[async_trait]
impl OnlineDirectory for RedisOnlineDirectory {
    async fn acquire(
        &self,
        session_id: SessionId,
        gateway_id: &str,
        identity: Identity,
        ttl: Duration,
        policy: OnlineAdmissionPolicy,
    ) -> io::Result<OnlineAdmission> {
        validate_login(session_id, gateway_id, &identity, policy)?;
        let mode = match policy.duplicate {
            DuplicateLoginMode::AllowMultiple => "allow",
            DuplicateLoginMode::RejectNew => "reject",
            DuplicateLoginMode::KickExisting => "kick",
        };
        let mut cmd = self.command(
            "acquire",
            Some((identity.region_id, identity.realm_id)),
            Some(identity.user_id),
        );
        cmd.arg(session_id.to_string())
            .arg(owner(session_id, gateway_id, identity)?)
            .arg(identity.user_id)
            .arg(ttl_ms(ttl)?)
            .arg(mode)
            .arg(policy.realm_capacity.unwrap_or_default())
            .arg(identity.account_id)
            .arg(format!("{:020}", identity.generation));
        let (status, ms, rows): (String, u64, Vec<Row>) = self.0.query(&cmd).await?;
        match status.as_str() {
            "ok" => Ok(OnlineAdmission::Accepted {
                lease: SessionLease {
                    session_id,
                    gateway_id: gateway_id.into(),
                    identity,
                    expires_at: deadline(ms)?,
                },
                displaced: decode(rows)?,
            }),
            "duplicate" => Ok(OnlineAdmission::Duplicate),
            "full" => Ok(OnlineAdmission::RealmFull {
                retry_after: Duration::from_millis(ms),
            }),
            "collision" => Err(ErrorKind::AlreadyExists.into()),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    async fn renew(&self, lease: &SessionLease, ttl: Duration) -> io::Result<Option<SessionLease>> {
        let mut cmd = self.mutation("renew", lease)?;
        cmd.arg(ttl_ms(ttl)?);
        let ms: u64 = self.0.query(&cmd).await?;
        if ms == 0 {
            return Ok(None);
        }
        Ok(Some(SessionLease {
            expires_at: deadline(ms)?,
            ..lease.clone()
        }))
    }

    async fn unregister(&self, lease: &SessionLease) -> io::Result<bool> {
        self.0.query(&self.mutation("unregister", lease)?).await
    }

    async fn session(&self, session_id: SessionId) -> io::Result<Option<SessionLease>> {
        require(!session_id.is_nil())?;
        let mut cmd = self.command("session", None, None);
        cmd.arg(session_id.to_string());
        Ok(decode(self.0.query(&cmd).await?)?.pop())
    }

    async fn user_sessions(
        &self,
        region_id: u32,
        realm_id: u32,
        user_id: u64,
    ) -> io::Result<Vec<SessionLease>> {
        validate_realm(region_id, realm_id)?;
        require(user_id != 0)?;
        let cmd = self.command("user", Some((region_id, realm_id)), Some(user_id));
        decode(self.0.query(&cmd).await?)
    }

    async fn track_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool> {
        validate_group(group)?;
        let mut cmd = self.mutation("track", lease)?;
        cmd.arg(group).arg(MAX_GROUPS);
        match self.0.query::<i64>(&cmd).await? {
            -1 => Err(ErrorKind::StorageFull.into()),
            result => Ok(result == 1),
        }
    }

    async fn untrack_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool> {
        validate_group(group)?;
        let mut cmd = self.mutation("untrack", lease)?;
        cmd.arg(group);
        self.0.query(&cmd).await
    }

    async fn group_sessions(
        &self,
        region_id: u32,
        realm_id: u32,
        group: &str,
    ) -> io::Result<Vec<SessionLease>> {
        validate_realm(region_id, realm_id)?;
        validate_group(group)?;
        let mut cmd = self.command("group", Some((region_id, realm_id)), None);
        cmd.arg(group);
        decode(self.0.query(&cmd).await?)
    }
}

#[async_trait]
impl OnlineStatsReader for RedisOnlineDirectory {
    async fn stats(&self, region_id: u32, realm_id: u32) -> io::Result<OnlineStats> {
        validate_realm(region_id, realm_id)?;
        let cmd = self.command("stats", Some((region_id, realm_id)), None);
        let (session_count, user_count) = self.0.query(&cmd).await?;
        Ok(OnlineStats {
            session_count,
            user_count,
        })
    }
}
