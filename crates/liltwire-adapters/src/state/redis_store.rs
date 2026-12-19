//! Shared generation floors, replay reservations and one-time challenge state. Each store has
//! its own lifetime and failure semantics.

use super::{
    AccountVersionStore, MutableAccountVersionStore, OTP_MAX_ATTEMPTS, OtpCreateResult, OtpRecord,
    OtpStore, ReplayStore, check_account, check_timing, otp_key, ticket_key,
};
use crate::{SessionId, redis::RedisBackend};
use async_trait::async_trait;
use std::{
    io::{self, ErrorKind},
    time::{Duration, SystemTime},
};

/// Revocation floors in persistent Redis keys. Use a non-evicting deployment.
#[derive(Clone)]
pub struct RedisAccountVersionStore(RedisBackend);

impl RedisAccountVersionStore {
    /// Use the backend's namespace and connection policy.
    pub fn new(backend: RedisBackend) -> Self {
        Self(backend)
    }

    fn key(&self, account_id: u64) -> io::Result<String> {
        check_account(account_id)?;
        Ok(self.0.key(&format!("account-version:{account_id}")))
    }
}

#[async_trait]
impl AccountVersionStore for RedisAccountVersionStore {
    async fn minimum_generation(&self, account_id: u64) -> io::Result<u64> {
        let result: Option<u64> = self
            .0
            .query(redis::cmd("GET").arg(self.key(account_id)?))
            .await?;
        Ok(result.unwrap_or(0))
    }
}

#[async_trait]
impl MutableAccountVersionStore for RedisAccountVersionStore {
    async fn raise(&self, account_id: u64, generation: u64) -> io::Result<u64> {
        // Compare padded decimal strings. Lua numbers lose precision above 2^53.
        const RAISE: &str = r#"
            local old = redis.call('GET', KEYS[1])
            if old then
                if #old ~= 20 or not string.match(old, '^%d+$') then
                    return redis.error_reply('invalid account version')
                end
                if old >= ARGV[1] then return old end
            end
            redis.call('SET', KEYS[1], ARGV[1])
            return ARGV[1]
        "#;
        self.0
            .query(
                redis::cmd("EVAL")
                    .arg(RAISE)
                    .arg(1)
                    .arg(self.key(account_id)?)
                    .arg(format!("{generation:020}")),
            )
            .await
    }
}

/// Atomic Redis 6.2+ ticket reservations. Synchronize issuer and server clocks.
#[derive(Clone)]
pub struct RedisReplayStore(RedisBackend);

impl RedisReplayStore {
    /// Use the backend's namespace and connection policy.
    pub fn new(backend: RedisBackend) -> Self {
        Self(backend)
    }

    async fn apply(
        &self,
        script: &str,
        id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<bool> {
        if owner.is_nil() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let Some(key) = ticket_key(id, expires_at, SystemTime::now())? else {
            return Ok(false);
        };
        let nanos = expires_at
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|_| ErrorKind::InvalidInput)?
            .as_nanos();
        // Round storage TTL up so a replay cannot win during the final fraction
        // of a millisecond. Compare full precision on rollback.
        self.0
            .query(
                redis::cmd("EVAL")
                    .arg(script)
                    .arg(1)
                    .arg(self.0.key(&format!("replay:{}", blake3::Hash::from(key))))
                    .arg(format!("{nanos}:{owner}"))
                    .arg(nanos.div_ceil(1_000_000).to_string()),
            )
            .await
    }
}

#[async_trait]
impl ReplayStore for RedisReplayStore {
    async fn reserve_for(
        &self,
        ticket_id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<bool> {
        const RESERVE: &str = r#"
            local now = redis.call('TIME')
            if tonumber(now[1])*1000 + math.floor(tonumber(now[2])/1000) >= tonumber(ARGV[2]) then
                return 0
            end
            return redis.call('SET', KEYS[1], ARGV[1], 'PXAT', ARGV[2], 'NX') and 1 or 0
        "#;
        Ok(self.apply(RESERVE, ticket_id, expires_at, owner).await?
            && SystemTime::now() < expires_at)
    }

    async fn release(
        &self,
        ticket_id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<()> {
        const RELEASE: &str = r#"
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            return redis.call('DEL', KEYS[1])
        "#;
        self.apply(RELEASE, ticket_id, expires_at, owner).await?;
        Ok(())
    }
}

/// Redis challenge and cooldown keys share the backend's hash slot.
#[derive(Clone)]
pub struct RedisOtpStore(RedisBackend);

impl RedisOtpStore {
    /// Use the backend's namespace and connection policy.
    pub fn new(backend: RedisBackend) -> Self {
        Self(backend)
    }

    fn key(&self, subject: &str, purpose: &str) -> io::Result<String> {
        let key = blake3::Hash::from(otp_key(subject, purpose)?);
        Ok(self.0.key(&format!("otp:{key}")))
    }
}

#[async_trait]
impl OtpStore for RedisOtpStore {
    async fn create(
        &self,
        record: OtpRecord,
        ttl: Duration,
        cooldown: Duration,
    ) -> io::Result<OtpCreateResult> {
        check_timing(ttl, cooldown)?;
        let key = self.key(&record.subject_key, &record.purpose)?;
        const CREATE: &str = r#"
            if not redis.call('SET', KEYS[2], '1', 'NX', 'PX', ARGV[3]) then return 0 end
            redis.call('SET', KEYS[1], ARGV[1] .. string.char(tonumber(ARGV[4])), 'PX', ARGV[2])
            return 1
        "#;
        let stored: bool = self
            .0
            .query(
                redis::cmd("EVAL")
                    .arg(CREATE)
                    .arg(2)
                    .arg(&key)
                    .arg(format!("{key}:cooldown"))
                    .arg(record.code_digest.as_slice())
                    .arg(ttl.as_millis() as u64)
                    .arg(cooldown.as_millis() as u64)
                    .arg(OTP_MAX_ATTEMPTS),
            )
            .await?;
        Ok(if stored {
            OtpCreateResult::Stored
        } else {
            OtpCreateResult::Cooldown
        })
    }

    async fn verify(
        &self,
        subject_key: &str,
        purpose: &str,
        code_digest: &[u8; 32],
    ) -> io::Result<bool> {
        // Compare every byte and preserve the original absolute expiry on failure.
        const VERIFY: &str = r#"
            local data = redis.call('GET', KEYS[1])
            if not data then return 0 end
            if #data ~= 33 or string.byte(data, 33) == 0 then
                return redis.error_reply('invalid OTP record')
            end
            local diff = 0
            for i = 1, 32 do
                diff = bit.bor(diff, bit.bxor(string.byte(data, i), string.byte(ARGV[1], i)))
            end
            local remaining = string.byte(data, 33) - 1
            if diff == 0 or remaining == 0 then
                redis.call('DEL', KEYS[1])
            else
                redis.call('SET', KEYS[1], string.sub(data, 1, 32) .. string.char(remaining), 'KEEPTTL')
            end
            return diff == 0 and 1 or 0
        "#;
        self.0
            .query(
                redis::cmd("EVAL")
                    .arg(VERIFY)
                    .arg(1)
                    .arg(self.key(subject_key, purpose)?)
                    .arg(code_digest.as_slice()),
            )
            .await
    }
}
