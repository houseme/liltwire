//! Shared admission counters and administrative restrictions. Each Redis script applies one
//! policy decision atomically within the configured prefix.

use super::{
    AdmissionAdmin, AdmissionConfig, AdmissionController, AdmissionDecision, AdmissionReason,
    AdmissionStage, Subject,
};
use crate::redis::RedisBackend;
use async_trait::async_trait;
use std::{io, time::Duration};

// Policy reads and window consumption have a single linearization point. TTL
// belongs to the first attempt. Rejections never extend it. Treat unexpected
// permanent records as storage errors so they cannot silently change policy.
const CHECK: &str = r#"
for i = 1, 2 do
    local message = redis.call('GET', KEYS[i])
    if message then
        local ttl = redis.call('PTTL', KEYS[i])
        if ttl < 0 or #message > 256 then return redis.error_reply('invalid admission policy') end
        return {i, math.max(1, ttl), message}
    end
end
local limit = tonumber(ARGV[1])
if limit > 0 then
    local count = redis.call('GET', KEYS[3])
    if not count then
        redis.call('SET', KEYS[3], 1, 'PX', ARGV[2])
    else
        local ttl = redis.call('PTTL', KEYS[3])
        if ttl < 0 or not count:match('^[1-9]%d*$') then
            return redis.error_reply('invalid admission counter')
        end
        if tonumber(count) >= limit then return {3, math.max(1, ttl), ''} end
        redis.call('INCR', KEYS[3])
    end
end
return {0, 0, ''}
"#;

/// Atomic shared admission policy. Use the same backend prefix and limits on
/// every participating gateway. A timed-out operation might already have run.
pub struct RedisAdmissionController {
    backend: RedisBackend,
    config: AdmissionConfig,
}

impl RedisAdmissionController {
    /// Validate both limits. The backend supplies the namespace and Redis hash tag.
    pub fn new(backend: RedisBackend, config: AdmissionConfig) -> io::Result<Self> {
        config.validate()?;
        Ok(Self { backend, config })
    }

    fn key(&self, subject: Subject) -> String {
        let suffix = match subject {
            Subject::Maintenance => "admission:maintenance".into(),
            Subject::Ip(ip) => format!("admission:ip:{ip}"),
            Subject::User(region, realm, user) => format!("admission:user:{region}:{realm}:{user}"),
        };
        self.backend.key(&suffix)
    }
}

#[async_trait]
impl AdmissionController for RedisAdmissionController {
    async fn check(&self, stage: AdmissionStage) -> io::Result<AdmissionDecision> {
        let (subject, limit) = self.config.subject(stage)?;
        let key = self.key(subject);
        let (status, remaining, message): (u8, u64, String) = self
            .backend
            .query(
                redis::cmd("EVAL")
                    .arg(CHECK)
                    .arg(3)
                    .arg(self.key(Subject::Maintenance))
                    .arg(&key)
                    .arg(format!("{key}:count"))
                    .arg(limit.map_or(0, |limit| limit.max_attempts))
                    .arg(limit.map_or(0, |limit| limit.window.as_millis() as u64)),
            )
            .await?;
        let reason = match status {
            0 => return Ok(AdmissionDecision::Allow),
            1 => AdmissionReason::Maintenance,
            2 => AdmissionReason::Banned,
            3 => AdmissionReason::RateLimited,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        Ok(AdmissionDecision::Deny {
            reason,
            retry_after: Some(Duration::from_millis(remaining)),
            message: (!message.is_empty()).then_some(message),
        })
    }
}

#[async_trait]
impl AdmissionAdmin for RedisAdmissionController {
    async fn update(&self, subject: Subject, rule: Option<(Duration, &str)>) -> io::Result<()> {
        let key = self.key(subject.validate(rule)?);
        if let Some((ttl, message)) = rule {
            self.backend
                .query::<()>(
                    redis::cmd("SET")
                        .arg(key)
                        .arg(message)
                        .arg("PX")
                        .arg(ttl.as_millis() as u64),
                )
                .await?;
        } else {
            self.backend
                .query::<u64>(redis::cmd("DEL").arg(key))
                .await?;
        }
        Ok(())
    }
}
