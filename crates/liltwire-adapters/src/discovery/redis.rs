//! Lease-backed World discovery. Registration and pruning use Redis server time to give every
//! reader the same expiration boundary.

use super::{MAX_WORLDS, WorldDiscovery, WorldLease, WorldRegistrar, WorldTarget, check_ttl};
use crate::redis::RedisBackend;
use async_trait::async_trait;
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use uuid::Uuid;

// One bounded hash per routing scope. Reads filter using server time and never
// mutate the registry. Writers reclaim stale fields, and the whole hash expires
// after the last registration, including when every process dies.
const REGISTRY: &str = r#"
local key, op, limit = KEYS[1], ARGV[1], tonumber(ARGV[2])
local name, fence, ttl = ARGV[3], ARGV[4], tonumber(ARGV[5])
if redis.call('HLEN', key) > limit then return redis.error_reply('oversized registry') end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local result, stale, latest = {}, {}, 0
local owner
for _, id in ipairs(redis.call('HKEYS', key)) do
    if #id > 64 or redis.call('HSTRLEN', key, id) > 512 then
        return redis.error_reply('invalid registration')
    end
    local entry = cjson.decode(redis.call('HGET', key, id))
    if entry.target.world_id ~= id then return redis.error_reply('invalid world id') end
    if entry.expiry > now then
        if op == 'register' and (id == name or entry.target.addr == ARGV[6]) then
            return 'busy'
        end
        if id == name then owner = entry else latest = math.max(latest, entry.expiry) end
        table.insert(result, cjson.encode(entry.target))
    else
        table.insert(stale, id)
    end
end
if op == 'discover' then return result end
if op == 'register' then
    if #result >= limit then return 'full' end
    owner = { target = cjson.decode(ARGV[7]), fence = fence }
elseif not owner or owner.fence ~= fence then
    return 'lost'
end
if #stale > 0 then redis.call('HDEL', key, unpack(stale)) end
if op == 'unregister' then
    redis.call('HDEL', key, name)
else
    owner.expiry = now + ttl
    redis.call('HSET', key, name, cjson.encode(owner))
    latest = math.max(latest, owner.expiry)
end
if latest > 0 then redis.call('PEXPIREAT', key, latest) end
return 'ok'
"#;

/// Shared discovery and registration for one service route, on one Redis key.
/// Use a separate [RedisBackend] prefix for each route. Reads use Redis server
/// time, so no gateway/World clock synchronization is needed.
#[derive(Clone)]
pub struct RedisWorldRegistry {
    backend: RedisBackend,
}

impl RedisWorldRegistry {
    /// Select an already connected, namespaced Redis backend.
    pub fn new(backend: RedisBackend) -> Self {
        Self { backend }
    }

    fn command(&self, op: &str) -> redis::Cmd {
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(REGISTRY)
            .arg(1)
            .arg(self.backend.key("worlds"))
            .arg(op)
            .arg(MAX_WORLDS);
        cmd
    }

    async fn update(
        &self,
        op: &str,
        lease: &WorldLease,
        target: Option<&WorldTarget>,
    ) -> io::Result<()> {
        check_ttl(lease.ttl)?;
        if !crate::valid_name(&lease.world_id) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut cmd = self.command(op);
        cmd.arg(&lease.world_id)
            .arg(lease.fence.to_string())
            .arg(lease.ttl.as_millis() as u64);
        if let Some(target) = target {
            cmd.arg(target.addr.to_string())
                .arg(serde_json::to_string(target)?);
        }
        match self.backend.query::<String>(&cmd).await?.as_str() {
            "ok" => Ok(()),
            "busy" => Err(ErrorKind::AlreadyExists.into()),
            "full" => Err(ErrorKind::WouldBlock.into()),
            "lost" => Err(ErrorKind::NotFound.into()),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}

#[async_trait]
impl WorldRegistrar for RedisWorldRegistry {
    async fn register(&self, target: WorldTarget, ttl: Duration) -> io::Result<WorldLease> {
        target.validate()?;
        let lease = WorldLease {
            world_id: target.world_id.clone(),
            fence: Uuid::new_v4(),
            ttl,
        };
        self.update("register", &lease, Some(&target)).await?;
        Ok(lease)
    }

    async fn renew(&self, lease: &WorldLease) -> io::Result<()> {
        self.update("renew", lease, None).await
    }

    async fn unregister(&self, lease: &WorldLease) -> io::Result<()> {
        self.update("unregister", lease, None).await
    }
}

#[async_trait]
impl WorldDiscovery for RedisWorldRegistry {
    async fn discover(&self) -> io::Result<Vec<WorldTarget>> {
        let rows: Vec<String> = self.backend.query(&self.command("discover")).await?;
        rows.into_iter()
            .map(|row| {
                let target: WorldTarget = serde_json::from_str(&row)?;
                target.validate()?;
                Ok(target)
            })
            .collect()
    }
}
