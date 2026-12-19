//! Redis-backed claims, acknowledgements and replay. Keep a queue's keys in one cluster slot
//! for atomic transitions.

use super::{
    IdempotencyStore, OutboxEvent, OutboxLease, OutboxStats, OutboxStore, delay_ms, millis,
    validate_id, validate_limit, validate_worker,
};
use crate::redis::RedisBackend;
use async_trait::async_trait;
use redis::{Cmd, cmd};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use uuid::Uuid;

/// A shared queue and optional completion receipts. All queue keys must share a
/// Redis Cluster slot. Configure persistence, no eviction and memory monitoring
/// for this namespace. No application-side SQL write shares this transaction.
#[derive(Clone)]
pub struct RedisOutbox {
    backend: RedisBackend,
    capacity: u32,
}

impl RedisOutbox {
    /// Use an isolated namespace, allowing up to 65,536 outstanding events.
    pub fn new(backend: RedisBackend) -> Self {
        Self {
            backend,
            capacity: 65_536,
        }
    }

    /// Set a nonzero event limit including dead letters. Configure the same
    /// limit on all publishers. Appending to a full queue returns WouldBlock.
    pub fn with_capacity(backend: RedisBackend, capacity: u32) -> io::Result<Self> {
        if capacity == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self { backend, capacity })
    }

    // Redis time is authoritative for all writes, including lease validation.
    fn script(&self, body: &str) -> Cmd {
        let mut command = cmd("EVAL");
        command
            .arg(format!(
                "local data,ready,dead,owner,attempts=unpack(KEYS)
            local t=redis.call('TIME')
            local now=t[1]*1000+math.floor(t[2]/1000)
            {body}"
            ))
            .arg(5);
        for key in ["data", "ready", "dead", "owner", "attempts"] {
            command.arg(self.backend.key(&format!("outbox:{key}")));
        }
        command
    }

    async fn transition(&self, lease: &OutboxLease, action: &str, ms: u64) -> io::Result<bool> {
        lease.validate_owner()?;
        let mut command = self.script(
            "
            local id,claim,action,ms=unpack(ARGV)
            local expires=redis.call('ZSCORE',ready,id)
            if not expires or tonumber(expires)<=now or redis.call('HGET',owner,id)~=claim then
                return 0
            end
            if action~='renew' then redis.call('HDEL',owner,id) end
            if action=='renew' or action=='retry' then
                redis.call('ZADD',ready,now+ms,id)
            else
                redis.call('ZREM',ready,id)
                if action=='dead' then
                    redis.call('ZADD',dead,now,id)
                else
                    redis.call('HDEL',data,id)
                    redis.call('HDEL',attempts,id)
                end
            end
            return 1",
        );
        command
            .arg(lease.event.id.to_string())
            .arg(format!("{}:{}", lease.token, lease.worker))
            .arg(action)
            .arg(ms);
        self.backend.query(&command).await
    }
}

fn decode((id, body): (String, Vec<u8>)) -> io::Result<OutboxEvent> {
    let id = Uuid::parse_str(&id).map_err(|_| ErrorKind::InvalidData)?;
    let (topic, payload) = postcard::from_bytes(&body).map_err(|_| ErrorKind::InvalidData)?;
    let event = OutboxEvent { id, topic, payload };
    event.validate().map_err(|_| ErrorKind::InvalidData)?;
    Ok(event)
}

#[async_trait]
impl OutboxStore for RedisOutbox {
    async fn append(&self, event: OutboxEvent) -> io::Result<()> {
        event.validate()?;
        let mut command = self.script(
            "
            local id=ARGV[1]
            if redis.call('HEXISTS',data,id)==1 then return 0 end
            if redis.call('HLEN',data)>=tonumber(ARGV[3]) then return -1 end
            redis.call('HSET',data,id,ARGV[2])
            redis.call('ZADD',ready,now,id)
            return 1",
        );
        command
            .arg(event.id.to_string())
            .arg(postcard::to_allocvec(&(event.topic, event.payload)).map_err(io::Error::other)?)
            .arg(self.capacity);
        match self.backend.query::<i64>(&command).await? {
            1 => Ok(()),
            0 => Err(ErrorKind::AlreadyExists.into()),
            -1 => Err(ErrorKind::WouldBlock.into()),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    async fn claim(&self, worker: &str, ttl: Duration) -> io::Result<Option<OutboxLease>> {
        validate_worker(worker)?;
        let ttl = millis(ttl)?;
        let token = Uuid::new_v4();
        let mut command = self.script(
            "
            local id=redis.call('ZRANGEBYSCORE',ready,'-inf',now,'LIMIT',0,1)[1]
            if not id then return nil end
            local body=redis.call('HGET',data,id)
            if not body then return redis.error_reply('missing outbox event') end
            local n=redis.call('HINCRBY',attempts,id,1)
            redis.call('HSET',owner,id,ARGV[1])
            redis.call('ZADD',ready,now+ARGV[2],id)
            return {id,body,math.min(4294967295,n)}",
        );
        command.arg(format!("{token}:{worker}")).arg(ttl);
        let result: Option<(String, Vec<u8>, u32)> = self.backend.query(&command).await?;
        let Some((id, body, attempt)) = result else {
            return Ok(None);
        };
        Ok(Some(OutboxLease {
            event: decode((id, body))?,
            worker: worker.into(),
            token,
            attempt,
        }))
    }

    async fn renew(&self, lease: &OutboxLease, ttl: Duration) -> io::Result<bool> {
        self.transition(lease, "renew", millis(ttl)?).await
    }

    async fn ack(&self, lease: &OutboxLease) -> io::Result<bool> {
        self.transition(lease, "ack", 0).await
    }

    async fn retry(&self, lease: &OutboxLease, delay: Duration) -> io::Result<bool> {
        self.transition(lease, "retry", delay_ms(delay)?).await
    }

    async fn dead_letter(&self, lease: &OutboxLease) -> io::Result<bool> {
        self.transition(lease, "dead", 0).await
    }

    async fn dead_letters(&self, limit: usize) -> io::Result<Vec<OutboxEvent>> {
        validate_limit(limit)?;
        let mut command = self.script(
            "
            local result={}
            for _,id in ipairs(redis.call('ZRANGE',dead,0,ARGV[1])) do
                table.insert(result,{id,redis.call('HGET',data,id)})
            end
            return result",
        );
        command.arg(limit - 1);
        self.backend
            .query::<Vec<(String, Vec<u8>)>>(&command)
            .await?
            .into_iter()
            .map(decode)
            .collect()
    }

    async fn replay(&self, id: Uuid) -> io::Result<bool> {
        validate_id(id)?;
        let mut command = self.script(
            "
            local id=ARGV[1]
            if redis.call('ZREM',dead,id)==0 then return 0 end
            redis.call('HDEL',attempts,id)
            redis.call('ZADD',ready,now,id)
            return 1",
        );
        command.arg(id.to_string());
        self.backend.query(&command).await
    }

    async fn stats(&self) -> io::Result<OutboxStats> {
        let command = self.script(
            "
            local first=redis.call('ZRANGE',ready,0,0,'WITHSCORES')[2]
            local lag=math.max(0,now-(first or now))
            return {redis.call('ZCARD',ready),redis.call('ZCARD',dead),lag}",
        );
        let (pending, dead, lag): (u64, u64, u64) = self.backend.query(&command).await?;
        Ok(OutboxStats {
            pending,
            dead,
            oldest_lag: Duration::from_millis(lag),
        })
    }
}

#[async_trait]
impl IdempotencyStore for RedisOutbox {
    async fn contains(&self, id: Uuid) -> io::Result<bool> {
        validate_id(id)?;
        self.backend
            .query(cmd("EXISTS").arg(self.backend.key(&format!("outbox:receipt:{id}"))))
            .await
    }

    async fn record(&self, id: Uuid, ttl: Duration) -> io::Result<bool> {
        validate_id(id)?;
        let result: Option<String> = self
            .backend
            .query(
                cmd("SET")
                    .arg(self.backend.key(&format!("outbox:receipt:{id}")))
                    .arg(1)
                    .arg("NX")
                    .arg("PX")
                    .arg(millis(ttl)?),
            )
            .await?;
        Ok(result.is_some())
    }
}
