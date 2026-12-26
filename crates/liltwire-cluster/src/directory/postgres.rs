//! One authoritative PostgreSQL writer serializes elections and fenced publication.
//! Standbys never share live node registrations with a predecessor.
use super::{Lease, journal::Change};
use crate::{Coordinator, Failure, Limits, OpenMode, RPC_TIMEOUT, Reply, Request};
use sqlx::PgPool;
use std::{
    io::{self, ErrorKind},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, timeout},
};

const MAX_HEAD: usize = 64 * 1024 * 1024;

pub(crate) struct Authority {
    pool: PgPool,
    name: String,
    realm: u32,
    term: i64,
    ttl_ms: i64,
    // Serialize requests across the database await without blocking a Tokio
    // worker or holding the synchronous directory lock during network I/O.
    pub(super) gate: Mutex<()>,
    pub(crate) retired: crate::CancellationToken,
}

pub(crate) fn validate(name: &str, ttl: Duration) -> io::Result<()> {
    if !(1..=128).contains(&name.len())
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        || !(Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&ttl)
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

fn sql_error(_: sqlx::Error) -> io::Error {
    io::Error::other("authority storage unavailable, reconcile before resuming")
}

fn checksum(name: &str, revision: i64, bytes: &[u8]) -> [u8; 32] {
    *blake3::Hasher::new()
        .update(b"LWPG1")
        .update(&(name.len() as u64).to_le_bytes())
        .update(name.as_bytes())
        .update(&revision.to_le_bytes())
        .update(bytes)
        .finalize()
        .as_bytes()
}

impl Coordinator {
    /// Provision once with a migration role on a single authoritative primary.
    /// Resume needs SELECT and UPDATE. Grant INSERT only for first creation.
    pub async fn ensure_postgres_schema(pool: &PgPool) -> io::Result<()> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS liltwire_authority (
            name VARCHAR(128) PRIMARY KEY, term BIGINT NOT NULL CHECK(term>0),
            expires TIMESTAMPTZ NOT NULL, revision BIGINT NOT NULL CHECK(revision>0),
            head BYTEA NOT NULL CHECK(octet_length(head)<=67108864),
            digest BYTEA NOT NULL CHECK(octet_length(digest)=32))",
        )
        .execute(pool)
        .await
        .map_err(sql_error)?;
        Ok(())
    }

    /// Create or take over a PostgreSQL-backed directory. Retry Resume only
    /// on WouldBlock while a live leader owns the row. The database clock is
    /// authoritative. Run [Self::maintain_leadership] while serving.
    ///
    /// # Errors
    /// Missing, damaged, below-floor and mismatched state cannot be elected.
    /// A transport timeout can leave a committed lease. Never initialize a
    /// replacement row to work around an ambiguous result.
    pub async fn postgres(
        pool: PgPool,
        name: &str,
        limits: Limits,
        mode: OpenMode,
        ttl: Duration,
    ) -> io::Result<Self> {
        Self::new(limits)?
            .acquire_postgres(pool, name, 0, mode, ttl, |_| Ok(()))
            .await
    }

    /// Wait for a live leader to expire and resume the committed head. Only
    /// contention is retried. Cancel this future to stop waiting. After any
    /// ambiguous acquisition, wait for the potentially held lease to expire.
    pub async fn standby_postgres(
        pool: PgPool,
        name: &str,
        limits: Limits,
        floor: u64,
        ttl: Duration,
        poll: Duration,
    ) -> io::Result<Self> {
        if poll.is_zero() || poll > ttl {
            return Err(ErrorKind::InvalidInput.into());
        }
        loop {
            match Self::postgres(pool.clone(), name, limits, OpenMode::Resume(floor), ttl).await {
                Err(e) if e.kind() == ErrorKind::WouldBlock => tokio::time::sleep(poll).await,
                other => return other,
            }
        }
    }

    pub(crate) async fn acquire_postgres(
        mut self,
        pool: PgPool,
        name: &str,
        realm: u32,
        mode: OpenMode,
        ttl: Duration,
        validate_roster: impl FnOnce(&Self) -> io::Result<()>,
    ) -> io::Result<Self> {
        validate(name, ttl)?;
        let ttl_ms = ttl.as_millis() as i64;
        let term = timeout(RPC_TIMEOUT, async {
            let mut tx = pool.begin().await.map_err(sql_error)?;
            let term = match mode {
                OpenMode::Create => {
                    let head = {
                        let mut directory = self.lock()?;
                        directory.revision = 1;
                        directory.full_payload(realm)?
                    };
                    let result = sqlx::query(
                        "INSERT INTO liltwire_authority(name,term,expires,revision,head,digest)
                        VALUES($1,1,clock_timestamp()+$2::bigint*interval '1 millisecond',1,$3,$4)
                        ON CONFLICT(name) DO NOTHING",
                    )
                    .bind(name)
                    .bind(ttl_ms)
                    .bind(&head)
                    .bind(checksum(name, 1, &head).as_slice())
                    .execute(&mut *tx)
                    .await
                    .map_err(sql_error)?;
                    if result.rows_affected() != 1 {
                        return Err(ErrorKind::AlreadyExists.into());
                    }
                    1
                }
                OpenMode::Resume(floor) => {
                    // The conditional update locks the head and rechecks expiry
                    // after competing claimants commit. Invalid restores roll back.
                    let row: Option<(i64, i64, Vec<u8>, Vec<u8>)> = sqlx::query_as(
                        "UPDATE liltwire_authority SET term=term+1,
                        expires=clock_timestamp()+$2::bigint*interval '1 millisecond'
                        WHERE name=$1 AND expires<=clock_timestamp()
                        RETURNING term, revision, head, digest",
                    )
                    .bind(name)
                    .bind(ttl_ms)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(sql_error)?;
                    let Some((term, revision, head, digest)) = row else {
                        let exists: bool = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM liltwire_authority WHERE name=$1)",
                        )
                        .bind(name)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(sql_error)?;
                        return Err(if exists {
                            ErrorKind::WouldBlock
                        } else {
                            ErrorKind::NotFound
                        }
                        .into());
                    };
                    if revision <= 0
                        || term <= 1
                        || head.len() > MAX_HEAD
                        || digest != checksum(name, revision, &head)
                    {
                        return Err(ErrorKind::InvalidData.into());
                    }
                    {
                        let mut d = self.lock()?;
                        let state = d.decode_head(&head, realm, super::journal::FORMAT)?;
                        d.revision = revision as u64;
                        d.restore_rooms(state, floor)?;
                    }
                    validate_roster(&self)?;
                    term
                }
            };
            tx.commit().await.map_err(sql_error)?;
            io::Result::Ok(term)
        })
        .await??;
        self.1 = crate::Backend::Postgres(Arc::new(Authority {
            pool,
            name: name.to_owned(),
            realm,
            term,
            ttl_ms,
            gate: Mutex::new(()),
            retired: crate::CancellationToken::new(),
        }));
        Ok(self)
    }

    pub(crate) fn authority(&self) -> Option<&Authority> {
        match &self.1 {
            crate::Backend::Postgres(a) => Some(a),
            _ => None,
        }
    }

    pub(crate) fn check_retired(&self) -> io::Result<()> {
        if self.authority().is_some_and(|a| a.retired.is_cancelled()) {
            return Err(ErrorKind::NotConnected.into());
        }
        Ok(())
    }

    pub(crate) async fn finish_recovery(&self, previous: &[crate::Owner]) -> io::Result<u64> {
        let authority = self.authority().ok_or(ErrorKind::Unsupported)?;
        let _gate = authority.gate.lock().await;
        let mut d = self.lock()?;
        d.expire(Instant::now());
        for owner in previous {
            let room = d.active(owner.room).map_err(|_| ErrorKind::InvalidData)?;
            if room.owner.epoch <= owner.epoch {
                return Err(ErrorKind::InvalidData.into());
            }
        }
        d.recovering = false;
        Ok(d.revision)
    }

    /// The acquired term, for diagnostics only. It does not establish liveness.
    pub fn leadership_term(&self) -> Option<i64> {
        self.authority().map(|a| a.term)
    }

    /// Extend only a still-live term. An expired term cannot be revived.
    pub async fn renew_leadership(&self) -> io::Result<()> {
        let authority = self.authority().ok_or(ErrorKind::Unsupported)?;
        let _guard = authority.gate.lock().await;
        let retire = authority.retired.clone().drop_guard();
        let revision = {
            let mut d = self.lock()?;
            let revision = d.live_revision()?;
            d.sealed = true;
            revision
        };
        let result = timeout(RPC_TIMEOUT, sqlx::query(
            "UPDATE liltwire_authority SET expires=clock_timestamp()+$4::bigint*interval '1 millisecond'
            WHERE name=$1 AND term=$2 AND revision=$3 AND expires>clock_timestamp()")
            .bind(&authority.name).bind(authority.term).bind(revision).bind(authority.ttl_ms)
            .execute(&authority.pool)).await?.map_err(sql_error)?;
        if result.rows_affected() != 1 {
            return Err(ErrorKind::NotConnected.into());
        }
        self.lock()?.sealed = false;
        retire.disarm();
        Ok(())
    }

    /// Supervise this future together with all RPC listeners. On failure,
    /// stop serving, drop the old handles and reacquire through Resume.
    pub async fn maintain_leadership(&self) -> io::Result<()> {
        let ttl = self.authority().ok_or(ErrorKind::Unsupported)?.ttl_ms;
        loop {
            self.renew_leadership().await?;
            tokio::time::sleep(Duration::from_millis(ttl as u64) / 3).await;
        }
    }
}

impl super::Directory {
    fn live_revision(&self) -> io::Result<i64> {
        if self.sealed {
            return Err(ErrorKind::NotConnected.into());
        }
        i64::try_from(self.revision).map_err(|_| ErrorKind::StorageFull.into())
    }
}

impl Authority {
    pub(crate) async fn dispatch(
        &self,
        coordinator: &Coordinator,
        expected: Option<u64>,
        lease: &mut Option<Lease>,
        deadline: &mut Instant,
        request: Request,
    ) -> io::Result<Result<Reply, Failure>> {
        let _guard = self.gate.lock().await;
        let retire = self.retired.clone().drop_guard();
        let (revision, reply, head) = {
            let mut d = coordinator.lock()?;
            let durable = !matches!(request.change(), Change::Volatile);
            let revision = d.live_revision()?;
            // Until recovery is complete, do not allow even a registered
            // node to advertise ownership, mutate room data or delete mail.
            let result = if d.recovering
                && !matches!(
                    request,
                    Request::Register(..)
                        | Request::Heartbeat
                        | Request::Inspect(_)
                        | Request::Recover(_)
                        | Request::ReadValue(_)
                ) {
                Err(Failure::Busy)
            } else {
                d.apply(expected, lease, deadline, request)
            };
            // Seal before any fallible encoding or SQL await. Cancellation or
            // ambiguous publication fences all clones until a fresh open.
            d.sealed = true;
            let head = if durable && result.is_ok() && !matches!(result, Ok(Reply::Queued(false))) {
                Some(d.full_payload(self.realm)?)
            } else {
                None
            };
            (revision, result, head)
        };
        let next = timeout(RPC_TIMEOUT, self.confirm(revision, head)).await??;
        let mut d = coordinator.lock()?;
        d.revision = next as u64;
        d.sealed = false;
        retire.disarm();
        Ok(reply)
    }

    async fn confirm(&self, revision: i64, head: Option<Vec<u8>>) -> io::Result<i64> {
        if let Some(head) = head {
            if head.len() > MAX_HEAD {
                return Err(ErrorKind::FileTooLarge.into());
            }
            let next = revision.checked_add(1).ok_or(ErrorKind::StorageFull)?;
            let result = sqlx::query(
                "UPDATE liltwire_authority SET revision=$4,head=$5,digest=$6
                WHERE name=$1 AND term=$2 AND revision=$3 AND expires>clock_timestamp()",
            )
            .bind(&self.name)
            .bind(self.term)
            .bind(revision)
            .bind(next)
            .bind(&head)
            .bind(checksum(&self.name, next, &head).as_slice())
            .execute(&self.pool)
            .await
            .map_err(sql_error)?;
            if result.rows_affected() != 1 {
                return Err(ErrorKind::NotConnected.into());
            }
            Ok(next)
        } else {
            // Even a lookup or heartbeat must prove ownership against the
            // writer, rather than answering from a partitioned local cache.
            sqlx::query_scalar(
                "SELECT revision FROM liltwire_authority WHERE name=$1
                AND term=$2 AND revision=$3 AND expires>clock_timestamp() FOR SHARE",
            )
            .bind(&self.name)
            .bind(self.term)
            .bind(revision)
            .fetch_optional(&self.pool)
            .await
            .map_err(sql_error)?
            .ok_or(ErrorKind::NotConnected.into())
        }
    }
}
