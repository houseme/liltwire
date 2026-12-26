//! Supervise one fenced directory and one application service per term.
use crate::{
    CancellationToken, Coordinator, Limits, OpenMode, Owner,
    realm::{Realm, WorldNode},
};
use sqlx::PgPool;
use std::{
    future::Future,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

/// Time budgets for a PostgreSQL candidate. All replicas use the same policy.
#[derive(Debug, Clone, Copy)]
pub struct TakeoverPolicy {
    /// Database-clock lease, from one second to one hour.
    pub ttl: Duration,
    /// Delay after a lost election or a transient failure.
    pub poll: Duration,
    /// Limit for registering Worlds, loading state and proving readiness.
    pub recovery_timeout: Duration,
}

impl Default for TakeoverPolicy {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(15),
            poll: Duration::from_secs(1),
            recovery_timeout: Duration::from_secs(120),
        }
    }
}

/// Local readiness observation. Always fence writes at their commit point.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TakeoverState {
    /// No active term. WouldBlock is normal election contention.
    Standby {
        /// Last unsuccessful election or interrupted term.
        last_error: Option<ErrorKind>,
    },
    /// The directory is available only to trusted recovery traffic.
    Recovering {
        /// Acquired database term.
        term: i64,
        /// Historic assignments requiring an active replacement.
        rooms: usize,
    },
    /// Recovery completed and the lease was reconfirmed.
    Serving {
        /// Current term.
        term: i64,
        /// Directory revision at activation.
        revision: u64,
    },
    /// Shutdown, cancellation or terminal failure. Withdraw admission.
    Stopped,
}

/// Long-lived candidate for an existing directory. A controller never creates
/// a missing head. Run exactly one supervisor per candidate and directory.
pub struct TakeoverController {
    pool: PgPool,
    name: String,
    limits: Limits,
    minimum: u64,
    policy: TakeoverPolicy,
    state: watch::Sender<TakeoverState>,
}

impl Drop for TakeoverController {
    fn drop(&mut self) {
        self.state.send_replace(TakeoverState::Stopped);
    }
}

impl TakeoverController {
    /// Supply an independent, positive minimum revision. The controller also
    /// remembers its highest observed revision across local re-elections.
    ///
    /// # Errors
    /// Rejects invalid limits, directory names, floors and timer budgets.
    pub fn new(
        pool: PgPool,
        name: &str,
        limits: Limits,
        minimum: u64,
        policy: TakeoverPolicy,
    ) -> io::Result<Self> {
        Coordinator::new(limits)?;
        crate::directory::postgres::validate(name, policy.ttl)?;
        if minimum == 0
            || minimum > i64::MAX as u64
            || policy.poll.is_zero()
            || policy.poll > policy.ttl
            || policy.recovery_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(policy.recovery_timeout)
                .is_none()
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            pool,
            name: name.to_owned(),
            limits,
            minimum,
            policy,
            state: watch::channel(TakeoverState::Standby { last_error: None }).0,
        })
    }

    /// Observe the most recent state, including Stopped after task cancellation.
    pub fn subscribe(&self) -> watch::Receiver<TakeoverState> {
        self.state.subscribe()
    }

    /// Wait for expiry, acquire, renew during recovery and run the returned
    /// service only after every historic room has a live, newer owner.
    /// The callback must restore authoritative checkpoints and arrange node
    /// heartbeats. Return a future owning listeners and tasks. Losing the term
    /// drops that future and retires all directory clones, including idle RPCs.
    /// Do not detach application tasks that could outlive the future.
    ///
    /// # Errors
    /// Missing, invalid or rolled-back state and permanent callback failures
    /// stop the controller. Transient failures and service exits retry after
    /// the poll delay. Cancellation returns successfully.
    pub async fn run<R, S>(
        self,
        stop: CancellationToken,
        recover: impl FnMut(Coordinator, Vec<Owner>) -> R,
    ) -> io::Result<()>
    where
        R: Future<Output = io::Result<S>>,
        S: Future<Output = io::Result<()>>,
    {
        let this = &self;
        self.drive(
            stop,
            |floor| async move {
                let leader = Coordinator::postgres(
                    this.pool.clone(),
                    &this.name,
                    this.limits,
                    OpenMode::Resume(floor),
                    this.policy.ttl,
                )
                .await?;
                Ok((leader.clone(), leader))
            },
            recover,
        )
        .await
    }

    /// As [Self::run], using a trusted realm roster and scoped node identities.
    /// Roster validation occurs inside the election transaction.
    pub async fn run_realm<R, S>(
        self,
        realm: u32,
        nodes: Vec<WorldNode>,
        stop: CancellationToken,
        recover: impl FnMut(Realm, Vec<Owner>) -> R,
    ) -> io::Result<()>
    where
        R: Future<Output = io::Result<S>>,
        S: Future<Output = io::Result<()>>,
    {
        let this = &self;
        let roster = &nodes;
        self.drive(
            stop,
            |floor| async move {
                let live = Realm::postgres(
                    realm,
                    this.limits,
                    roster.clone(),
                    this.pool.clone(),
                    &this.name,
                    OpenMode::Resume(floor),
                    this.policy.ttl,
                )
                .await?;
                Ok((live.directory.clone(), live))
            },
            recover,
        )
        .await
    }

    async fn drive<H, A, R, S>(
        &self,
        stop: CancellationToken,
        open: impl Fn(u64) -> A,
        mut recover: impl FnMut(H, Vec<Owner>) -> R,
    ) -> io::Result<()>
    where
        A: Future<Output = io::Result<(Coordinator, H)>>,
        R: Future<Output = io::Result<S>>,
        S: Future<Output = io::Result<()>>,
    {
        let mut floor = self.minimum;
        let mut last_term = 0;
        loop {
            let attempt = async {
                let (leader, handle) = open(floor).await?;
                let authority = leader.authority().ok_or(ErrorKind::Unsupported)?;
                let retired = authority.retired.clone();
                let _retire = retired.clone().drop_guard();
                let term = leader.leadership_term().ok_or(ErrorKind::Unsupported)?;
                if term <= last_term {
                    return Err(ErrorKind::InvalidData.into());
                }
                last_term = term;
                floor = floor.max(leader.stats()?.revision);
                leader.lock()?.recovering = true;
                let previous = leader.owners()?;
                self.state.send_replace(TakeoverState::Recovering {
                    term,
                    rooms: previous.len(),
                });
                let service = async {
                    let (serve, revision) = timeout(self.policy.recovery_timeout, async {
                        let serve = recover(handle, previous.clone()).await?;
                        leader.renew_leadership().await?;
                        let revision = leader.finish_recovery(&previous).await?;
                        io::Result::Ok((serve, revision))
                    })
                    .await??;
                    leader.check_retired()?;
                    self.state
                        .send_replace(TakeoverState::Serving { term, revision });
                    serve.await?;
                    Err(ErrorKind::UnexpectedEof.into())
                };
                // Include gate contention in the renewal deadline. Do not
                // keep advertising readiness while an RPC stalls in storage.
                let renew = async {
                    let period = self.policy.ttl / 3;
                    loop {
                        sleep(period).await;
                        timeout(period, leader.renew_leadership()).await??;
                    }
                };
                let result: io::Result<()> = tokio::select! {
                    biased;
                    ()=retired.cancelled()=>Err(ErrorKind::NotConnected.into()),
                    result=renew=>result,
                    result=service=>result,
                };
                retired.cancel();
                // Only successful publication advances the in-memory revision.
                let directory = leader.0.lock().map_err(|_| ErrorKind::InvalidData)?;
                floor = floor.max(directory.revision);
                result
            };
            let result = tokio::select! {
                biased;
                ()=stop.cancelled()=>return Ok(()),
                result=attempt=>result,
            };
            let Err(error) = result else { return Ok(()) };
            let standby = TakeoverState::Standby {
                last_error: Some(error.kind()),
            };
            if *self.state.borrow() != standby {
                self.state.send_replace(standby);
            }
            if !matches!(
                error.kind(),
                ErrorKind::WouldBlock
                    | ErrorKind::TimedOut
                    | ErrorKind::NotConnected
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::Interrupted
                    | ErrorKind::Other
            ) {
                return Err(error);
            }
            tokio::select! {
                ()=stop.cancelled()=>return Ok(()),
                ()=sleep(self.policy.poll)=>{}
            }
        }
    }
}
