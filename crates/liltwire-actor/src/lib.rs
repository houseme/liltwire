//! Local actors for message-driven services. Each task owns one state machine,
//! with bounded FIFO admission and at most one handler in progress.
//!
//! The optional `tellus` feature also hosts native Tellus trees. Use
//! `prepare_tellus` for synchronous roots and the native child, timer and
//! watch APIs. The native tree stops between messages without draining.
//!
//! ```
//! use liltwire_actor::{Actor, ActorConfig, Status, spawn};
//! use std::{io, time::Duration};
//!
//! struct Counter(u64);
//! impl Actor for Counter {
//!     type Message = u64;
//!     type Reply = u64;
//!     async fn handle(&mut self, add: u64) -> io::Result<u64> {
//!         self.0 = self.0.saturating_add(add);
//!         Ok(self.0)
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let (actor, mut owner) = spawn(ActorConfig::default(), || Ok(Counter(0)))?;
//! actor.tell(3)?;
//! assert_eq!(actor.ask(2, Duration::from_secs(1)).await?, 5);
//! owner.shutdown();
//! assert_eq!(owner.join().await, Status::Stopped);
//! # Ok(())
//! # }
//! ```
//!
//! An accepted message is volatile. Use durable idempotency keys for external
//! effects. A failed or timed-out call can have committed before losing its reply.

use futures_util::FutureExt;
#[cfg(feature = "tellus")]
mod native;
#[cfg(feature = "tellus")]
pub use native::{TellusRef, prepare_tellus};
use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
#[cfg(feature = "tellus")]
pub use tellus;
use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

/// An instance is exclusively owned by one task. No `Sync` bound is required.
pub trait Actor: Send + 'static {
    /// Bound the size of each message separately from the queue capacity.
    type Message: Send + 'static;
    /// For recoverable business errors use a `Result` as the reply type.
    type Reply: Send + 'static;

    /// Returning an I/O error, unwinding or exceeding the execution deadline
    /// retires the entire instance. Never block the Tokio worker. A timeout
    /// drops this future, so arrange cancellation-safe cleanup.
    fn handle(
        &mut self,
        message: Self::Message,
    ) -> impl Future<Output = io::Result<Self::Reply>> + Send;
}

/// Opt in only when the factory can rebuild authoritative state safely.
#[derive(Clone, Copy, Debug)]
pub struct RestartPolicy {
    /// Lifetime budget, including failed factory calls.
    pub max_restarts: u32,
    /// Fixed positive delay before each attempt.
    pub backoff: Duration,
}

/// Resource limits per actor. A full mailbox rejects new work immediately.
#[derive(Clone, Copy, Debug)]
pub struct ActorConfig {
    /// Pending messages, excluding the one executing.
    pub capacity: usize,
    /// Maximum cooperative execution time per message, including tells.
    pub handler_timeout: Duration,
    /// By default any failure permanently closes admission.
    pub restart: Option<RestartPolicy>,
}

impl Default for ActorConfig {
    fn default() -> Self {
        Self {
            capacity: 256,
            handler_timeout: Duration::from_secs(3),
            restart: None,
        }
    }
}

/// Unrecoverable fault of one actor instance. No message contents are exposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// The factory failed.
    Init,
    /// The handler returned an error.
    Handler,
    /// The factory or handler unwound.
    Panic,
    /// The handler exceeded its execution deadline.
    Timeout,
    /// The task was aborted or dropped without a normal exit.
    Aborted,
}

/// Only `Running` admits messages. Final states are sticky.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    /// Waiting for the owner to start.
    Pending,
    /// Accepting messages.
    Running,
    /// Previous instance failed, waiting for recovery.
    Restarting,
    /// Admission sealed, finishing accepted work.
    Draining,
    /// Graceful termination.
    Stopped,
    /// Terminal failure.
    Failed(Fault),
}

/// Errors visible to message producers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActorError {
    /// No capacity. The message was never admitted.
    Full,
    /// Pending startup or restarting. The message was never admitted.
    Unavailable,
    /// Draining or terminated. The message was never admitted.
    Closed,
    /// Zero or unrepresentable wait. The message was never admitted.
    InvalidTimeout,
    /// The reply deadline elapsed. A started handler may still finish.
    Timeout,
    /// No reply can arrive after admission. Reconcile any side effects.
    Failed,
}

impl std::fmt::Display for ActorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "actor {self:?}")
    }
}
impl std::error::Error for ActorError {}

/// Approximate concurrent snapshot. Totals span all instances of this actor.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Stats {
    /// Messages waiting for the handler.
    pub queued: usize,
    /// Whether one message is currently executing.
    pub in_flight: bool,
    /// Successful handler returns, including business-level refusals.
    pub completed: u64,
    /// Admission attempts rejected for lack of capacity.
    pub full: u64,
    /// Pending messages skipped on expiry, cancellation or instance loss.
    pub discarded: u64,
    /// Callers that observed an expired ask deadline.
    pub ask_timeouts: u64,
    /// Instances retired because execution exceeded the handler deadline.
    pub handler_timeouts: u64,
    /// Faults, including failed restarts.
    pub failures: u64,
    /// Factory invocations after the first.
    pub restarts: u64,
}

struct Shared {
    status: watch::Sender<Status>,
    tellus: bool,
    queued: AtomicUsize,
    in_flight: AtomicBool,
    completed: AtomicU64,
    full: AtomicU64,
    discarded: AtomicU64,
    ask_timeouts: AtomicU64,
    handler_timeouts: AtomicU64,
    failures: AtomicU64,
    restarts: AtomicU64,
}

/// Read-only observation independent of message type. Keeping a monitor does
/// not keep the mailbox open. It cannot consume messages or stop the task.
#[derive(Clone)]
pub struct Monitor(Arc<Shared>);

impl Monitor {
    fn new(tellus: bool) -> Self {
        Self(Arc::new(Shared {
            status: watch::Sender::new(Status::Pending),
            tellus,
            queued: AtomicUsize::new(0),
            in_flight: AtomicBool::new(false),
            completed: AtomicU64::new(0),
            full: AtomicU64::new(0),
            discarded: AtomicU64::new(0),
            ask_timeouts: AtomicU64::new(0),
            handler_timeouts: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
        }))
    }

    /// True for a native Tellus root. Its internal queue depth, discards,
    /// handler deadlines and child restart counts are not available here.
    pub fn is_tellus(&self) -> bool {
        self.0.tellus
    }

    /// Current lifecycle state.
    pub fn status(&self) -> Status {
        *self.0.status.borrow()
    }

    /// Counters contain no message, player or error data.
    pub fn stats(&self) -> Stats {
        Stats {
            queued: self.0.queued.load(Relaxed),
            in_flight: self.0.in_flight.load(Relaxed),
            completed: self.0.completed.load(Relaxed),
            full: self.0.full.load(Relaxed),
            discarded: self.0.discarded.load(Relaxed),
            ask_timeouts: self.0.ask_timeouts.load(Relaxed),
            handler_timeouts: self.0.handler_timeouts.load(Relaxed),
            failures: self.0.failures.load(Relaxed),
            restarts: self.0.restarts.load(Relaxed),
        }
    }

    /// Wait through restarts. Late observers receive the same terminal status.
    pub async fn terminated(&self) -> Status {
        let mut changes = self.0.status.subscribe();
        *changes
            .wait_for(|s| matches!(s, Status::Stopped | Status::Failed(_)))
            .await
            .expect("monitor holds the sender")
    }

    fn transition(&self, from: Status, to: Status) -> bool {
        self.0.status.send_if_modified(|status| {
            if *status != from {
                return false;
            }
            *status = to;
            true
        })
    }
}

struct Envelope<A: Actor> {
    message: A::Message,
    reply: Option<(Instant, oneshot::Sender<A::Reply>)>,
}

/// Cloneable typed address. Dropping the last address lets the owner drain.
pub struct ActorRef<A: Actor> {
    tx: mpsc::Sender<Envelope<A>>,
    monitor: Monitor,
}

impl<A: Actor> Clone for ActorRef<A> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            monitor: self.monitor.clone(),
        }
    }
}

impl<A: Actor> ActorRef<A> {
    /// Observe the actor without holding an address.
    pub fn monitor(&self) -> Monitor {
        self.monitor.clone()
    }

    /// Success indicates admission only. Never waits for free capacity.
    pub fn tell(&self, message: A::Message) -> Result<(), ActorError> {
        self.enqueue(Envelope {
            message,
            reply: None,
        })
    }

    /// Bound queueing plus response time. Cancelling this wait lets the owner
    /// skip a still-pending request. It cannot roll back a started handler.
    pub async fn ask(&self, message: A::Message, wait: Duration) -> Result<A::Reply, ActorError> {
        let until = deadline(wait).ok_or(ActorError::InvalidTimeout)?;
        let (reply, receive) = oneshot::channel();
        self.enqueue(Envelope {
            message,
            reply: Some((until, reply)),
        })?;
        match timeout_at(until, receive).await {
            Ok(result) if Instant::now() < until => result.map_err(|_| ActorError::Failed),
            _ => {
                self.monitor.0.ask_timeouts.fetch_add(1, Relaxed);
                Err(ActorError::Timeout)
            }
        }
    }

    fn enqueue(&self, envelope: Envelope<A>) -> Result<(), ActorError> {
        let shared = &self.monitor.0;
        // Seal and enqueue share the same lock. Never call application code
        // (including a rejected message's destructor) with this guard held.
        let status = shared.status.borrow();
        match *status {
            Status::Running => {}
            Status::Pending | Status::Restarting => return Err(ActorError::Unavailable),
            _ => return Err(ActorError::Closed),
        }
        let permit = self.tx.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                shared.full.fetch_add(1, Relaxed);
                ActorError::Full
            }
            mpsc::error::TrySendError::Closed(_) => ActorError::Closed,
        })?;
        shared.queued.fetch_add(1, Relaxed);
        permit.send(envelope);
        Ok(())
    }
}

type Launch = Box<dyn FnOnce() -> io::Result<JoinHandle<()>> + Send>;

/// Unique lifecycle owner. Retain until joined. Dropping it aborts the async
/// task or requests a native Tellus stop, which can lose accepted work.
pub struct ActorHandle {
    launch: Option<Launch>,
    task: Option<JoinHandle<()>>,
    monitor: Monitor,
}

impl ActorHandle {
    /// Launch once inside a Tokio runtime with time enabled. For native
    /// Tellus roots use [Self::start_ready] to await initialization.
    pub fn start(&mut self) -> io::Result<()> {
        tokio::runtime::Handle::try_current().map_err(io::Error::other)?;
        let launch = self.launch.take().ok_or(io::ErrorKind::AlreadyExists)?;
        self.task = Some(launch()?);
        Ok(())
    }

    /// Launch and wait for initialization. Cancelling the wait requests shutdown.
    pub async fn start_ready(&mut self) -> io::Result<()> {
        self.start()?;
        if !self.monitor.is_tellus() {
            return Ok(());
        }
        struct Starting<'a>(Option<&'a mut ActorHandle>);
        impl Drop for Starting<'_> {
            fn drop(&mut self) {
                if let Some(owner) = self.0.take() {
                    owner.shutdown();
                }
            }
        }
        let mut changes = self.monitor.0.status.subscribe();
        let mut guard = Starting(Some(self));
        let status = *changes
            .wait_for(|s| *s != Status::Pending)
            .await
            .expect("owner holds the sender");
        if status != Status::Running {
            return Err(io::Error::other("actor failed to initialize"));
        }
        guard.0 = None;
        Ok(())
    }

    /// Immediately seal every address. A failed instance never restarts after
    /// this request. Finish with [Self::join].
    pub fn shutdown(&mut self) {
        if self.launch.take().is_some() {
            self.monitor.0.status.send_replace(Status::Stopped);
        } else {
            self.monitor.0.status.send_if_modified(|s| {
                if matches!(s, Status::Pending | Status::Running | Status::Restarting) {
                    *s = Status::Draining;
                    return true;
                }
                false
            });
        }
    }

    /// Seal admission and request cancellation, even with work outstanding.
    /// Tellus can only stop between callbacks. Its supervisor must stay alive
    /// until the native root and its children have actually terminated.
    /// Await [Self::join] before handing off ownership or closing dependencies.
    pub fn abort(&mut self) {
        self.shutdown();
        if !self.monitor.is_tellus()
            && let Some(task) = &self.task
        {
            task.abort();
        }
    }

    /// Wait for task cleanup. Cancellation is safe, repeat with the same owner.
    /// An unstarted owner returns `Pending` immediately.
    pub async fn join(&mut self) -> Status {
        if let Some(task) = &mut self.task {
            let _ = task.await;
            self.task = None;
        }
        self.monitor.status()
    }
}

impl Drop for ActorHandle {
    fn drop(&mut self) {
        self.abort();
    }
}

fn deadline(wait: Duration) -> Option<Instant> {
    if wait.is_zero() {
        None
    } else {
        Instant::now().checked_add(wait)
    }
}

/// Build a sealed mailbox for a lifecycle-managed service. The factory must
/// be fast, synchronous and safe to invoke on every configured restart.
pub fn prepare<A: Actor>(
    config: ActorConfig,
    mut init: impl FnMut() -> io::Result<A> + Send + 'static,
) -> io::Result<(ActorRef<A>, ActorHandle)> {
    if !(1..=Semaphore::MAX_PERMITS).contains(&config.capacity)
        || deadline(config.handler_timeout).is_none()
        || config
            .restart
            .is_some_and(|r| r.max_restarts == 0 || deadline(r.backoff).is_none())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid actor limits",
        ));
    }
    let monitor = Monitor::new(false);
    let changes = monitor.0.status.subscribe();
    let (tx, queue) = mpsc::channel(config.capacity);
    let address = ActorRef {
        tx,
        monitor: monitor.clone(),
    };
    let state = monitor.clone();
    let launch: Launch = Box::new(move || {
        let mut exit = Exit {
            monitor: state.clone(),
            result: Status::Failed(Fault::Aborted),
        };
        let actor = match catch_unwind(AssertUnwindSafe(&mut init)) {
            Ok(Ok(actor)) => actor,
            Ok(Err(err)) => {
                exit.result = Status::Failed(Fault::Init);
                state.0.failures.fetch_add(1, Relaxed);
                return Err(err);
            }
            Err(_) => {
                exit.result = Status::Failed(Fault::Panic);
                state.0.failures.fetch_add(1, Relaxed);
                return Err(io::Error::other("actor initialization panicked"));
            }
        };
        state.0.status.send_replace(Status::Running);
        Ok(tokio::spawn(async move {
            let mut exit = exit;
            exit.result = run(actor, init, config, state, queue, changes).await;
        }))
    });
    Ok((
        address,
        ActorHandle {
            launch: Some(launch),
            task: None,
            monitor,
        },
    ))
}

/// Prepare and start an actor immediately. The first factory error fails startup.
pub fn spawn<A: Actor>(
    config: ActorConfig,
    init: impl FnMut() -> io::Result<A> + Send + 'static,
) -> io::Result<(ActorRef<A>, ActorHandle)> {
    let (address, mut owner) = prepare(config, init)?;
    owner.start()?;
    Ok((address, owner))
}

// Captured before the first poll, so even an immediate abort wakes observers.
struct Exit {
    monitor: Monitor,
    result: Status,
}

impl Drop for Exit {
    fn drop(&mut self) {
        let shared = &self.monitor.0;
        // Synchronize with the last admitted sender even on task cancellation.
        self.monitor.transition(Status::Running, Status::Draining);
        if self.result == Status::Failed(Fault::Aborted) {
            shared.failures.fetch_add(1, Relaxed);
        }
        let lost = shared.queued.swap(0, Relaxed);
        shared.in_flight.store(false, Relaxed);
        shared.discarded.fetch_add(lost as u64, Relaxed);
        shared.status.send_replace(self.result);
    }
}

async fn run<A: Actor>(
    mut actor: A,
    mut init: impl FnMut() -> io::Result<A>,
    config: ActorConfig,
    monitor: Monitor,
    mut queue: mpsc::Receiver<Envelope<A>>,
    mut changes: watch::Receiver<Status>,
) -> Status {
    let shared = &monitor.0;
    loop {
        let next = tokio::select! {
            biased;
            _ = changes.wait_for(|s| *s == Status::Draining), if !queue.is_closed() => {
                queue.close();
                continue;
            }
            next = queue.recv() => next,
        };
        let Some(Envelope { message, reply }) = next else {
            return Status::Stopped;
        };
        shared.queued.fetch_sub(1, Relaxed);
        if reply
            .as_ref()
            .is_some_and(|(until, tx)| tx.is_closed() || Instant::now() >= *until)
        {
            shared.discarded.fetch_add(1, Relaxed);
            continue;
        }

        // Construct and poll the handler inside the unwind boundary.
        let call = AssertUnwindSafe(async { actor.handle(message).await }).catch_unwind();
        shared.in_flight.store(true, Relaxed);
        let result = timeout(config.handler_timeout, call).await;
        shared.in_flight.store(false, Relaxed);
        let mut fault = match result {
            Ok(Ok(Ok(value))) => {
                shared.completed.fetch_add(1, Relaxed);
                if let Some((_, tx)) = reply {
                    let _ = tx.send(value);
                }
                continue;
            }
            Ok(Ok(Err(_))) => Fault::Handler,
            Ok(Err(_)) => Fault::Panic,
            Err(_) => {
                shared.handler_timeouts.fetch_add(1, Relaxed);
                Fault::Timeout
            }
        };
        shared.failures.fetch_add(1, Relaxed);
        let Some(policy) = config
            .restart
            .filter(|r| shared.restarts.load(Relaxed) < u64::from(r.max_restarts))
        else {
            monitor.transition(Status::Running, Status::Draining);
            return Status::Failed(fault);
        };
        if !monitor.transition(Status::Running, Status::Restarting) {
            return Status::Failed(fault);
        }
        // Admission is sealed. No pending message may cross into a new instance.
        drop(reply);
        drop(actor);
        while let Ok(pending) = queue.try_recv() {
            shared.queued.fetch_sub(1, Relaxed);
            shared.discarded.fetch_add(1, Relaxed);
            drop(pending);
        }
        loop {
            if queue.is_closed() || shared.restarts.load(Relaxed) >= u64::from(policy.max_restarts)
            {
                return Status::Failed(fault);
            }
            tokio::select! {
                biased;
                _ = changes.wait_for(|s| *s == Status::Draining) => return Status::Failed(fault),
                // No senders can enter while restarting. EOF means the last
                // address was dropped, so there is no need to rebuild state.
                _ = queue.recv() => return Status::Failed(fault),
                _ = sleep(policy.backoff) => {}
            }
            shared.restarts.fetch_add(1, Relaxed);
            fault = match catch_unwind(AssertUnwindSafe(&mut init)) {
                Ok(Ok(next)) => {
                    if !monitor.transition(Status::Restarting, Status::Running) {
                        return Status::Failed(fault);
                    }
                    actor = next;
                    break;
                }
                Ok(Err(_)) => Fault::Init,
                Err(_) => Fault::Panic,
            };
            shared.failures.fetch_add(1, Relaxed);
        }
    }
}
