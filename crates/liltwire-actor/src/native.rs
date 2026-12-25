//! Native Tellus trees share the World lifecycle, not the async actor queue.
use super::{ActorError, ActorHandle, Exit, Fault, Monitor, Status, deadline};
use std::{
    cell::Cell,
    io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, OnceLock, atomic::Ordering::Relaxed},
    time::Duration,
};
use tellus::{
    Actor, ActorConfig, ActorContext, ActorRef, ActorSystem, AskError, Control, Incoming,
    MailboxCapacity, ReplyTo,
};
use tokio::sync::oneshot;

/// Typed request address for a managed Tellus root. Each request goes directly
/// to the native mailbox. Clones cannot stop the tree or bypass startup.
pub struct TellusRef<M> {
    root: Arc<OnceLock<ActorRef<M>>>,
    monitor: Monitor,
}

impl<M> Clone for TellusRef<M> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            monitor: self.monitor.clone(),
        }
    }
}

impl<M: Send + 'static> TellusRef<M> {
    /// Inspect the root's lifecycle and request counters.
    pub fn monitor(&self) -> Monitor {
        self.monitor.clone()
    }

    /// Submit a typed Tellus request. Timeouts and cancellation abandon the
    /// reply only. Even a queued request can still run. Reconcile writes by key.
    pub async fn ask<R: Send + 'static>(
        &self,
        wait: Duration,
        message: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, ActorError> {
        deadline(wait).ok_or(ActorError::InvalidTimeout)?;
        match self.monitor.status() {
            Status::Running => {}
            Status::Pending | Status::Restarting => return Err(ActorError::Unavailable),
            _ => return Err(ActorError::Closed),
        }
        let root = self.root.get().expect("published before Running");
        root.ask(wait, message).await.map_err(|error| match error {
            AskError::MailboxFull => {
                self.monitor.0.full.fetch_add(1, Relaxed);
                ActorError::Full
            }
            AskError::Timeout(_) => {
                self.monitor.0.ask_timeouts.fetch_add(1, Relaxed);
                ActorError::Timeout
            }
            AskError::ActorTerminated => ActorError::Closed,
            _ => ActorError::Failed,
        })
    }
}

// Delegate the native context unchanged, including timers, stash and children.
// ActorSystem::terminated alone cannot distinguish an init error from a stop.
struct Root<A: Actor> {
    actor: A,
    address: TellusRef<A::Message>,
    fault: Cell<Option<Fault>>,
    ended: Option<oneshot::Sender<Option<Fault>>>,
}

impl<A: Actor> Drop for Root<A> {
    fn drop(&mut self) {
        if let Some(ended) = self.ended.take() {
            let _ = ended.send(self.fault.get());
        }
    }
}

impl<A: Actor> Root<A> {
    fn failed(&self, fault: Fault) -> io::Error {
        self.fault.set(Some(fault));
        let monitor = &self.address.monitor;
        monitor.0.failures.fetch_add(1, Relaxed);
        monitor.transition(Status::Running, Status::Draining);
        io::Error::other("managed Tellus root failed")
    }
}

impl<A: Actor> Actor for Root<A> {
    type Message = A::Message;
    type Timers = A::Timers;
    type Stash = A::Stash;
    type State = A::State;
    type Error = io::Error;

    fn init(&self, ctx: &ActorContext<A::Message, A::Timers, A::Stash>) -> io::Result<A::State> {
        if self.address.monitor.status() != Status::Pending {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let state = catch_unwind(AssertUnwindSafe(|| self.actor.init(ctx)))
            .map_err(|_| self.failed(Fault::Panic))?
            .map_err(|_| self.failed(Fault::Init))?;
        self.address
            .root
            .set(ctx.self_ref().clone())
            .expect("root initialized once");
        self.address
            .monitor
            .transition(Status::Pending, Status::Running);
        Ok(state)
    }

    fn receive(
        &self,
        ctx: &ActorContext<A::Message, A::Timers, A::Stash>,
        incoming: Incoming<A::Message>,
        state: A::State,
    ) -> io::Result<Control<A::State>> {
        let monitor = &self.address.monitor;
        monitor.0.in_flight.store(true, Relaxed);
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            self.actor.receive(ctx, incoming, state)
        }));
        monitor.0.in_flight.store(false, Relaxed);
        let control = outcome
            .map_err(|_| self.failed(Fault::Panic))?
            .map_err(|_| self.failed(Fault::Handler))?;
        monitor.0.completed.fetch_add(1, Relaxed);
        if matches!(control, Control::Stop) {
            monitor.transition(Status::Running, Status::Draining);
        }
        Ok(control)
    }
}

/// Prepare a native Tellus root with a bounded ordinary mailbox. Call
/// [ActorHandle::start_ready] before sending requests. The root stops on
/// failure. Set child supervision and mailbox limits in its native context.
///
/// Shutdown stops the tree between messages. It does not flush pending
/// requests. The owner waits for Tellus to confirm all descendants stopped.
pub fn prepare_tellus<A>(
    actor: A,
    capacity: usize,
) -> io::Result<(TellusRef<A::Message>, ActorHandle)>
where
    A: Actor + Send + 'static,
    A::State: Send + 'static,
    A::Message: Send + 'static,
{
    let capacity = NonZeroUsize::new(capacity).ok_or(io::ErrorKind::InvalidInput)?;
    let monitor = Monitor::new(true);
    let service = TellusRef {
        root: Arc::default(),
        monitor: monitor.clone(),
    };
    let address = service.clone();
    let launch = Box::new(move || {
        let mut changes = address.monitor.0.status.subscribe();
        let exit = Exit {
            monitor: address.monitor.clone(),
            result: Status::Failed(Fault::Aborted),
        };
        let (ended, mut gone) = oneshot::channel();
        let root = Root {
            actor,
            address,
            fault: Cell::new(None),
            ended: Some(ended),
        };
        let config =
            ActorConfig::default().with_mailbox_capacity(MailboxCapacity::Bounded(capacity));
        let system = ActorSystem::with_config(root, config);
        Ok(tokio::spawn(async move {
            let mut exit = exit;
            // terminated consumes the system. Retain stop authority until a
            // shutdown request or until the root itself has been dropped.
            let result = tokio::select! {
                result = &mut gone => result,
                () = async { let _ = changes.wait_for(|s| *s == Status::Draining).await; } => {
                    system.stop();
                    gone.await
                }
            };
            if system.terminated().await.is_ok()
                && let Ok(fault) = result
            {
                exit.result = fault.map_or(Status::Stopped, Status::Failed);
            }
        }))
    });
    Ok((
        service,
        ActorHandle {
            launch: Some(launch),
            task: None,
            monitor,
        },
    ))
}
