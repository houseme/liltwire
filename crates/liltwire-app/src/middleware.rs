//! Command filters and module lifecycle hooks. All command filters and the
//! final handler share the same per-player execution lane and deadline.
use crate::{Context, DEADLINE, Failure, MAX_BODY};
use bytes::Bytes;
use futures_util::FutureExt;
use liltwire_gateway::identity::PlayerSession;
use std::{borrow::Cow, io, panic::AssertUnwindSafe, pin::Pin};
use tokio::time::timeout;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type ResultBytes = Result<Bytes, Failure>;
pub(crate) type Handler =
    Box<dyn Fn(Context, Bytes) -> BoxFuture<'static, ResultBytes> + Send + Sync>;

/// A global or route-local filter. Use `async fn handle` when implementing.
/// Call `next.run(payload).await` to continue, or return immediately to short
/// circuit. The result contains the Postcard response body or a stable failure.
/// A timeout cancels the chain. Use drop guards for cancellation cleanup.
pub trait Middleware: Send + Sync + 'static {
    /// Inspect the authenticated request and either consume the continuation or return a result directly.
    fn handle(
        &self,
        ctx: &Context,
        payload: Bytes,
        next: Next<'_>,
    ) -> impl Future<Output = Result<Bytes, Failure>> + Send;
}

pub(crate) trait Layer: Send + Sync {
    fn call<'a>(
        &'a self,
        ctx: &'a Context,
        payload: Bytes,
        next: Next<'a>,
    ) -> BoxFuture<'a, ResultBytes>;
}
impl<M: Middleware> Layer for M {
    fn call<'a>(
        &'a self,
        ctx: &'a Context,
        payload: Bytes,
        next: Next<'a>,
    ) -> BoxFuture<'a, ResultBytes> {
        Box::pin(self.handle(ctx, payload, next))
    }
}

/// Single-use continuation. ID, ownership and sequence remain bound to the
/// authenticated command even when a filter replaces the payload.
pub struct Next<'a> {
    pub(crate) ctx: &'a Context,
    pub(crate) session: &'a PlayerSession,
    pub(crate) global: &'a [Box<dyn Layer>],
    pub(crate) local: &'a [Box<dyn Layer>],
    pub(crate) handler: &'a Handler,
}

impl Next<'_> {
    /// Continue with a typed value visible only to downstream filters and the handler.
    /// A later value of the same type shadows it. Use newtypes for distinct roles.
    /// The same session and payload checks apply as in [Self::run].
    pub async fn run_with<T: Send + Sync + 'static>(
        self,
        payload: Bytes,
        value: T,
    ) -> Result<Bytes, Failure> {
        self.validate(&payload)?;
        let ctx = self.ctx.with_extension(value);
        self.advance(payload, Cow::Owned(ctx)).await
    }

    /// Recheck session validity and size limits before advancing to the next filter or handler.
    pub async fn run(self, payload: Bytes) -> Result<Bytes, Failure> {
        self.validate(&payload)?;
        let ctx = self.ctx;
        self.advance(payload, Cow::Borrowed(ctx)).await
    }

    fn validate(&self, payload: &Bytes) -> Result<(), Failure> {
        if !self.session.is_current() {
            return Err(Failure::Stale);
        }
        if payload.len() > MAX_BODY {
            return Err(Failure::Invalid);
        }
        Ok(())
    }

    // Move the extended context into the terminal handler. Only borrowed
    // contexts need a clone to outlive the middleware call.
    async fn advance(mut self, payload: Bytes, ctx: Cow<'_, Context>) -> Result<Bytes, Failure> {
        let layer = if let Some((head, rest)) = self.global.split_first() {
            self.global = rest;
            head
        } else if let Some((head, rest)) = self.local.split_first() {
            self.local = rest;
            head
        } else {
            return (self.handler)(ctx.into_owned(), payload).await;
        };
        let next = Next { ctx: &ctx, ..self };
        let reply = layer.call(&ctx, payload, next).await?;
        if reply.len() > MAX_BODY {
            return Err(Failure::Internal);
        }
        Ok(reply)
    }
}

/// Immutable connection identity. Scene code must compare generations before
/// applying events from concurrently running session tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlayerInfo {
    /// Stable account identifier from the login verifier.
    pub player: u64,
    /// Connection incarnation. Ignore an older disconnect after a replacement connects.
    pub generation: u64,
    /// Room or authorization scope checked by the host.
    pub room: u64,
}

/// Attach with `Routes::lifecycle` or `WorldBuilder::lifecycle`. Start hooks run
/// in registration order. Stop runs in reverse order, including on rollback.
/// Each start and stop has a five second deadline. A failed start must clean
/// up its own partial work. Player notifications must be fast and nonblocking.
/// A replacement generates a new connected event. An obsolete session's
/// eventual drop never disconnects the new owner.
pub trait Lifecycle: Send + Sync + 'static {
    /// Acquire module resources before admission. A failed start owns its partial cleanup.
    fn start(&self) -> impl Future<Output = io::Result<()>> + Send {
        std::future::ready(Ok(()))
    }
    /// Release resources acquired by a successful start, after sessions drain.
    fn stop(&self) -> impl Future<Output = io::Result<()>> + Send {
        std::future::ready(Ok(()))
    }
    /// Receive a fast, synchronous notification for a newly authenticated generation.
    fn connected(&self, _player: PlayerInfo) {}
    /// Handle departure only when this generation was still the active owner.
    fn disconnected(&self, _player: PlayerInfo) {}
}

pub(crate) trait Hook: Send + Sync {
    fn start(&self) -> BoxFuture<'_, io::Result<()>>;
    fn stop(&self) -> BoxFuture<'_, io::Result<()>>;
    fn connected(&self, player: PlayerInfo);
    fn disconnected(&self, player: PlayerInfo);
}
impl<T: Lifecycle> Hook for T {
    fn start(&self) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(Lifecycle::start(self))
    }
    fn stop(&self) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(Lifecycle::stop(self))
    }
    fn connected(&self, player: PlayerInfo) {
        Lifecycle::connected(self, player)
    }
    fn disconnected(&self, player: PlayerInfo) {
        Lifecycle::disconnected(self, player)
    }
}

pub(crate) enum Phase {
    New,
    Running,
    // Persist progress if the host cancels start/stop. Calling stop again
    // finishes unwinding outstanding hooks without replaying completed stops.
    Cleanup(usize),
    Stopped,
}

// Poll the hook inside the unwind boundary, including construction of its
// future. A panic must follow the same rollback path as a returned error.
async fn lifecycle_call(call: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    timeout(DEADLINE, AssertUnwindSafe(call).catch_unwind())
        .await?
        .map_err(|_| io::Error::other("module lifecycle hook panicked"))?
}

impl Phase {
    pub(crate) async fn start(&mut self, hooks: &[Box<dyn Hook>]) -> io::Result<()> {
        match self {
            Self::Running => return Ok(()),
            Self::New => (),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "World has stopped",
                ));
            }
        }
        for (index, hook) in hooks.iter().enumerate() {
            // Only the preceding hooks completed startup. The current hook
            // owns cleanup of any work it began before failure or cancellation.
            *self = Self::Cleanup(index);
            if let Err(error) = lifecycle_call(async { hook.start().await }).await {
                let rollback = self.stop(hooks).await;
                return match rollback {
                    Ok(()) => Err(error),
                    Err(cleanup) => Err(io::Error::new(
                        error.kind(),
                        format!("start failed ({error}), rollback failed ({cleanup})"),
                    )),
                };
            }
        }
        *self = Self::Running;
        Ok(())
    }

    pub(crate) async fn stop(&mut self, hooks: &[Box<dyn Hook>]) -> io::Result<()> {
        let count = match self {
            Self::New | Self::Stopped => 0,
            Self::Running => hooks.len(),
            Self::Cleanup(count) => *count,
        };
        let mut first = None;
        for index in (0..count).rev() {
            // Include the in-flight hook until it returns. If the caller drops
            // this future, the next stop resumes here and skips completed hooks.
            *self = Self::Cleanup(index + 1);
            if let Err(err) = lifecycle_call(async { hooks[index].stop().await }).await {
                first.get_or_insert(err);
            }
        }
        *self = Self::Stopped;
        first.map_or(Ok(()), Err)
    }
}
