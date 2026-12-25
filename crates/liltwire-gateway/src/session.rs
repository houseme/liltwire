//! Single owner for frontend I/O and the current backend. A Reserve handshake
//! occurs outside this task, so a slow candidate never stalls the active link.

use crate::{Gateway, Plan, Quarantine, Registration, wire::Message};
use liltwire::{Policy, TcpSession};
use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::atomic::Ordering::Relaxed,
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, timeout, timeout_at},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Link(TcpSession);

impl Link {
    pub(super) async fn connect(gateway: &Gateway, addr: SocketAddr) -> io::Result<Self> {
        Ok(Self(gateway.connect_backend(addr).await?))
    }

    pub(super) fn send(&mut self, msg: Message) -> io::Result<()> {
        self.0.try_send(msg.encode()?, Policy::Required)?;
        Ok(())
    }

    async fn recv(&mut self) -> io::Result<Message> {
        let body = self.0.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
        Message::decode(body)
    }

    pub(super) async fn expect(&mut self, msg: Message) -> io::Result<()> {
        match self.recv().await? {
            actual if actual == msg => Ok(()),
            Message::Rejected => Err(io::Error::new(
                ErrorKind::ConnectionRefused,
                "backend rejected operation",
            )),
            _ => Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected backend control message",
            )),
        }
    }
}

pub(super) struct Transfer {
    pub(super) plan: Plan,
    pub(super) target: Link,
    pub(super) reply: oneshot::Sender<io::Result<()>>,
}

struct Relay {
    registration: Registration,
    front: Front,
    current: Link,
    // The frontend retains both budgets when its backend is replaced.
    messages: Option<Bucket>,
    bytes: Option<Bucket>,
}

// One second of burst capacity. Express credit in billionths of a token
// so even sub-millisecond requests accumulate the exact fractional refill.
struct Bucket {
    rate: u64,
    credit: u128,
    updated: Instant,
}

impl Bucket {
    const SECOND: u128 = Duration::from_secs(1).as_nanos();

    fn new(rate: u64) -> Self {
        Self {
            rate,
            credit: u128::from(rate) * Self::SECOND,
            updated: Instant::now(),
        }
    }

    fn allows(&mut self, cost: u64) -> bool {
        let now = Instant::now();
        let elapsed = (now - self.updated).as_nanos().min(Self::SECOND);
        self.updated = now;
        let rate = u128::from(self.rate);
        let available = (self.credit + elapsed * rate).min(Self::SECOND * rate);
        let cost = u128::from(cost) * Self::SECOND;
        self.credit = available.saturating_sub(cost);
        available >= cost
    }
}

pub(super) async fn run(
    registration: Registration,
    mut front: Front,
    addr: SocketAddr,
    mut commands: mpsc::Receiver<Transfer>,
) -> io::Result<()> {
    let signal = match &mut front {
        Front::Messages { attached, .. } => attached.take(),
        Front::Stream(_) => None,
    };
    let now = Instant::now();
    let mut deadline = now + CONNECT_TIMEOUT;
    if let Some((limit, _)) = &signal {
        deadline = deadline.min(*limit);
        if deadline <= now {
            return Err(ErrorKind::TimedOut.into());
        }
    }
    let current = timeout_at(deadline, async {
        let mut backend = Link::connect(&registration.gateway, addr).await?;
        tracing::debug!(
            gateway.connection = registration.id,
            gateway.epoch = 1u64,
            "attaching upstream session"
        );
        backend.send(Message::Attach {
            id: registration.id,
            epoch: 1,
        })?;
        match backend.recv().await? {
            Message::Attached => Ok(Some(backend)),
            // An application refusal confirms that the link is responsive.
            Message::Rejected => Ok(None),
            _ => Err(io::Error::new(ErrorKind::InvalidData, "expected Attached")),
        }
    })
    .await
    .unwrap_or_else(|_| Err(ErrorKind::TimedOut.into()));
    registration.observe_attachment(current.as_ref().err());
    let current = current?.ok_or_else(|| {
        io::Error::new(ErrorKind::ConnectionRefused, "backend rejected operation")
    })?;
    if let Some((_, signal)) = signal {
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        signal.send(()).map_err(|_| ErrorKind::ConnectionAborted)?;
    }
    let limits = registration.gateway.0.limits;
    let mut relay = Relay {
        registration,
        front,
        current,
        messages: limits
            .messages_per_second
            .map(|rate| Bucket::new(rate.into())),
        bytes: limits.bytes_per_second.map(Bucket::new),
    };
    loop {
        tokio::select! {
            Some(change)=commands.recv()=>relay.transfer(change).await?,
            live=relay.forward_one()=>if !live? {return Ok(())},
        }
    }
}

impl Relay {
    // Either receive can be cancelled without consuming a partial frame.
    // Once a receive completes, admission is synchronous.
    async fn forward_one(&mut self) -> io::Result<bool> {
        tokio::select! {
            from_client=self.front.recv()=>match from_client?{
                Some(data)=>self.forward_client(data)?,
                None=>return Ok(false),
            },
            from_server=self.current.recv()=>self.deliver(from_server?)?,
        }
        Ok(true)
    }

    fn forward_client(&mut self, data: bytes::Bytes) -> io::Result<()> {
        let inner = &self.registration.gateway.0;
        let len = data.len() as u64;
        if self.messages.as_mut().is_some_and(|b| !b.allows(1))
            || self.bytes.as_mut().is_some_and(|b| !b.allows(len))
        {
            inner.rate_limited_sessions.fetch_add(1, Relaxed);
            return Err(crate::busy("client traffic limit exceeded"));
        }
        self.current.send(Message::Data(data))?;
        inner.client_messages.fetch_add(1, Relaxed);
        inner.client_bytes.fetch_add(len, Relaxed);
        Ok(())
    }

    fn deliver(&mut self, message: Message) -> io::Result<()> {
        let Message::Data(body) = message else {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "expected application data",
            ));
        };
        let len = body.len() as u64;
        self.front.send(body)?;
        let inner = &self.registration.gateway.0;
        inner.server_messages.fetch_add(1, Relaxed);
        inner.server_bytes.fetch_add(len, Relaxed);
        Ok(())
    }

    // Until the snapshot arrives, earlier inputs can still produce replies.
    // Deliver them before the destination is allowed to emit any output.
    async fn freeze(&mut self) -> io::Result<Message> {
        self.current.send(Message::Freeze)?;
        loop {
            match self.current.recv().await? {
                Message::Snapshot(snapshot) => return Ok(Message::Restore(snapshot)),
                Message::Rejected => return Err(ErrorKind::ConnectionRefused.into()),
                msg => self.deliver(msg)?,
            }
        }
    }

    // A timeout can leave a late snapshot ahead of Resumed on the source stream.
    // Discard that snapshot because the uncommitted candidate has already been dropped.
    async fn resume(&mut self) -> io::Result<()> {
        self.current.send(Message::Resume)?;
        loop {
            match self.current.recv().await? {
                Message::Resumed => return Ok(()),
                Message::Snapshot(_) => continue,
                msg => self.deliver(msg)?,
            }
        }
    }

    async fn transfer(&mut self, change: Transfer) -> io::Result<()> {
        let Transfer {
            mut plan,
            mut target,
            reply,
        } = change;
        if Instant::now() >= plan.deadline || reply.is_closed() {
            drop(plan);
            let _ = reply.send(Err(ErrorKind::TimedOut.into()));
            return Ok(());
        }
        // The same bounded frontend stays attached throughout the pause.
        let pause_end = (Instant::now() + plan.pause).min(plan.deadline);
        plan.quarantine = Quarantine::Source;
        let prepared = timeout_at(pause_end, async {
            let snapshot = self.freeze().await?;
            target.send(snapshot)?;
            target.expect(Message::Restored).await?;
            plan.commit(&mut self.registration, pause_end, &reply)
        })
        .await
        .unwrap_or_else(|_| Err(ErrorKind::TimedOut.into()));
        if let Err(error) = prepared {
            drop(target);
            // Restoring service may still be necessary after the run missed
            // its SLA. It must never turn a missed deadline into a success.
            timeout(CONNECT_TIMEOUT, self.resume()).await??;
            plan.quarantine = Quarantine::None;
            drop(plan);
            let _ = reply.send(Err(error));
            return Ok(());
        }

        // Commit is irreversible. Never resume the old side if confirmation is lost.
        target.send(Message::Activate)?;
        match timeout_at(pause_end, target.expect(Message::Active)).await {
            Ok(Ok(())) => plan.quarantine = Quarantine::Source,
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                let _ = reply.send(Err(ErrorKind::TimedOut.into()));
                return Err(ErrorKind::TimedOut.into());
            }
        }
        let late = Instant::now() >= pause_end;
        let mut retired = std::mem::replace(&mut self.current, target);
        // Keep forwarding to the active owner even if old cleanup is slow.
        let cleanup = async {
            retired.send(Message::Release)?;
            retired.expect(Message::Released).await
        };
        let wait = timeout_at(plan.deadline, cleanup);
        tokio::pin!(wait);
        let result = loop {
            tokio::select! {
                biased;
                ack=&mut wait=>break ack.unwrap_or_else(|_|Err(ErrorKind::TimedOut.into())),
                live=self.forward_one()=>if !live? {return Err(ErrorKind::ConnectionAborted.into())},
            }
        };
        if result.is_ok() {
            plan.quarantine = Quarantine::None;
        }
        drop(plan);
        let _ = reply.send(if late {
            Err(ErrorKind::TimedOut.into())
        } else {
            result
        });
        Ok(())
    }
}

pub(super) enum Front {
    Stream(Box<TcpSession>),
    Messages {
        incoming: mpsc::Receiver<bytes::Bytes>,
        outgoing: mpsc::Sender<bytes::Bytes>,
        attached: Option<(Instant, oneshot::Sender<()>)>,
    },
}

impl Front {
    async fn recv(&mut self) -> io::Result<Option<bytes::Bytes>> {
        match self {
            Self::Stream(stream) => stream.recv().await,
            Self::Messages { incoming, .. } => Ok(incoming.recv().await),
        }
    }
    fn send(&mut self, body: bytes::Bytes) -> io::Result<()> {
        match self {
            Self::Stream(stream) => stream.try_send(body, Policy::Required).map(|_| ()),
            Self::Messages { outgoing, .. } => outgoing.try_send(body).map_err(|_| {
                io::Error::new(ErrorKind::BrokenPipe, "frontend queue closed or full")
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Bucket;
    use std::time::Duration;
    use tokio::time::advance;

    #[tokio::test(start_paused = true)]
    async fn budget_preserves_fractional_credit_and_caps_idle_bursts() {
        let mut bucket = Bucket::new(4);
        assert!(bucket.allows(4));
        advance(Duration::from_millis(375)).await;
        assert!(bucket.allows(1));
        advance(Duration::from_millis(125)).await;
        assert!(bucket.allows(1));
        advance(Duration::from_secs(10)).await;
        assert!(bucket.allows(4));
        assert!(!bucket.allows(1));

        let mut largest = Bucket::new(u64::MAX);
        advance(Duration::from_secs(2)).await;
        assert!(largest.allows(u64::MAX));
        assert!(!largest.allows(1));
    }
}
