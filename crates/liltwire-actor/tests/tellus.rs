#![cfg(feature = "tellus")]

use liltwire_actor::{
    ActorError, Fault, Status, prepare_tellus,
    tellus::{Actor, ActorContext, Control, Incoming, ReplyTo, Unstashed, Untimed},
};
use std::{io, time::Duration};

const WAIT: Duration = Duration::from_secs(1);
enum Command {
    Add(u64, ReplyTo<u64>),
    Fail(ReplyTo<u64>),
    Panic(ReplyTo<u64>),
    Hold(ReplyTo<u64>),
}

struct Sum;
impl Actor for Sum {
    type Message = Command;
    type State = (u64, Option<ReplyTo<u64>>);
    type Timers = Untimed;
    type Stash = Unstashed;
    type Error = io::Error;

    fn init(&self, _: &ActorContext<Command>) -> io::Result<Self::State> {
        Ok((0, None))
    }

    fn receive(
        &self,
        _: &ActorContext<Command>,
        incoming: Incoming<Command>,
        mut state: Self::State,
    ) -> io::Result<Control<Self::State>> {
        match incoming {
            Incoming::Message(Command::Add(n, r)) => {
                state.0 += n;
                r.reply(state.0);
            }
            Incoming::Message(Command::Hold(r)) => state.1 = Some(r),
            Incoming::Message(Command::Fail(_r)) => return Err(io::Error::other("injected")),
            Incoming::Message(Command::Panic(_r)) => panic!("injected"),
            Incoming::Terminated(_) => {}
        }
        Ok(Control::Continue(state))
    }
}

#[tokio::test(start_paused = true)]
async fn native_requests_use_one_bounded_mailbox_and_report_deadlines() -> io::Result<()> {
    assert!(prepare_tellus(Sum, 0).is_err());
    let (service, mut owner) = prepare_tellus(Sum, 1)?;
    let monitor = service.monitor();
    assert_eq!(
        service.ask(WAIT, Command::Hold).await,
        Err(ActorError::Unavailable)
    );
    owner.start_ready().await?;
    assert_eq!(monitor.status(), Status::Running);
    let (first, second) = tokio::join!(biased;
        service.ask(WAIT, |r| Command::Add(2, r)),
        service.ask(WAIT, |r| Command::Add(99, r)));
    assert_eq!(first, Ok(2));
    assert_eq!(second, Err(ActorError::Full));
    assert_eq!(
        service.ask(Duration::ZERO, Command::Hold).await,
        Err(ActorError::InvalidTimeout)
    );
    assert_eq!(
        service.ask(WAIT, Command::Hold).await,
        Err(ActorError::Timeout)
    );
    assert_eq!(service.ask(WAIT, |r| Command::Add(3, r)).await, Ok(5));
    owner.shutdown();
    assert_eq!(
        service.ask(WAIT, Command::Hold).await,
        Err(ActorError::Closed)
    );
    assert_eq!(owner.join().await, Status::Stopped);
    let stats = monitor.stats();
    assert_eq!(
        (
            stats.full,
            stats.ask_timeouts,
            stats.completed,
            stats.failures
        ),
        (1, 1, 3, 0)
    );
    Ok(())
}

#[tokio::test]
async fn native_root_errors_and_panics_close_the_address() -> io::Result<()> {
    for fault in [Fault::Handler, Fault::Panic] {
        let (service, mut owner) = prepare_tellus(Sum, 1)?;
        owner.start_ready().await?;
        let result = service
            .ask(WAIT, |r| {
                if fault == Fault::Panic {
                    Command::Panic(r)
                } else {
                    Command::Fail(r)
                }
            })
            .await;
        assert_eq!(result, Err(ActorError::Failed));
        assert_eq!(
            tokio::time::timeout(WAIT, owner.join()).await?,
            Status::Failed(fault)
        );
        assert_eq!(service.monitor().stats().failures, 1);
        assert_eq!(
            service.ask(WAIT, Command::Hold).await,
            Err(ActorError::Closed)
        );
    }
    Ok(())
}

#[tokio::test]
async fn dropping_owner_stops_a_native_root_even_if_addresses_survive() -> io::Result<()> {
    let (service, mut owner) = prepare_tellus(Sum, 2)?;
    owner.start_ready().await?;
    drop(owner);
    let terminal = tokio::time::timeout(WAIT, service.monitor().terminated()).await?;
    assert_eq!(terminal, Status::Stopped);
    assert_eq!(
        service.ask(WAIT, Command::Hold).await,
        Err(ActorError::Closed)
    );
    Ok(())
}
