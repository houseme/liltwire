//! One native Tellus entity per authorized party. Readiness votes are
//! disposable. Keep persistent membership and rewards outside this actor.
use liltwire_app::{
    actor::Status,
    prelude::*,
    tellus::{
        Actor, ActorConfig, ActorContext, Control, Host, HostConfig, HostEnvelope, Hosted,
        Incoming, MailboxCapacity, ReplyTo, Unstashed, Untimed,
    },
};
use std::{collections::BTreeSet, io, time::Duration};

struct Ready;
impl Route for Ready {
    const ID: u16 = 81;
    const NAME: &'static str = "party.ready";
    type Request = ();
    type Response = u32;
}

struct Vote(Context, ReplyTo<Result<u32, Failure>>);
struct Party;
impl Actor for Party {
    type Message = Hosted<Vote>;
    type State = BTreeSet<u64>;
    type Timers = Untimed;
    type Stash = Unstashed;
    type Error = io::Error;

    fn init(&self, _: &ActorContext<Self::Message>) -> io::Result<Self::State> {
        Ok(BTreeSet::new())
    }

    fn receive(
        &self,
        _: &ActorContext<Self::Message>,
        incoming: Incoming<Self::Message>,
        mut voters: Self::State,
    ) -> io::Result<Control<Self::State>> {
        match incoming {
            Incoming::Message(Hosted::Passivate) => return Ok(Control::Stop),
            Incoming::Message(Hosted::Message(Vote(ctx, reply))) => {
                if ctx.is_current() {
                    voters.insert(ctx.player);
                    reply.reply(Ok(voters.len() as u32));
                } else {
                    reply.reply(Err(Failure::Stale));
                }
            }
            Incoming::Terminated(_) => {}
        }
        Ok(Control::Continue(voters))
    }
}

impl Module for Party {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let config = HostConfig::new(8.try_into().unwrap())
            .with_idle_timeout(Duration::from_secs(60))
            .map_err(io::Error::other)?;
        let host = Host::new(config, |_: &u64, ctx| {
            let capacity = MailboxCapacity::Bounded(16.try_into().unwrap());
            ctx.spawn_with_config(
                Party,
                ActorConfig::default().with_mailbox_capacity(capacity),
            )
        });
        let parties = routes.tellus("parties", 64, host)?;
        routes.register::<Ready, _, _>(move |ctx, ()| {
            let parties = parties.clone();
            async move {
                // The trusted roster bounds both entity count and per-party memory.
                let key = match ctx.player {
                    1 | 2 => 101,
                    3 => 102,
                    _ => return Err(Failure::Denied),
                };
                parties
                    .ask(Duration::from_secs(1), |reply| HostEnvelope {
                        key,
                        message: Vote(ctx, reply),
                    })
                    .await?
            }
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let world = World::ticketed(1, TicketPolicy::default())
        .mount(Party)?
        .build(3, Duration::from_secs(30))?;
    world.start().await?;
    for (player, expected) in [(1, 1), (1, 1), (2, 2), (3, 1)] {
        let ticket = world.issue_login(
            Identity {
                user_id: player,
                account_id: player,
                region_id: 1,
                realm_id: 1,
                generation: 1,
            },
            0,
        )?;
        let mut client = world.local_client(ticket.as_bytes()).await?;
        let votes = client.call::<Ready>(()).await?;
        assert_eq!(votes, expected);
        println!("player={player} votes={votes}");
        client.logout().await?;
    }
    world.stop().await?;
    let status = world.actor("parties").unwrap().status();
    assert_eq!(status, Status::Stopped);
    println!("parties={status:?}");
    Ok(())
}
