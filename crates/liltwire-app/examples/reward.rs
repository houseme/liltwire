//! One idempotent first-win grant per player. Reopen the ledger and replay
//! the same operation, then acknowledge delivery of the single outbox item.
use liltwire_app::{
    actor::{Actor, ActorConfig, Status},
    game::transaction::{Change, Ledger, Limits},
    prelude::*,
};
use std::{io, time::Duration};

struct FirstWin;
impl Route for FirstWin {
    const ID: u16 = 201;
    const NAME: &'static str = "reward.first_win";
    type Request = ();
    type Response = (u64, bool);
}

struct Rewards(Ledger);
impl Actor for Rewards {
    type Message = Context;
    type Reply = Result<(u64, bool), Failure>;

    async fn handle(&mut self, context: Context) -> io::Result<Self::Reply> {
        // This fixture has exactly one authorized winner. Recheck the
        // session after queueing. The ledger owns durable deduplication.
        if context.player != 42 || !context.is_current() {
            return Ok(Err(Failure::Stale));
        }
        let ledger = self.0.clone();
        let receipt = tokio::task::spawn_blocking(move || {
            // A blocking commit may outlive a timeout. Always reconcile with
            // the same server-assigned operation ID and identical arguments.
            ledger.commit(
                1,
                0,
                &[
                    Change::Put("coins".into(), 100u64.to_le_bytes().to_vec()),
                    Change::Put("first_win".into(), vec![1]),
                ],
                Some(b"first_win"),
            )
        })
        .await??;
        Ok(Ok((receipt.version, receipt.replayed)))
    }
}

impl Module for Rewards {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let rewards = routes.actor("first_win", ActorConfig::default(), move || {
            Ok(Rewards(self.0.clone()))
        })?;
        routes.register::<FirstWin, _, _>(move |context, ()| {
            let rewards = rewards.clone();
            async move { rewards.ask(context, Duration::from_secs(4)).await? }
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    for replayed in [false, true] {
        let path = dir.path().to_owned();
        let ledger = tokio::task::spawn_blocking(move || Ledger::open(path, 42, Limits::default()))
            .await??;
        let world = World::builder(1, |credential| {
            // Only the known winner in this in-memory example is eligible.
            if credential != b"local-winner" {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(VerifiedPlayer {
                player: 42,
                last_sequence: 0,
            })
        })
        .mount(Rewards(ledger))?
        .build(1, Duration::from_secs(30))?;
        world.start().await?;
        let mut client = world.local_client(b"local-winner").await?;
        assert_eq!(client.call::<FirstWin>(()).await?, (1, replayed));
        client.logout().await?;
        world.stop().await?;
        let actor = world.actor("first_win").unwrap();
        assert_eq!(actor.status(), Status::Stopped);
        assert_eq!(actor.stats().completed, 1);
    }
    tokio::task::spawn_blocking(move || {
        verify_and_ack(Ledger::open(dir.path(), 42, Limits::default())?)
    })
    .await?
}

fn verify_and_ack(ledger: Ledger) -> io::Result<()> {
    let state = ledger.read()?;
    assert_eq!(state.get("coins"), Some(100u64.to_le_bytes().as_slice()));
    assert_eq!(state.get("first_win"), Some([1u8].as_slice()));
    let event = ledger.pending()?.unwrap();
    println!(
        "player=42 coins=100 version={} event={}",
        state.version, event.id
    );
    // In production the recipient first deduplicates (ledger_id, event.id).
    assert!(ledger.ack(event.id)?);
    assert!(ledger.pending()?.is_none());
    Ok(())
}
