//! One idempotent first-win grant per player. Reopen the ledger and replay
//! the same operation, then acknowledge delivery of the single outbox item.
use liltwire_app::{
    game::transaction::{Change, Ledger, Limits},
    prelude::*,
};
use std::{io, path::PathBuf, time::Duration};

struct FirstWin;
impl Route for FirstWin {
    const ID: u16 = 201;
    const NAME: &'static str = "reward.first_win";
    type Request = ();
    type Response = (u64, bool);
}

struct Rewards(PathBuf);
impl Module for Rewards {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<FirstWin, _, _>(move |context, ()| {
            let directory = self.0.clone();
            async move {
                // The game determines the grant and operation ID. An input
                // sequence is scoped to a connection, not a durable award.
                tokio::task::spawn_blocking(move || {
                    let ledger = Ledger::open(directory, context.player, Limits::default())?;
                    let receipt = ledger.commit(
                        1,
                        0,
                        &[
                            Change::Put("coins".into(), 100u64.to_le_bytes().to_vec()),
                            Change::Put("first_win".into(), vec![1]),
                        ],
                        Some(b"first_win"),
                    )?;
                    io::Result::Ok((receipt.version, receipt.replayed))
                })
                .await
                .map_err(|_| Failure::Internal)?
                .map_err(|_| Failure::Internal)
            }
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    for replayed in [false, true] {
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
        .mount(Rewards(dir.path().to_owned()))?
        .build(1, Duration::from_secs(30))?;
        let mut client = world.local_client(b"local-winner").await?;
        assert_eq!(client.call::<FirstWin>(()).await?, (1, replayed));
        client.logout().await?;
        world.stop().await?;
    }
    let ledger = Ledger::open(dir.path(), 42, Limits::default())?;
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
