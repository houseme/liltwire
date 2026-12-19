//! Inspect the shared encounter, send one hit and release the local player's seat.
use coop_game::{Hit, Inspect, keys};
use liltwire_app::{
    network::{Tcp, TcpConfig},
    prelude::*,
};
use std::io;

#[tokio::main]
async fn main() -> io::Result<()> {
    let config = AppConfig::load("game.toml")?;
    let players = keys()?;
    let credential = match std::env::args().nth(1).as_deref() {
        Some("1") | None => &players[..32],
        Some("2") => &players[32..],
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected player 1 or 2",
            ));
        }
    };
    let stream = Tcp::connect(config.listen, TcpConfig::plain()).await?;
    let mut client = Client::login(stream, credential).await?;
    let before = client.call::<Inspect>(()).await?;
    let after = client.call::<Hit>(()).await?;
    println!(
        "player={} tick={} health={} -> {}",
        client.player(),
        after.tick,
        before.health,
        after.health
    );
    client.logout().await
}
