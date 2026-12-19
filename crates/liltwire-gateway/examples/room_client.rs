//! Connect to room.toml and send one hit every ten simulation ticks.
use bytes::{Buf, Bytes};
use liltwire::{Policy, Tcp, TcpConfig};
use std::{io, time::Duration};
use tokio::time::timeout;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut client = Tcp::connect(([127, 0, 0, 1], 7100).into(), TcpConfig::plain()).await?;
    let mut next_hit = 0;
    let mut seq = 0u64;
    let mut previous = None;
    loop {
        let mut data = timeout(Duration::from_secs(5), client.recv())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        if data.len() != 16 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let tick = data.get_u64_le();
        let health = data.get_u64_le();
        if previous != Some(health) {
            println!("tick={tick} health={health}");
            previous = Some(health);
        }
        if health == 0 {
            return Ok(());
        }
        if tick >= next_hit {
            seq += 1;
            client.try_send(Bytes::copy_from_slice(&seq.to_le_bytes()), Policy::Required)?;
            next_hit = tick + 10;
        }
    }
}
