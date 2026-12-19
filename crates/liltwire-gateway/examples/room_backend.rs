//! A cooperative game. Each player can land one hit per tick.
//! Input: increasing u64 little-endian sequence (starting at 1).
//! Snapshot: tick and remaining health, both u64 little-endian.
use bytes::{BufMut, Bytes, BytesMut};
use liltwire_game::{Game, Room, RoomConfig};
use liltwire_gateway::room;
use std::{collections::BTreeSet, io, net::SocketAddr};
use tokio::{net::TcpListener, task::JoinSet};

struct Boss {
    health: u64,
    tick: u64,
    attackers: BTreeSet<u64>,
}

impl Game for Boss {
    type Command = u64;
    type Snapshot = Bytes;
    fn apply(&mut self, player: u64) {
        self.attackers.insert(player);
    }
    fn tick(&mut self, tick: u64) {
        self.tick = tick;
        self.health = self.health.saturating_sub(self.attackers.len() as u64);
        self.attackers.clear();
    }
    fn snapshot(&self) -> Bytes {
        let mut data = BytesMut::with_capacity(16);
        data.put_u64_le(self.tick);
        data.put_u64_le(self.health);
        data.freeze()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let addr: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7101".into())
        .parse()
        .map_err(|_| io::ErrorKind::InvalidInput)?;
    if !addr.ip().is_loopback() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    run(TcpListener::bind(addr).await?, tokio::signal::ctrl_c()).await
}

/// Share one boss across all accepted players until the host signals shutdown.
pub async fn run(
    listener: TcpListener,
    stop: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let (room, mut owner) = Room::spawn(
        Boss {
            health: 100,
            tick: 0,
            attackers: BTreeSet::new(),
        },
        RoomConfig::default(),
    )?;
    let mut players = JoinSet::new();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            signal=&mut stop=>{signal?;break}
            result=&mut owner=>{
                result.map_err(io::Error::other)?;
                return Err(io::Error::other("room exited unexpectedly"))
            }
            incoming=listener.accept(),if players.len()<64=>{
                let (stream,_)=incoming?;
                let room=room.clone();
                players.spawn(async move{
                    let mut last=0;
                    room::serve(stream,&room,|session,data|{
                        let seq=u64::from_le_bytes(data.as_ref().try_into().map_err(|_|io::ErrorKind::InvalidData)?);
                        if seq<=last{return Ok(None)}
                        last=seq;
                        Ok(Some(session.id))
                    }).await
                });
            }
            Some(result)=players.join_next()=>{
                if let Err(e)=result.map_err(io::Error::other)?{eprintln!("player disconnected: {e}");}
            }
        }
    }
    drop(listener);
    room.shutdown();
    owner.await.map_err(io::Error::other)?;
    players.shutdown().await;
    Ok(())
}
