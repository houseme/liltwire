//! Opt-in authenticated room backend. Use confidential client transports and
//! trusted upstream links. Never enable this protocol over unprotected UDP.
//! The host verifies a login and membership. Reconnects must reach the same
//! registry and room. No game snapshot is sent until login or resume succeeds.
//!
//! All integers are little-endian. First Data is 1 + credential (1..4096 bytes)
//! or 2 + player:u64 + 32-byte ticket. First reply is 0x81 followed by player,
//! room, generation, last accepted sequence (four u64), then a new 32-byte
//! bearer ticket. Keep the reply secret. Further requests carry sequence:u64,
//! opcode:u16 and payload. Further replies are application snapshots.
//! Sequence denotes successful admission, not durable game progress.

use crate::{
    identity::{SessionRegistry, VerifiedPlayer},
    room::{Link, enqueue},
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use liltwire_game::{Game, Room, router::Router};
use std::io::{self, ErrorKind};
use tokio::net::TcpStream;

/// Game logic should persist each player's applied sequence with the game
/// state and ignore duplicates when replaying inputs during recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input<C> {
    pub player: u64,
    pub sequence: u64,
    pub command: C,
}

/// Serve one player. The verifier must be fast and nonblocking, and authorize
/// the account for this specific room. Session replacement fences old inputs.
pub async fn serve<C, G: Game<Snapshot = Bytes, Command = Input<C>>>(
    stream: TcpStream,
    room_id: u64,
    room: &Room<G>,
    registry: &SessionRegistry,
    router: &Router<C>,
    verify: impl FnOnce(&[u8]) -> io::Result<VerifiedPlayer>,
) -> io::Result<()> {
    let Some(mut link) = Link::attach(stream).await? else {
        return Ok(());
    };
    let mut first = link.first_payload().await?;
    let session = match first.try_get_u8().map_err(|_| ErrorKind::InvalidData)? {
        1 if (1..=4096).contains(&first.len()) => registry.login_at(&first, verify, room_id)?,
        2 if first.len() == 40 => registry.resume_in_room(first.get_u64_le(), &first, room_id)?,
        _ => return Err(ErrorKind::PermissionDenied.into()),
    };
    drop(first);
    let player = session.player();
    let mut reply = BytesMut::with_capacity(65);
    reply.put_u8(0x81);
    reply.put_u64_le(player);
    reply.put_u64_le(room_id);
    reply.put_u64_le(session.generation());
    reply.put_u64_le(session.last_sequence());
    reply.extend_from_slice(session.ticket());
    link.send(reply.freeze()).await?;
    link.relay(
        room,
        || session.is_current(),
        |mut data| {
            let seq = data.try_get_u64_le().map_err(|_| ErrorKind::InvalidData)?;
            if seq == 0 {
                return Err(ErrorKind::InvalidData.into());
            }
            session.submit(seq, || {
                enqueue(
                    room,
                    Input {
                        player,
                        sequence: seq,
                        command: router.dispatch(player, &data)?,
                    },
                )
            })?;
            Ok(())
        },
    )
    .await
}
