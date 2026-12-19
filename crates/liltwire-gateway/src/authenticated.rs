//! Opt-in authenticated room backend. Use confidential client transports and
//! trusted upstream links. Never enable this protocol over unprotected UDP.
//! The host verifies a login and membership. Reconnects must reach the same
//! registry and room. No game snapshot is sent until login or resume succeeds.
//!
//! All integers are little-endian. First Data is 1 + credential (1..4096 bytes)
//! or 2 + player:u64 + 32-byte ticket. First reply is 0x81 followed by player,
//! room, generation, last accepted sequence (four u64), then a new 32-byte
//! bearer ticket. Ticket-only registries append the reconnect lifetime in
//! whole seconds (u32). Keep the reply secret. Further requests carry sequence:u64,
//! opcode:u16 and payload. Further replies are application snapshots.
//! Sequence denotes successful admission, not durable game progress.

use crate::{
    identity::{PlayerSession, SessionRegistry, VerifiedPlayer},
    room::{Link, enqueue},
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use liltwire_game::{Game, Room, Snapshot, router::Router};
use std::io::{self, ErrorKind};
use tokio::net::TcpStream;

/// Game logic should persist each player's applied sequence with the game
/// state and ignore duplicates when replaying inputs during recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input<C> {
    /// Account obtained from the validated session rather than the message body.
    pub player: u64,
    /// Admitted input sequence. Persist its applied value with the game state.
    pub sequence: u64,
    /// Typed result of dispatching the authenticated payload through the opcode router.
    pub command: C,
}

/// Serve one authenticated player using the same public bytes for every member.
///
/// The verifier must authorize the account for this room. Use [serve_with_view]
/// when the room snapshot contains private state.
///
/// # Errors
///
/// Returns the same connection, authentication and admission errors as [serve_with_view].
pub async fn serve<C, G: Game<Snapshot = Bytes, Command = Input<C>>>(
    stream: TcpStream,
    room_id: u64,
    room: &Room<G>,
    registry: &SessionRegistry,
    router: &Router<C>,
    verify: impl FnOnce(&[u8]) -> io::Result<VerifiedPlayer>,
) -> io::Result<()> {
    serve_with_view(
        stream,
        room_id,
        room,
        registry,
        router,
        verify,
        |_, snapshot| Ok(Some(snapshot.state.clone())),
    )
    .await
}

/// Encode a private view of each observed room update for one authenticated player.
///
/// On login, `verify` must authorize membership in this room. On resume, the
/// registry checks the ticket and room binding. After the success reply, `view`
/// receives the verified player ID and a shared, immutable snapshot on each
/// observed tick. Both callbacks must be fast and nonblocking.
///
/// Return `Ok(Some(bytes))` for a complete, nonempty view or `Ok(None)` to skip
/// this update. Slow readers can miss ticks. Filter private fields here and
/// keep any visibility history local to this connection. No unfiltered snapshot
/// is sent if encoding fails.
///
/// # Errors
///
/// Authentication, protocol, input admission, projection and I/O errors end
/// this connection. The room and other subscribers keep running.
pub async fn serve_with_view<C, G: Game<Command = Input<C>>>(
    stream: TcpStream,
    room_id: u64,
    room: &Room<G>,
    registry: &SessionRegistry,
    router: &Router<C>,
    verify: impl FnOnce(&[u8]) -> io::Result<VerifiedPlayer>,
    mut view: impl FnMut(u64, &Snapshot<G::Snapshot>) -> io::Result<Option<Bytes>>,
) -> io::Result<()> {
    let Some(mut link) = Link::attach(stream).await? else {
        return Ok(());
    };
    let (session, reply) = handshake(link.first_payload().await?, room_id, registry, verify)?;
    // Keep the ticket reply ahead of every game update on this stream.
    link.send(reply).await?;
    let player = session.player();
    link.relay(
        room,
        || session.is_current(),
        |mut data| {
            let seq = data.try_get_u64_le().map_err(|_| ErrorKind::InvalidData)?;
            if seq == 0 {
                return Err(ErrorKind::InvalidData.into());
            }
            // Skip duplicate frames before dispatch. Only queue admission advances the sequence.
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
        |snapshot| view(player, snapshot),
    )
    .await
}

/// Shared login and reconnect codec for snapshot rooms and command services.
/// Deliver the returned ticket only to this client over a trusted channel.
/// Keep the returned session alive until disconnect. A successful resume
/// replaces the previous owner before the caller writes the reply.
///
/// # Errors
///
/// Rejects malformed requests, failed membership checks and invalid tickets.
/// An existing player record prevents a new login. Disconnected players in
/// their grace period still count toward the registry's capacity.
pub fn handshake(
    first: Bytes,
    room_id: u64,
    registry: &SessionRegistry,
    verify: impl FnOnce(&[u8]) -> io::Result<VerifiedPlayer>,
) -> io::Result<(PlayerSession, Bytes)> {
    negotiate(first, room_id, registry, |credential| {
        registry.login_at(credential, verify, room_id)
    })
}

/// Login or resume in a ticket-only registry. The 69-byte welcome extends the
/// credential-based reply by the reconnect lifetime in whole seconds.
///
/// # Errors
///
/// Rejects expired, replayed or mismatched grants. A full registry returns
/// WouldBlock without consuming a valid login grant.
pub fn ticket_handshake(
    first: Bytes,
    room_id: u64,
    registry: &SessionRegistry,
) -> io::Result<(PlayerSession, Bytes)> {
    negotiate(first, room_id, registry, |ticket| {
        registry.login_ticket(ticket, room_id)
    })
}

fn negotiate(
    mut first: Bytes,
    room_id: u64,
    registry: &SessionRegistry,
    login: impl FnOnce(&[u8]) -> io::Result<PlayerSession>,
) -> io::Result<(PlayerSession, Bytes)> {
    let session = match first.try_get_u8().map_err(|_| ErrorKind::InvalidData)? {
        1 if (1..=4096).contains(&first.len()) => login(&first)?,
        2 if first.len() == 40 => registry.resume_in_room(first.get_u64_le(), &first, room_id)?,
        _ => return Err(ErrorKind::PermissionDenied.into()),
    };
    drop(first);
    let player = session.player();
    let mut reply = BytesMut::with_capacity(69);
    reply.put_u8(0x81);
    reply.put_u64_le(player);
    reply.put_u64_le(room_id);
    reply.put_u64_le(session.generation());
    reply.put_u64_le(session.last_sequence());
    reply.extend_from_slice(session.ticket());
    if let Some(ttl) = session.ticket_ttl() {
        reply.put_u32_le(ttl.as_secs() as u32);
    }
    Ok((session, reply.freeze()))
}
