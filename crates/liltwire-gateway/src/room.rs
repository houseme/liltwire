//! Backend adapter for one shared, non-migratable room.
//!
//! Only accept connections from a trusted gateway. One invocation handles one
//! player. A connection ID is not an authenticated account ID. The host chooses
//! the room and bounds concurrent calls. Each published Bytes is a complete
//! application snapshot, shared across all subscribers.
use crate::wire::{MAX_TOTAL, Message};
use bytes::Bytes;
use liltwire::{FrameReader, FrameWriter};
use liltwire_game::{Game, Room};
use std::{io, time::Duration};
use tokio::{net::TcpStream, time::timeout};

const IO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    pub id: u64,
    pub epoch: u64,
}

/// Decode before enqueueing. Return None to ignore an input (e.g. a duplicate),
/// Err to close the player connection. Full queues fail closed. A slow writer
/// skips intermediate snapshots without blocking the simulation.
pub async fn serve<G: Game<Snapshot = Bytes>>(
    stream: TcpStream,
    room: &Room<G>,
    mut decode: impl FnMut(Session, Bytes) -> io::Result<Option<G::Command>>,
) -> io::Result<()> {
    let Some(link) = Link::attach(stream).await? else {
        return Ok(());
    };
    let session = link.session;
    link.relay(
        room,
        || true,
        |data| {
            if let Some(command) = decode(session, data)? {
                enqueue(room, command)?;
            }
            Ok(())
        },
    )
    .await
}

pub(crate) fn enqueue<G: Game>(room: &Room<G>, command: G::Command) -> io::Result<()> {
    use tokio::sync::mpsc::error::TrySendError;
    Ok(room.try_send(command).map_err(|error| match error {
        TrySendError::Full(_) => io::ErrorKind::WouldBlock,
        TrySendError::Closed(_) => io::ErrorKind::BrokenPipe,
    })?)
}

pub(crate) struct Link {
    session: Session,
    reader: FrameReader<tokio::net::tcp::OwnedReadHalf>,
    writer: FrameWriter<tokio::net::tcp::OwnedWriteHalf>,
}

impl Link {
    pub(crate) async fn attach(stream: TcpStream) -> io::Result<Option<Self>> {
        stream.set_nodelay(true)?;
        let (read, write) = stream.into_split();
        let mut reader = FrameReader::new(read, MAX_TOTAL, IO_TIMEOUT)?;
        let mut writer = FrameWriter::new(write, MAX_TOTAL, IO_TIMEOUT)?;
        let first = timeout(IO_TIMEOUT, reader.recv())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        let Message::Attach { id, epoch } = Message::decode(first)? else {
            writer.send(&Message::Rejected.encode()?).await?;
            writer.shutdown().await?;
            return Ok(None);
        };
        writer.send(&Message::Attached.encode()?).await?;
        Ok(Some(Self {
            session: Session { id, epoch },
            reader,
            writer,
        }))
    }

    async fn next_control(&mut self) -> io::Result<Message> {
        let body = timeout(IO_TIMEOUT, self.reader.recv())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        Message::decode(body)
    }

    pub(crate) async fn first_payload(&mut self) -> io::Result<Bytes> {
        match self.next_control().await? {
            Message::Data(data) => Ok(data),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }

    pub(crate) async fn send(&mut self, data: Bytes) -> io::Result<()> {
        self.writer.send(&Message::Data(data).encode()?).await
    }

    pub(crate) async fn relay<G: Game<Snapshot = Bytes>>(
        mut self,
        room: &Room<G>,
        current: impl Fn() -> bool,
        mut submit: impl FnMut(Bytes) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut snapshots = room.subscribe();
        loop {
            tokio::select! {
                body = self.reader.recv() => {
                    let Some(body) = body? else { return Ok(()) };
                    match Message::decode(body)? {
                        Message::Data(data) => submit(data)?,
                        // Reject partial migration. A shared room moves as a unit.
                        Message::Freeze => {
                            self.writer.send(&Message::Rejected.encode()?).await?;
                            if self.next_control().await? != Message::Resume {
                                return Err(io::ErrorKind::InvalidData.into());
                            }
                            self.writer.send(&Message::Resumed.encode()?).await?;
                        }
                        _ => return Err(io::ErrorKind::InvalidData.into()),
                    }
                }
                snapshot = snapshots.changed() => {
                    let Some(snapshot) = snapshot else { return self.writer.shutdown().await };
                    if !current() { return self.writer.shutdown().await; }
                    self.send(snapshot.state.clone()).await?;
                }
            }
        }
    }
}
