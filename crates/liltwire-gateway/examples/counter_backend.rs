//! Run with `cargo run -p liltwire-gateway --example counter_backend -- 127.0.0.1:7001`.
//! Every Data frame increments that connection's counter and returns it as a little-endian u64.
//! Ctrl+C requests a drain through the gateway's dedicated Watch connection.

use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use liltwire::{FrameReader, FrameWriter};
use liltwire_gateway::wire::{MAX_TOTAL, Message};
use tokio::{
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    signal,
    sync::{RwLock, Semaphore, watch},
    task::JoinSet,
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
type Reader = FrameReader<OwnedReadHalf>;
type Writer = FrameWriter<OwnedWriteHalf>;

struct Backend {
    // A read guard tracks each admitted connection until its last response completes.
    sessions: RwLock<()>,
    watcher: Semaphore,
}

enum Session {
    Active(u64),
    Frozen(u64),
    Reserved,
    Restored(u64),
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7001".into())
        .parse::<SocketAddr>()
        .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
    if !address.ip().is_loopback() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "counter backend requires a loopback address",
        ));
    }

    let listener = TcpListener::bind(address).await?;
    run(listener).await
}

/// Serve independent counters until the watcher authorizes this backend to stop.
pub async fn run(listener: TcpListener) -> io::Result<()> {
    eprintln!("counter backend listening on {}", listener.local_addr()?);
    let backend = Arc::new(Backend {
        sessions: RwLock::new(()),
        watcher: Semaphore::new(1),
    });
    let (drain, draining) = watch::channel(false);
    let mut connections = JoinSet::new();
    let interrupt = signal::ctrl_c();
    tokio::pin!(interrupt);
    let mut drain_requested = false;
    loop {
        tokio::select! {
            result = &mut interrupt, if !drain_requested => {
                result?;
                drain_requested = true;
                drain.send_replace(true);
                eprintln!("drain requested, waiting for the gateway");
            }
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let backend = Arc::clone(&backend);
                let draining = draining.clone();
                connections.spawn(async move {
                    match serve(stream, &backend, draining).await {
                        Ok(stopped) => stopped,
                        Err(error) => {
                            eprintln!("connection {peer}: {error}");
                            false
                        }
                    }
                });
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                match completed {
                    Some(Ok(true)) => break,
                    Some(Err(error)) => eprintln!("connection task failed: {error}"),
                    _ => {}
                }
            }
        }
    }

    drop(listener);
    while let Some(completed) = connections.join_next().await {
        if let Err(error) = completed {
            eprintln!("connection task failed: {error}");
        }
    }
    eprintln!("drain completed and stop accepted");
    Ok(())
}

async fn serve(
    stream: TcpStream,
    backend: &Backend,
    mut draining: watch::Receiver<bool>,
) -> io::Result<bool> {
    stream.set_nodelay(true)?;
    let (read, write) = stream.into_split();
    let mut reader = FrameReader::new(read, MAX_TOTAL, IO_TIMEOUT)?;
    let mut writer = FrameWriter::new(write, MAX_TOTAL, IO_TIMEOUT)?;
    let Some(first) = timeout(IO_TIMEOUT, receive(&mut reader)).await?? else {
        return Ok(false);
    };

    let (state, reply) = match first {
        Message::Attach { .. } => (Session::Active(0), Message::Attached),
        Message::Reserve { .. } => (Session::Reserved, Message::Ready),
        Message::Watch => {
            return serve_watch(&mut reader, &mut writer, backend, &mut draining).await;
        }
        _ => return reject(&mut writer, "expected Attach, Reserve or Watch").await,
    };

    let admitted = {
        // Holding the watch borrow makes admission atomic with the drain flag update.
        let draining = draining.borrow();
        if *draining {
            None
        } else {
            backend.sessions.try_read().ok()
        }
    };
    let Some(_session) = admitted else {
        return reject(&mut writer, "backend is draining").await;
    };

    send(&mut writer, reply).await?;
    serve_session(&mut reader, &mut writer, state).await?;
    Ok(false)
}

async fn serve_watch(
    reader: &mut Reader,
    writer: &mut Writer,
    backend: &Backend,
    draining: &mut watch::Receiver<bool>,
) -> io::Result<bool> {
    let Ok(_watcher) = backend.watcher.try_acquire() else {
        return reject(writer, "backend already has a watcher or has accepted stop").await;
    };
    tokio::select! {
        result = async { draining.wait_for(|draining| *draining).await.map(|_| ()) } => {
            result.map_err(|error| io::Error::new(ErrorKind::BrokenPipe, error))?;
        }
        message = receive(reader) => {
            return match message? {
                None => Ok(false),
                Some(_) => reject(writer, "unexpected message before Drain").await,
            };
        }
    }
    send(writer, Message::Drain).await?;
    if receive(reader).await? != Some(Message::SafeToStop) {
        return reject(writer, "expected SafeToStop after Drain").await;
    }

    let _completed = timeout(IO_TIMEOUT, backend.sessions.write()).await?;
    send(writer, Message::StopAccepted).await?;
    backend.watcher.close();
    Ok(true)
}

async fn serve_session(
    reader: &mut Reader,
    writer: &mut Writer,
    mut state: Session,
) -> io::Result<()> {
    while let Some(message) = receive(reader).await? {
        let (next, reply) = match (state, message) {
            (Session::Active(count), Message::Data(_)) => {
                let Some(count) = count.checked_add(1) else {
                    return reject(writer, "counter overflow").await;
                };
                (Session::Active(count), Message::Data(count_bytes(count)))
            }
            (Session::Active(count), Message::Freeze) => (
                Session::Frozen(count),
                Message::Snapshot(count_bytes(count)),
            ),
            (Session::Frozen(count), Message::Resume) => (Session::Active(count), Message::Resumed),
            (Session::Frozen(_), Message::Release) => return send(writer, Message::Released).await,
            (Session::Reserved, Message::Restore(snapshot)) => {
                let Ok(count) = snapshot.as_ref().try_into() else {
                    return reject(writer, "counter snapshot must have eight bytes").await;
                };
                (
                    Session::Restored(u64::from_le_bytes(count)),
                    Message::Restored,
                )
            }
            (Session::Restored(count), Message::Activate) => {
                (Session::Active(count), Message::Active)
            }
            _ => return reject(writer, "unexpected message for counter session state").await,
        };
        send(writer, reply).await?;
        state = next;
    }
    Ok(())
}

fn count_bytes(count: u64) -> Bytes {
    Bytes::copy_from_slice(&count.to_le_bytes())
}

async fn receive(reader: &mut Reader) -> io::Result<Option<Message>> {
    reader.recv().await?.map(Message::decode).transpose()
}

async fn send(writer: &mut Writer, message: Message) -> io::Result<()> {
    writer.send(&message.encode()?).await
}

async fn reject<T>(writer: &mut Writer, reason: &'static str) -> io::Result<T> {
    send(writer, Message::Rejected).await?;
    Err(io::Error::new(ErrorKind::InvalidData, reason))
}
