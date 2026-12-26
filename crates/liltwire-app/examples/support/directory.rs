//! A term-owned loopback World for disposable database drills. Authenticate
//! actual remote Worlds before passing their verified identity to serve_as.
use liltwire_app::{
    cluster::{Client, Coordinator},
    network::{Tcp, TcpConfig},
};
use std::io;
use tokio::task::JoinSet;

pub async fn link(leader: Coordinator, node: u64) -> io::Result<(Client, JoinSet<io::Result<()>>)> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let socket = listener.accept().await?;
    let mut nodes = JoinSet::new();
    nodes.spawn(async move { leader.serve_as(socket, node).await });
    Ok((Client::register(stream, node, 4).await?, nodes))
}
