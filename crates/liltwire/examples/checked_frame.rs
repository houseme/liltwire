//! Both peers explicitly agree on LWC1. Do not mix credentials and public
//! data in a compressed payload. Use TLS or QUIC outside this trusted demo.
use bytes::Bytes;
use liltwire::{
    Policy, Tcp, TcpConfig,
    codec::{Codec, Compression, crc32c},
};
use std::{io, time::Duration};
use tokio::time::timeout;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let codec = Codec::new(32 * 1024)?;
    let snapshot = b"entity:123 x:100 y:200\n".repeat(512);
    let size = snapshot.len();
    let expected = crc32c(&snapshot);
    let packed = tokio::task::spawn_blocking(move || codec.encode(&snapshot, Compression::Auto))
        .await
        .map_err(io::Error::other)??;
    let wire_bytes = packed.len();
    timeout(Duration::from_secs(5), async {
        let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
        let (mut client, mut server) = tokio::try_join!(
            Tcp::connect(listener.local_addr()?, TcpConfig::plain()),
            listener.accept()
        )?;
        client.try_send(Bytes::from(packed), Policy::Required)?;
        let frame = server.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        let actual =
            tokio::task::spawn_blocking(move || codec.decode(&frame).map(|data| crc32c(&data)))
                .await
                .map_err(io::Error::other)??;
        assert_eq!(expected, actual);
        println!("raw={size} encoded={wire_bytes} crc32c={actual:08x}");
        Ok(())
    })
    .await?
}
