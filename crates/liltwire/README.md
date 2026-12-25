# liltwire

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [Integration guide](../../docs/en/README.md)

Liltwire provides bounded Tokio streams and datagrams for multiplayer clients and servers. Use it on its own to exchange application bytes, or hand an admitted session to [liltwire-gateway](../liltwire-gateway/README.md). The host chooses the application protocol, verifies players and decides which actions require acknowledgements.

## Run an echo exchange

Run commands from the workspace root with [stable Rust](../../rust-toolchain.toml). Each echo example binds a temporary loopback port, runs both peers and exits after checking the result. No gateway, account service or database is required.

```sh
cargo +stable run --locked -p liltwire --no-default-features --features tcp --example tcp_echo
```

The [TCP example](examples/tcp_echo.rs) sends `join` and `move`, verifies their order, drains the writer and checks clean EOF. For the other transports, replace the feature and example name using the table below. The TLS, QUIC and WebTransport examples create temporary certificates in memory.

## Select a transport

The [manifest](Cargo.toml) enables `legacy-rc4` and `udp` by default. In another member of this workspace, use `liltwire = { workspace = true, features = ["tls"] }` in `[dependencies]` for a TLS-only starting point. The [root dependency](../../Cargo.toml) disables the defaults. Features from other members can be unified in a workspace build, so test isolated feature sets as well.

| Feature | Application boundary | Example |
| --- | --- | --- |
| `tcp` | Nonempty length-prefixed frames over a trusted or already protected stream | [tcp_echo](examples/tcp_echo.rs) |
| `tls` | TCP framing after a TLS 1.3 handshake. Includes `tcp` | [tls_echo](examples/tls_echo.rs) |
| `udp` | One raw datagram per message. Empty packets are legal | [udp_echo](examples/udp_echo.rs) |
| `websocket` | One nonempty binary message per payload, with no Liltwire length prefix. Includes `tcp` | [websocket_echo](examples/websocket_echo.rs) |
| `quic` | One reliable control stream plus optional datagrams after application admission | [quic_echo](examples/quic_echo.rs) |
| `webtransport` | One client-initiated bidirectional HTTP/3 stream with TCP-style framing. Includes `tcp` | [webtransport_echo](examples/webtransport_echo.rs) |
| `codec` | Optional checksummed payload envelope, independent of the transport | [checked_frame](examples/checked_frame.rs) with `tcp,codec` |

`full` selects every transport, `codec` and the `simd` legacy path. `simd-wide` is a separate alternative. Both SIMD features imply `legacy-rc4`, which implies `tcp`. With both enabled, the runtime dispatch path can use the wide implementation as its fallback. These choices do not change the wire format.

## Frame an existing stream

[FrameReader and FrameWriter](src/frame.rs) require `tcp` or `quic`. The first four bytes are a little-endian `u32` total length including the prefix. A plain frame carries at least one payload byte. For example, `join` occupies eight bytes on the wire. The following example also needs Tokio's `io-util`, `rt`, `time` and `macros` features. It is tested as a rustdoc example.

```rust
use liltwire::{FrameReader, FrameWriter};
use std::time::Duration;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let (tx, rx) = tokio::io::duplex(8);
    let limit = Duration::from_secs(1);
    let mut writer = FrameWriter::new(tx, 8, limit)?;
    let mut reader = FrameReader::new(rx, 8, limit)?;
    writer.send(b"join").await?;
    writer.shutdown().await?;
    assert_eq!(reader.recv().await?.as_deref(), Some(b"join".as_slice()));
    assert!(reader.recv().await?.is_none());
    Ok(())
}
```

The partial-frame timer starts when the reader observes the first prefix byte. Cancelling `recv` preserves the buffered bytes and deadline, including any prefetched prefix of the next frame. A truncated prefix or body fails with `UnexpectedEof`. A failed read is terminal. A writer validates lengths before starting I/O. Once writing begins, a failed or cancelled send retires the writer because the peer may already have received a prefix.

For a managed session, call `Tcp::bind` or `Tcp::connect`, or use `TcpSession::from_io` on an existing duplex stream. Use a Tokio runtime with timers and apply an outer timeout for dial or business deadlines. `TcpConfig::plain()` selects framing only. Use [TLS](src/tls.rs) with trusted roots and a verified service name for protected TCP connections. Configure a client certificate verifier and `ClientIdentity` for mutual TLS.

Call `TcpListener::set_tls` before accepting connections on an already bound listener. Specify a handshake limit and timeout. Rotation cancels pending handshakes and retains established sessions. For node authorization, configure a trusted client verifier and use `TlsListener::accept_authenticated` to map the verified leaf DER to a local roster entry. Missing certificates and rejected mappings close the connection. With `websocket,tls`, use `WebSocketConfig::connect_tls` to present a client identity over WSS. See [node registration and WSS tests](../liltwire-gateway/tests/tls.rs).

## Bound memory and handle contention

Clone one [TcpConfig](src/tcp.rs) to share quotas. Calling `with_limits` creates a fresh quota group. The following defaults apply to plain sessions.

| Resource | Default | Effect |
| --- | ---: | --- |
| `max_frame` | 65,536 bytes | Up to 65,532 application bytes after the prefix |
| `connections` | 5,000 | Shared simultaneous connection slots |
| `write_slots` | 64 | Waiting frames per session, excluding the active write |
| `write_bytes_per_connection` | 256 KiB | Queued and active wire bytes for one session |
| `shared_read_bytes` / `shared_write_bytes` | 64 MiB each | Separate read and write pools across clones |
| `partial_frame_timeout` / `write_timeout` | 10 s / 5 s | Partial receive and single-frame write including flush |
| `handshake_timeout` / `idle_timeout` | 15 s / 3,600 s | Legacy key or stream setup and receive inactivity |

Holding a returned `Bytes` or its slices retains the full read credit. Release them after processing. If queuing to a game task, bound that queue too. `try_send` returns `Admission::Queued` on local admission. Only an application acknowledgement can establish that the peer processed a command.

| Policy | Shared write budget exhausted | Per-session pressure |
| --- | --- | --- |
| `Required` | Close with `OutOfMemory` | Close with `OutOfMemory` |
| `Try` | Return `WouldBlock` | Return `WouldBlock` |
| `Broadcast` | Return `Admission::Skipped` | Close the slow connection |

Invalid plain payload lengths return `InvalidInput` before reserving a slot. Call `drain_until` to finish queued writes under one deadline. Dropping or aborting a session cancels pending work. Enable `with_half_close(true)` to send a final response after clean EOF. Truncated frames remain fatal.

## Transport-specific integration

- [UDP](src/udp.rs) defaults to 1,200 bytes per packet. Optional one-second windows limit packets and bytes separately in each direction. Inspect `stats()` for oversized and rate-limited drops. A fixed peer filters source addresses. The application still supplies identity and handles loss or reordering.
- [WebSocket](src/websocket.rs) accepts `ws://` or `wss://` clients. For browsers use `accept_origin` with an exact origin. Missing Origin is allowed for native peers. Keep polling `recv` to handle ping, close and idle expiry.
- [QUIC](src/quic.rs) negotiates `liltwire/1`. The client sends first on `control_stream`. Authenticate over that stream before `enable_datagrams` and validate the current application generation on each datagram. With `quic,tcp`, choosing `session` instead consumes the sole stream and disables application datagrams. Keep the connection alive for the session.
- [WebTransport](src/webtransport.rs) requires the host to accept the HTTP/3 request and retain the connection. Stream setup has its own timeout. Both WebTransport and QUIC framed sessions use a plain framing configuration inside the protected transport.
- [Legacy interoperability](src/legacy.rs) requires a host-supplied initial key and verified key exchange. Queue the server reply with `reply_and_switch` and apply the verified key with `adopt_key` on the client. Reserve this protocol for existing clients.
- [Codec](src/codec.rs) requires agreement on both ends. `Compression::Auto` tries LZMA2 starting at 256 bytes and keeps it only when smaller. Budget 20 envelope bytes plus any transport prefix. CRC32C detects accidental corruption. Keep credentials separate from compressed user data and move large encodes and decodes to blocking workers.

For compressed payloads, the decoder first checks the envelope and the configured length limit. It starts with at most 64 KiB of output and grows as decoded data arrives. Keep the configured limit within your memory budget even when using compression.

## Verify changes

```sh
cargo +stable test --locked -p liltwire --all-features
cargo +stable test --locked -p liltwire --no-default-features --features tcp --test tcp
cargo +stable test --locked -p liltwire --no-default-features --features quic --doc
cargo +stable test --locked -p liltwire --no-default-features --features codec --test codec
cargo +stable run --locked -p liltwire --no-default-features --features tcp,codec --example checked_frame
cargo +stable doc --locked -p liltwire --all-features --no-deps
```

The [integration tests](tests) include in-memory streams, virtual time and loopback networking. [TCP tests](tests/tcp.rs) distinguish preflight rejection from terminal I/O failure. [QUIC tests](tests/quic.rs) exercise separate handshake and admission deadlines. [Codec tests](tests/codec.rs) check exact length limits and round trips. Browser interoperability, internet path quality and production capacity require deployment-specific testing.

[Apache-2.0](../../LICENSE)
