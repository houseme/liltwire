# liltwire

[English](README.md) · [工作区首页](../../README.zh-CN.md) · [接入指南](../../docs/zh/README.md)

Liltwire 为多人游戏客户端和服务端提供基于 Tokio 的有界流和数据报接口。可以独立收发业务字节，也可以把完成准入的会话交给 [liltwire-gateway](../liltwire-gateway/README.zh-CN.md)。宿主负责选择业务协议、验证玩家身份，并决定哪些操作需要对端确认。

## 跑通一次回显

在工作区根目录使用 [Rust stable](../../rust-toolchain.toml) 运行以下命令。每个回显示例都会在本机临时端口启动通信双方，核对结果后退出。无需启动网关、账号服务或数据库。

```sh
cargo +stable run --locked -p liltwire --no-default-features --features tcp --example tcp_echo
```

[TCP 示例](examples/tcp_echo.rs) 依次发送 `join` 和 `move`，校验顺序，排空写队列并检查正常 EOF。按下表替换特性和示例名即可体验其他传输。TLS、QUIC 和 WebTransport 示例会在内存中创建临时证书。

## 选择传输方式

[清单](Cargo.toml) 默认启用 `legacy-rc4` 和 `udp`。在本工作区的其他成员中，如果只需要 TLS，可以在 `[dependencies]` 中写入 `liltwire = { workspace = true, features = ["tls"] }`。[根目录依赖声明](../../Cargo.toml) 已关闭默认特性。工作区构建时多个成员的特性可能合并，建议同时验证单独启用各个特性的情况。

| 特性 | 业务消息边界 | 示例 |
| --- | --- | --- |
| `tcp` | 在可信或已有保护的流上收发带长度前缀的非空帧 | [tcp_echo](examples/tcp_echo.rs) |
| `tls` | TLS 1.3 握手完成后使用 TCP 长度帧，包含 `tcp` | [tls_echo](examples/tls_echo.rs) |
| `udp` | 每个数据报对应一条消息，允许空包 | [udp_echo](examples/udp_echo.rs) |
| `websocket` | 每个非空二进制消息对应一份负载，不添加 Liltwire 长度前缀，包含 `tcp` | [websocket_echo](examples/websocket_echo.rs) |
| `quic` | 一条可靠控制流，业务准入后可启用数据报 | [quic_echo](examples/quic_echo.rs) |
| `webtransport` | 客户端发起一条双向 HTTP/3 流，使用 TCP 风格的长度帧，包含 `tcp` | [webtransport_echo](examples/webtransport_echo.rs) |
| `codec` | 可选的带校验负载封装，与传输层独立 | [checked_frame](examples/checked_frame.rs)，启用 `tcp,codec` |

`full` 包含所有传输、`codec` 和旧协议的 `simd` 路径。另可单独选用 `simd-wide`。两种 SIMD 特性都会开启 `legacy-rc4`，后者包含 `tcp`。同时启用两种 SIMD 特性时，运行时分派可回退到 wide 实现。不同实现保持相同的线上格式。

## 给已有流添加帧边界

[FrameReader 和 FrameWriter](src/frame.rs) 需要 `tcp` 或 `quic`。前四个字节是小端 `u32` 总长度，包含长度头本身。普通帧至少携带一个字节的负载。例如 `join` 在线路上共占八个字节。下例还需要 Tokio 的 `io-util`、`rt`、`time` 和 `macros` 特性，并由 rustdoc 作为可执行示例验证。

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

读端观察到长度前缀的第一个字节时开始计时。取消 `recv` 会保留已接收的数据和原截止时间，预读到的下一帧前缀也会开始计时。前缀或负载截断会返回 `UnexpectedEof`。读取失败后不能继续复用该读端。写端在开始 I/O 前检查长度。一旦开始写入，发送失败或取消后必须弃用该写端，因为对端可能已经收到了前缀。

需要托管会话时，调用 `Tcp::bind`、`Tcp::connect`，或对现有双工流调用 `TcpSession::from_io`。Tokio 运行时需启用定时器，拨号和业务请求可由调用方另设总时限。`TcpConfig::plain()` 只选择长度帧。需要受保护的 TCP 连接时，请使用 [TLS](src/tls.rs) 并配置可信根证书、校验服务名。双向 TLS 还需配置客户端证书验证器和 `ClientIdentity`。

已绑定的监听器可在首次接入前调用 `TcpListener::set_tls`，限制并发握手数和超时。换证会取消尚未完成的握手，原有会话保持原身份。需要节点级授权时，先配置信任的客户端验证器，再用 `TlsListener::accept_authenticated` 将已核验的叶证书 DER 映射到本地登记的节点号。缺少证书或映射失败就关闭该连接。开启 `websocket,tls` 后，可用 `WebSocketConfig::connect_tls` 携带同一客户端身份访问 WSS。详见[节点注册与 WSS 测试](../liltwire-gateway/tests/tls.rs)。

## 内存预算与背压

克隆同一个 [TcpConfig](src/tcp.rs) 可以共享额度。调用 `with_limits` 会创建独立的额度组。普通会话的默认配置如下。

| 资源 | 默认值 | 含义 |
| --- | ---: | --- |
| `max_frame` | 65,536 字节 | 去掉前缀后最多容纳 65,532 字节的业务数据 |
| `connections` | 5,000 | 共享的并发连接槽位 |
| `write_slots` | 64 | 每个会话的待写帧数，不含正在写入的帧 |
| `write_bytes_per_connection` | 256 KiB | 单会话待写及正在写入的帧总字节数 |
| `shared_read_bytes` / `shared_write_bytes` | 各 64 MiB | 克隆之间共享、读写彼此独立的字节预算 |
| `partial_frame_timeout` / `write_timeout` | 10 秒 / 5 秒 | 补齐部分帧和写入单帧含刷新的时限 |
| `handshake_timeout` / `idle_timeout` | 15 秒 / 3,600 秒 | 旧协议换钥或流建立时限，以及入站空闲时限 |

只要仍持有返回的 `Bytes` 或其切片，就会占用完整帧的读取额度。处理完成后及时释放，转交游戏任务时也应限制队列容量。`try_send` 返回 `Admission::Queued` 表示本地队列已接受该帧。判断对端是否已经执行业务命令需要应用层确认。

| 策略 | 共享写预算耗尽 | 单会话资源不足 |
| --- | --- | --- |
| `Required` | 关闭连接并返回 `OutOfMemory` | 关闭连接并返回 `OutOfMemory` |
| `Try` | 返回 `WouldBlock` | 返回 `WouldBlock` |
| `Broadcast` | 返回 `Admission::Skipped` | 关闭慢连接 |

普通负载长度无效时，入队前即返回 `InvalidInput`。使用 `drain_until` 可在统一截止时间前完成排队写入。丢弃或中止会话会取消待处理的写入。启用 `with_half_close(true)` 可在正常 EOF 后发送最后的回复。遇到截断帧仍会终止连接。

## 各传输的接入细节

- [UDP](src/udp.rs) 默认每包最多 1,200 字节。可选的一秒固定窗口分别限制收发方向的包数和字节数。通过 `stats()` 检查超长丢包和限速丢包。固定对端会过滤来源地址，应用仍需验证身份并处理丢包、乱序。
- [WebSocket](src/websocket.rs) 客户端支持 `ws://` 和 `wss://`。接入浏览器时使用 `accept_origin` 精确匹配来源。允许原生客户端省略 Origin。持续轮询 `recv` 才会处理 ping、关闭帧和空闲到期。
- [QUIC](src/quic.rs) 协商 `liltwire/1`。客户端首先在 `control_stream` 上发送消息。通过控制流完成身份验证后再调用 `enable_datagrams`，每个数据报都需要验证当前业务代次。启用 `quic,tcp` 后，若改用 `session`，它会占用唯一的流并关闭业务数据报通道。会话期间需要保持连接对象存活。
- [WebTransport](src/webtransport.rs) 由宿主接收 HTTP/3 请求并保留连接对象。建立流有单独时限。WebTransport 和 QUIC 的帧会话都在已有保护的传输之上使用普通长度帧配置。
- [旧协议兼容](src/legacy.rs) 要求宿主提供初始密钥并验证换钥过程。服务端通过 `reply_and_switch` 将回复入队，客户端通过 `adopt_key` 应用已验证的密钥。此协议仅供已有客户端使用。
- [编解码器](src/codec.rs) 需要通信双方约定启用。`Compression::Auto` 从 256 字节起尝试 LZMA2，仅在体积减小时保留压缩结果。容量预算应另计 20 字节封装开销和传输前缀。CRC32C 用于检测意外损坏。请把凭据与待压缩的用户数据分开，并在阻塞工作线程中处理大型编解码任务。

解码压缩负载时，先校验封装和配置的长度上限。初次为输出分配最多 64 KiB，读到实际解压数据后再逐步扩容。即使开启压缩，仍需按可用内存设置长度上限。

## 验证改动

```sh
cargo +stable test --locked -p liltwire --all-features
cargo +stable test --locked -p liltwire --no-default-features --features tcp --test tcp
cargo +stable test --locked -p liltwire --no-default-features --features quic --doc
cargo +stable test --locked -p liltwire --no-default-features --features codec --test codec
cargo +stable run --locked -p liltwire --no-default-features --features tcp,codec --example checked_frame
cargo +stable doc --locked -p liltwire --all-features --no-deps
```

[集成测试](tests) 使用内存流、虚拟时钟及回环网络。[TCP 测试](tests/tcp.rs) 区分入队前拒绝和终止连接的 I/O 故障。[QUIC 测试](tests/quic.rs) 分别验证握手和业务准入时限。[编解码测试](tests/codec.rs) 验证长度边界和往返结果。浏览器互操作、真实网络质量和生产容量仍需在部署环境中验证。

[Apache-2.0](../../LICENSE)
