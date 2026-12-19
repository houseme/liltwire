# Liltwire

面向长连接游戏的 Rust 框架原型。可以单独使用网络库，也可以组合会话网关、房间运行时和集群协调器。Rust stable · edition 2024 · [Apache-2.0](LICENSE)

## 运行网络示例

在仓库根目录运行以下任意一条命令。每个示例都会在本机临时端口启动客户端和服务端，校验回包后退出。无需启动网关。TLS、QUIC 和 WebTransport 在内存中生成临时证书，客户端验证服务端身份。

```sh
cargo run -p liltwire --no-default-features --features tcp --example tcp_echo
cargo run -p liltwire --no-default-features --features udp --example udp_echo
cargo run -p liltwire --no-default-features --features websocket --example websocket_echo
cargo run -p liltwire --no-default-features --features tls --example tls_echo
cargo run -p liltwire --no-default-features --features quic --example quic_echo
cargo run -p liltwire --no-default-features --features webtransport --example webtransport_echo
```

| 示例 | 演示内容 |
| --- | --- |
| [TCP](crates/liltwire/examples/tcp_echo.rs) | 有序长度帧、排空写队列和 EOF |
| [UDP](crates/liltwire/examples/udp_echo.rs) | 固定对端客户端和按来源地址回包的服务端 |
| [WebSocket](crates/liltwire/examples/websocket_echo.rs) | HTTP 升级、二进制消息和关闭帧 |
| [TLS](crates/liltwire/examples/tls_echo.rs) | TLS 1.3 握手、证书和服务名验证 |
| [QUIC](crates/liltwire/examples/quic_echo.rs) | 可靠控制流和准入后的数据报 |
| [WebTransport](crates/liltwire/examples/webtransport_echo.rs) | HTTP/3 会话和客户端发起的双向流 |

## 框架入口

| 模块 | 内容 |
| --- | --- |
| [liltwire](crates/liltwire/src/lib.rs) | 有界帧、传输端点、背压与兼容加密 |
| [liltwire-game](crates/liltwire-game/src/lib.rs) | 固定步长、匹配、视野、快照存储与确定性回放 |
| [liltwire-gateway](crates/liltwire-gateway/src/lib.rs) | 会话归属、版本化路由、服务发现、熔断与迁移 |
| [liltwire-cluster](crates/liltwire-cluster/README.md) | 节点租约、整房迁移与跨服投递 |

## 快速验证

```sh
cargo +stable test --locked --workspace --all-features
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-cluster --example cluster_match
cargo +stable run --locked -p liltwire-gateway -- check gateway.toml
cargo +stable run --locked -p liltwire-gateway --example gateway_load -- 32 300 3000
```

[房间示例](crates/liltwire-game/examples/arena.rs) 演示匹配、移动和回放。[三进程示例](crates/liltwire-cluster/examples/cluster_match.rs) 启动协调器、源服和目标服。[回环压测](crates/liltwire-gateway/examples/gateway_load.rs) 在请求过程中切换计数器后端，检查每个客户端的回复是否连续。

回环示例使用可信网络。旧端 RC4 只用于兼容，初始密钥和凭据验证由宿主提供。单会话迁移可保持原连接，整房迁移需要按新归属重连并重新认证。协调器为内存单点，生产部署仍需解决权威目录恢复、外部写入隔离与跨机验证。
