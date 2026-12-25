# Gateway TLS 1.3 与双向认证实战

[English](../en/gateway-tls.md) · [接入指南](README.md) · [运维与发布](operations.md)

本文从空目录搭建一局双人游戏。先用脚手架的 Gateway 完成一次攻击，再把入口换成独立 Gateway，在同一个 World 完成第二次攻击。两次都验证玩家、节点和管理客户端证书。只想跑自动化验证可直接看第 6 节。

## 1. 先选择接入方式

| 场景 | 如何配置 | 地址约束 |
| --- | --- | --- |
| 脚手架或应用库 | 每个进程用环境变量指向独立 TOML，库调用见 [Server](../../crates/liltwire-app/src/server.rs) | AppConfig 只允许回环，启用 TLS 后仍保留此限制 |
| 独立网关 | 一个 [gateway.toml](../../gateway.toml) 包含多个表，支持 check、serve 和标准输入命令 | 非回环入口必须启用 tls，非回环上游必须启用 backend_tls。管理地址始终是回环 |
| 自定义节点 RPC | [TlsListener](../../crates/liltwire/src/tls.rs) 配合受信名册和 serve_as | 宿主控制节点、区服和容量授权 |

```text
play ── TLS 1.3 / 玩家证书 ──→ Gateway ── TLS 1.3 / 节点证书 ──→ World
                                  ↑                              ↑
运维探针 ── HTTPS / 运维证书 ──────┴──────────────────────────────┘
```

每段独立握手。Gateway 在入口终止 TLS，向 World 出示自己的节点证书。World 仍要检查玩家凭据、票据和账号代次。默认回环示例使用明文。配置出错时应修正证书或路径，避免通过删除 TLS 配置恢复服务。

| 验证方向 | 服务端身份 | 服务端信任的客户端 CA | 客户端身份 | 客户端校验的服务名 |
| --- | --- | --- | --- | --- |
| 玩家到网关 | edge | player-ca | player | edge.test |
| 网关到 World | world | node-ca | node | world.test |
| 探针到诊断端口 | admin | operator-ca | operator | admin.test |

## 2. 创建隔离的开发证书

在仓库根目录用 Bash 或 Zsh 执行。需要 Rust stable、Cargo、支持 `-addext` 的 OpenSSL 和 curl。先确认 17000、17001、17002、18000、18001 空闲。下列命令输出临时目录 `D`，生成六个测试 CA、一天有效的叶证书和六份进程配置。只适用于本机演练。

```sh
set -eu
umask 077
D=$(mktemp -d)
echo "$D"
(
  cd "$D"
  for role in edge player world node admin operator; do
    case "$role" in
      edge|world|admin) usage=serverAuth ;;
      *) usage=clientAuth ;;
    esac
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -days 2 -subj "/CN=$role test CA" -addext "basicConstraints=critical,CA:TRUE" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" \
      -keyout "$role-ca.key" -out "$role-ca.pem"
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -subj "/CN=$role.test" -keyout "$role.key" -out "$role.csr"
    printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\nsubjectAltName=DNS:%s.test\n' \
      "$usage" "$role" > "$role.ext"
    openssl x509 -req -in "$role.csr" -CA "$role-ca.pem" -CAkey "$role-ca.key" \
      -CAcreateserial -days 1 -extfile "$role.ext" -out "$role.pem"
  done
  for pair in edge:player world:node admin:operator; do
    server=${pair%:*}
    client=${pair#*:}
    printf 'cert="%s.pem"\nkey="%s.key"\nclient_ca="%s-ca.pem"\n' \
      "$server" "$server" "$client" > "$server.toml"
    printf 'ca="%s-ca.pem"\nserver_name="%s.test"\ncert="%s.pem"\nkey="%s.key"\n' \
      "$server" "$server" "$client" "$client" > "$client.toml"
  done
)
```

配置由 [ServerTls 和 ClientTls](../../crates/liltwire-gateway/src/tls.rs) 读取。字段直接写在文件顶层，PEM 路径相对配置文件。服务端填写 `cert`、`key`，增加 `client_ca` 后强制校验客户端。客户端填写 `ca`、`server_name`，使用 mTLS 时同时提供 `cert` 和 `key`。证书链按叶证书、中间证书排列，每个私钥文件放一把匹配的未加密 PEM 私钥。拨号地址可以是回环 IP，证书 SAN 仍须匹配预期服务名。管理端 TLS 强制要求客户端 CA。

实际部署请分开签发每个实例的身份，只向进程挂载所需的叶证书、私钥和受信 CA 公钥。示例为便于本机验证共用管理证书。不要分发测试目录、签发私钥或开发玩家凭据。

## 3. 运行脚手架

在刚才的终端生成工程。后续每开一个终端，都先设 `D=/实际输出的临时目录`，再执行 `cd "$D/game"`。每个服务独占一个前台终端。

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir "$D/game"
cd "$D/game"
cargo +stable build --bins
```

**先启动 World**，它只信任节点证书。

```sh
LILTWIRE_LISTENER_TLS="$D/world.toml" LILTWIRE_ADMIN_TLS="$D/admin.toml" \
  cargo +stable run --bin world
```

**在第二个终端检查 World**，确认最终返回 204 再继续。启动时可能暂时返回 503，命令会有限重试。

```sh
curl --noproxy '*' --retry 5 --retry-delay 1 --retry-connrefused --fail --silent --show-error --max-time 3 \
  --resolve admin.test:18001:127.0.0.1 --cacert "$D/admin-ca.pem" \
  --cert "$D/operator.pem" --key "$D/operator.key" \
  -o /dev/null -w '%{http_code}\n' https://admin.test:18001/readyz
```

**在第二个终端启动应用 Gateway**，分别指定入口、上游、管理身份。

```sh
LILTWIRE_LISTENER_TLS="$D/edge.toml" LILTWIRE_BACKEND_TLS="$D/node.toml" \
  LILTWIRE_ADMIN_TLS="$D/admin.toml" cargo +stable run --bin gateway
```

**在第三个终端验证入口和玩家 1**。预期返回 204，随后显示 `health=100 -> 99`。保留 World，停止第二个终端中的 Gateway，等待端口释放。

```sh
curl --noproxy '*' --retry 5 --retry-delay 1 --retry-connrefused --fail --silent --show-error --max-time 3 \
  --resolve admin.test:17001:127.0.0.1 --cacert "$D/admin-ca.pem" \
  --cert "$D/operator.pem" --key "$D/operator.key" \
  -o /dev/null -w '%{http_code}\n' https://admin.test:17001/readyz
LILTWIRE_CLIENT_TLS="$D/player.toml" cargo +stable run --bin play -- 1
```

单体模式可在停止分离服务后用 `LILTWIRE_LISTENER_TLS="$D/edge.toml" LILTWIRE_ADMIN_TLS="$D/admin.toml" cargo +stable run --bin monolith`。此时没有上游连接。重启单体或 World 会重置示例房间。

## 4. 切换到独立 Gateway

将以下完整内容保存到 `$D/gateway.toml`。继续使用第 3 节的 World。独立程序使用网关转发协议，普通 TCP 回显服务不能充当 World。

```toml
listen = "127.0.0.1:17000"
metrics = "127.0.0.1:17001"
shutdown_timeout_secs = 30

[tls]
cert = "edge.pem"
key = "edge.key"
client_ca = "player-ca.pem"

[backend_tls]
ca = "world-ca.pem"
server_name = "world.test"
cert = "node.pem"
key = "node.key"

[admin_tls]
cert = "admin.pem"
key = "admin.key"
client_ca = "operator-ca.pem"

[transports]
websocket = "127.0.0.1:17002"
origin = "https://game.test"

[limits]
max_sessions = 64

[routes]
service = "game"
revision = 1
target = "world"
window_ms = 3000
max_pause_ms = 500
parallelism = 1

[routes.backends.world]
addr = "127.0.0.1:18000"
capacity = 64
```

在**框架仓库根目录**执行下列命令，保持 `D` 的值不变。配置检查覆盖文件可读性、密钥配对、地址冲突和路由约束。实际握手才验证对端证书、服务名和有效期。

```sh
cargo +stable run --locked -p liltwire-gateway -- check "$D/gateway.toml"
cargo +stable run --locked -p liltwire-gateway -- serve "$D/gateway.toml"
```

在第三个终端重跑 17001 的探针，再执行以下命令。默认规则下应显示 `health=99 -> 98`。独立网关的就绪检查反映进程是否接受新连接，因此还要验证一次真实业务请求。

```sh
LILTWIRE_CLIENT_TLS="$D/player.toml" cargo +stable run --bin play -- 2
```

| 传输 | 启用方式及约束 |
| --- | --- |
| TCP | 主入口仅接受 TLS 1.3。独立网关同时握手数上限为 max_sessions 与 64 的较小值，单次握手限 5 秒 |
| WSS | 设置 transports.websocket 后随入口启用 TLS。客户端启用 `websocket,tls`，用 [WebSocketConfig::connect_tls](../../crates/liltwire/src/websocket.rs) 传入 wss 地址、TlsClient 和 Origin。浏览器声明的 Origin 须与配置精确匹配 |
| QUIC、WebTransport | 在 transports 增加 quic、webtransport 地址，继承入口的证书和客户端校验。移除旧 transports.cert 和 transports.key。验证目标客户端是否支持所要求的客户端证书 |
| 原始 UDP | 与受保护入口互斥，不能同时设置 transports.udp |
| 诊断 | metrics 位于顶层。配置 admin_tls 后，healthz、readyz、metrics 和可用的 observability.pb 都需 HTTPS 客户端证书。最多同时处理 16 条连接，握手与请求共用 3 秒 |

测试结束后停止服务，核对临时目录确为本次创建，再清理其中的测试密钥、证书和示例工程。

## 5. 轮换、回退和身份绑定

1. 记录当前版本、各端证书序列号、过期时间和受信根，保留上一套有效材料。先部署兼容新旧 CA 的信任包，双向认证需同时核对两个方向。
2. 在原路径替换匹配的文件。先运行 check，再在独立 Gateway 标准输入键入 `reload-tls`。检查日志是否出现 `reloaded TLS material for new connections`。文件解析或密钥配对失败会保留原配置。路由更新使用 `reload`，两条命令分别生效。
3. 用全新连接分别验证玩家、上游和运维身份。原有会话和控制连接仍沿用旧身份，主 TCP 尚未完成的握手会被取消。排空旧连接后再移除旧根，并验证旧身份被拒绝。
4. 若加载成功但业务握手失败，恢复上一套仍受信任的材料并再次加载，逐段重测。QUIC 和 WebTransport 在原端口为后续握手加载新证书和客户端信任根。各入口依次切换，换证前已开始的握手可能仍使用原策略。用新客户端分别验证新旧身份，已有会话需主动排空。改变路径、监听地址或认证模式时需滚动重启。脚手架服务更新文件后也需重启。内存 World 重启前先处理业务状态。
5. 集群部署先配置客户端验证器，再由 `TlsListener::accept_authenticated` 回调按叶证书 DER 查受信名册，拒绝未知证书，将核定的节点号交给 `Coordinator::serve_as`。使用 Realm 时同时核对区服。换证期间可把两张合法证书临时映射到同一节点。参考[节点注册测试](../../crates/liltwire-gateway/tests/tls.rs)。

## 6. 验收和故障定位

从框架仓库根目录执行。测试使用临时证书和回环端口，无需第 2 节的证书。

```sh
cargo +stable test --locked -p liltwire --no-default-features --features tls --test tls
cargo +stable test --locked -p liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway shared_client_ca
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
```

| 现象 | 优先核查 |
| --- | --- |
| check 失败 | 顶层表位置、相对路径、空 CA、证书私钥配对、通配地址端口冲突、重复声明旧传输证书 |
| 玩家连接后立即断开 | 明文误入 TLS 端口、客户端漏带证书、CA 或用途不符。TLS 1.3 的拒绝可能在首次读写时才到达，验证要包含一次登录 |
| 握手成功但登录失败 | 核对玩家凭据、签发实例、最低代次、票据期限和重放记录。禁止记录票据或玩家正文 |
| 应用 Gateway 持续 503 | 先查 18001，再查 17001。核对 World 地址、world.test、node-ca、Gateway 客户端私钥和后端健康状态 |
| WSS 无法升级 | 检查 wss 协议、目标端口、Origin、浏览器证书选择。页面来源与 TLS 服务名分别校验 |
| 探针无 HTTP 响应 | 核对 HTTPS、回环地址、运维身份、超时和服务名。普通 HTTP 探针需同步改造，见[容器部署说明](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) |
| 换证后旧连接仍可用 | 检查客户端是否复用了连接，确认排空和信任包切换已执行。用新建连接核验旧身份 |

发布前继续执行[运行验收](operations.md)与[生产准备清单](production-readiness.md)。
