# liltwire-providers

[English](README.md) · [工作区](../../README.zh-CN.md) · [源代码](src/lib.rs) · [Apache-2.0](../../LICENSE)

**[应用级 Provider](#身份一次性验证码与支付回调)** 默认关闭。在应用自己的 HTTPS 服务或可信任务中使用。可通过 `liltwire_app::providers` 显式导入，具体实现不进入 Prelude。先在工作区运行[手机号登录示例](../liltwire-app/examples/phone_login.rs)。它用进程内信箱接收验证码，实际验证账号、签发一次性票据并执行游戏命令，不发送短信。

```sh
cargo +stable run --locked -p liltwire-app --features otp --example phone_login
# player=42 room=7 sequence=10
```

通过可信 DNS 名称或带版本的 TOML 文档更新运行中的[网关](../liltwire-gateway/README.zh-CN.md)。适配器提供后端地址和健康名单，网关将新策略用于新连接，已有会话保持原归属。发布方可以改变流量去向，请将发布权限限制在可信控制面。

## 监听文件

在工作区根目录运行以下命令。示例只打印本地路由决策，不会监听游戏端口或连接后端。

```sh
cargo +stable run --locked -p liltwire-providers --example discovery -- crates/liltwire-providers/examples/discovery.toml
```

[示例程序](examples/discovery.rs) 读取下方的[示例配置](examples/discovery.toml)。试验时请复制到自己的目录，并将最后一个参数换成副本的路径。在同目录写入临时文件，将 `revision` 提高到 2，并将 `healthy` 改为 `["green"]`，再通过重命名原子替换原文件。下一次成功轮询将打印新版本和后端状态。按 Ctrl+C 停止。

```toml
[routes]
service = "counter"
revision = 1
target = "blue"
window_ms = 10000
max_pause_ms = 500
parallelism = 4

[routes.backends.blue]
addr = "127.0.0.1:7001"
capacity = 64

[routes.backends.green]
addr = "127.0.0.1:7002"
capacity = 64

[discovery]
healthy = ["blue"]
failure_threshold = 3
cooldown_ms = 5000
```

顶层只允许 `[routes]` 和 `[discovery]`。开发网关的 [gateway.toml](../../gateway.toml) 还包含监听地址和管理设置，需要另建发现文档。即使只调整健康名单，也要提高版本号。

## 选择数据源

| Cargo 特性 | 入口 | 发布方职责 |
| --- | --- | --- |
| 默认 | `Source::file(path)` | 写入完整的 UTF-8 文件并原子替换 |
| 默认 | `Source::dns("counter", "localhost", 7001, 64)?` | 维护使用同一端口的可互换实例，每个实例 64 个席位 |
| `sqlite` | `Source::sqlite(pool, "counter")` | 通过 SQLx SQLite 连接池按服务名单行更新 |
| `postgres`、`mysql`、`redis`、`fjall` | `Source::database(db, "counter")` | 使用独立业务键，通过 `Database::compare_exchange` 替换完整文档 |

SQLite 表由控制面预建。选中行的 `service` 必须等于配置中的 `routes.service`。将完整的 TOML 文档以 UTF-8 字节写入 `document`。

```sql
CREATE TABLE liltwire_discovery (
    service TEXT PRIMARY KEY,
    document BLOB NOT NULL
);
```

启用共享存储特性后，可从当前 crate 引入 [liltwire-storage](../liltwire-storage/README.zh-CN.md) 的 `Database` 和 `PoolConfig`。使用只读账户前请预建共享存储的 SQL 表，并设置 `create_table: false`。建议将 `max_payload` 设为 `MAX_DOCUMENT`。连接地址和凭据由宿主管理。若发布超时，必须重新读取权威值，核对结果后决定是否重试。

## 通过 DNS 发现可互换实例

创建一次 [DNS 数据源](src/dns.rs)，后续继续使用该句柄或其克隆。可传给下面的启动函数或 `Server::gateway_with_source`。每次读取都调用系统解析器，返回的地址去重后全部进入健康名单。此数据源无法判断房间归属或应用是否就绪，只能发布能处理相同流量的实例。

首次成功解析时版本为 1。仅改变顺序或返回重复地址不会提高版本。地址下线时移出健康名单，保留席位定义和 `dns-1` 这样的本地名称。查询失败、结果为空或累计超过 64 个不同端点时，网关保持上一版策略。读取期限包含等待上一次查询的时间。系统解析可能在超时后才完成，因此克隆之间串行查询并丢弃迟到的结果。

版本和名称仅在同一数据源内有效。需要清空历史时请同时重建数据源和网关。开发服务器要求**全部历史地址**都使用回环端点且与监听地址分离。合法的解析结果若违反这些限制，即使服务器拒绝更新也会留在数据源历史中。

## 加载、刷新和停止

```rust
use liltwire_gateway::{Gateway, GatewayLimits};
use liltwire_providers::{Source, Update};
use std::{io, time::Duration};

async fn bootstrap(source: &Source) -> io::Result<Gateway> {
    let deadline = Duration::from_secs(2);
    let snapshot = source.load(deadline).await?;
    let gateway = snapshot.gateway(GatewayLimits::default())?;
    match source.refresh(&gateway, deadline).await? {
        Update::Applied(rev) => println!("installed revision {rev}"),
        Update::Unchanged(rev) => println!("current revision {rev}"),
    }
    Ok(gateway)
}
```

- `Source::load` 会检查读取期限和路由策略，文档类数据源还会检查 UTF-8、大小和结构。首次读取失败会返回错误，宿主决定能否继续启动。
- 监听和刷新任务应使用同一个 `Gateway` 实例，克隆之间共享状态。`Source::refresh` 只读一次。`Source::watch` 接收一个数据源句柄，立即读取一次，此后串行轮询，错过的定时触发会跳过。示例每秒轮询，读取期限为两秒，两个时长均不得小于 1 毫秒。
- 为 `watch` 传入 `CancellationToken`，停止时取消令牌并等待任务结束。取消可以打断尚未完成的读取，已经开始的同步安装可能完成。回调应快速返回，耗时操作另行调度。

## 理解更新结果

| 观察结果 | 行为与处理方式 |
| --- | --- |
| 合法的新版本 | 返回 `Update::Applied`。用 `backend_stats(None)` 核对后端状态及可用容量 |
| 相同版本但健康名单发生合法变化 | 返回 `Update::Unchanged`。要更改策略请提高版本号 |
| 数据源丢失、UTF-8 非法、文档超过 512 KiB、实例名未知或版本过旧 | 调用方或监听回调收到错误。保留最后一次生效的策略，修复数据源 |
| 合法新版本的健康名单为空 | 暂停新准入。发布更高版本的非空名单恢复接入 |
| 删除已有实例或修改其地址与容量 | 安装失败。保留原实例定义，从健康名单移除原名称，再用新名字增加替代实例 |

适配器不主动探测实例，也不会跨进程保存已接纳版本的下限。重启时应从权威源加载最新版本。长期读取失败时，由宿主决定允许沿用旧策略的时长。要求固定归属的房间需要单独指定目标。

## 身份、一次性验证码与支付回调

[特性清单](Cargo.toml) 将应用提供方与服务发现、数据存储分开配置。`full` 启用下列应用集成，数据库特性需单独选择。单进程演示可使用内存实现，需要多进程协作时可选用支持的共享持久化存储。

| 特性 | 接入方式和宿主职责 |
| --- | --- |
| `providers` | 提供通用错误类型和[支付注册表](src/payment.rs)。仅注册宿主实际支持的渠道 |
| `identity` | 账号查询、注册和显式绑定。[World 登录适配器](../liltwire-app/src/login.rs) 用已验证的账号和宿主授权的角色换取登录票据 |
| `otp` | [手机验证](src/otp.rs) 绑定接收者与用途，可配置有效期、冷却时间、位数和尝试上限。发送耗时计入有效期 |
| `notification-alisms` | [阿里云短信](src/notification.rs) 发送器。为允许的用途绑定已批准的模板。响应成功表示服务已受理请求 |
| `payment-alipay`、`payment-apple`、`payment-douyin`、`payment-quicksdk`、`payment-wechat-mini`、`payment-wechat-pay` | 分别启用支付渠道，调用前检查对应实现支持的能力 |

由可信宿主管理凭据。不要记录票据、短信请求地址、回调正文或原始上游错误。为服务发现、[验证码状态](src/otp/database.rs)和[回调去重记录](src/payment/replay.rs)使用独立命名空间。多实例应同步时钟，避免尚未到期的数据被淘汰。过期记录可能需要单独清理。

使用 `verify_order_notification` 时，通过可信配置选择渠道，传入原始请求。从权威存储读取预期订单，核对返回状态。遇到重复通知时先查订单账本。回调去重记录可能在发放事务提交前就已保存。应将业务结果和待投递事件一起提交，后续投递按幂等方式处理。

### 处理验证码发送延迟

[签发流程](src/otp.rs) 从存储预留之前开始计时，默认有效期 300 秒，冷却期 60 秒。发送服务只能使用剩余有效期。耗时达到冷却期时，服务会在返回挑战 ID 前重新确认该挑战仍然有效，过期或被替换的挑战不会作为成功结果返回。客户端倒计时应使用响应中的 `expires_in`。参见[延迟投递测试](tests/otp.rs)。

### 身份与投递

身份契约和平台集成复用 [Elura Providers](https://elura.rustyspottedcat.dev/zh/providers/) 0.3.2。`IdentityRegistry` 支持游客、密码、手机号、OAuth 2.0、JSON 授权码交换、微信、微信小程序、抖音和 QuickSDK。实现 `IdentityBindingStore` 后，按提供方和外部主体查询已有账号。`IdentityService::register` 和 `link` 需显式调用。自定义提供方实现 `IdentityProvider` 或 `PaymentProvider`，使用 `async_trait`、唯一小写名称、拒绝未知字段的凭据及准确的能力声明。

- 游客密钥至少 32 个随机字节，通过 `GuestProvider::new_rotating` 轮换。密码库只保存 Argon2 哈希。OAuth 回调先核对登录会话中的 state、PKCE 验证器和固定重定向地址。宿主管理 HTTP 会话和限流，游戏协议只传短期票据。
- `OtpService` 默认 6 位、5 分钟有效、60 秒重发冷却、最多尝试 5 次。`login` 与 `bind_phone` 分开投递和验证。只向客户端返回随机挑战 ID。密钥至少 32 个随机字节，轮换后旧挑战失效。`with_memory` 最多保留 4096 个活跃接收者与用途组合。多副本通过 `new` 注入 `DatabaseOtpStore`，可选 Redis、PostgreSQL、MySQL。本地也可用 Fjall。
- 配合 `notification-alisms` 时为每个用途设置含 `code` 变量的模板。[SendSms](https://help.aliyun.com/zh/sms/developer-reference/api-dysmsapi-2017-05-25-sendsms) 使用 HTTPS 和 ACS3，响应最多读取 64 KiB。[流控错误](https://help.aliyun.com/zh/sms/developer-reference/api-error-codes) 可通过 `ProviderError::is_retryable()` 识别为可重试。投递失败后仍保留冷却，超时需先核实投递结果。
- 部分上游库会先缓冲完整响应再检查大小，需在出口设置响应上限。禁用凭据的 Debug 输出、带查询参数的 URL 日志和短信内容采集。

### 支付能力

| 注册名 | 下单 | 查询 | 通知 | 购买验证 |
| --- | --- | --- | --- | --- |
| `alipay` | 是 | 是 | 是 | — |
| `apple` | — | — | 是 | 是 |
| `douyin` | — | 是 | 是 | — |
| `quicksdk` | — | — | 是 | — |
| `wechatmini` | 是 | — | 是 | — |
| `wechatpay` | 是 | 是 | 是 | — |

先保存商户订单与最小货币单位计价的 `Money`，只把必要的 `ClientPayload` 返回客户端。内置渠道均不提供公共退款操作。微信小程序的会话密钥只随单次下单传入。回调入口限制正文为 1 MiB，保留 HTTP 方法、URI、标头和原始字节。验签后从订单库读取 `ExpectedPayment` 并核对付款人和环境。库校验渠道、订单、金额、币种、商品、数量及已绑定的交易号，再原子登记事件。仅在状态为 `Succeeded` 时按订单幂等发放。

[Apple V2 通知](https://developer.apple.com/documentation/appstoreservernotifications/responsebodyv2decodedpayload) 缺少商户订单号，请用 `verify_order_notification` 通过已验证的平台交易号关联已保存的购买记录和商品。只加载 StoreKit 指定的根证书，生产配置需要 App Apple ID。当前[实现](src/payment/apple.rs)支持中国大陆商店的人民币交易和带签名交易的通知，离线校验证书有效期、签名链与用途，不执行 OCSP。

[身份测试](tests/identity.rs)、[验证码测试](tests/otp.rs)、[渠道测试](tests/payment_channels.rs)和[回调去重测试](tests/payment_replay.rs)覆盖本地逻辑。真实商户、短信和第三方平台环境仍需单独验证。

## 运行 Rust 测试

```sh
cargo +stable test --locked -p liltwire-providers
cargo +stable test --locked -p liltwire-providers --features sqlite
cargo +stable test --locked -p liltwire-providers --features otp,fjall --test otp --test payment_replay
cargo +stable test --locked -p liltwire-providers --all-features
```

[数据源测试](tests/sources.rs)覆盖文件、存储和失败恢复。每个共享后端还会通过两个独立的连接池验证发送冷却、验证码单次消费和支付事件防重放。6 个外部测试默认跳过，会写入新的测试命名空间。仅通过 `LILTWIRE_TEST_REDIS`、`LILTWIRE_TEST_POSTGRES` 或 `LILTWIRE_TEST_MYSQL` 指向可丢弃的测试库，再运行对应命令。

```sh
cargo +stable test --locked -p liltwire-providers --features otp,redis --test sources --test otp -- --ignored
cargo +stable test --locked -p liltwire-providers --features otp,postgres --test sources --test otp -- --ignored
cargo +stable test --locked -p liltwire-providers --features otp,mysql --test sources --test otp -- --ignored
```
