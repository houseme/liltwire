# Liltwire 快速开发实战指南

[English](../en/quick-development.md) · [文档首页](README.md) · [使用者指南](user-guide.md) · [开发者指南](developer-guide.md)

给双人协作游戏加一个**狂暴提示**。目标剩余 1 到 50 点生命值时，客户端显示 `enraged=true`。满血和已击败时都显示 `false`。本次只做状态提示，沿用原有攻击和伤害规则。

你将改动生成工程中的两个 Rust 文件。在 `src/lib.rs` 中定义、注册查询并测试四个边界值，在 `src/bin/play.rs` 中显示攻击前的状态。最后检查新协议能否兼容旧客户端，再用两名本地玩家实测。

## 1. 创建独立游戏

准备 Rust stable（[工作区](../../Cargo.toml) 要求 1.100.1 或更高）、Cargo、原生 C 工具链、CMake 和 curl。只使用本机回环，无需数据库或全局安装 CLI。以下命令使用 Bash 或 Zsh。

在**终端 A 的框架仓库根目录**执行。确保相邻目录 `phase-game` 尚不存在或为空。保留这个终端，后面还要使用 `$framework`。

```sh
framework="$PWD"
game="$framework/../phase-game"
rustc +stable -V
cargo +stable run --locked -p liltwire-cli -- init all --dir "$game"
cd "$game"
cargo +stable test --lib
```

应通过两个测试，分别验证同一 tick 的重复攻击与规则更新、两名玩家共享状态。第一次测试生成游戏自己的 `Cargo.lock`，后续使用 `--locked`。从现在到第 5 节都在游戏目录操作。它通过本地路径依赖框架，移动源码后需更新生成的 `Cargo.toml`。

先看[游戏模板](../../tools/liltwire-cli/templates/lib.rs)里的两条路径。

| 需求 | 代码路径 | 何时得到结果 |
| --- | --- | --- |
| 读状态 | `Inspect` → `Room::subscribe` → `latest` | 立即取得已发布的快照，可能还有攻击排队 |
| 改状态 | `Hit` → `Room::try_send` → `Encounter::apply` → `tick` | 房间结算后通过 `oneshot` 返回该批次的最终分数 |

狂暴提示属于第一种。把它注册在已有的 `Combat` 模块里即可复用同一个房间。若要新建独立业务模块，另见 [CLI 的模块与路由生成](../../tools/liltwire-cli/README.zh-CN.md)。

## 2. 增加只读路由

在游戏的 `src/lib.rs` 中找到 `impl Route for Hit`，在它结束后插入以下代码。文件顶部已经导入 Serde 和应用层 prelude。

```rust
/// Public state of the target at a single simulation step.
#[derive(Serialize, Deserialize)]
pub struct PhaseView {
    /// Step at which the room published this state.
    pub tick: u64,
    /// Remaining target health before the next attack.
    pub health: u16,
    /// True only while the target is alive at half health or below.
    pub enraged: bool,
}

/// Read the target's phase without queueing an attack.
pub struct Phase;

impl Route for Phase {
    const ID: u16 = 3;
    const NAME: &'static str = "encounter.phase";
    type Request = ();
    type Response = PhaseView;
}
```

原来的 `Inspect` 和 `Hit` 继续使用 ID 1、2 和原始 `Score`。新路由使用独立的非零 `u16` ID 和名称。请求 `()` 表示调用方无需提交血量或玩家号。若以后要返回私有状态，从处理器的 `ctx.player` 识别玩家并过滤结果。

在同一文件的 `impl Module for Combat` 中，将下面的代码插到 `routes.register::<Hit, _, _>` **之前**。保留原有 `Inspect` 和 `Hit` 注册。最后的 `Hit` 闭包会移入 `self.0`，因此先克隆房间句柄。

```rust
        let phase_room = self.0.clone();
        routes.register::<Phase, _, _>(move |_, ()| {
            let snapshot = phase_room.subscribe().latest();
            let health = snapshot.state.health;
            let view = PhaseView {
                tick: snapshot.tick,
                health,
                enraged: (1..=50).contains(&health),
            };
            async move { Ok(view) }
        })?;
```

只取一次快照，保证 `tick`、`health` 和 `enraged` 来自同一步。`Room` 的克隆共享同一个模拟任务。处理器不持有可变游戏状态，也不会等待下一次 tick。可对照[路由注册与派发](../../crates/liltwire-app/src/world.rs)和[房间循环](../../crates/liltwire-game/src/lib.rs)阅读。

## 3. 测边界，并证明查询没有扣血

把以下测试追加到 `src/lib.rs` 末尾。模板里的 `encounter()` 只在测试构建时存在，因此把用例放在这个文件里。

```rust
#[tokio::test]
async fn phase_reads_without_damage() -> io::Result<()> {
    for (health, expected) in [(51, false), (50, true), (1, true), (0, false)] {
        let mut target = encounter();
        target.score.health = health;
        let (room, owner) = Room::spawn(target, RoomConfig::default())?;
        let world = game(room.clone(), 2)?;
        let keys = keys()?;
        let mut player = world.local_client(&keys[..32]).await?;

        let view = player.call::<Phase>(()).await?;
        assert_eq!((view.health, view.enraged), (health, expected));
        assert_eq!(player.call::<Inspect>(()).await?.health, health);

        player.logout().await?;
        room.shutdown();
        let final_state = owner.await.map_err(io::Error::other)?;
        assert_eq!(final_state.score.health, health);
    }
    Ok(())
}
```

```sh
cargo +stable test --locked --lib phase_reads_without_damage
cargo +stable test --locked --lib
```

第一条应命中 1 个测试，第二条应通过全部 3 个。每个边界都用新房间，直接设置初始血量，无需等待定时器。`Inspect` 检查当前快照，最后再检查房间排空后的实际血量，能发现误入队、尚未在快照中体现的攻击。

[`World::local_client`](../../crates/liltwire-app/src/client.rs) 经过认证、编解码和命令派发。它使用内存流，TCP 连接由第 5 节单独验证。

## 4. 更新客户端并核对旧协议

打开 [`src/bin/play.rs` 对应的模板](../../tools/liltwire-cli/templates/play.rs)作对照。在生成的 `src/bin/play.rs` 中将 `use coop_game` 那一行替换为下行。

```rust
use coop_game::{Hit, Phase, keys};
```

保留 `Client::login`，从 `let before` 到 `client.logout().await`（含）替换为以下代码。保留 `main` 最后的右花括号。

```rust
    let before = client.call::<Phase>(()).await?;
    let after = client.call::<Hit>(()).await?;
    println!(
        "player={} tick={} health={} enraged={} -> health={}",
        client.player(),
        before.tick,
        before.health,
        before.enraged,
        after.health
    );
    client.logout().await
```

这里显示的 `tick` 和狂暴标志都属于**攻击前**的快照，箭头右侧来自 `Hit` 的结算回包。两次请求之间可能有其他玩家行动。要显示这次攻击的结果，直接使用回包。

在终端 A 先比较[已冻结的 v1 声明](../../crates/liltwire-protocol/tests/fixtures/encounter_v1.rs)，再生成 v2 客户端文件。

```sh
cargo +stable run --locked --manifest-path "$framework/Cargo.toml" -p liltwire-cli -- \
  protocol check "$framework/crates/liltwire-protocol/tests/fixtures/encounter_v1.rs" src/lib.rs
cargo +stable run --locked --manifest-path "$framework/Cargo.toml" -p liltwire-cli -- \
  protocol src/lib.rs target/phase-sdk --version 2
cat target/phase-sdk/protocol.md
```

检查应输出 `compatible with 2 routes and 0 events`。这是基线已有的两条路由。新生成的 `protocol.md` 应列出三条，编号 3 对应 `encounter.phase`，同目录还有 `sdk.rs` 和 `sdk.ts`。检查只比较声明，实际是否挂载由上一步的调用测试确认。修改协议后若输出文件已存在且内容不同，改用新的空目录。

## 5. 在线调规则，验证阶段切换

终端 A 在游戏目录启动单进程服务，保持运行。

```sh
cargo +stable run --locked --bin monolith
```

**终端 B 从框架仓库根目录**进入同一个游戏目录，检查返回 `HTTP/1.1 204 No Content`。暂时不要攻击。

```sh
cd ../phase-game
curl -i http://127.0.0.1:17001/readyz
```

在编辑器中将游戏的 `rules.toml` 整份替换为以下内容并保存。初始版本为 1。若已经改过，选择比当前有效版本更高的编号。

```toml
revision = 2

[values]
damage = 50
```

服务每秒检查一次。看到终端 A 的 `applied rules revision 2` 后，在终端 B 依次运行以下命令。每个客户端都会登录、查询、攻击并登出。

```sh
cargo +stable run --locked --bin play -- 1
cargo +stable run --locked --bin play -- 2
cargo +stable run --locked --bin play -- 1
```

新开局且没有其他攻击时，忽略随运行时间变化的 `tick`，按下表核对。

| 玩家 | 攻击前 `health` | `enraged` | 攻击后 `health` |
| --- | ---: | --- | ---: |
| 1 | 100 | false | 50 |
| 2 | 50 | true | 0 |
| 1 | 0 | false | 0 |

在终端 B 执行 `curl -fsS http://127.0.0.1:17001/metrics | grep liltwire_world_commands_total`，应看到 `6`，即三次查询和三次攻击。完成后在终端 A 按 Ctrl+C。重启会重置血量，保存过的规则仍在磁盘上。要恢复每次扣 1 点，使用更高版本号发布 `damage = 1`。

## 6. 排错与复验

| 现象 | 先检查 |
| --- | --- |
| `UnknownRoute` | 确认 `Combat::register` 已注册 ID 3，重启正在运行的旧服务。规则热更新只读取 TOML |
| 首击仍扣 1 点 | 核对游戏目录和发布日志。[配置中心](../../crates/liltwire-app/src/config.rs)拒绝旧版本和同版本不同值，模板只接受 1 到 100 的伤害。重载失败会保留上一版 |
| `Address already in use` | 停止旧实例，或在启动前修改 `game.toml`，同时更新 curl 所用的管理端口 |
| 找不到 `config/players.key` | 在游戏目录用 `cargo +stable run --locked --manifest-path "$framework/Cargo.toml" -p liltwire-cli -- dev-keys --dir .` 补建。只用于本地测试，勿提交凭据 |
| 攻击超时 | 已入队的攻击可能仍会结算。同一玩家只在一个 tick 内去重，跨 tick 重发可能再次扣血。先核对结果 |

在终端 A 执行 `cd "$framework"` 回到**框架仓库根目录**。用 `cargo +stable doc --locked -p liltwire-app -p liltwire-game --no-deps --open` 打开本地 API 文档，搜索 `Client::call`、`Room::try_send` 或 `ConfigCenter` 查看失败处理和示例。以下命令可运行文档测试和短时重连模拟。

```sh
cargo +stable test --locked --doc -p liltwire-app -p liltwire-game
cargo +stable simulate local 10 10
```

模拟末行应有 `players=10`、`resumed=10`、`replies` 大于零和 `failures=0`。它验证框架的重连路径。自定义玩法由第 3、5 节验证。继续阅读[分离部署](user-guide.md)、[系统回归](regression.md)或[上线验收清单](production-readiness.md)。
