# 参与 Liltwire 框架开发

[English](../en/contributing.md) · [框架用户指南](user-guide.md) · [实现指南](README.md) · [项目首页](../../README.zh-CN.md) · [系统回归](regression.md)

[开发者指南](developer-guide.md) · [小规格 Spot 实机验证](spot-validation.md)

面向修改框架源码、修复问题、补测试或维护脚手架的贡献者。下面以规则热更新为例，从复现行为走到提交评审。只想增加游戏玩法时，请先看[用户指南](user-guide.md)。

## 1. 准备工作区

从自己的 fork 或项目仓库克隆，在工作区根目录执行以下命令。已有工作区先检查状态，避免混入其他改动。分支名仅为示例。

```sh
git status --short --branch
git switch -c houseme/config-reload
rustc +stable --version
cargo +stable metadata --locked --no-deps --format-version 1
cargo +stable test --locked -p liltwire-app --test config
```

[根清单](../../Cargo.toml) 使用 edition 2024、resolver 3，声明 Rust 1.100.1。[工具链配置](../../rust-toolchain.toml) 选择 stable、rustfmt 与 Clippy。准备本机编译工具链和 CMake。网络测试需要回环端口，文件测试使用临时目录。普通开发不依赖外部数据库。

## 2. 从行为定位代码

| 改动范围 | 源码入口 | 重点核对 |
| --- | --- | --- |
| 网络与编解码 | [帧](../../crates/liltwire/src/frame.rs)、[TCP](../../crates/liltwire/src/tcp.rs)、[负载](../../crates/liltwire/src/codec.rs) | 长度上限、部分读取取消、额度归还和旧端兼容 |
| 应用与房间 | [World](../../crates/liltwire-app/src/world.rs)、[Room](../../crates/liltwire-game/src/lib.rs) | 同一玩家执行顺序、命令入队与实际执行、慢订阅者 |
| 会话和路由 | [网关](../../crates/liltwire-gateway/src/lib.rs)、[应用接入](../../crates/liltwire-app/src/infrastructure.rs) | 身份来源、路由预检、准入复核和撤销 |
| 服务发现与基础设施 | [providers](../../crates/liltwire-providers/src/lib.rs)、[adapters](../../crates/liltwire-adapters/src/lib.rs) | 快照版本、租约、重复投递、断线与关闭 |
| 存储与迁移 | [存档](../../crates/liltwire-game/src/storage.rs)、[数据库](../../crates/liltwire-storage/src/lib.rs)、[整房迁移](../../crates/liltwire-cluster/src/transfer.rs) | 归属代次、tick、重复写入、提交结果未知时的恢复 |
| 配置表与脚手架 | [工作簿](../../crates/liltwire-tables/src/lib.rs)、[CLI](../../tools/liltwire-cli/src/main.rs) | 格式往返、索引冲突、已有文件保护、生成项目可编译 |
| 日志与可观测性 | [写入器](../../crates/liltwire-logging/src/lib.rs)、[初始化](../../crates/liltwire-observability/src/lib.rs) | 过载丢弃、无远端配置时的输出、停止顺序和字段隐私 |

## 3. 验证无效规则不会替换当前版本

假设有人反馈修改伤害后，正在运行的对局没有按预期更新。先区分文件读取、规则发布和消费三个阶段。

1. [模板](../../tools/liltwire-cli/templates/lib.rs) 的 `run` 加载 `rules.toml`，通过 `ConfigCenter::watch` 轮询。示例的 `validate` 决定伤害能否取某个值。调整玩法范围时修改这里。
2. [配置中心](../../crates/liltwire-app/src/config.rs) 的 `reload` 读取文件，`publish` 比较版本并调用校验器。完全相同的重试返回 `Ok(false)`，旧版本或同版本不同内容报错。只有新版本通过校验后才会发布。
3. `Encounter::tick` 使用当前规则结算。已经持有旧版本的读者可以完成该步。不要在同一个 tick 中为每名玩家重复读取可能变化的版本。

先运行现有[配置回归](../../crates/liltwire-app/tests/config.rs)，确认过滤器实际命中一个测试。若发现新的失败场景，先把最小输入和预期结果写成 Rust 测试，再改实现。

```sh
cargo +stable test --locked -p liltwire-app --test config -- --exact rule_changes_are_atomic_and_tick_readers_keep_their_view
```

下面展示一个可以放进 `crates/liltwire-app/tests/config.rs` 的独立场景。被拒绝的版本号可以在修正后重新提交，之前固定的视图仍保持不变。示例复用该文件已有的 `Rules`、`valid` 和导入。

```rust
#[test]
fn corrected_revision_can_follow_a_validation_error() -> io::Result<()> {
    let rules = |revision, damage| Revision { revision, values: Rules { damage } };
    let mut center = ConfigCenter::new(rules(1, 5), valid)?;
    let reader = center.subscribe();
    let pinned = reader.current();
    assert!(center.publish(rules(2, 0)).is_err());
    assert_eq!(reader.current().revision, 1);
    assert!(center.publish(rules(2, 3))?);
    assert_eq!(reader.current().values.damage, 3);
    assert_eq!(pinned.values.damage, 5);
    Ok(())
}
```

## 4. 选择验证范围

单元、集成和端到端测试使用 Rust 和 Cargo。私有实现放在模块内的 `#[cfg(test)]`，公开行为放在对应 crate 的 `tests/`。用本机临时端口、临时目录、通道或可控时钟隔离测试。以下命令按改动范围选择执行。

```sh
cargo +stable test --locked -p liltwire --no-default-features --features tcp --test tcp
cargo +stable test --locked -p liltwire-game --test room --test storage
cargo +stable test --locked -p liltwire-gateway --test routing --test handoff
cargo +stable test --locked -p liltwire-app --features adapters --test adapters
cargo +stable test --locked -p liltwire-storage --features fjall
cargo +stable test --locked -p liltwire-cli
```

修改生成器时，除 CLI 测试之外还要在新目录中构建生成物。若 `../review-game` 已存在，请选择其他空目录。请将命令中的路径一并替换。

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir ../review-game
cargo +stable run --locked -p liltwire-cli -- module inventory --dir ../review-game
cargo +stable run --locked -p liltwire-cli -- route inventory.list_items --id 100 --dir ../review-game
cargo +stable test --manifest-path ../review-game/Cargo.toml
```

修改可选依赖时，用根清单统一声明版本和共享特性，由成员通过 `workspace = true` 继承。分别验证默认、目标单特性和全特性。只有依赖确实变化时才更新并审查 `Cargo.lock`。修改诊断协议时，编辑 [runtime.proto](../../crates/liltwire-observability/proto/runtime.proto)，由[构建脚本](../../crates/liltwire-observability/build.rs) 生成类型，保留已有字段编号。

### 升级依赖后检查兼容性

以下第一行只用于计划中的版本升级，需要安装 `cargo-edit`。先更新锁文件，再提高兼容版本要求，最后处理可能破坏 API 的版本。日常回归从锁定依赖的检查开始。完整 SDK 测试需要 Node.js 与 TypeScript 编译器。

```sh
cargo update --verbose && cargo upgrade --verbose && cargo upgrade --verbose --incompatible
git diff -- Cargo.toml Cargo.lock '*/Cargo.toml'
cargo tree --locked --workspace --all-features --duplicates
cargo check --locked --workspace --all-targets --all-features
cargo test --locked -p liltwire --no-default-features --features codec --test codec
cargo test --locked -p liltwire-tables --features formats --test formats
cargo test --locked -p liltwire-providers --features payment-apple --test payment_channels
cargo test --locked -p liltwire-storage --features fjall
cargo test --locked -p liltwire-protocol --test generate -- --include-ignored
cargo test --locked -p liltwire-cli
```

核对工作区直接依赖和锁文件实际解析版本。通过 `cargo tree --locked --workspace --all-features -i 包名@版本` 确认旧版的使用方。第三方包可能仍需要旧版。升级语法解析器时同时检查协议提取和 CLI 路由冲突，按上节构建独立游戏。压缩库升级时保留[旧 LWC1 报文](../../crates/liltwire/tests/codec.rs)，分别验证旧写新读和新写旧读。只做当前版本的自编码自解码无法覆盖滚动发布。

## 5. 提交前检查与评审

```sh
cargo +stable fmt --all --check
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable test --locked --workspace --all-features
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked --workspace --all-features --no-deps
git diff --check
git status --short
```

最后的 rustdoc 命令使用 POSIX shell 的环境变量语法。`--all-features` 不会自动运行 `#[ignore]` 用例。按[存储](../../crates/liltwire-storage/README.zh-CN.md)、[适配器](../../crates/liltwire-adapters/README.zh-CN.md)和[服务提供方](../../crates/liltwire-providers/README.zh-CN.md)说明选择独立测试库。部分 SQL 发件箱测试要求空库，禁止使用生产连接。

- 代码注释和 Rustdoc 只用英文。说明接口的前置条件、返回值、资源归属、取消和失败行为。同步更新英文 `README.md`、中文 `README.zh-CN.md` 及受影响的双语指南。
- 按功能组织提交，包含实现、回归测试和说明。用 `git add -p` 选择已跟踪文件的改动，按路径加入新文件。检查 `git diff --cached` 和 `git diff --cached --check`。不要提交密钥、运行日志或临时数据库。
- 在 PR 中说明如何复现、修复前后差异、兼容性影响、执行过的命令和跳过的测试。性能改动附相同输入、构建模式、采样次数与波动范围。区分本机模拟、真实外部服务和 CI 的验证结果。
