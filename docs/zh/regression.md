# Liltwire 系统回归快速指南

[English](../en/regression.md) · [Codex 技能](../../.agents/skills/liltwire-regression/SKILL.md) · [五类模拟](simulation.md) · [发布与恢复](operations.md)

从框架仓库根目录执行。使用 stable Rust、提交的 Cargo.lock 和允许回环连接的本机环境。首次构建还需要 TLS 的本机构建工具链。以下命令不需要真实商户或生产账号。

## 1. 先跑一轮

```sh
git status --short --branch
git rev-parse HEAD
rustc +stable -V
cargo +stable simulate local 10 10
```

第一个 10 是玩家数，第二个 10 是运行秒数。程序在本机临时端口启动 World，每名玩家中途断线一次。成功时退出码为 0，末行应有 `players=10`、`resumed=10`、正数 `replies`、`failures=0` 和延迟分位数。只有 ready 行说明服务已启动，尚未完成验证。

接着执行 `cargo +stable regression`，运行全工作区、全特性测试及文档测试。失败后继续运行其他测试目标，最终仍以非零退出码报告失败。两个快捷命令都在 [.cargo/config.toml](../../.cargo/config.toml) 中定义，不安装新 CLI。若在生成的游戏目录中看不到命令，请切回框架根目录。

## 2. 按改动选择验证范围

| 场景 | 建议验证 | 完成条件 |
| --- | --- | --- |
| 新增功能 | 新增正常与失败用例，运行受影响专项，再执行下方常规回归 | 新用例确实执行，默认关闭的特性没有改变默认行为 |
| 重构 | 同一输入分别验证变更前后版本，覆盖旧持久格式、取消、重试、并发和重启，再跑常规回归 | 业务结果及已有协议保持兼容。涉及性能时按[负载指南](user-guide.md)控制基线漂移 |
| 发布候选 | 常规回归、五类专项、单特性组合、协议与规则、SDK、数据库接管、生成工程、候选提交的 CI | 发布证明、回滚目标和验收范围可追溯。与改动相关但未跑的项目列为待验收 |

### 常规回归

```sh
cargo +stable fmt --all --check
cargo +stable test --locked --workspace
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable regression
cargo +stable simulate local 10 10
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked --workspace --all-features --no-deps
git diff --check
git diff --cached --check
```

逐条检查退出码。在 Bash 中批量执行时先启用 `set -euo pipefail`，避免 tee 吞掉失败。默认特性与全特性用例有重叠，分别记录。全特性会合并依赖特性，单独验证受影响的最小特性组合，示例见[贡献指南](contributing.md)。

### 五类专项

```sh
# S1
cargo +stable test --locked -p liltwire-cluster independent_floor
cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery

# S2
cargo +stable test --locked -p liltwire-providers --all-features --test payment_channels --test payment_replay
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test checkout --test commerce

# S3
cargo +stable test --locked -p liltwire-game --test net_sim --test netcode
cargo +stable test --locked -p liltwire-app --test session_transport

# S4
cargo +stable test --locked -p liltwire-adapters --features kubernetes --test outbox
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_

# S5
cargo +stable simulate local 10 300
```

| 范围 | 关键断言 | 需要追加的环境 |
| --- | --- | --- |
| S1 仲裁与恢复 | 旧归属不能写入，过期目录拒绝重开，未发布数据不可见 | 上述命令覆盖本地文件和 Fjall。用独立空 PostgreSQL 运行[双进程接管](simulation.md)，核实新任期、消息水位和旧写入拒绝 |
| S2 支付 | 重复回调只入账一次，争议暂停和发货只能一方获准，退款总额受限 | SQL 专项分别使用空库。真实支付另按[渠道清单](production-readiness.md)验收 |
| S3 移动端 | 弱网恢复后副本收敛，过期票据不能重用，重连序号连续 | 浏览器、模拟器和真实设备分开记录。虚拟 72 小时只验证协议时间 |
| S4 通知 | 429、5xx、应答丢失后接收效果去重，告警重放保留原 UUID | kubernetes 特性提供 HTTP 客户端，本地测试无需集群。外部接收方须单独确认 |
| S5 负载 | 10 名玩家真实运行 300 秒，全部恢复，身份和序号一致 | 保存 QPS、P50、P95、P99、P99.9。云端复验按[双机方案](simulation.md)单独安排 |

### 网关、灰度、赛季和社交

```sh
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features adapters,fjall --test rollout_store
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
```

遇到零匹配先检查包名、特性、测试目标与过滤词。某个二进制为零时核对整条命令的实际命中目标。禁止直接对整个工作区执行 `--ignored`。外部存储用例会写入数据，按[存储说明](../../crates/liltwire-storage/README.zh-CN.md)逐套准备可丢弃环境。生产连接串不能用作测试输入。

## 3. 发布候选与自动触发

先准备 Node.js、tsc、Chrome 和离线 Rust SDK 示例所需的依赖缓存。以下使用仓库内置样本。发布自己的游戏时用真实发布版声明、候选源码、规则和回滚清单替换它们。

```bash
set -euo pipefail
out=$(mktemp -d)
cargo +stable run --locked -p liltwire-cli -- protocol check \
  crates/liltwire-protocol/tests/fixtures/business_v1.rs crates/liltwire-app/src/business.rs
cargo +stable run --locked -p liltwire-cli -- protocol release \
  crates/liltwire-protocol/tests/fixtures/encounter_v1.rs tools/liltwire-cli/templates/lib.rs \
  tools/liltwire-cli/templates/rules.toml tools/liltwire-cli/tests/fixtures/encounter-release.toml \
  > "$out/release-proof.toml"
test -s "$out/release-proof.toml"
cat "$out/release-proof.toml"
cargo +stable test --locked -p liltwire-protocol --test generate -- --include-ignored
cargo +stable test --locked -p liltwire-app --test browser -- --include-ignored --test-threads=1
```

核对源码和配置摘要、协议版本、必需路由和回滚修订号。按 [CI 最后一步](../../.github/workflows/ci.yml)在新目录生成独立游戏，检查默认、Tellus、存储和可选业务组合。证明文件只证明对应检查已完成，仍需查看后续步骤。

[工作流](../../.github/workflows/ci.yml)在 PR、推送到 main、推送名称以 v 开头的标签以及手动触发时运行。普通本地提交不会自行启动 GitHub Actions。手动补跑可在 Actions → Rust CI → Run workflow 选择目标分支。以上行为要求工作流已进入对应远程版本。工作流只验证，不发布版本。

```sh
sha=$(git rev-parse HEAD)
gh run list --workflow ci.yml --commit "$sha" --json databaseId,event,status,conclusion,url
```

使用返回的实际编号运行 `gh run view RUN_ID`，失败时执行 `gh run view RUN_ID --log-failed`。检查事件类型、提交和结论。PR 可能测试合并提交，需核对 PR 对应的运行记录。结果为空、排队中、取消或跳过均不能算通过。CI 摘要分别显示全特性总数和短负载结果，制品 `release-proof-<SHA>-<attempt>` 按提交和尝试次数区分。

## 4. 使用技能和记录结果

在本仓库的 Codex 会话中使用以下任一提示。若当前会话尚未发现技能，重新打开仓库会话或直接指定 [SKILL.md](../../.agents/skills/liltwire-regression/SKILL.md)。

- `$liltwire-regression 为当前新增功能选择专项，执行常规回归并报告失败用例。`
- `$liltwire-regression 检查本次重构的兼容性、重启恢复和并发重试。`
- `$liltwire-regression 复核当前发布候选的 S1–S5、发布证明和 CI，列出阻断项。`

报告写明 SHA、工作区是否有未提交改动、工具链、命令与特性、通过/失败/忽略数、重连数据、未执行原因和复验入口。首次失败保留脱敏错误，修复后先复跑失败用例，再跑相关专项和全量。外部交易、真实通知、云资源和发布操作均单独授权。
