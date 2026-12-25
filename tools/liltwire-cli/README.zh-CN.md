# liltwire-cli

[English](README.md) · [Liltwire 工作区](../../README.zh-CN.md)

`liltwire` 命令行工具可以创建可编辑的 Cargo 游戏项目、添加类型化命令、补建缺失的开发凭据，以及把可信电子表格转换成运行时资源。生成的项目通过 Cargo 或编译出的程序运行，玩家无需安装 CLI。

## 构建与安装

使用仓库指定的 Rust stable 工具链，从 Liltwire 工作区根目录开始。前两条命令直接从源码运行。安装可执行文件后，可使用后文的 `liltwire` 短命令。

```sh
cargo run --locked -p liltwire-cli -- --help
cargo run --locked -p liltwire-cli -- --version
cargo install --locked --path tools/liltwire-cli
```

请保留框架源码。默认情况下，`init` 根据 CLI 编译时的源码目录定位 [liltwire-app](../../crates/liltwire-app/README.zh-CN.md)。移动框架后，指定 `--framework /path/to/liltwire/crates/liltwire-app`。路径必须是有效的 UTF-8，并指向该 crate 的目录。

## 创建并运行游戏

先预览文件，再生成项目。选用全新或空目录，默认模式为 `all`。

```sh
liltwire init all --dir ../my-game --dry-run
liltwire init all --dir ../my-game
cd ../my-game
cargo test
cargo run --bin monolith
```

保持服务运行，在另一个终端进入游戏目录。确认就绪检查返回 HTTP 204，然后依次运行两个客户端。默认规则下的新对局应显示生命值从 100 降到 99，再降到 98。

```sh
curl -i http://127.0.0.1:17001/readyz
cargo run --bin play -- 1
cargo run --bin play -- 2
```

| 模式 | 生成的服务端程序 | 启动方式 | 容器布局 |
| --- | --- | --- | --- |
| `monolith` | `monolith` | `cargo run --bin monolith` | 单进程 |
| `split` | `world`、`gateway` | 先执行 `cargo run --bin world`，再在另一个终端执行 `cargo run --bin gateway` | 两个进程共享回环网络 |
| `all` | 以上三个程序 | 任选一种模式，切换前停止当前服务 | 分离模式 |

单进程服务与网关都监听 `127.0.0.1:17000`。分离模式下 World 监听 `18000` 端口。面向客户端的进程使用管理端口 `17001`，独立 World 使用 `18001`。在服务端终端按 Ctrl+C 退出。重启模拟会重置当前对局。

### 生成的文件

| 文件 | 用途 |
| --- | --- |
| `Cargo.toml` | 独立工作区，引用本地框架路径。第三方依赖声明来自 CLI 编译时嵌入的[根清单](../../Cargo.toml) |
| `README.md`、`README.zh-CN.md` | 英文和中文启动说明，仅展示当前模式生成的程序 |
| `game.toml`、`rules.toml` | 启动时读取的地址和容量，以及每秒检查一次的版本化玩法规则 |
| `src/lib.rs`、`src/bin/` | 游戏模拟、类型化路由、Rust 测试、所选服务端和 `play` 客户端 |
| `config/players.key`、`.gitignore` | 两份随机生成的 32 字节开发凭据及对应的 Git 忽略规则 |
| `Dockerfile`、`.dockerignore`、`compose.yaml`、`kubernetes.yaml`、`DEPLOY.md` | 本机镜像构建、单副本部署与验证说明 |

`init` 在预览时也会校验框架并生成文件清单。实际写入采用独占创建。若 I/O 错误中断生成，先检查部分写入的文件，再选择新的目标目录重试。

### 恢复本机开发身份

克隆生成项目后，在其根目录运行 `liltwire dev-keys --dir .`。命令要求存在 `game.toml`，并在 `.gitignore` 中完整保留 `/config/players.key`。若 `config` 是符号链接，命令会拒绝执行。已有凭据文件不会被覆盖。Unix 下创建时使用 `0600` 权限。重启模拟并让本机客户端使用同一份凭据。对外提供服务前，请替换示例身份校验逻辑并保护传输链路。

## 添加类型化命令

在生成的项目中操作。写入前先检查预览内容和版本控制状态。

```sh
liltwire module inventory --dir . --dry-run
liltwire module inventory --dir .
liltwire route inventory.list_items --id 100 --dir . --dry-run
liltwire route inventory.list_items --id 100 --dir .
cargo test
```

1. `module` 创建 `src/inventory.rs`，暂不挂载空模块。第一条路由生成时，CLI 在 `src/lib.rs` 追加模块声明和挂载代码。
2. 在 `src/inventory/list_items.rs` 替换示例请求、处理逻辑、响应和 Rust 测试。玩家身份取自认证上下文。后续路由只更新模块注册并保留已有处理逻辑。
3. 名称使用小写 snake_case，以字母开头，最多 48 个 ASCII 字符。避免末尾下划线、连续下划线、Rust 关键字和保留模块名。ID 必须是唯一的非零 `u16`，其中 1 和 2 已由 Combat 使用。

[代码生成器](src/scaffold.rs) 在新增路由时解析 `src` 下的 Rust 文件，拒绝该目录中的符号链接，检查字面量声明的路由名称和 ID。计算常量和宏展开仍需在 World 构建时验证。保留 Combat 挂载行、模块首行标记和 `// liltwire:routes`。标记不唯一时请先修复再重试。CLI 在编辑时锁定项目清单，并通过重命名逐个发布文件。若多文件编辑中断，请检查已写入的变更。

## 编译和查询游戏数据表

在新的临时目录中尝试。将以下 UTF-8 内容保存为 `items.csv`。

```csv
id,name,health
001,Potion,50
002,Elixir,100
```

```sh
liltwire table pack items.csv items.bin --compression auto
liltwire table inspect items.bin
liltwire table get items.bin items id 001 name
liltwire table export items.bin selected.csv --sheet items
liltwire table export items.bin review.xlsx
```

- `pack` 读取 CSV、XLS、XLSX、XLSM、XLSB 或 ODS，输出工作表数、编码后大小和 BLAKE3 指纹。默认压缩策略是 `auto`，也可选择 `none` 或 `lzma2`。
- `inspect` 列出工作表名、数据行数和列名。`get` 根据指定键列构建唯一索引。CSV 会将 `001` 保留为文本，示例返回 `Potion`。空键或重复键会导致索引构建失败。
- `export` 以 XLSX 导出全部工作表。将多表工作簿导出为 CSV 时必须用 `--sheet NAME` 选择一张表。请指定新路径，已有文件不会被覆盖。尺寸限制和格式转换规则见[数据表模块](../../crates/liltwire-tables/README.zh-CN.md)。

## 诊断与部署

生成的服务默认打印 INFO 日志，无需开启远端导出。设置 `LILTWIRE_LOG_DIR` 可启用文件轮转。管理端口提供 `/healthz`、`/readyz`、`/metrics` 和 `/observability.pb`。[游戏模板](templates/README.zh-CN.md) 说明了热更新及可选的遥测配置。

构建容器前，先在生成的项目中执行 `cargo test` 以创建锁文件。BuildKit 框架上下文和运行时凭据挂载方式见生成的 `DEPLOY.md` 或[部署模板](templates/deploy/DEPLOY.md)。清单不发布宿主机端口。内存对局需要保持单副本。真实账号、进度持久化和跨机验证由应用负责。

## 测试生成器

在框架工作区根目录运行完整 CLI 测试套件或指定集成测试。

```sh
cargo test --locked -p liltwire-cli
cargo test --locked -p liltwire-cli --test init
cargo test --locked -p liltwire-cli --test scaffold
cargo test --locked -p liltwire-cli --test table
```

[初始化测试](tests/init.rs) 检查生成布局、双语说明、框架校验与凭据。[代码生成测试](tests/scaffold.rs) 检查声明冲突、已有改动保留及路径处理。[数据表测试](tests/table.rs) 验证二进制往返及损坏输入。[部署测试](src/deploy.rs) 检查生成的清单，运行时无需启动容器。

## 验证业务模块与生成 SDK

在生成工程根目录运行 `cargo +stable test --features profile` 验证票据登录和档案路由。使用已安装的 CLI 运行 `liltwire protocol src ../game-sdk --version 1`，输出目录需与源码分离。只传入本次应用使用的静态协议声明。SDK 不会自动发现通过依赖挂载的路由。

发布前运行 [`liltwire protocol check ../previous-game/src src`](../../crates/liltwire-protocol/README.zh-CN.md#发布前检查兼容性)。基准源码在前，候选源码在后。检查只读，遇到删除、改名、结构变化或解析错误时非零退出。

## 发布兼容性

在工作区根目录运行以下只读验证。最后一个参数是[发布清单](tests/fixtures/encounter-release.toml)，可将标准输出的 TOML 与发布产物一同归档。

```sh
cargo +stable run --locked -p liltwire-cli -- protocol release crates/liltwire-protocol/tests/fixtures/encounter_v1.rs tools/liltwire-cli/templates/lib.rs tools/liltwire-cli/templates/rules.toml tools/liltwire-cli/tests/fixtures/encounter-release.toml
```

检查旧接口、必需命令和推送、规则修订号、协议版本顺序与回滚目标。输出基准源码、候选源码和规则文件摘要。规则取值由应用校验，回滚目标需另行保留可用产物。
