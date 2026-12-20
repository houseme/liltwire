# liltwire-protocol

[English](README.md) · [互通测试](tests/generate.rs)

按单个应用生成客户端代码。输入一个 Rust 文件或源码目录，输出到独立的新目录，版本号为正整数。

```sh
cargo +stable run --locked -p liltwire-cli -- protocol tools/liltwire-cli/templates/lib.rs target/encounter-sdk --version 1
```

生成 sdk.rs、sdk.ts 和 protocol.md。每个文件包含按相对路径排序、对路径和内容计算的 BLAKE3 摘要。同一输入可重复生成，输入变化后请选择新目录。保持已有 ID 和负载布局稳定。破坏兼容性的变更分配新 ID，灰度期同时支持两个版本，待旧客户端退出后再废弃旧接口。

* 在客户端工程中将 sdk.rs 作为 sdk 模块，引入 liltwire-app 和启用 derive 的 serde。生成类型直接使用现有 Rust Client。例如 `client.call::<sdk::route_1::Command>(()).await?`。事件可以用 `sdk::event_1::Push` 解码。
* TypeScript 负责应用负载的编解码，传输由宿主提供。用 `request(1, 1n, [])` 生成请求，通过 `push(data)` 处理穿插的推送，最后用 `reply(data, 1, 1n)` 读取响应。元组与元组结构体使用数组，空 Option 使用 null，具名结构体使用对象，64 位整数使用 bigint。身份校验由服务端执行。
* protocol.md 给出字段顺序和协议限制。网关与后端之间的 Attach 等私有控制帧不下发给客户端。

扫描器识别使用字面量的 Route 和 Event 实现，两个 ID 空间独立。支持单元、元组、8 至 64 位整数、usize、bool、String、Vec、Option，以及同文件中唯一且同时派生 Serialize 和 Deserialize 的结构体。每次只输入一套协议，避免混入互斥 cfg 分支。静态提取不展开宏、不解析别名或跨文件类型、不推导自定义序列化和编译器 trait 约束。需编译应用及生成工程验证类型。TypeScript 数组上限 32,768 项，解码上限 65,536 个值。

```sh
cargo +stable test --locked -p liltwire-protocol
cargo +stable test --locked -p liltwire-protocol --test generate -- --ignored
```

第二条命令需要 Cargo 依赖缓存，以及支持 ES2020 的 tsc 和 Node.js。

直接嵌套的 Option 在 TypeScript 中为存在的外层值加上 some 包装。例如 `Option<Option<u32>>` 用 `null`、`{some: null}`、`{some: 9}` 分别表示 None、Some(None)、Some(Some(9))。重新生成此类接口时需同步调整调用方。单层 Option 与 Postcard 线格式不变。

## 本地示例

[从路由源码生成 SDK](examples/inspect_schema.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-protocol --example inspect_schema
```
