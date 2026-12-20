# liltwire-flags

[English](README.md) · [测试](tests/flags.rs)

采用可信的完整 TOML 文档。开关支持布尔、整数、字符串。每个实验设置 1 到 32 个不同的分组，权重合计 10,000。

```toml
revision = 7
[values.flags]
ranked = true
[values.experiments.queue]
enabled = true
salt_version = 1
variants = ["control", "trial"]
weights = [9900, 100]
```

宿主在独立任务中用 Refresh::poll 拉取 Source::File 或 Source::https（http 特性），上限 256 KiB、超时三秒。失败后保留上次快照，按 1、2、4、8、60 秒退避，此后每分钟允许一次探测。通过 stats 观察失败次数和最后成功版本。文件需原子替换，重启后先从可信来源加载最新版本。

发布回调可把完整版本传给以 FlagSet::validate 校验的 ConfigCenter。独立的 FlagService::publish 要求审计回调，宿主应在回调内绑定操作者与 UTC 时间，先持久化变更记录。完全相同的重试不重复发布。回滚时用更高版本发布原配置。每个 tick 固定读取一次快照，大型配置表仍由 Catalog 管理。

各节点共享 32 字节服务端密钥，按小端 region、realm、user、salt_version 与实验键字节顺序执行带密钥的 BLAKE3。取前八字节按小端 u64 解释，对 10,000 取余后落入累计权重区间。同一 salt_version 保持密钥一致。禁止将配置原文或密钥下发给客户端。

```sh
cargo +stable test --locked -p liltwire-flags --all-features
```

## 本地示例

[发布和回滚开关](examples/rollout.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-flags --example rollout
```
