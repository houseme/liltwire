# liltwire-ops

[英文](README.md) · [真实回环测试](tests/ops.rs)

为 serve 传入回环监听器、可信 Authorization 验证器和带独立 32 字节随机确认密钥的 ControlPlane。通过受保护的运营代理访问。POST /ops 接收 JSON Command，上限 32 KiB、64 个并发连接、每连接 5 秒。权限只取自验证器。

| 最低权限 | 操作 | 效果 |
| --- | --- | --- |
| 客服 | Inspect、Mail | 查版本与等级，按审核模板发信 |
| 运营 | SetLevel、Reward | 按预期版本设置等级，为至多 64 个不同玩家记账 |
| 管理员 | Ban、Lift、Kick、Move、Drain | 封禁、解除、精确踢出、按代次迁移或下线房间 |

dry_run 为真返回目标数量和 60 秒有效的确认令牌。除查询和发信外均需确认，同一操作者携带原动作、全局唯一正整数 request_id 和令牌，关闭预演后提交。写前追加操作者、动作、目标、摘要与时间。按请求号查询 AuditSink 的 intent、first_failure 与 completion，底层审计存储需要独立权限和保留策略。

中断可能只留下意图。运营客户端安全保留原参数，核对后按原号重放，必要时重新预演。批量奖励可能部分成功，每一项使用独立稳定键。等级按下一版本的目标值核对，已有后续编辑需人工介入。宿主通过 HostActions 实现模板邮件、网关踢人、房间操作和封禁后撤销，按请求 ID 持久化去重。回调失败时封禁可能已落库。误操作经审核后以新审计操作解封、修正等级或补偿记账。

运行 `cargo test -p liltwire-ops --features fjall --test restart` 验证[邮件已投递但未确认时的重启恢复](tests/restart.rs)。

## 本地示例

[预演、确认与审计](examples/preview_reward.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-ops --example preview_reward
```
