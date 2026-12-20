# liltwire-moderation

[英文](README.md) · [示例](tests/moderation.rs)

将 ModerationService 接入 AdmissionController。登录和重连均在接入前检查账号、区服角色、区域。设备只接受可信别名并调用 check_device，聊天前检查 Mute。IpThrottle 在有效期内拒绝该 IP，避免长时间限制共享网络。人工复核风险证据后再下发处罚。

每个对象一份 CAS 历史，最多 1024 条，提前归档迁移。ID 在对象内唯一，阶梯计数包含曾解除的同类处罚。过期按 UTC 秒且不含结束时刻，进程内使用单调时间下限，重启依赖可信时钟。无到期时间为永久。解码缓存有效 50 毫秒，每次校验权威存储原文。

账号封禁后以相同代次持久化撤销下限，通知每个 World 和网关。角色限制只踢匹配租约。失败后按对象与 ID 查记录，重试未完成的执行步骤。误封由审核员调用 lift_penalty，验证准入，按当前代次重新签发凭据，禁止降低代次。

## 本地示例

[处罚与解除](examples/lift_ban.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-moderation --example lift_ban
```
