# liltwire-mailbox

[English](README.md) · [契约测试](tests/mailbox.rs)

向 Mailbox::new 传入共享 Store。先用 put_attachment 发布不可变附件，再以不可复用 ID 和固定截止时间 send_mail，写入结果未知时按原内容重试。确认落库后可用 PushTransport 提醒。离线登录后按邮件 ID 翻页，每页最多四条。玩家来自可信会话，禁止记录正文。

Available → Pending → Posted。预留中的附件不会因过期被清除，到账结果未知时用原玩家和邮件号重试 claim，保留附件配置和账本收据至核对完成。删除后释放正文和活动名额，仅保留邮件号与截止时间，防止重发。按期执行 purge_expired。每位玩家最多 128 条活动邮件，连同删除标记共限 4096 条，每条标题最多 256 字节、正文最多 4096 字节。宿主统计 StorageFull 拒绝次数。

## 恢复中断的领取

由受信宿主在恢复账本后调用 `reconcile_pending(player, after, limit, &bank)`。只重试该玩家已进入 Pending 的邮件，包含过期预留。按 ID 升序，从 0 开始，每批 1–128 条。逐条检查 `ClaimRecovery.result`，记录需人工核对或退避重试的失败项，再以最后一条的 `mail_id` 翻页。后续巡检从 0 重新开始，覆盖旧游标之前新产生的预留。跨玩家的待处理索引和调度由宿主管理。参见[恢复测试](tests/mailbox.rs)和[玩家 HTTP 接口](../liltwire-api/README.zh-CN.md)。

## 本地示例

[离线投递与附件领取](examples/welcome_mail.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-mailbox --example welcome_mail
```

## 跨玩家巡检

所有投递端使用 `Mailbox::indexed(store)`，带附件邮件在发布前登记收件人。历史玩家用 `track_player` 回填。扫描 `recovery_players(shard, after, limit)` 的 0–63 分片，每页最多 64 人，逐人核对未完成领取。每片最多 16,384 个角色。登记后投递失败只会增加空巡检，索引不可作为玩家授权依据。
