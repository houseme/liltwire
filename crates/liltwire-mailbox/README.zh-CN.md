# liltwire-mailbox

[English](README.md) · [契约测试](tests/mailbox.rs)

向 Mailbox::new 传入共享 Store。先用 put_attachment 发布不可变附件，再以不可复用 ID 和固定截止时间 send_mail，写入结果未知时按原内容重试。确认落库后可用 PushTransport 提醒。离线登录后按邮件 ID 翻页，每页最多四条。玩家来自可信会话，禁止记录正文。

Available → Pending → Posted。预留中的附件不会因过期被清除，到账结果未知时用原玩家和邮件号重试 claim，保留附件配置和账本收据至核对完成。删除后释放正文和活动名额，仅保留邮件号与截止时间，防止重发。按期执行 purge_expired。每位玩家最多 128 条活动邮件，连同删除标记共限 4096 条，每条标题最多 256 字节、正文最多 4096 字节。宿主统计 StorageFull 拒绝次数。

## 本地示例

[离线投递与附件领取](examples/welcome_mail.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-mailbox --example welcome_mail
```
