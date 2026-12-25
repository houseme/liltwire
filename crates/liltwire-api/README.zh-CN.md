# liltwire-api

[English](README.md) · [应用接入](../liltwire-app/src/business.rs) · [真实 HTTP 测试](tests/http.rs)

在独立回环端口调用 `ApiServer::serve`，外层部署可信 TLS 代理。传入 `Arc<dyn Router>`，或启用 app 的 `api` 特性并使用 `liltwire_app::business::GameApi`。宿主实现 `Authorize`，每个请求都要验证已有 HTTP Bearer 会话、账号代次、处罚、区服、房间和角色归属。登录票据仅向对应 World 兑换一次。禁止将登录票据、重连票据用作 HTTP 会话，代理日志不得记录凭据、响应正文或玩家数据。

| 方法 | 路径 | 请求 | 结果 |
|---|---|---|---|
| POST | /login | 空正文 | 签发给 Client::login 使用的 32 字节数组 |
| GET | /profile | 空正文 | 当前角色号和档案版本 |
| POST | /leaderboard | JSON 字段 season、offset、limit（1–100） | 当前服务榜单的公开分数 |
| POST | /mail/list | JSON 字段 after、limit（1–4），从 after=0 开始 | 以邮件号升序返回当前玩家的邮件，排除游标本身 |
| POST | /mail/read | JSON 字段 mail_id，十进制 X-Request-Id 必须相同 | 标记已读并返回邮件，不自动领取 |
| POST | /mail/claim | JSON 字段 mail_id，十进制 X-Request-Id 必须相同 | 经济流水 operation_id |
| POST | /mail/delete | JSON 字段 mail_id，十进制 X-Request-Id 必须相同 | 首次删除返回 deleted=true，删除标记仍在时重试返回 false |

`GameApi` 通过 [MailView](../liltwire-app/src/business.rs) 返回 mail_id、title、body、created_at、expires_at、read、has_attachment、pending 和 operation_id。按最后一个 mail_id 翻页。pending 表示领取结果仍待核对，确认后 operation_id 为流水号。附件未到账时删除返回 409，先核对原请求。已有的自定义 Router 默认对新增三项返回 404。

读请求可重试。每次成功登录签发新短期票据。领奖使用已验证的区服角色与不可复用的邮件号去重，超时保持原请求号重试。GameApi 与长连接路由共享邮箱和账本。JSON 客户端需保留 64 位整数精度。客户端不得指定目标账号或玩家。实时操作继续走对局通道。

默认并发 64，每秒固定窗口接入 256 个连接，每连接一个请求，正文上限 32 KiB，派发期限 4.9 秒，连接上限 5 秒。上游按客户端限流。默认拒绝带 Origin 或查询串的请求，响应禁止缓存。错误仅含 code 和 message，400 参数、401 认证、403 权限、404 未找到、409 冲突、413 超限、429 限流、503 服务不可用、504 超时。慢连接可能直接关闭。

验证命令为 `cargo +stable test --locked -p liltwire-api` 和 `cargo +stable test --locked -p liltwire-app --features api --test business`。

## 本地示例

[回环 HTTP 查询](examples/local_profile.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-api --example local_profile
```
