# liltwire-profile

[English](README.md) · [契约测试](tests/profile.rs)

测试用 ProfileStore::memory。开启 fjall、redis、postgres 或 mysql 后向 ProfileStore::database 传入共享连接池，为全部实例、管理、切换和迁移预留预算。仅在异步业务层调用。

玩家按区域、区服、角色三元组标识，返回前按可信身份核验账号。profile:region:realm:user 保存版本化 Postcard 数据，旧版缺少属性时填空，下次条件写时升级。创建传 None 和版本 1，更新传 Some(旧版本) 并加一。归属和创建时间不可变。每次直接读取权威数据，重启后检测回退应向 get_at_least 传入独立可信水位。

characters:account 索引最多 128 个角色，每账号另存单个待完成创建请求。中断后下次创建或查询恢复请求，争用失败会清理请求，不占角色名额。按排他游标每页最多 64 条，重新核验归属，不保证跨页快照。条件冲突重新读取计算，超时先按版本和内容核对。Store::update 对无副作用闭包最多尝试 32 次，仅在争用时重试。

## 本地示例

[并发修改档案](examples/edit_character.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-profile --example edit_character
```
