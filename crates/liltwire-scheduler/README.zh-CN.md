# liltwire-scheduler

[English](README.md)

各副本使用同一份持久化 liltwire_profile::Store 和相同 Policy，数据库特性在 liltwire-profile 启用。内存版仅本进程可见。从可信文件或 ConfigCenter 加载 TaskDefinition，使用递增 rule_version 注册变更。已认领的窗口固定任务定义，重试时需保留历史版本。

## 时间与窗口

cron 五列使用分钟、小时、日、月、星期（周日为 0），支持数字列表、范围、通配和步长。日与星期同时有限制时任一匹配即可。例如 `0 0 * * 1` 表示本地周一零时。指定 UTC 或系统 zoneinfo 可用的 IANA 时区，跳过夏令时缺口，重复时间取第一次。窗口保存为 UTC Unix 秒。各节点应同步时间，回拨会延后触发和接管。驱动用 Tokio 时钟等待，空闲期间最长每 30 秒重读配置。

## 互斥、恢复与告警

在对局之外为每任务单独监督 run_until，传入已持久处理的时间下界。调整调度规则前用 trigger 显式恢复中断窗口。该入口允许管理员手动触发任意过去窗口，不检查 cron 对齐，禁止向玩家开放。

任务与窗口共同构成幂等键。CAS 认领时递增 epoch，固定规则。竞争者在租约有效期内收到 WouldBlock。默认租期 30 秒，每三分之一租期续租。Job::prepare 只能进行可取消的纯计算，默认 60 秒超时，重试从 1 秒开始指数退避。第 5 次失败持久化终态、递增 failures() 并记录 tracing 告警。正常取消返还本次尝试，进程崩溃消耗一次尝试并等待租约过期。提交结果的 CAS 校验代次和期限。计算可重复，只有成功提交的 Succeeded 结果可用于外部操作，最多 32 KiB，接收方以 TaskRun::key 去重。

list_runs 每次查最多 128 个已知窗口。每个任务窗口保留一份记录，按可重放时长规划容量。终态失败先核对业务状态，再单独审计并补偿。禁止删除窗口强行重试。

## 离线收益

每角色固定一个专用任务号与 UTC 周期。存档用 postcard 编码 OfflineState，包含已确认的离线时间段及规则版本。提供可信房间代次，若回退到上一份存档须先核对状态。按对齐窗口与离线区间的交集增量结算，不改变已有周期。成功后向 Engine::settle_offline 传入专用任务号与持久 Economy，结果不明时重放直至确认。

运行 `cargo +stable test -p liltwire-scheduler` 验证虚拟时间、租约接管、夏令时和存档结算。

## 本地示例

[幂等调度窗口](examples/daily_window.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-scheduler --example daily_window
```
