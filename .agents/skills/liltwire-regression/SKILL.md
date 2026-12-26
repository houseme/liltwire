---
name: liltwire-regression
description: "Run and assess Liltwire system regression for a feature, refactor, PR, or release candidate. 适用于 Liltwire 新功能、重构、发布前回归、S1–S5 模拟验证和 CI 失败复查。"
---

# Liltwire 系统回归

从当前 Liltwire 仓库根目录执行。按用户指定的范围工作，默认使用本地模拟。说明流程或评审文档时无需启动测试。

1. 记录 `git rev-parse HEAD`、`git status --short --branch`、`rustc +stable -V`。同时查看已暂存、未暂存、新文件以及目标分支相对基线的差异。若有并行修改，说明实际验证的文件和版本，避免还原、提交或混入无关变更。
2. 阅读 [中文回归指南](../../../docs/zh/regression.md) 或 [English guide](../../../docs/en/regression.md)。按受影响模块选择 S1–S5，以及网关、归档、社交等专项。优先覆盖失败、重试、重启和旧版本兼容路径。
3. 快速检查运行 `cargo +stable simulate local 10 10`。常规新增功能与重构先跑相关专项，再运行 `cargo +stable regression` 和短负载。发布候选另按指南验证默认特性、单特性、协议与规则、回滚目标、SDK、临时 PostgreSQL、生成工程及候选 SHA 的 CI。以 [工作流](../../../.github/workflows/ci.yml) 为最新命令来源。
4. 按 [模拟方案](../../../docs/zh/simulation.md) 区分本机、双机和真实环境。外部专项只使用明确隔离的测试资源。不要对工作区继承的未知数据库批量执行忽略项。不要因调用本技能而自行推送、创建标签、开通云资源、发送真实通知或发起交易。
5. 核对实际执行数、失败项和忽略项。零匹配、仅编译、模拟成功和旧版 CI 各自单列。重连人数必须等于玩家数，应答数为正且失败为零。失败先缩小到具体测试，保留首次错误。修复后复跑原命令和受影响回归，不降低断言。
6. 报告基线、改动、命令、退出码、通过/失败/忽略、关键指标、未验收项及原因。按 SHA 区分本地与远程结果。未验证的发布条件标为待验收。只保留脱敏证据，清理本轮创建的临时资源。
