# 阿里云 Spot 小规格功能验证

[English](../en/spot-validation.md) · [使用者指南](user-guide.md) · [开发者指南](developer-guide.md)

**实测 11 个测试程序，85 项通过，0 项失败，0 项忽略。** 这是一次单机功能验证。构建在本地完成，云主机只运行测试。没有测量生产并发上限，也没有模拟真实 Spot 回收。

## 验证范围

- 代码基线为 `1c2f6215d002e6a150abeb63b87162d4636b09b1`。执行窗口为 2026-12-25 20:53:26–20:53:41 UTC。下表来自当次日志，主机命令退出码为 0。
- 上海 B 区当次可用的 `ecs.t5-lc2m1.nano`，1 vCPU、512 MiB、20 GiB 高效云盘，Debian 12.15 x86_64，无交换空间。规格和库存可能变化。
- 业务覆盖争议暂停与永久拦截、并发退款、Fjall 重开、异常退出、迁移后拒绝迟到写入、账号撤销、灰度、社交权限和赛季扩分区。`tls` 来自应用库，`gateway` 是网关二进制测试目标，覆盖 QUIC 与 WebTransport 客户端证书。
- 各程序串行运行，单个程序内的异步任务、并发请求和子进程保持原样。服务使用回环地址。未连接真实支付渠道、外部 SQL、Redis 或浏览器，未做跨机分区和持续压测。

| 程序 | 通过 | 失败 | 忽略 | 耗时 |
| --- | ---: | ---: | ---: | ---: |
| `commerce` | 22 | 0 | 0 | 0.67s |
| `checkout` | 2 | 0 | 0 | 0.00s |
| `crash_recovery` | 6 | 0 | 0 | 0.68s |
| `tls` | 3 | 0 | 0 | 0.35s |
| `gateway` | 11 | 0 | 0 | 0.59s |
| `framework` | 17 | 0 | 0 | 6.67s |
| `rollout_store` | 6 | 0 | 0 | 0.37s |
| `scoped_gateway` | 4 | 0 | 0 | 0.09s |
| `session_governance` | 6 | 0 | 0 | 1.06s |
| `settlement` | 5 | 0 | 0 | 0.41s |
| `social` | 3 | 0 | 0 | 0.09s |

测试循环用时约 11.12 秒，按 `/proc/uptime` 的 900.34 减 889.22 计算，包括切换套件，不含传输、解包或编译。系统可见内存 455 MiB，每 0.2 秒采样的最低 `MemAvailable` 为 326200 KiB（318.6 MiB）。`oom_kill` 前后均为 0。该值反映系统可用内存，不能据此计算单进程峰值 RSS。

## 开发者复验

在框架根目录使用 Bash、stable Rust、cargo-portable、jq 和 shasum。当次使用 Cargo 1.101.0 和 cargo-portable 0.9.0。先核对提交和依赖锁。以 Cargo JSON 中的 executable 字段定位文件，避免猜测哈希路径。

```bash
set -euo pipefail
export CARGO_PROFILE_TEST_DEBUG=0
target=x86_64-unknown-linux-gnu.2.31
out=$(mktemp -d)
mkdir "$out/bin"
cargo +stable portable test --target "$target" --locked --no-run \
  -p liltwire-app --features commerce,ops,fjall,leaderboard,progression,scheduler,social \
  --test commerce --test checkout --test crash_recovery --test tls --test settlement \
  --test social --test framework --test scoped_gateway --test rollout_store \
  --test session_governance --message-format=json > "$out/app.jsonl"
cargo +stable portable test --target "$target" --locked --no-run \
  -p liltwire-gateway --bin liltwire-gateway --message-format=json > "$out/gateway.jsonl"
jq -r 'select(.executable != null and .profile.test) | [.target.name, .executable] | @tsv' \
  "$out/app.jsonl" "$out/gateway.jsonl" |
while IFS=$'\t' read -r name file; do
  if [[ "$name" == liltwire-gateway ]]; then name=gateway; fi
  cp "$file" "$out/bin/$name"
done
(
  cd "$out/bin"
  test "$(find . -type f | wc -l)" -eq 11
  cargo +stable portable audit --target "$target" ./*
  shasum -a 256 ./* > SHA256SUMS
)
echo "$out/bin"
```

## 使用者执行

选择临时隔离实例，设置自动释放时间。仅通过授权通道传输输出目录中的程序和校验清单，保留执行权限，独立核对清单来源。无需传输源码、玩家凭据或云账号密钥。当次使用云助手直传加密包，并在解密后校验全部 11 个程序。

在测试机上以普通用户进入该目录，再运行以下命令。遇到校验失败、超时、零用例或非零退出时停止，保留对应日志。复测内存时另开终端定时采样 `/proc/meminfo` 中的 MemAvailable。

```bash
set -euo pipefail
sha256sum -c SHA256SUMS
free -m
grep '^oom_kill ' /proc/vmstat
cut -d' ' -f1 /proc/uptime
for suite in commerce checkout crash_recovery tls gateway framework \
  rollout_store scoped_gateway session_governance settlement social; do
  echo "SUITE $suite"
  timeout 120 "./$suite" --test-threads=1 | tee "$suite.log"
  grep -Eq 'test result: ok\. [1-9][0-9]* passed' "$suite.log"
done
cut -d' ' -f1 /proc/uptime
grep '^oom_kill ' /proc/vmstat
```

执行后保存提交号、启用特性、各程序摘要和资源采样值。确认释放实例及附属资源，只清理本次创建的对象。当次已复核实例、系统盘、交换机、安全组、VPC 和空临时桶均已删除。
