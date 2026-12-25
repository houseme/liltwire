# Small-instance Alibaba Cloud Spot validation

[中文](../zh/spot-validation.md) · [User guide](user-guide.md) · [Developer guide](developer-guide.md)

**Eleven programs ran 85 tests with zero failures and zero ignored cases.** This single-host functional run used locally built binaries. It did not measure production capacity or simulate Spot eviction.

## Scope and results

- Revision `1c2f6215d002e6a150abeb63b87162d4636b09b1`. The remote command ran on 2026-12-25 from 20:53:26 to 20:53:41 UTC and exited with code 0. The table reproduces the recorded suite results.
- The available instance in Shanghai zone B was `ecs.t5-lc2m1.nano` with one vCPU, 512 MiB RAM, a 20 GiB cloud efficiency disk, Debian 12.15 x86_64 and no swap. Inventory can change.
- Coverage includes dispute holds, withheld deliveries, concurrent refunds, Fjall reopening, process loss, stale writes after migration, revocation, rollouts, social permissions and season expansion. The application supplies `tls`. The standalone binary test target `gateway` covers QUIC and WebTransport client certificates.
- Programs ran sequentially. Internal async work, concurrent requests and child processes stayed enabled. Services used loopback. Live payments, external SQL, Redis, browsers, cross-host partitions and sustained traffic were outside this run.

| Program | Passed | Failed | Ignored | Elapsed |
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

The loop took approximately 11.12 seconds from `/proc/uptime` readings of 889.22 and 900.34. This includes switching suites and excludes compilation, transfer and extraction. Linux reported 455 MiB total RAM. Minimum `MemAvailable` sampled every 0.2 seconds was 326200 KiB (318.6 MiB). The kernel `oom_kill` counter stayed at zero. These samples cannot establish peak process RSS.

## Developer reproduction

From the framework root use Bash, stable Rust, cargo-portable, jq and shasum. The recorded run used Cargo 1.101.0 and cargo-portable 0.9.0. Verify the commit and lockfile. Locate binaries through Cargo JSON instead of relying on build directory names.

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

## Running the suites

Use an isolated temporary instance with automatic release. Transfer only the binaries and checksum manifest through an authorized channel. Preserve executable permissions and authenticate the manifest independently. Keep sources, player credentials and cloud keys off the host. The recorded run transferred an encrypted archive through Cloud Assistant and verified all eleven programs after decryption.

As an unprivileged user in the transferred directory, run the commands below. Stop on checksum failure, timeout, zero tests or a nonzero exit. Preserve the affected log. To reproduce memory sampling, collect MemAvailable from `/proc/meminfo` in a separate terminal during the loop.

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

Record the revision, features, summaries and resource samples. Release only resources created for the run. The recorded run verified deletion of the instance, disk, switch, security group, VPC and empty temporary bucket.
