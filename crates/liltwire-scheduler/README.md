# liltwire-scheduler

[中文](README.zh-CN.md)

Create Engine with a shared persistent liltwire_profile::Store and identical Policy on every replica. Enable the desired backend on liltwire-profile. Memory is process-local. Load TaskDefinition from a trusted config file or ConfigCenter, then call register_task with a higher rule_version on changes. Each claimed run retains its initial definition across retries. Keep historical rules available to the job.

## Windows

Numeric cron fields are minute, hour, day of month, month, weekday (0 Sunday). Use lists, ranges, wildcards and steps. When both day fields constrain the date, either may match. For example `0 0 * * 1` runs at local Monday midnight. Use UTC or an IANA name available in the system zoneinfo database. Skip skipped civil times and use the earliest copy of repeated times. Store windows as UTC Unix seconds. Keep clocks synchronized. Wall time rollback delays scheduling and lease recovery. The driver waits on Tokio time while polling for rule changes at most every 30 seconds.

## Fencing and recovery

Run one supervised run_until per task, outside simulation ticks. Pass a trusted lower bound, such as the latest durably handled window. Replay interrupted windows explicitly with trigger before changing schedules. trigger is also an administrative manual invocation and does not check cron alignment. Do not expose it to untrusted callers.

For each task/window CAS allocates an epoch and pins a rule revision. Other workers see WouldBlock until expiry. Workers renew every third of the lease (default 30 s). Job::prepare is cancellable pure computation, with a default 60 s timeout. Retries double from 1 s by default. On the fifth failure the terminal run is stored, failures() increases and tracing logs an alert. Cancellation releases the claim without consuming an attempt. Abrupt termination consumes an attempt and the claim expires. A changed epoch or expired lease fails the result CAS. No job may write externally in prepare. Only publish the committed Succeeded result (up to 32 KiB), deduplicating at the recipient by TaskRun::key. This guarantees one committed result with potentially repeated computation.

list_runs looks up up to 128 known windows per call. Reserve space for one record per task/window and keep all replayable records. Reconcile terminal failures manually against business state before issuing a separately audited correction. Never delete a window to force another attempt.

## Offline credits

Use one trusted OfflineJob task per character and fixed UTC period. Store postcard OfflineState in the checkpoint, including the certified offline interval and rule revision. Supply the trusted room epoch. A fallback snapshot requires reconciliation. Each aligned window pays for its intersection with the interval. Keep the same period across replays. After success call Engine::settle_offline with the durable Economy. Repeat this call after uncertain delivery until confirmed. Pass only IDs reserved for offline credits.

Run `cargo +stable test -p liltwire-scheduler` for virtual time, ownership changes, expiry, DST and checkpoint settlement.

## Local example

[Replay a daily window](examples/daily_window.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-scheduler --example daily_window
```
