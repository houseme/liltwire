# liltwire-mailbox

[中文](README.zh-CN.md) · [Contract test](tests/mailbox.rs)

Use Mailbox::new with a shared Store. Publish immutable attachments using put_attachment, then send_mail with a stable non-reusable ID and deadline. Retry the original delivery after ambiguous writes. Notify through PushTransport only after persistence. Offline clients page by ID, up to four entries at a time. Derive the player from the verified session. Never log message bodies.

Available → Pending → Posted. Pending survives expiry and cleanup. Retry claim with the same player and mail ID to resolve ambiguous economy credits. Keep the currency catalog and receipts through reconciliation. Deletion removes the body and keeps only the ID and deadline until its original deadline to suppress retries. Schedule purge_expired. Count StorageFull responses at the host. Each player can hold 128 live entries (4096 combined live and retired IDs until expiration), with up to 256 title and 4096 body bytes each.

## Recover interrupted claims

After ledger recovery, call `reconcile_pending(player, after, limit, &bank)` from a trusted host. Only Pending entries for this player are retried, including expired reservations. Start at zero and page in ascending order with a limit of 1–128. Inspect each `ClaimRecovery.result`, retain failures for investigation or backoff and continue after the last `mail_id`. Restart later scans at zero to include newer reservations behind the cursor. The host schedules scans and tracks affected players. See the [recovery test](tests/mailbox.rs) and [player HTTP endpoints](../liltwire-api/README.md).

## Local example

[Deliver and claim an attachment](examples/welcome_mail.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-mailbox --example welcome_mail
```

## Recipient scans

Use `Mailbox::indexed(store)` on all senders to register recipients before attachment delivery. Backfill existing recipients with `track_player`. Scan `recovery_players(shard, after, limit)` across shards 0–63 in pages of up to 64. Each shard holds 16,384 players. An interrupted send can leave an extra scan candidate. Never authorize a player from this index.
