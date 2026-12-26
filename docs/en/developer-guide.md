# Liltwire developer guide

[中文](../zh/developer-guide.md) · [User guide](user-guide.md) · [Contributing](contributing.md) · [Architecture](README.md) · [System regression](regression.md)

Use this guide to integrate game services, change framework code or review a patch. Run commands from the repository root with stable Rust and the committed Cargo.lock. For a first local game start with the [user guide](user-guide.md).

## 1. Choose an integration point

| Need | Source and features | Host responsibilities |
| --- | --- | --- |
| Admission and placement | [Server](../../crates/liltwire-app/src/server.rs), [Gateway](../../crates/liltwire-gateway/src/main.rs), `adapters` for shared revocation | Derive identity and realm from trusted tickets. Configure client, upstream and operator trust independently |
| Storage and recovery | [RoomArchive](../../crates/liltwire-app/src/recovery.rs) with `fjall`, `postgres`, `mysql` or `redis` | Use a persistent coordinator, dedicated non-evicting storage and an independent revision floor |
| Payments and disputes | [Shop](../../crates/liltwire-app/src/commerce.rs) with `commerce`, plus `ops` for reviews | Verify callbacks, staff identity and ticket scope. Keep ledger and deduplication records together |
| Seasonal rankings | [League](../../crates/liltwire-leaderboard/src/league.rs) with `leaderboard` | Supply trusted receipt times, sequential player revisions and stable settlement IDs |
| Social and moderation | [Social](../../crates/liltwire-app/src/social.rs) with `social` | Scope identities, escape content, restrict reviews and distribute the same switches to every replica |
| Monitoring | [CapacityMetrics](../../crates/liltwire-app/src/capacity.rs) with `adapters` | Publish complete samples. Decide notification routing and readiness policy in the host |

## 2. Writes and recovery

Ownership can change after World authentication and middleware checks. Revalidate eligibility after long work. For room data requiring ownership checks at commit time use [stage and publish](production-readiness.md#fenced-publication-of-room-records).

1. Use `read_record` or `load` to obtain the shared room revision. Combine reads only at the same revision.
2. Stage changes with the original owner and revision. Up to 64 names share the payload budget with the optional checkpoint. The previous version remains visible during upload.
3. Call `publish` on the connection holding the original lease. Re-read after contention, pause during reservations and stop writing after losing ownership. Reconcile lost replies.
4. Attach the [independent revision floor](../../crates/liltwire-cluster/README.md#independent-revision-floor) before serving. Preserve evidence after failed recovery. Reinitializing a missing floor discards rollback protection. Fence independent SQL transactions and external calls separately.

## 3. Payments, delivery and review

With `commerce` enabled, use the following example for a staff status display. Reads describe a point in time. Use the actual mutation APIs to authorize a debit or decide a dispute.

```rust
use liltwire_app::commerce::{OrderStatus, Shop};
use std::io;

pub async fn check_delivery(shop: &Shop, order: u64) -> io::Result<&'static str> {
    Ok(match shop.status(order).await? {
        OrderStatus::Reserved => "verify payment",
        OrderStatus::Cancelled => "closed without payment",
        OrderStatus::Paid => "eligible for delivery or hold",
        OrderStatus::Disputed(_) => "wait for independent review",
        OrderStatus::Withheld(_) => "do not deliver",
        OrderStatus::Cleared(_) | OrderStatus::Delivering | OrderStatus::Credited(_) => {
            "reconcile original effects"
        }
        OrderStatus::Fulfilled(_) => "delivered",
    })
}
```

- A [dispute hold](../../crates/liltwire-app/src/commerce/dispute.rs) and the first fulfillment attempt compete in the same conditional write. A different administrator decides the hold. Release preserves evidence before delivery resumes. Withholding retains payment bindings without automatically refunding the provider or restocking.
- [Reversals](../../crates/liltwire-app/src/commerce/reversal.rs) use the case ID for approval, pagination and retries. Amount refunds share the original order cap. Encode u64 IDs as decimal strings when passing through JavaScript to prevent precision loss.
- Require confirmed credit before recovery. A withheld order with no credit can close waiting refunds as NoDelivery. After a successful `recover_pending` page call, inspect each inner result.
- Drain legacy writers before upgrading. Check every reader, writer and recovery tool against new enum variants, archive markers and indexes. See [deployment order](production-readiness.md#disputes-before-delivery).

## 4. Concurrency and shutdown

| Event | Action | Verification |
| --- | --- | --- |
| Season partition full | Inspect `partitions`, then `expand` to an integer multiple of the current count. Rankings remain readable while scoring and settlement pause | Replay unacknowledged scores in order. Reopen the new layout, check winners and verify one reward per rank. See [migration](../../crates/liltwire-leaderboard/README.md#expanding-an-open-season) |
| Certificate rotation | Distribute overlapping roots first, replace files at existing paths and enter `reload-tls` on the standalone Gateway | Open new TCP, WSS, QUIC and WebTransport connections. Drain old connections separately. See [TLS](gateway-tls.md) |
| Social feature disabled | Synchronize policy while retaining exit, block and report operations | Check Unsupported for disabled operations, retained records and staff-only review routes |
| Sampling stops | Keep the previous capture time on failure and monitor HTTP scrape failures independently | Expect only Stale after expiry, then reevaluate the fresh sample. See [thresholds](operations.md) |

## 5. Verification and delivery

Select tests by change. Confirm actual counts, failures and reasons for ignored tests. Use disposable instances for external databases.

```sh
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test commerce --test checkout
cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery
cargo +stable test --locked -p liltwire-cluster independent_floor
cargo +stable test --locked -p liltwire-leaderboard
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features adapters --test framework capacity_
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
```

When changing protocols, preserve [historical SDK fixtures](../../crates/liltwire-protocol/README.md#historical-generator-interoperability) and test both current generation and frozen samples. Follow the [contributor checks](contributing.md). Report local tests, [small Spot runs](spot-validation.md), remote CI and production results separately.
