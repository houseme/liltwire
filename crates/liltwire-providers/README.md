# liltwire-providers

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [Source](src/lib.rs) · [Apache-2.0](../../LICENSE)

**[Application providers](#identity-one-time-codes-and-payment-callbacks)** are opt-in. Run them in a trusted HTTPS host or worker and import them explicitly from `liltwire_app::providers`. The [phone login example](../liltwire-app/examples/phone_login.rs) uses an in-process inbox, verifies an account, redeems a single-use ticket and executes a game command. It sends no SMS.

```sh
cargo +stable run --locked -p liltwire-app --features otp --example phone_login
# player=42 room=7 sequence=10
```

Refresh a running [gateway](../liltwire-gateway/README.md) from a trusted DNS name or a versioned TOML document. The provider supplies backend addresses and the healthy set. The gateway applies each revision to new admissions while current sessions stay with their owners. Only trusted operators should be able to publish.

## Watch a file

Run this example at the workspace root. It prints local routing decisions without opening a game listener or connecting to a backend.

```sh
cargo +stable run --locked -p liltwire-providers --example discovery -- crates/liltwire-providers/examples/discovery.toml
```

The [example](examples/discovery.rs) reads the [sample policy](examples/discovery.toml) below. To experiment, copy the file to a private path and pass that path as the last argument. Write a replacement with `revision = 2` and `healthy = ["green"]` to a temporary file beside it, then rename it over the watched path. The next successful poll prints the new revision and backend state. Stop with Ctrl+C.

```toml
[routes]
service = "counter"
revision = 1
target = "blue"
window_ms = 10000
max_pause_ms = 500
parallelism = 4

[routes.backends.blue]
addr = "127.0.0.1:7001"
capacity = 64

[routes.backends.green]
addr = "127.0.0.1:7002"
capacity = 64

[discovery]
healthy = ["blue"]
failure_threshold = 3
cooldown_ms = 5000
```

Only `[routes]` and `[discovery]` belong at the top level. The development runner's [gateway.toml](../../gateway.toml) also contains listener and operator settings, so use a separate document for discovery. Raising the revision is required even for changes that only affect health.

## Choose a source

| Feature | Constructor | Publisher responsibility |
| --- | --- | --- |
| Default | `Source::file(path)` | Publish a complete UTF-8 file by atomic replacement |
| Default | `Source::dns("counter", "localhost", 7001, 64)?` | Route to interchangeable instances on one port, with 64 slots each |
| `sqlite` | `Source::sqlite(pool, "counter")` | Update a single row in a SQLx SQLite pool |
| `postgres`, `mysql`, `redis`, `fjall` | `Source::database(db, "counter")` | Use a dedicated business key and `Database::compare_exchange` to replace the complete document |

Provision this table for SQLite. The selected row's `service` must equal the document's `routes.service`. Store the entire TOML document as UTF-8 bytes in `document`.

```sql
CREATE TABLE liltwire_discovery (
    service TEXT PRIMARY KEY,
    document BLOB NOT NULL
);
```

With a shared store feature, this crate re-exports `Database` and `PoolConfig` from [liltwire-storage](../liltwire-storage/README.md). Provision the shared SQL schema before using a read-only account and set `create_table: false`. Set `max_payload` to `MAX_DOCUMENT`. Keep URLs and credentials in the host configuration. A publisher that times out must reread the authoritative value before deciding to retry.

## Discover interchangeable instances with DNS

Create a [DNS source](src/dns.rs) once and keep using it or its clones. Pass it to the bootstrap function below or to `Server::gateway_with_source`. Each read uses the system resolver. Every unique address is considered healthy. Publish only addresses that can accept the same traffic. This source has no room ownership or application health information.

The first successful lookup has revision 1. Reordering and duplicates do not advance it. Removed addresses lose eligibility but retain their slot definitions and local names such as `dns-1`. Lookup errors, empty answers and a lifetime total above 64 distinct endpoints leave the last gateway policy in place. A read deadline covers waiting for another lookup. An OS request can outlive that deadline, so clones serialize lookups and discard late answers.

Revisions and names are local to this source. Restart the source and gateway together to reset history. The development server requires **all** addresses in that history to be loopback endpoints separate from its listeners. A valid DNS answer that violates those restrictions stays in source history even if the server refuses the update.

## Load, refresh and stop

```rust
use liltwire_gateway::{Gateway, GatewayLimits};
use liltwire_providers::{Source, Update};
use std::{io, time::Duration};

async fn bootstrap(source: &Source) -> io::Result<Gateway> {
    let deadline = Duration::from_secs(2);
    let snapshot = source.load(deadline).await?;
    let gateway = snapshot.gateway(GatewayLimits::default())?;
    match source.refresh(&gateway, deadline).await? {
        Update::Applied(rev) => println!("installed revision {rev}"),
        Update::Unchanged(rev) => println!("current revision {rev}"),
    }
    Ok(gateway)
}
```

- `Source::load` checks the read deadline and routing policy. Document sources also check UTF-8, size and schema. A failed first load returns an error. The host determines whether startup can proceed.
- Use the same `Gateway` instance for listener tasks and refreshes. Clones share state. `Source::refresh` reads once. `Source::watch` consumes a source handle, polls immediately, then polls serially and skips missed ticks. The sample uses a one-second period and a two-second read deadline. Both must be at least 1 ms.
- Pass a `CancellationToken` to `watch`, cancel it and await the watcher. Cancellation can interrupt a pending read. A synchronous installation already in progress may complete. Keep the callback short and send slow work elsewhere.

## Interpret updates

| Observation | Result and next action |
| --- | --- |
| Newer valid revision | `Update::Applied`. Verify `backend_stats(None)` and check admission capacity |
| Same revision with different valid health data | `Update::Unchanged`. Publish a higher revision to change policy |
| Missing source, invalid UTF-8, document over 512 KiB, unknown name or stale revision | An error reaches the caller or watcher. Keep the last accepted policy and repair the source |
| Empty healthy set in a newer valid revision | New admissions pause. Publish a newer nonempty set to resume |
| Existing backend removed or its address or capacity changed | Installation fails. Retain its definition, remove it from the healthy set and add the replacement under a new name |

The provider does not probe application health or persist a minimum accepted revision across restarts. Load the latest authoritative revision on startup. Decide how long a stale policy is acceptable when reads keep failing. Pin rooms that require a particular owner separately.

## Identity, one-time codes and payment callbacks

The [feature list](Cargo.toml) separates application providers from discovery and storage. `full` enables the application integrations below. Select database features independently. A host can use an in-memory implementation for a single-process demo or share a persistent store across workers where supported.

| Feature | Integration and responsibility |
| --- | --- |
| `providers` | Common provider errors and the [payment registry](src/payment.rs). Register only channels supported by the host |
| `identity` | Account lookup, registration and explicit identity linking. The [World login adapter](../liltwire-app/src/login.rs) exchanges a verified account and a host-authorized character for a login ticket |
| `otp` | [Phone challenges](src/otp.rs) bound to a recipient and purpose. Configure lifetime, cooldown, digit count and attempt limit. Delivery time counts against the lifetime |
| `notification-alisms` | [Alibaba Cloud SMS](src/notification.rs) sender. Map each permitted purpose to an approved template. A successful response means the service accepted the request |
| `payment-alipay`, `payment-apple`, `payment-douyin`, `payment-quicksdk`, `payment-wechat-mini`, `payment-wechat-pay` | Individual payment integrations. Consult each provider's capabilities before selecting an operation |

Keep provider credentials in the trusted host. Never log tickets, SMS URLs, callback bodies or raw upstream errors. Use separate namespaces for discovery, [OTP state](src/otp/database.rs) and [callback reservations](src/payment/replay.rs). Coordinate expiry clocks and prevent eviction of live state. Expired records can require separate physical cleanup.

When using `verify_order_notification`, select the channel from trusted configuration and pass the original request. Look up the expected order from authoritative state, check the returned status and reconcile any duplicate against the order ledger. A replay reservation can succeed before the host commits fulfillment. Persist the business result and any outgoing event together, and make subsequent delivery idempotent.

### Handle slow OTP delivery

[Issuance](src/otp.rs) starts its clock before the store reservation. The default lifetime is 300 seconds and the cooldown is 60 seconds. A delayed sender has only the remaining lifetime. Once delivery takes at least the cooldown, the service confirms that the same challenge is still current before returning its ID. An expired or superseded challenge cannot be returned as a successful send. Use `expires_in` from the response for the client countdown. See [delayed delivery tests](tests/otp.rs).

### Authentication and delivery

The identity contracts and platform integrations use [Elura Providers](https://elura.rustyspottedcat.dev/providers/) 0.3.2. Register guest, password, phone, OAuth 2.0, JSON code exchange, WeChat, WeChat Mini Program, Douyin and QuickSDK identities in `IdentityRegistry`. Implement `IdentityBindingStore` to look up an existing account by provider and subject. Call `IdentityService::register` and `link` explicitly. Custom `IdentityProvider` and `PaymentProvider` implementations use `async_trait`, unique lowercase names, strict credential schemas and explicit capabilities.

- Use at least 32 random bytes for guest keys and rotate with `GuestProvider::new_rotating`. Persist Argon2 hashes for passwords. Validate OAuth state, the stored PKCE verifier and redirect URI against the login session. The host owns HTTP sessions and rate limits. Only short-lived tickets enter the game protocol.
- `OtpService` defaults to six digits, a five-minute lifetime, a one-minute cooldown and five attempts. Issue and verify `login` and `bind_phone` separately. Return only the random challenge ID to the client. Use a secret of at least 32 random bytes. Rotation invalidates outstanding challenges. `with_memory` holds 4096 active recipient-purpose pairs. Pass a shared `DatabaseOtpStore` to `new` for Redis, PostgreSQL or MySQL. Fjall also works locally.
- For `notification-alisms`, map each purpose to an approved template with a `code` variable. [SendSms](https://help.aliyun.com/zh/sms/developer-reference/api-dysmsapi-2017-05-25-sendsms) uses HTTPS and ACS3 with a 64 KiB read limit. [Throttling](https://help.aliyun.com/zh/sms/developer-reference/api-error-codes) is retryable. Failed attempts retain the cooldown. Check delivery status before retrying a timeout.
- Some upstream clients check size after buffering a response. Enforce an egress response limit. Disable logging for credential debug representations, query strings and message content.

### Payment capabilities

| Registry name | Checkout | Query | Notification | Purchase |
| --- | --- | --- | --- | --- |
| `alipay` | Yes | Yes | Yes | — |
| `apple` | — | — | Yes | Yes |
| `douyin` | — | Yes | Yes | — |
| `quicksdk` | — | — | Yes | — |
| `wechatmini` | Yes | — | Yes | — |
| `wechatpay` | Yes | Yes | Yes | — |

Persist a unique merchant order and its `Money` in minor units before checkout. Return only the necessary `ClientPayload`. None of these integrations advertises refunds. Supply Mini Program session keys per checkout. Cap callback bodies at 1 MiB and preserve the HTTP method, URI, headers and exact bytes. After signature verification, load `ExpectedPayment` and check the payer and environment. The verifier matches the channel, order, amount, currency, item, quantity and any previously bound transaction before reserving the event atomically. Fulfill only `Succeeded` orders, idempotently.

[Apple V2 notifications](https://developer.apple.com/documentation/appstoreservernotifications/responsebodyv2decodedpayload) lack a merchant order number. Use `verify_order_notification` to map the verified transaction ID to a stored purchase and product. Pin only StoreKit roots and supply the App Apple ID in production. The [implementation](src/payment/apple.rs) handles CHN storefront purchases denominated in CNY and transaction-bearing notifications. Certificate validity, chain and signing profiles are checked offline without OCSP.

[Identity tests](tests/identity.rs), [challenge tests](tests/otp.rs), [channel tests](tests/payment_channels.rs) and [replay tests](tests/payment_replay.rs) exercise local behavior. They do not establish live merchant, messaging or platform readiness.

## Run the Rust tests

```sh
cargo +stable test --locked -p liltwire-providers
cargo +stable test --locked -p liltwire-providers --features sqlite
cargo +stable test --locked -p liltwire-providers --features otp,fjall --test otp --test payment_replay
cargo +stable test --locked -p liltwire-providers --all-features
```

[Source tests](tests/sources.rs) cover files, storage and recovery. Each shared backend also exercises cooldown, single-use OTP verification and payment replay protection across independent pools. The six external tests use new namespaces and are ignored by default. Point `LILTWIRE_TEST_REDIS`, `LILTWIRE_TEST_POSTGRES` or `LILTWIRE_TEST_MYSQL` at a disposable database, then run the matching command.

```sh
cargo +stable test --locked -p liltwire-providers --features otp,redis --test sources --test otp -- --ignored
cargo +stable test --locked -p liltwire-providers --features otp,postgres --test sources --test otp -- --ignored
cargo +stable test --locked -p liltwire-providers --features otp,mysql --test sources --test otp -- --ignored
```
