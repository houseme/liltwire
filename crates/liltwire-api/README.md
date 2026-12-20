# liltwire-api

[简体中文](README.zh-CN.md) · [Application adapter](../liltwire-app/src/business.rs) · [HTTP tests](tests/http.rs)

Start `ApiServer::serve` on a dedicated loopback listener behind a trusted TLS proxy. Pass an `Arc<dyn Router>` or use `liltwire_app::business::GameApi` with the app's `api` feature. The host implements `Authorize` to validate its existing HTTP bearer session, account generation, penalties, scope and character membership **on every request**. Ticket issuance must target the same World used by the client. A login grant can be redeemed once. Never accept a login or reconnect ticket as an HTTP session. Keep credentials, response bodies and player data out of proxy logs.

| Method | Path | Input | Result |
|---|---|---|---|
| POST | /login | Empty body | A fresh ticket as an array of 32 octets for Client::login |
| GET | /profile | Empty body | Authenticated character and profile revision |
| POST | /leaderboard | JSON season, offset, limit (1–100) | Public scores for the service's board |
| POST | /mail/claim | JSON mail_id and matching decimal X-Request-Id | Ledger operation_id |

Reads are repeatable. Each successful login creates a new short-lived grant. A claim uses the scoped player and immutable mail ID as its business key. Keep that key across retries, including timeouts. GameApi delegates to the same mailbox and ledger as the typed World route. JSON IDs are integers, so clients must preserve 64-bit precision. Account and player selectors are never accepted from clients. Use the realtime channel for gameplay.

Default limits are 64 concurrent connections, 256 accepts per one-second window, one request per connection, 32 KiB request bodies, a 4.9 second dispatch deadline and a 5 second connection cap. Configure per-client quotas upstream. Requests with Origin or a query string are denied. Responses use no-store. Errors contain only code and message. Status codes cover invalid input (400), authentication (401), access (403), missing resource (404), conflict (409), size (413), rate (429), temporary failure (503) and timeout (504). A slow connection can close without a reply.

Run `cargo +stable test --locked -p liltwire-api` and `cargo +stable test --locked -p liltwire-app --features api --test business`.

## Local example

[Serve a loopback profile request](examples/local_profile.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-api --example local_profile
```
