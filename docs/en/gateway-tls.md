# Gateway TLS 1.3 and mutual authentication

[中文](../zh/gateway-tls.md) · [Integration guide](README.md) · [Operations](operations.md)

Run one shared encounter through two gateways. Player 1 uses the generated application Gateway. Player 2 uses the standalone Gateway against the same World. Each hop uses mutual TLS. For automated checks only, skip to section 6.

## 1. Choose the integration

| Path | Configuration | Network boundary |
| --- | --- | --- |
| Generated game or [Server](../../crates/liltwire-app/src/server.rs) | One standalone TOML profile per identity, selected per process | AppConfig requires loopback even with TLS |
| Standalone Gateway | Named tables in [gateway.toml](../../gateway.toml), check and serve commands, stdin controls | Non-loopback ingress requires tls. Non-loopback backends require backend_tls. Diagnostics remain on loopback |
| Cluster RPC | [TlsListener](../../crates/liltwire/src/tls.rs) and a trusted roster | Host authorizes the node, realm and capacity |

The Gateway terminates the client connection and presents its own node certificate to the World. The World still checks credentials, tickets and account generations. Configure each hop independently. Default local examples use plaintext.

| Hop | Server | Trusted client CA | Client | Expected service name |
| --- | --- | --- | --- | --- |
| Player to Gateway | edge | player-ca | player | edge.test |
| Gateway to World | world | node-ca | node | world.test |
| Probe to diagnostics | admin | operator-ca | operator | admin.test |

## 2. Create isolated development certificates

Start in the framework root with Bash or Zsh, stable Rust, Cargo, curl and OpenSSL supporting `-addext`. Keep ports 17000, 17001, 17002, 18000 and 18001 free. This prints a temporary directory D and creates six test authorities, one-day leaf certificates and six process profiles.

```sh
set -eu
umask 077
D=$(mktemp -d)
echo "$D"
(
  cd "$D"
  for role in edge player world node admin operator; do
    case "$role" in
      edge|world|admin) usage=serverAuth ;;
      *) usage=clientAuth ;;
    esac
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -days 2 -subj "/CN=$role test CA" -addext "basicConstraints=critical,CA:TRUE" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" \
      -keyout "$role-ca.key" -out "$role-ca.pem"
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -subj "/CN=$role.test" -keyout "$role.key" -out "$role.csr"
    printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\nsubjectAltName=DNS:%s.test\n' \
      "$usage" "$role" > "$role.ext"
    openssl x509 -req -in "$role.csr" -CA "$role-ca.pem" -CAkey "$role-ca.key" \
      -CAcreateserial -days 1 -extfile "$role.ext" -out "$role.pem"
  done
  for pair in edge:player world:node admin:operator; do
    server=${pair%:*}
    client=${pair#*:}
    printf 'cert="%s.pem"\nkey="%s.key"\nclient_ca="%s-ca.pem"\n' \
      "$server" "$server" "$client" > "$server.toml"
    printf 'ca="%s-ca.pem"\nserver_name="%s.test"\ncert="%s.pem"\nkey="%s.key"\n' \
      "$server" "$server" "$client" "$client" > "$client.toml"
  done
)
```

[ServerTls and ClientTls](../../crates/liltwire-gateway/src/tls.rs) read top-level fields and resolve PEM paths relative to each profile. Servers need `cert` and `key`. Add `client_ca` to require client authentication. Clients need `ca` and `server_name`, plus both `cert` and `key` for mutual TLS. Put the leaf before intermediates and one matching unencrypted PEM key in each key file. Dial loopback while verifying the expected SAN. Diagnostics TLS always requires client authentication.

This exercise shares one diagnostics identity. In deployment issue separate identities per instance and mount only necessary leaf chains, private keys and public CA bundles read-only. Keep CA signing keys, development credentials and the temporary directory out of deployments.

## 3. Start the generated game

In the current terminal run the following. In each additional terminal set D to the printed absolute path and run `cd "$D/game"`. Keep each server in its own terminal.

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir "$D/game"
cd "$D/game"
cargo +stable build --bins
```

Start the World first.

```sh
LILTWIRE_LISTENER_TLS="$D/world.toml" LILTWIRE_ADMIN_TLS="$D/admin.toml" \
  cargo +stable run --bin world
```

In terminal two wait for the World to return 204. Startup can briefly produce 503. The probe retries a limited number of times.

```sh
curl --noproxy '*' --retry 5 --retry-delay 1 --retry-connrefused --fail --silent --show-error --max-time 3 \
  --resolve admin.test:18001:127.0.0.1 --cacert "$D/admin-ca.pem" \
  --cert "$D/operator.pem" --key "$D/operator.key" \
  -o /dev/null -w '%{http_code}\n' https://admin.test:18001/readyz
```

Start the application Gateway in terminal two.

```sh
LILTWIRE_LISTENER_TLS="$D/edge.toml" LILTWIRE_BACKEND_TLS="$D/node.toml" \
  LILTWIRE_ADMIN_TLS="$D/admin.toml" cargo +stable run --bin gateway
```

In terminal three expect 204 and `health=100 -> 99`. Stop only the Gateway and wait for its ports to close.

```sh
curl --noproxy '*' --retry 5 --retry-delay 1 --retry-connrefused --fail --silent --show-error --max-time 3 \
  --resolve admin.test:17001:127.0.0.1 --cacert "$D/admin-ca.pem" \
  --cert "$D/operator.pem" --key "$D/operator.key" \
  -o /dev/null -w '%{http_code}\n' https://admin.test:17001/readyz
LILTWIRE_CLIENT_TLS="$D/player.toml" cargo +stable run --bin play -- 1
```

For monolith mode stop both split processes and run `LILTWIRE_LISTENER_TLS="$D/edge.toml" LILTWIRE_ADMIN_TLS="$D/admin.toml" cargo +stable run --bin monolith`. This removes the upstream hop. Restarting the World or monolith resets this in-memory encounter.

## 4. Switch to the standalone Gateway

Save this complete configuration as `$D/gateway.toml`. Keep the World running. The backend must implement the Gateway wire protocol.

```toml
listen = "127.0.0.1:17000"
metrics = "127.0.0.1:17001"
shutdown_timeout_secs = 30

[tls]
cert = "edge.pem"
key = "edge.key"
client_ca = "player-ca.pem"

[backend_tls]
ca = "world-ca.pem"
server_name = "world.test"
cert = "node.pem"
key = "node.key"

[admin_tls]
cert = "admin.pem"
key = "admin.key"
client_ca = "operator-ca.pem"

[transports]
websocket = "127.0.0.1:17002"
origin = "https://game.test"

[limits]
max_sessions = 64

[routes]
service = "game"
revision = 1
target = "world"
window_ms = 3000
max_pause_ms = 500
parallelism = 1

[routes.backends.world]
addr = "127.0.0.1:18000"
capacity = 64
```

Run these commands from the **framework root** with the same D. The check validates files, key pairs, endpoints and routing constraints. Peer chain, name and expiry checks happen during the actual handshake.

```sh
cargo +stable run --locked -p liltwire-gateway -- check "$D/gateway.toml"
cargo +stable run --locked -p liltwire-gateway -- serve "$D/gateway.toml"
```

Repeat the port 17001 probe in terminal three. This Gateway reports whether it accepts sessions. Confirm the backend with a real request. Expect `health=99 -> 98` with the default rules.

```sh
LILTWIRE_CLIENT_TLS="$D/player.toml" cargo +stable run --bin play -- 2
```

| Transport | Behavior |
| --- | --- |
| TCP | TLS 1.3 only. At most the smaller of max_sessions and 64 pending handshakes, five seconds each |
| WSS | transports.websocket inherits TLS. With `websocket,tls` use [WebSocketConfig::connect_tls](../../crates/liltwire/src/websocket.rs) with a wss URL, TlsClient and Origin. Browser origins must match exactly |
| QUIC and WebTransport | Set quic and webtransport addresses under transports. Remove legacy transports.cert and transports.key. Both inherit the listener policy. Verify client certificate support on each target |
| Raw UDP | Incompatible with the protected listener policy |
| Diagnostics | Set top-level metrics. With admin_tls, healthz, readyz, metrics and the optional observability.pb require HTTPS with an operator certificate. Up to 16 connections share a per-connection three-second deadline for handshake and HTTP |

Stop test services and verify the directory belongs to this exercise before disposing of the temporary keys and game.

## 5. Rotate, recover and bind node identities

1. Record versions, serials, expiry and roots. Retain a valid fallback. Deploy overlapping old and new trust bundles on both sides first.
2. Replace matching files at the original paths. Run check and enter `reload-tls` on the standalone process stdin. Look for `reloaded TLS material for new connections`. Parse or key matching failures retain the old policy. Use `reload` separately for routes.
3. Test new player, upstream and operator connections. Existing sessions and control streams retain their identities. Pending main TCP handshakes are cancelled. Drain old connections before retiring old roots and testing that old identities fail.
4. If loading succeeds but peer checks fail, restore the last trusted set, reload and verify each hop. QUIC and WebTransport update identities and client roots on the original sockets. Listeners switch in sequence. In-flight handshakes may retain their original policy. Test both identities with fresh clients and drain old sessions. Restart for path, address or authentication mode changes and generated servers. Preserve game state before restarting a World.
5. For cluster RPC configure client verification. Use `TlsListener::accept_authenticated` to look up the verified leaf DER in a trusted roster. Reject unknown leaves and pass the mapped node ID to `Coordinator::serve_as`. Bind the realm when using Realm. Allow both valid certificates for one node during rotation. See the [registration test](../../crates/liltwire-gateway/tests/tls.rs).

## 6. Verify and troubleshoot

Run at the framework root. Tests create their own certificates and loopback sockets.

```sh
cargo +stable test --locked -p liltwire --no-default-features --features tls --test tls
cargo +stable test --locked -p liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway shared_client_ca
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
```

| Symptom | Check |
| --- | --- |
| Configuration rejected | Table placement, paths, empty roots, key mismatch, wildcard port overlap or legacy identity settings |
| Immediate disconnect | Plaintext on TLS, missing client chain, wrong issuer or usage. TLS 1.3 rejection can surface at first I/O. Test login |
| Login fails after handshake | Credentials, issuer, generation floor, expiry and replay state. Keep tickets and player content out of logs |
| Application Gateway stays at 503 | Check 18001 first, then 17001. Verify the World address, world.test, node-ca, client key and backend health |
| WSS upgrade fails | Check scheme, port, Origin and browser certificate selection separately |
| No HTTP response | Check HTTPS, loopback, operator identity, timeout and name. Replace plaintext [container probes](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) |
| Old identity still works | Open a fresh connection and verify trust removal and draining |

Continue with [operations](operations.md) and [production readiness](production-readiness.md).
