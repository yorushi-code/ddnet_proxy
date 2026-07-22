# ddnet-proxy

Lightweight async UDP proxy for DDNet (Teeworlds-based) traffic. Sits between
client and server, transparently relaying packets while tracking per-client
sessions with configurable idle timeouts. Optional debug-mode hex-dump
logging of every packet in both directions. Built in Rust on Tokio.

```
client <-> proxy <-> server
```

## Why it's built this way

- **One UDP socket per client, not a single shared pipe to the server.**
  UDP has no built-in multiplexing — without a dedicated socket per client,
  the proxy would have no way to tell which client a server reply belongs
  to, short of parsing the DDNet protocol itself. This keeps the proxy
  protocol-agnostic: it never has to understand what it's relaying.
- **Idle sessions are actively reaped, not just left in the table.** UDP
  has no FIN/RST — a client that quits never tells the proxy it's gone.
  Without a reaper, every player who ever connected would leak a socket
  and a background task for the lifetime of the process.
- **A session is dropped the instant its read fails, not on the next
  reaper sweep.** If the server briefly can't be reached, `recv()` fails
  right away (e.g. ICMP port-unreachable). Waiting for the idle timeout
  would silently blackhole that client's traffic for up to `--timeout`
  seconds even though the proxy already knows the pipe is broken.
- **Session count is capped (`--max-sessions`).** UDP source addresses are
  trivially spoofable, so nothing stops an attacker from forcing unbounded
  `bind()` calls with fake client addresses. Without a cap, exhausting file
  descriptors/ephemeral ports this way used to crash the *entire* proxy —
  see the next point — not just fail for the attacker.
- **A single client's socket failure can never kill the process.**
  `bind()`/`connect()` errors during session setup are caught and logged,
  not propagated with `?`. One client hitting a resource limit must not
  disconnect every other player.
- **Structured logging, payload dump opt-in.** Full hex-dumping every
  packet by default would be expensive and noisy at game tick-rate;
  `--log-payload` exists so it only costs anything when you're actively
  debugging the protocol.

## Build

```sh
cargo build --release
```

The binary is produced at `target/release/ddnet-proxy`.

## Usage

```sh
./target/release/ddnet-proxy --listen 0.0.0.0:8303 --server <ddnet-server-ip>:8303
```

Point your DDNet client at the proxy's `--listen` address instead of the
real server.

### CLI options

| Flag                | Default        | Description                                              |
|----------------------|----------------|-----------------------------------------------------------|
| `-l, --listen`       | `0.0.0.0:8303` | Address the proxy listens on for client packets           |
| `-s, --server`       | *required*     | Address of the real DDNet server to forward traffic to    |
| `-t, --timeout`      | `60`           | Seconds of inactivity before a client session is dropped  |
| `-m, --max-sessions` | `4096`         | Maximum number of concurrent client sessions              |
| `--log-payload`      | off            | Include a hex dump of each packet's payload in debug logs |

### Logging

Controlled via `RUST_LOG`:

```sh
# connection/session events only (default)
RUST_LOG=ddnet_proxy=info ./target/release/ddnet-proxy --server 1.2.3.4:8303

# full packet trace, including hex dumps if --log-payload is set
RUST_LOG=ddnet_proxy=debug ./target/release/ddnet-proxy --server 1.2.3.4:8303 --log-payload
```

## License

Licensed under either of

- MIT license ([LICENSE-MIT](LICENSE-MIT))
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))

at your option.
