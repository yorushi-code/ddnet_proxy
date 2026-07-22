# ddnet-proxy

Lightweight async UDP proxy for DDNet (Teeworlds-based) traffic. Sits between
client and server, transparently relaying packets while tracking per-client
sessions with configurable idle timeouts. Optional debug-mode hex-dump
logging of every packet in both directions. Built in Rust on Tokio.

```
client <-> proxy <-> server
```

## Features

- Transparent UDP relay — no packet content is modified.
- Per-client sessions: each connecting client gets its own upstream socket
  to the real server, so replies are routed back to the correct client.
- Idle sessions are reaped automatically (default 60s, configurable).
- Structured logging via `tracing`; optional full hex-dump of packet
  payloads for protocol debugging.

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
