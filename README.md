# Mosavi-WsGateway-Service

A **frame-level WebSocket gateway** for Mosavi clients. A client keeps one WebSocket to the gateway (`GET /ws`)
instead of one to the Nostr relay and one to Switchboard. The gateway sorts every client frame by its first bytes:
Nostr frames go to the relay, every other frame goes to Switchboard. Pushes from the business services reach the
client through Redis push streams that the gateway reads.

## Shape

```
client ──one WebSocket──→ [ws-gateway] ──┬─ Nostr frames ─────→ relay (one WebSocket per client, or the relay's
  (behind Mosavi-Gateway-Service)        │                       internal HTTP API + broadcast stream in local mode)
                                         ├─ all other frames ─→ Switchboard (one WebSocket per client)
                                         └─ ←── business pushes from the push shard streams (Redis)
```

## How it works

- **Routing by a prefix allow-list.** A client frame (after decryption, see below) is a Nostr frame when its bytes
  start with one of `["REQ"`, `["EVENT"`, `["EVENTS"`, `["CLOSE"`, `["COUNT"` or `["AUTH"` (compact form, no space
  after `[`). Every other frame goes to Switchboard: JSON objects, other arrays such as `["AcceptCall",…]`, the text
  frames `ping` and `SyncCall`, and Nostr frames that are not in compact form. Switchboard answers a text `ping` with
  `pong`; the gateway itself answers only WebSocket ping control frames.
- **Nostr link**, selected with `GW_NOSTR_LINK_MODE`:
  - `ws` (default): one relay WebSocket per client connection (`GW_RELAY_URL`); frames pass through unchanged in
    both directions. Active `REQ`s are remembered and sent again when that relay connection is re-established (at
    most `GW_REQ_CACHE_MAX_SUBS`, default 256, and `GW_REQ_CACHE_MAX_BYTES`, default 1 MiB, per connection; a newer
    `REQ` beyond that is forwarded but not replayed; a `CLOSE` from the client or a `CLOSED` from the relay removes
    one).
  - `shadow`: serves clients exactly like `ws`. In addition it reads the relay's Redis broadcast stream into a local
    subscription index, compares a sample of its matches with what the relay delivered and logs the differences
    (`[shadow-diff]`). It never delivers anything from the stream.
  - `local`: no relay WebSocket per client. A `REQ` is admitted by the relay (`POST /internal/v1/req-accept`),
    registered in an in-process subscription index keyed by (connection, subscription id) and answered with history
    from `POST /query`; `EVENT`, `EVENTS` and `COUNT` are sent to `/internal/v1/events`, `/internal/v1/events/batch`
    and `/internal/v1/count`. New events are read from the relay's Redis broadcast stream (`GW_REDIS_ADDR`,
    `GW_NOSTR_STREAM`) and matched in the gateway. When the relay narrows a `REQ` at admission (`rewritten: true`,
    for example with the relay's `NOSTR_RELAY_EXPOSURE_MODE=enforce`), the gateway registers and queries the relay's
    filters, not the client's (`GW_HONOR_REWRITTEN_FILTERS`, default on; turning it off delivers live events the
    relay meant to hide). `AUTH` frames get no reply. Startup fails without
    `GW_REDIS_ADDR`, `GW_RELAY_HTTP_BASE_URL` and `GW_RELAY_HTTP_SECRET`, or when the stream cannot be read.
- **Switchboard.** One Switchboard WebSocket per client connection (`GW_SB_URL`), opened when the client connects
  unless `GW_SB_EAGER=0`. Frames that Switchboard writes on it are passed to the client. If the first dial fails, that
  client connection stays without Switchboard until the client reconnects, and its non-Nostr frames are dropped.
- **Business pushes** (only with `GW_PUSH_REDIS_URL`). Services publish with the `pushstream` package of
  [Mosavi-Go-Common](https://github.com/MosaviOrg/Mosavi-Go-Common) into 64 shard streams (`gwpush:shard:{0..63}`,
  chosen by a hash of the recipient's public key). Gateway instances share the shards through the consumer group `gw`
  and leases (`shardlease`). The owner of a shard delivers an entry to its own connections of the recipient and
  forwards it over Redis Pub/Sub to the other instances listed for the recipient in `gwpush:route:{pubkey}`; every
  instance keeps its own entries in that registry. Entries older than five minutes are dropped, and nothing is kept
  for users who are offline. A message on the Pub/Sub channel `wsgw:close` closes the connections of one login (same
  `Device-Id` and `Token-Id`) two seconds later. With `GW_PUSH_CLAIM=0` an instance takes no shards; it still
  receives the entries forwarded to it.
- **Channel features.**
  - Aggregate subscription: a `REQ` whose subscription id starts with `channel-agg-` asks the gateway to subscribe the
    client to all of its channels. With `GW_CHANNEL_AGG_MODE=legacy` (the default) the gateway reads the channels
    from the `channel_members` table of the channel database (`GW_CHANNEL_DB_*`), subscribes to kinds 4001 and 5 with
    `#p` set to those channels and `limit: 0`, and reads the channels again whenever a Switchboard frame or a
    business push with the top-level `"category":"channel-chat"` passes to that connection. If the database is not
    configured or not reachable at startup, such a `REQ` is handled like any other `REQ`. With
    `GW_CHANNEL_AGG_MODE=watch` the gateway uses the channel service's watch endpoint
    (`POST /internal/v1/channel-subscriptions/watch` under `GW_CHANNEL_SERVICE_BASE_URL`) instead and does not read
    the database.
  - Send permission: with `GW_CHANNEL_SERVICE_BASE_URL` set, every single `["EVENT"` frame of kind 4001 is checked
    with `GET /internal/v1/channels/{id}/send-permission` (channel = first `p` tag, sender = the `Pubkey` header).
    A refusal is answered with `["OK",<id>,false,"blocked: <reason>"]` and the event is not sent on. Every answer of
    the channel service is a decision (a non-zero `code` or a 4xx refuses the event), and a `p` value that is not a
    64-hex channel id is refused without a call. When the check cannot be answered (unreachable, timeout, 5xx,
    unparsable answer, or the circuit breaker open for 30 s after 5 such failures in a row) the event is refused with
    `blocked: channel permission check unavailable`, unless `GW_SEND_PERM_ON_ERROR=allow` is set. `["EVENTS"` batch
    frames are not checked.
- **Upstream failures do not close clients.** A broken relay or Switchboard WebSocket is re-dialled without limit
  (backoff from 200 ms up to 30 s, with jitter) while the client stays connected; frames for that upstream are dropped
  in the meantime. Only a failed first relay dial in `ws` / `shadow` mode rejects the new client (close code 1011).
- **No replay for reconnecting clients.** A client that reconnects gets a new session; the gateway does not send it
  the events or pushes it missed. Clients send their `REQ`s again and fetch history themselves. (In `local` mode the
  broadcast-stream reader of an instance resumes from its own position after a Redis read error; if that position
  has been trimmed away, it sends every connected client a `NOTICE` to subscribe again and fetch history.)
- **Per-connection order.** The frames of one connection are handled one at a time on its read loop. These steps run
  there synchronously and delay the following frames of that connection: the send-permission call (up to
  `GW_SEND_PERM_TIMEOUT`, default 2 s), a `channel-agg-` `REQ` in legacy mode (a channel-database query without a
  timeout, plus the relay admission call in `local` mode), writes to the relay and Switchboard WebSockets, and in
  lazy mode (`GW_SB_EAGER=0`) the first Switchboard dial. In `local` mode the remaining Nostr work runs on two
  queues per connection (one for `REQ` / `CLOSE`, one for `EVENT` / `EVENTS` / `COUNT`) of 64 jobs each; a full
  `REQ` / `CLOSE` queue closes the connection, a full publishing queue answers `error: gateway overloaded`.
- **Uplink limits.** A client frame above `GW_CLIENT_MAX_FRAME_BYTES` (default 4 MiB) closes the connection with
  1009 before it is read, and so does a frame for Switchboard above `GW_SB_MAX_FRAME_BYTES` (default 256 KiB; it is
  not forwarded). A connection may send `GW_CLIENT_FRAME_RATE` frames per second (default 50, bursts of
  `GW_CLIENT_FRAME_BURST`, default 200); above that its read loop waits, so the client is slowed down and nothing is
  dropped.
- **Writes and backpressure.** Each client connection has one writer goroutine and a queue of 256 frames. When the
  queue is full, a critical frame (call signalling from a service, or a push marked critical) closes the connection,
  a Nostr event is dropped and replaced by a `NOTICE` asking the client to subscribe again, and any other frame is
  dropped. A `call-signal` relayed from another client is never critical: it is dropped, so no user can close
  another user's connection with signals.
- **Link encryption** (`GW_ENCRYPTION_MODE` = `off` / `optional` / `required`, with `GW_BOT_PRIVATE_KEY`): the client
  sends an AES key sealed with NIP-44 in the `X-Content-ek` handshake header; all data frames are then AES-256-CBC
  binary frames in both directions. The upstream links stay plaintext. See
  [docs/design/websocket-encryption.md](docs/design/websocket-encryption.md).
- **Identity.** The gateway does not verify signatures. It trusts the `Pubkey`, `Device-Id`, `Token-Id`,
  `Timestamp`, `Sign` and `User-Agent` headers set in front of it and sends them on the relay and Switchboard
  WebSocket handshakes (Switchboard also gets `X-Mosavi-Via: ws-gateway`). Calls to the relay's internal HTTP API
  carry `X-Internal-Secret`, the `Pubkey` header and `X-Real-Ip` set to the remote address of the client's TCP
  connection (with port; the previous hop when a proxy is in front).
- **Metrics.** There is no metrics endpoint. Every 30 seconds the gateway logs a `[metrics]` line: connection gauges
  (`client_conns`, `relay_conns`, `sb_conns`), routed frames (`frames_relay`, `frames_sb`), upstream `reconnects` and
  `degraded` (`giveups` is always 0), `accept_rejected`, queue drops by class, send-permission results and latency,
  watch-stream counters, push counters (`push(...)`, `shards`, `lag_ms`, `login_closed`), goroutines and heap.
  Counters are per 30-second period; the line ends with `enc_rejected` (handshakes refused by link encryption),
  `uplink_dropped(relay/sb)` (client frames dropped while an upstream was down), `upstream_lost` and `push_stale`.
  In `shadow` and `local` mode a second line reports the broadcast-stream reader
  (`consumer(recv/badenv/resume/recovered/truncated)`, position) and the subscription index.
- **Logging.** JSON lines on stderr (`LOG_FORMAT=text` for key=value) at `LOG_LEVEL` (default `info`). Per-connection
  lines (connect, close, upstream connect / reconnect) and per-frame lines are `debug`; at `info` connections appear
  only as the counters of the metrics line. Conditions that an outage repeats for every client or frame (upstream
  lost, reconnect failures, dropped uplink frames, channel-service and push Redis errors) are written at most once per
  30 s per kind with `suppressed=N`. A panic in a WebSocket callback is logged at `error` with its stack and closes
  only that connection (1011). Lines carry `trace_id` and the shortened public key (first and last four characters);
  IP addresses, URLs with credentials and message content are not logged.

## Tech stack

`fx` (lifecycle/DI) + `gin` (HTTP routing) + `lxzan/gws` (WebSocket) + `go-redis` (streams, Pub/Sub) + `lib/pq`
(channel database, legacy aggregate subscription) + Mosavi-Go-Common (`transport`, `relayrpc`, `pushstream`,
`shardlease`, `sendperm`, `channelwatch`).

## Build and run locally

```sh
go build ./...
go run .                 # listens on 127.0.0.1:9000; ws mode, relay at ws://127.0.0.1:7447/, Switchboard at ws://127.0.0.1:8017/chat-call/ws
GW_LISTEN=127.0.0.1:9000 GW_RELAY_URL=ws://127.0.0.1:7447/ GW_SB_URL=ws://127.0.0.1:8017/chat-call/ws go run .
```

All configuration comes from environment variables. [env.example.toml](./env.example.toml) lists every variable with its default; the main settings are `GW_LISTEN`, `GW_RELAY_URL` and `GW_SB_URL`.

| Endpoint | Purpose |
|------|------|
| `GET /ws` | client WebSocket entry point (`503` while draining, or when new connections exceed `GW_ACCEPT_RATE` / `GW_ACCEPT_BURST`) |
| `GET /healthz`, `GET /health` | `200 ok`, or `503 draining` during shutdown; does not check Redis, the relay or Switchboard |

On shutdown the gateway first answers health checks and new connections with `503`, then closes the existing
clients with code 1001 spread over `GW_DRAIN_TIMEOUT` (default 12 s).

## Test clients (cmd/)

| Tool | Purpose |
|------|------|
| `cmd/probe` | connects one ws, sends one frame, prints the downlink (`PROBE_PUBKEY`/`PROBE_DEVICE_ID` are injected as headers) |
| `cmd/loadprobe` | hangs N subs on one ws to load-test write serialization (verifies frames are not corrupted) |
| `cmd/dualprobe` | runs both nostr + SB protocols on one ws |
| `cmd/aggsubcli` | long-running aggregate-subscription client: sends a `channel-agg-` REQ and prints every frame received |

These tools print the frames they send and receive (message content included) to the terminal: use them with test
accounts only.

## Tests

```sh
go test -race ./...                                  # full suite (incl. chaos / leak / graded drop)
go test -run TestScaleResourceUsage -v ./...         # scale (default N=500)
GW_SCALE_N=1500 go test -run TestScaleResourceUsage -v ./...  # larger scale
```

The scale test runs the gateway in `ws` link mode against mock upstreams (each client = 3 WebSockets: client, relay,
Switchboard). With the default N=500 it reports about 9 goroutines and about 56 KB of heap per client, and the
goroutine count returns to its starting value after the clients disconnect. It does not cover `local` mode or the push
pipeline.

## Documentation

- [ARCHITECTURE-REALTIME.md](ARCHITECTURE-REALTIME.md) - real-time (WebSocket) architecture: current state vs target (section 6.5 lists which target parts exist in this code)
- [docs/data-flows.md](docs/data-flows.md) - data flows of the target, by scenario, each with a note on what the code does today
- [docs/design/channel-aggregate-subscription.md](docs/design/channel-aggregate-subscription.md) - aggregate subscription of channel messages
- [docs/design/websocket-encryption.md](docs/design/websocket-encryption.md) - WebSocket link encryption
- Diagram pages: [docs/current-architecture.html](docs/current-architecture.html), [docs/realtime-architecture.html](docs/realtime-architecture.html)

## Use with the Mosavi backend

- `GW_RELAY_URL` must point at the relay. For a relay listening on `127.0.0.1:7447` use `ws://127.0.0.1:7447/` (the default).
- `GW_SB_URL` must point at [Mosavi-Switchboard-Service](https://github.com/MosaviOrg/Mosavi-Switchboard-Service)
  (`ws://<host>:<port>/chat-call/ws`). The gateway opens one Switchboard connection per client connection; Switchboard
  turns it into the online / offline events the services react to (they re-send pending ownership transfers, group
  notices and unread moments interactions when a user comes online) and carries the non-Nostr frames clients send.
  Pushes from the services do not go through it (see `GW_PUSH_REDIS_URL` below). `GW_SB_EAGER=0` delays the
  Switchboard connection until the client sends its first non-Nostr frame, which current apps never do, so those
  online events are then missing.
- `GW_PUSH_REDIS_URL=redis://host:6379/<db>` must name the Redis database that Mosavi-Group-Service
  (`redisConfig.SwitchboardDB`) and Mosavi-Channel-Service (`[switchboard.redis] DB`) push to. Without it clients
  receive Nostr events only.
- `GW_CHANNEL_SERVICE_BASE_URL` must point at
  [Mosavi-Channel-Service](https://github.com/MosaviOrg/Mosavi-Channel-Service) (for example
  `http://127.0.0.1:8200`). It turns on the channel send-permission check for kind-4001 events: without it muted,
  banned or non-member users can publish channel messages unless the relay checks them itself. The check fails
  closed: when the channel service cannot answer, channel messages are refused until it is back
  (`GW_SEND_PERM_ON_ERROR=allow` lets them through instead).
- This service does not authenticate clients. Put Mosavi-Gateway-Service in front of it (it verifies the signature on the
  WebSocket handshake) and keep this port on a private network.

### Network exposure

This service trusts the `Pubkey` header of the WebSocket handshake, so anyone who can reach its port can connect as any
user. For that reason `GW_LISTEN` defaults to `127.0.0.1:9000` (loopback only), which works when
Mosavi-Gateway-Service runs on the same host.

If you set `GW_LISTEN` to any other address (`:9000`, `0.0.0.0:9000`, a private IP, or inside a container, where
loopback is not reachable from other containers), you **must** isolate the port at the network level: a firewall /
security group or a private container network that only Mosavi-Gateway-Service can reach. Never publish the port to
the internet.

A complete walk-through for all services is in [Running the Mosavi backend yourself](https://github.com/MosaviOrg/Mosavi-Gateway-Service/blob/main/docs/SELF_HOSTING.md).

## Trademarks

"Mosavi" and the Mosavi logo are trademarks and are not licensed under the AGPL. If you distribute a
modified version or run it as a public service, use your own name and logo so that it cannot be confused with the
official Mosavi service.

## License

Copyright (C) 2026 Mosavi

Mosavi-WsGateway-Service is licensed under the [GNU Affero General Public License v3.0](LICENSE).
