# Mosavi real-time (WebSocket) architecture: current state vs target

> Scope: an overall review of the architecture of Switchboard, Relay, ws-gateway and the related real-time services, and the plan for the target architecture.
> Perspective: best practice / standardization first, **not bound to the original design**.
> This document is the factual basis and the target blueprint for the refactoring decisions; **infrastructure as code is not covered**.
>
> **How to read it**: sections 1-4 describe the system as it is; for ws-gateway they follow the code of this repository, and other services are described only where they meet the gateway. Sections 5-10 are the **target** and the plan. **[6.5](#65-status-of-the-target-in-this-repository) lists which target parts exist in this repository today and which do not.**
>
> **Conclusion in one sentence (target)**: **SB and ws-gateway merge into one "connection gateway"** (internally split into ① connection core / ② uplink ingress / ③ downlink delivery), **the relay degrades to a connectionless Nostr processor**, and all real business logic lives in the surrounding business services. Calls are handled separately with an HTTP uplink and media on a third-party video platform (decoupled from this refactoring).

---

## Table of contents
- [1. Components and repositories](#1-components-and-repositories)
- [2. Current architecture](#2-current-architecture)
- [3. The two real-time links today](#3-the-two-real-time-links-today)
- [4. Known technical debt](#4-known-technical-debt-the-targets-of-the-refactoring)
- [5. Architecture principles (evaluation criteria)](#5-architecture-principles-evaluation-criteria)
- [6. Target architecture](#6-target-architecture)
- [7. Data flows of the target architecture](#7-data-flows-of-the-target-architecture-overview)
- [8. Key design trade-offs](#8-key-design-trade-offs)
- [9. Evolution and task breakdown](#9-evolution-and-task-breakdown)
- [10. Decision records](#10-decision-records)

---

## 1. Components and repositories

| Component | Source repository |
|---|---|
| Gateway main entry | `Mosavi-Gateway-Service` (Go service with embedded Caddy) |
| Relay (Nostr) | `Mosavi-Relay-Service` (contains the `relayer` framework; the storage backends are in `Mosavi-Eventstore`) |
| Switchboard | `Mosavi-Switchboard-Service` |
| ws-gateway | `Mosavi-WsGateway-Service` |
| channel-service | `Mosavi-Channel-Service` |

> Note: `channel-service` already acts as the "channel membership authority": it serves the send-permission API the gateway calls (E1) and the subscription watch API the gateway uses in `watch` mode (E2).

- **Shared library**: `Mosavi-Go-Common` - centralizes the `switchboard` SDK, the `relay` client, signing, apicontext and encryption, and the contracts ws-gateway uses: `transport` (single writer, backpressure, link encryption), `relayrpc` (relay internal HTTP API), `pushstream` + `shardlease` (business push shard streams), `sendperm`, `channelwatch`. The natural landing place for protocol-level refactoring.
- **No service discovery**: services do not discover each other dynamically by name; **the endpoint of each peer is written statically into the environment configuration** (for example `GW_RELAY_URL=ws://...`). Adding a service or changing a service endpoint requires changing the configuration of every related service by hand and redeploying; there is no single source for this mapping.

---

## 2. Current architecture

Historically a client had to **open two WebSockets at the same time** (one to the Relay, one to Switchboard). `ws-gateway` replaces them with one client WebSocket; clients that still connect to the relay or to Switchboard directly keep working.

Diagram: [`docs/current-architecture.html`](docs/current-architecture.html) (open it in a browser).

What ws-gateway does today (the README has the details):

- **Routing**: a client frame is a Nostr frame only when it starts with one of six prefixes - `["REQ"`, `["EVENT"`, `["EVENTS"`, `["CLOSE"`, `["COUNT"`, `["AUTH"`. Everything else, including the text frame `ping`, goes to Switchboard, which answers `ping` with `pong`; the gateway does not answer it.
- **Nostr link** (`GW_NOSTR_LINK_MODE`): `ws` (default) keeps one relay WebSocket per client connection and passes frames through; `shadow` does the same and additionally builds a local subscription index from the relay's broadcast stream for comparison only; `local` opens no relay WebSocket per client - it uses the relay's internal HTTP API for admission, history and publishing, and delivers new events from the relay's Redis broadcast stream through its own subscription index.
- **Switchboard link**: one Switchboard WebSocket per client connection. Switchboard turns it into the online / offline events the services use and receives the clients' non-Nostr frames.
- **Business pushes** come from the push shard streams (`pushstream`, Redis Streams), not from Switchboard.
- **Channel features**: the aggregate subscription runs in `legacy` mode by default (reads the channel database, re-reads it when a `channel-chat` frame passes); `watch` mode (channel-service watch API) is optional. The send-permission check covers single `["EVENT"` frames of kind 4001 only.
- **Upstream failures** do not close clients: relay and Switchboard WebSockets are re-dialled without limit.
- **No replay** of missed events to a client that reconnects; clients re-send their `REQ`s and fetch history themselves.

> **Red box = technical debt / structural risk** (see section 4): business coupling in ws-gateway in the default `legacy` mode (reads the channel DB directly, re-reads it on `channel-chat` downlink frames to maintain aggregate subscriptions); three responsibilities merged in the Relay (connections, matching, storage) for every client that still holds a relay WebSocket (direct clients, and gateway clients in `ws` / `shadow` mode). Redis Pub/Sub is not marked red - having no replay is acceptable as long as the relay is highly available; its ceiling is a future issue, not a bottleneck today.

---

## 3. The two real-time links today

The refactoring must keep these two links **separate and not mixed** - their delivery guarantees and purposes are fundamentally different.

### Link A: Relay (Nostr) - the event stream clients **subscribe** to
```mermaid
sequenceDiagram
    participant C as Client
    participant G as ws-gateway
    participant R as Relay
    participant DB as PostgreSQL
    participant RS as Redis (relay fan-out)

    C->>G: REQ (subscription filter)
    alt GW_NOSTR_LINK_MODE=ws (default) or shadow
        G->>R: pass REQ through (one relay WebSocket per client)
        R->>DB: history query
        DB-->>R: matching events
        R-->>G: EVENT... + EOSE
        G-->>C: EVENT... + EOSE
        Note over R,RS: a new event arrives from another relay instance
        RS-->>R: cross-instance fan-out (Pub/Sub or broadcast stream, per NOSTR_RELAY_FANOUT_MODE)
        R->>R: listener.filters.Match (matched separately for each relay WebSocket) ❗duplicate matching
        R-->>G: the matching EVENT
        G-->>C: EVENT
    else GW_NOSTR_LINK_MODE=local
        G->>R: POST /internal/v1/req-accept (admission)
        G->>G: register (connID, subID) in the local subscription index
        G->>R: POST /query (history)
        R-->>G: matching events
        G-->>C: EVENT... + EOSE
        Note over R,RS: a new event is stored by any relay instance
        R->>RS: XADD to the broadcast stream
        G->>RS: XREAD (every gateway instance reads the whole stream)
        G->>G: one match against the local index
        G-->>C: EVENT
    end
```
- Carries: chat messages, gray-text notices, DM cards, targeted commands, the public channel event family (kind `3040/3042/4001/1404/3048/39306`).
- Stored in PostgreSQL (`eventstore/postgresql` is the main backend).
- Cross-instance fan-out of the relay uses **Redis Pub/Sub** (at-most-once, no replay) or a **Redis broadcast stream**, chosen with the relay's `NOSTR_RELAY_FANOUT_MODE` (`pubsub` / `dual` / `migrate` / `stream`). The gateway's `local` mode needs a relay that writes to the stream (`dual`, `migrate` or `stream`).
- In `local` mode each gateway instance reads the broadcast stream from its tail at startup and keeps its position in memory; after a Redis read error it resumes from that position. A client that reconnects gets no replay: it re-sends its `REQ`s and the history comes from `/query`.

### Link B: business pushes (service → client) and Switchboard
```mermaid
sequenceDiagram
    participant SVC as Business service (channel-service etc.)
    participant RR as Redis (push shards + gateway registry)
    participant G1 as ws-gateway (owner of the shard)
    participant G2 as ws-gateway (holds the connection)
    participant C as Client
    participant SB as Switchboard

    Note over SVC,C: business push (requires GW_PUSH_REDIS_URL)
    SVC->>RR: pushstream.Publish → XADD gwpush:shard:{k}, k = hash(pubkey) mod 64
    G1->>RR: XREADGROUP (group gw; shard k claimed through a lease)
    G1->>G1: deliver to its own connections of the target (none here)
    G1->>RR: HKEYS gwpush:route:{pubkey} → PUBLISH gwpush:fwd:{G2}
    RR-->>G2: forwarded entry
    G2-->>C: push (call signaling / notifications / multi-device sync)
    G1->>RR: XACK (some instance took it, or nobody holds the user)
    Note over C,SB: Switchboard link (one WebSocket per client connection)
    C->>G2: non-Nostr frame (text ping, {...}, ["AcceptCall",...])
    G2->>SB: forwarded on the client's Switchboard WebSocket
    SB-->>G2: pong (for a text ping)
    G2-->>C: pong
    Note over SB: connection opened / closed → online / offline events for the services
```
- Carries: call signaling (`chat-call` is a category, not the media plane), wallet / group management notifications, multi-device consistency sync (the full object is pushed, not a diff).
- **Business pushes to gateway clients come from the push shard streams**, not from Switchboard: 64 Redis Streams `gwpush:shard:{k}`, one consumer group `gw`, each shard read by the instance holding its lease (`shardlease`); the owner delivers locally and forwards one hop over Pub/Sub to the instances listed in the registry `gwpush:route:{pubkey}`.
- **Delivery guarantee**: the entry is acknowledged once a local connection or another instance took it, or when no instance holds the user (offline: nothing is stored); otherwise it stays pending, is retried and finally dead-lettered. Entries older than five minutes are dropped. One reader per shard keeps the order per pubkey (a retried entry can arrive after later ones); a shard takeover and the short two-owner window can deliver twice ("replayable, near at-least-once", D7).
- **Switchboard**: no SQL DB. For the gateway's connections it is the source of the online / offline events and the target of the clients' non-Nostr frames; the gateway passes on whatever Switchboard writes on that connection (for example `pong`).
- Signature verification is done neither in SB nor in ws-gateway (it is done by the Gateway in front of them).

---

## 4. Known technical debt (the targets of the refactoring)

| # | Technical debt | Principle violated | Description | Status in the code |
|---|---|---|---|---|
| 1 | **Business logic welded into a generic frame gateway** | P1 | Root cause: ws-gateway keeps a **long-lived aggregate subscription** for "the channels a user is in", but a user's channel membership changes (join / quit), so the gateway can only **sniff and parse downlink business messages** to tell whether the membership changed and refresh the subscription when it did. For this it has learned internal fields of business messages (it originally sniffed `action`; after encryption it was forced to sniff `category` instead). `MaybeRefreshOnMemberEvent` triggers a re-query of the channel DB for every `channel-chat` frame (Switchboard downlink or business push) that reaches a connection with an aggregate subscription. | **Open** in `legacy` mode, the default. Absent in `watch` mode. |
| 2 | **ws-gateway reads the DB of another service directly** | P4 | It reads `channel_members` (schema `GW_CHANNEL_DB_SCHEMA`, default `mosavi_channel`) directly to expand the aggregate subscription; the design document itself calls this "temporary / not recommended". | **Open** in `legacy` mode, the default. `watch` mode calls channel-service instead. |
| 3 | **Privilege escalation with an empty channel set** | P1 | An empty `#p` filter used to degrade silently into "subscribe to all channels" (a footprint of the same kind). | **Fixed**: an empty channel set sends `CLOSE` (`ws` / `shadow`) or removes the registration (`local`); the subscription index never indexes an explicit empty `#p`. |
| 4 | **Clients are kicked on disconnect + one failure amplifies into a storm** | P7 | Formerly, after 6 failed retries of an upstream connection all client connections were dropped; one ws-gateway instance holds a large number of clients (3 ws per client in `ws` mode), so a restart triggered a large-scale reconnect storm. | **Fixed** (E3): relay and Switchboard upstreams are re-dialled without limit and clients stay connected. Only a failed first relay dial at connect time (`ws` / `shadow`) rejects that new client. |
| 5 | **Switchboard crash residue** | P2 | After a crash, keys used to remain in Redis forever (a 5min TTL was added as a **stopgap**; automatic expiry of registry entries = TTL + heartbeat renewal is the **real cure**; the two are stopgap vs cure, not duplicates). Note: the "ceiling / no replay" of the Redis Pub/Sub fan-out is a **future issue, not a bottleneck** (having no replay is acceptable as long as the relay is highly available) and is not listed as a pain point. | Switchboard's registry keys carry a TTL (at most 5 minutes) and are refreshed while the connection is alive. The gateway's own registry `gwpush:route:{pubkey}` is rewritten every 30 s and expires after 90 s. |
| 6 | **Duplicate filter matching** | P4 | Each client has its own relay ws that runs `filters.Match` separately, so the same event is matched N times. | **Open** in `ws` / `shadow` mode and for direct relay clients. In `local` mode each gateway instance matches an event once against its own index. |
| 7 | Two deployment models coexist in the Relay repository | P6 | The legacy documentation described one model (SQLite + litestream) while the service runs on PostgreSQL. | Mosavi-Relay-Service now documents PostgreSQL as the primary backend. |
| 8 | **Write-path failure mode** | P5 | `gws WriteAsync` memory growth / `Conn.mu` backpressure → goroutine pile-up. This is the root cause of the SQS redesign and of the hard "single-writer serialization" requirement. | **Fixed** in ws-gateway: one writer goroutine per client connection, a bounded queue (256), a write deadline and drop classes (Mosavi-Go-Common `transport`). |

---

## 5. Architecture principles (evaluation criteria)

Every item of the current state that violates one of the following principles is a target of this refactoring.

- **P1 The gateway only forwards messages and does not care what business they belong to** - the edge / connection layer only does TLS, authentication, connection lifecycle, routing by message type, backpressure and encryption. Note: **forwarding a message to the relay or to SB according to its type is exactly what forwarding should do and is not debt**; the debt is the gateway **reading and understanding the business content of messages** in order to make business decisions (peeking at action/category, reading a business DB, doing something else because of the content of a downlink message).
- **P2 The stateful connection layer must be completely separated from business and storage** - the connection layer only stores "which connection subscribed to what", and this data can be rebuilt when clients reconnect if it is lost; a crash of the connection layer must not corrupt business data and must not leave garbage behind for others to clean up.
- **P3 Choose the message distribution mechanism on three aspects: may messages be lost, can it take the load, can gaps be filled after a disconnect** - different kinds of messages may use different mechanisms, but for each one the delivery guarantee must be written down; no "just use Pub/Sub and pray that nothing goes wrong".
- **P4 A service does one thing only, dependencies are one-way and written down** - services talk to each other only through explicit interfaces (HTTP / message formats); connecting directly to the database of another service is not allowed.
- **P5 Key constraints are enforced by the code structure so that nobody can bypass them** - backpressure tiers, single writer (only one goroutine may write to each connection) and the reconnect policy are all enforced by the framework / library; new code cannot bypass them even if it wants to.
- **P6 Observable, gradual rollout, rollback - all three are required** - every link has monitoring metrics; every change can be rolled out to a small scope first and ramped up gradually, and can be rolled back at any time.
- **P7 Degrade gracefully, do not kick clients on the first disconnect** - under overload or disconnects the system must degrade and hold, not avalanche; "drop all client connections after N failed retries" is forbidden.
- **P8 On-demand projection: whoever knows "who is online" initiates** - "projection" means a business service pushing a copy of the data of a user to the gateway for local use. Rule: business state is held by the business service itself; when the gateway needs the data of a user, **the gateway** (because only it knows who is online) tells the business service "I am interested in this user", and the business service pushes data only for online users (stored in the memory of the instance that holds the connection). Three practices are forbidden: the gateway reading a business database directly, the gateway peeking at downlink messages to guess whether data changed, and a business service pushing all data to everyone regardless of who is online. This is an extension of P4 - P4 says "do not read the database of others", P8 says "then how do you get the data you need". The mechanism is described in 6.3.

**Principle ↔ technical debt ↔ target module mapping** (which principle a change corresponds to, which debt it cures, which module it lands in):

| Principle | Corresponding technical debt (section 4 says which are still open) | How the target architecture satisfies it (where it goes) |
|---|---|---|
| **P1** The gateway does not touch business content | Debt 1: peeking at action/category; debt 2: reading the DB directly | The connection gateway routes by type only; the data needed for aggregate subscriptions comes through the P8 projection |
| **P2** Connection layer separated from business / storage | Debt 5: crash residue keys | The connection state of module ① can be rebuilt; registry keys expire automatically (expiry time + renewal) and can be rebuilt when lost |
| **P3** Distribution mechanism chosen on three aspects | (not a current debt) Pub/Sub without replay / ceiling = future issue | Uplink → RPC; downlink unified on Redis Streams (Nostr broadcast stream + sharded business streams, D7), with the delivery guarantee written down |
| **P4** Each does its own job, no reading the database of others | Debt 2: reading another DB; debt 6: duplicate matching | The relay becomes connectionless; fan-out matches centrally; permissions go through an interface |
| **P5** Key constraints enforced by structure | Debt 8: the single-writer failure | Module ①: single writer + bounded channel + backpressure tiers (enforced at the code level) |
| **P6** Observable / gradual rollout / rollback | Debt 7: undocumented deployment model | Instrumentation in phase 0; every phase can be rolled out gradually and rolled back |
| **P7** Graceful degradation | Debt 4: clients kicked on disconnect | Flow ⑥: clients are not kicked + retry forever + resend after a disconnect |
| **P8** On-demand projection | The root cause of debt 1 / debt 2 (coupling through the aggregate subscription) | Fan-out / subscription index module: the gateway initiates, the business service pushes the data (flow ③ aggregate subscription), stored in the memory of the instance holding the connection |

> Note: debts 1/2 look like violations of P1/P4 on the surface, but **the root cause is P8** (the aggregate subscription needs business data but obtains it the wrong way); P3 has no corresponding current debt (Pub/Sub is a future problem, not a current pain point). This table links "principle → debt → module" so that the basis of every change can be looked up.
>
> **Numbering convention**: two sets of circled numbers are used throughout - **modules ①②③** (connection core / uplink ingress / downlink delivery, see 6.2) and **data flows ①-⑥** (see section 7). In this table "module ①", "flow ⑥" etc. carry a prefix to disambiguate; please keep them apart when referring to them.

---

## 6. Target architecture

**Core conclusion: SB and ws-gateway merge into one "connection gateway"**. Reason - SB itself has no business logic, it is only one link in the message delivery chain (take a message from the queue → find the connection → send it out); ws-gateway exists separately only because historically two ws had to be merged into one. The two have always been two halves of the same layer. After the merge, all real business logic lives in the surrounding business services, and the relay is left with protocol processing that does not manage connections.

> Three layers: **edge authentication → connection gateway (the only holder of connections and subscriptions, contains the uplink ingress + downlink delivery) → relay (protocol processing without connections) + surrounding business services**.
> Uplink and downlink take separate paths: **uplink (which has to wait for an OK/EOSE acknowledgement) uses request-response RPC; downlink (pushed actively by the server side) uses queues / event streams**.

### 6.1 Layers and main data flows

Diagram: [`docs/realtime-architecture.html`](docs/realtime-architecture.html) (open it in a browser).

> Six layers: client → access → connection → message pipeline → processing → data. **Only the connection layer holds connections and subscriptions**; the Relay does not manage connections and only does Nostr protocol processing; business logic lives in the business services. The message pipeline **uses Redis Streams throughout** (a Nostr broadcast stream + sharded business streams, see D7), and PostgreSQL forms the data layer on its own. Solid line = data flow / call (labelled with the protocol used), dashed line = asynchronous fan-out / event stream. Internally the connection gateway is split into four modules (①②③ + fan-out), see 6.2; the complete uplink / downlink sequences are in section 7.

### 6.2 The four modules of the connection gateway

**Design constraints**: ① is the only module that holds connections and state; ② and ③ touch connections **only through the interface of ①** and do not talk to each other directly. Changing any one module does not affect the others. **None of the real business logic is in these four blocks - all of it is in the surrounding business services.**

| Module | Responsibility | State | Pattern | External interface / key points | Origin in the current system |
|---|---|---|---|---|---|
| **① Connection management core** | The only holder of all client connections (`connID→*WebSocket`); maintains the connection identity table `connID→(pubkey,deviceID,encryption key)` and two lookup tables (connections by user `pubkey→[conn]`, subscription table `(connID,subID)→filters`); guarantees the four mandatory constraints below | **Stateful (the only one)** | - | `GetConnections(pubkey)` / `GetConnection(pubkey,deviceID)` / `Send(connID,bytes)` / `RegisterSub(...)`. Four constraints enforced at the code level: **single writer** (only one goroutine may write to each connection; writing to conn directly from elsewhere is forbidden at the code level - this is the remedy for the write-path failure mode), **backpressure tiers** (when writes cannot keep up, drop by priority: things like calls are never dropped / EVENTs get a small buffer / everything else is dropped first), **link encryption** (encrypt on send, decrypt on receive; ② and ③ do not need to care), **reconnect / connection lifecycle** | The connection management of ws-gateway + the Broadcaster of SB, merged |
| **② Uplink ingress** | Receives client messages (already decrypted) and forwards them by the message type field; `EVENT/EVENTS` → calls the relay by RPC to get the OK and writes it back through ①; `REQ` → split into "query history (RPC to the relay)" + "register the real-time subscription (`RegisterSub`)"; `CLOSE` → unregister | Mostly stateless (only in-flight RPCs waiting for an acknowledgement, matched by correlation-id) | **Request-response** (an acknowledgement is required) | Uses **the type field in the message** to determine the type, replacing the fragile practice of "guessing the type from the first bytes of the message" (today: an allow-list of six Nostr prefixes). **Answering / rejecting / hanging up a call does not go through here** (it goes over HTTP to the call service) | The prefix allow-list routing of ws-gateway (upgraded to routing by type field + RPC) |
| **③ Downlink delivery** | Takes a message from the downlink queue → the message **already states who it is for (`target`)** → calls ① to find the connection → sends it out. Nostr downlink (the `(connID,subID)` pairs computed by the fan-out) is also sent from here | Mostly stateless (the state is in ① and in the queue) | **Push** (no acknowledgement, may be dropped when writes cannot keep up) | **Generic, regardless of the business**: it only knows "this goes to target", not the business type. Calls / wallet / group management / Nostr **share this single ③**; there is not one consumer per business. **"Who it is for" is computed by the business service, the gateway does not get involved** | **The consume-and-deliver chain of SB's former SQS mode (since removed)**, moved in and made generic |
| **Fan-out / subscription index** | Holds the subscription table `(connID,subID)→filters` (synchronized from ①); consumes the new relay events from Redis Streams; **one inverted-index match** computes which `(connID,subID)` pairs an event must go to (no matching once per connection); hands them to ③ for sending. Aggregate subscriptions are expanded here (with the channel set pushed by the P8 projection, see 6.3) | Stateful (subscription table + channel data of online users, in memory) | Matching + fan-out | **Can live inside the gateway or be deployed separately** (D3: inside the gateway first, split out when the matching cost can no longer be carried). **❗Red line**: the key of the index must be `(connID,subID)` and must never be merged by pubkey (the filters of different devices of the same person are independent) - this is the first acceptance criterion | `notifyListeners` of the relay, changed from matching per connection to matching once centrally (removes pain point 6, duplicate matching) |

> **The multi-instance difficulty (the most complex part of ①, to be designed in depth)**: ① is stateful, but the gateway is deployed as multiple instances. When a business service wants to push to user X, how does the message reach "exactly the instance that holds the connection of X"? The key here is **not a choice between "one queue per instance" and "a single shared queue"**, but **how the downlink queue is sharded**.

**Three ways to split the downlink queue** (scalability comparison):

| Way | Throughput | Does the business need to know the instance topology | Operations |
|---|---|---|---|
| **One queue per gateway instance** (Switchboard's former SQS mode, since removed) | Scales linearly with the number of instances | ❗Yes (the business first looks up the instance in a table; queues come and go with instances, scale-in leaves orphan queues) | Poor |
| **A single shared queue** | Throughput is solvable (SQS high-throughput FIFO, as used by Switchboard's former SQS mode, reaches ~70K msg/s on a single queue - not the bottleneck) | No | ❗The real problem is **routing affinity**: the instance that consumes a message usually does not hold the target connection, so almost every message needs one hop of cross-instance forwarding |
| **Sharding by key (recommended, ✅ decided)** | Scales with the number of shards, no single point | Only needs to know the fixed sharding rule | Good |

**Recommended model: hash sharding decoupled from instance scaling**

```mermaid
flowchart TB
    subgraph L["Logical layer: N fixed shards (e.g. N=64)"]
        direction LR
        SVC["Business service<br/>puts only by hash(pubkey)%N<br/>into the matching shard queue"] --> SH["Shards 0 · 1 · 2 … N-1<br/>(fixed rule, never changes)"]
    end
    subgraph P["Physical layer: M gateway instances (scale with load)"]
        direction LR
        SH -->|"instances claim shards<br/>(consumer group rebalancing)"| INST["Instance 1 claims shards 0-15<br/>Instance 2 claims shards 16-31 …"]
    end
    INST --> CLI["The instance that consumed the shard message<br/>→ finds the target connection → delivers"]
    classDef want stroke:#2a2,stroke-width:2px;
    class SH,INST want
```

- **Decoupling is the core**: **the number of shards N is fixed** (logical partitioning), **the number of instances M varies** (physical replicas), and the two are not tied together. The business only knows the **never-changing rule** "put by `hash(pubkey)%N`" and neither knows nor cares how many instances there are. Scaling instances only triggers "re-claiming of shards" (consumer group rebalancing) and is completely invisible to the business.
- **Compared with Switchboard's former SQS mode (since removed)**: there "queue = instance", so whenever instances scale the route table of the business has to change with them (the topology leaks to the business); after decoupling, queues (shards) are detached from instances, the business does not notice however the instances change, and scale-in leaves no orphan queues.
- **How a message reaches the instance holding the connection** - two approaches:
  - **Loose coupling**: connections land anywhere (load balancer round robin); when an instance consumes a shard message whose target is not on this machine → it looks up the shared registry and forwards to the holding instance (one more hop, but no load balancer stickiness is required).
  - **Tight coupling (optimal)**: "which instance a connection lands on" also uses the same `hash(pubkey)` (load balancer stickiness by pubkey), so the instance consuming a shard naturally holds the connections of the users of that shard → **zero forwarding**. Cost: the load balancer has to support stickiness by pubkey, and multiple devices of the same pubkey have to land on the same instance.
- **Transport choice (✅ decided, see D7)**: the safety mechanism for taking over a shard is a native capability of consumer groups (the PEL pending list + `XACK` + `XAUTOCLAIM` to transfer the in-flight messages of a dead instance); the **assignment** of shards itself uses registry leases (TTL + heartbeat renewal, reusing the existing SB mechanism) - only this thin assignment policy has to be built, and the hardest part, "not losing in-flight messages during takeover", is native. SQS does not even have consumer groups, so assignment and safe takeover would both have to be built from scratch - the core capability of the sharding approach is exactly the piece SQS lacks. **The sharded business push streams also use Redis Streams**: N static streams (`hash(pubkey)%N`), with the gateway instances forming one consumer group that claims the shards; for stream creation and the discipline "N is fixed, no creation or deletion at runtime" see **D7 hard constraint ③** (not repeated here). The runtime `CreateQueue` / `DeleteQueue` / orphan-queue reaper machinery of Switchboard's former SQS mode went away with it: the SQS mode and its queue machinery were removed from Switchboard. The lease claiming layer is implemented: the go-common `shardlease` package (delivered by E4), used by ws-gateway's push pipeline (`internal/gateway/delivery/push.go`).
- **Shared registry**: it is the same thing as "automatic expiry of registry keys (expiry time + renewal)" of phase 2; the two are implemented as one.

**Comparison of the two kinds of stream (the same Redis, the same primitive, two opposite usages)** - the core dividing line is **whether a message states "who it is for" when it comes in**, which determines whether the read mode is "everyone reads everything" or "exclusive per shard":

| | Broadcast stream (Nostr downlink) | Sharded streams ×N (business push downlink) |
|---|---|---|
| **Carries** | Bare Nostr events published by the relay | Targeted delivery instructions from business services |
| **Does the message have a target** | ❌ No - who should receive it is only known after the fan-out layer has matched `(connID,subID)` through the inverted index | ✅ Yes - the business has already computed `target=pubkey` (optionally deviceID) |
| **Number of streams** | 1 | N static shards (`hash(pubkey)%N`, N fixed) |
| **Read mode** | **Broadcast**: every gateway instance independently reads **everything** (each keeps its own offset, no shared group - a shared group has load-balancing semantics, which is exactly what cannot be used here) | **Partitioned**: all instances share one consumer group + registry leases, **each shard is read by only one instance at any moment** |
| **Why read this way** | Every instance holds different subscriptions and any event may match a subscription on any instance → everyone has to see everything | Routing affinity: a message only needs to reach **the instance holding the target connection**; extra reads are waste, unordered reads break the order |
| **Delivery acknowledgement** | No PEL/XACK - dropping on no match is the normal path | `XACK` + the PEL pending list = at-least-once; when an instance dies, the new owner takes over the in-flight messages with `XAUTOCLAIM` |
| **Ordering** | Event publication order, all instances see the same order | Ordered per pubkey (the same pubkey always lands on the same shard) |
| **Recovery after disconnect / restart** | Resume reading from the offset it recorded itself and resend (scenario ⑥) | Resume reading from the group position; when taking over a shard, first drain the backlog obtained by XAUTOCLAIM, then read new messages |
| **Effect of scaling instances** | None (each reads on its own, unaware of the others) | Triggers re-assignment of shard leases (completely invisible to the business side) |
| **In common** | Both must set an upper bound with `XADD MAXLEN ~` (= replay window); the delivery guarantee of both is "replayable, near at-least-once" (D7) | Same as left |

**Shard claiming: what Redis provides natively and what we build ourselves** (Streams has no broker-side coordinator like Kafka - Redis does not know which consumers are alive, does not assign shards and does not trigger rebalancing; the discipline "shard k is read only by instance B" has to be maintained by us):

| | Content | Source |
|---|---|---|
| **Native in Redis** | Group consumption position, the PEL pending list (survives the death of the consumer), `XACK`, atomic transfer of in-flight messages with `XAUTOCLAIM`, observation with `XINFO` | Nothing to write - the hardest part, "not losing in-flight messages during takeover", is here |
| **Self-built 1: member liveness** | Which gateway instances are alive - registry key TTL + heartbeat renewal | Implemented in go-common `shardlease` (a sorted set of live instances, `gwpush:alive` for the push streams) |
| **Self-built 2: shard assignment** | One lease per shard: `SET shard:{k}:owner <instanceID> NX PX <ttl>`, renewed by the holder; an expired / ownerless shard is claimed by whoever finds it first. **Evening out leases on scale-out**: with "grab ownerless shards" alone a new instance would never get any (all shards have an owner) - on every renewal each instance computes the fair share `N / number of live instances` and voluntarily gives up the shards beyond it (graceful release: after the in-flight messages are drained and `XACK`ed it stops renewing and lets the lease expire naturally); the new instance claims them when it finds them ownerless. Crash takeover / graceful shutdown / evening out on scale-out together make up the complete rebalancing, and all of them are **incremental** (only the affected shards move, the others do not pause) | Implemented in `shardlease` (lease keys `gwpush:owner:{k}`; fair share = N / live instances, rounded up) |
| **Self-built 3: rebalance trigger** | Each instance polls for expired / ownerless leases at an interval on the order of the lease TTL and claims what it finds | Implemented in `shardlease` |
| **Self-built 4: takeover sequence** | After claiming a shard: first `XAUTOCLAIM` (with min-idle-time) absorbs the PEL backlog of the dead instance → drain and ACK it → then read new messages with `>` | Implemented in `shardlease.ConsumeShard` |

- **Total size**: the self-built parts add up to a few hundred lines and live in the go-common shared transport library (D1/E4, the vehicle of P5 "enforced by the code structure") - a thin lease layer, not a hard distributed systems problem.
- **Two things that are accepted rather than solved**: ① **A short period with two owners is possible** (the lease of the old owner has expired but it is still reading, and the new owner has already claimed) - the lease TTL + min-idle-time shrink the window but do not close it, and the consequence is duplicate delivery; "near at-least-once" already requires clients to de-duplicate idempotently by message id, so this is tolerated. ② **Why assignment cannot simply be skipped** (letting the group balance load freely + one forwarding hop) - free balancing would break **per-pubkey ordering** (two messages of the same user could be in flight on two instances at the same time), and this order is exactly what SQS FIFO `MessageGroupId=pubkey` guaranteed in Switchboard's former SQS mode (since removed) and what multi-device sync depends on. So "a single reader per shard" is not only a routing optimization, it is how ordering survives the migration; the lease layer cannot be left out.

> **To be designed in depth**: the value of the shard count N (rather too large than too small; N is hard to change once fixed), the mapping between shards and instances (loose / tight coupling - a load balancer cannot natively do hash stickiness by pubkey, so start with loose coupling + one forwarding hop), **❗confirming the impact of duplicate consumption** ("replayable, near at-least-once" (D7) means a business message may be delivered more than once - replay on instance takeover and the short two-owner period both produce duplicates; it must be confirmed **business by business** that duplicate delivery has no adverse effect or that clients are idempotent by message id; the sharded streams must not go live before this is confirmed) - these must be settled before E6 (SB merged into ③) lands. The transport choice is decided (D7) and no longer an open item; the scope of the self-built shard claiming is in the table above.

### 6.3 On-demand projection: how business state gets into the gateway (P8)

> **Implementation decision**: E2 keeps the three principles "initiated by the gateway, only for online users, the business service is the authority", but **no member projection is stored in the gateway**. The member copy and the subscription computation both stay in channel-service; for every (connection, subID) the gateway calls an NDJSON watch API (`POST /internal/v1/channel-subscriptions/watch`) and receives complete overwrite records generated by the server: in `ws` / `shadow` mode it passes the REQ/CLOSE frames in them unchanged to the client's relay WebSocket, in `local` mode it registers the channel list of each record in its own subscription index after relay admission. Cancelling the HTTP request cancels the interest, and reconnecting fetches everything again. The "targeted delta push" and the "in-memory projection in the gateway" in the diagram below are not required by this implementation.
>
> **Status**: this is the `watch` mode of ws-gateway (`GW_CHANNEL_AGG_MODE=watch`). The **default is still `legacy`**, which reads the channel database and re-reads it on `channel-chat` frames (debts 1 and 2).

The dirtiest debt (pain points 1/2, still present in `legacy` mode) is the aggregate subscription - to know "which channels a user is in / whether the channels changed", the gateway **reads the database of channel-service directly** and also **peeks at downlink messages to guess whether data changed**. The right way is not "the business actively pushes data to the gateway" (the business does not know who is online and would push useless data for a huge number of offline users), but **initiated by the gateway, pulled on demand**:

```mermaid
sequenceDiagram
    participant U as User (online)
    participant G as Connection gateway (knows who is online)
    participant CH as channel-service (channel membership authority)

    U->>G: comes online (connection established)
    G->>CH: register interest in pubkey X + pull the initial channel set once
    CH-->>G: current channel set of X (kept in the memory of this instance, follows the connection)
    Note over G: the aggregate subscription is expanded in the subscription index layer
    Note over CH: X joins / quits a channel (change while online)
    CH->>G: targeted delta push (pushed only because X is of interest)
    G->>G: update the in-memory projection of X → re-expand the aggregate subscription
    U->>G: goes offline
    G->>CH: cancel the interest in X → clear the projection
```

**Key points**:
- **Initiated by the gateway**, not by the business - because only the gateway knows who is online. The business pushes data only for **the (online) users the gateway says it is interested in**; nothing at all is pushed for offline users.
- **The data lives in the memory of the instance holding the connection**: whichever instance a user is connected to keeps that user's channel data in its memory; it is cleared when the user goes offline. **Redis is not used to store the full data** (at most Redis reuses the "user → instance" table of ① to find across instances who is of interest).
- **Matching reads memory, not the DB / Redis**: X is connected to this instance and its data is in the memory of this instance, so expanding the aggregate subscription is a local operation.
- **The data is a local copy, the authority is channel-service; fallback on inconsistency**: whenever a mismatch is suspected, the gateway pulls a full copy from channel-service and realigns (delta pushes must guarantee at-least-once).
- **General practice**: every scenario where "business data affects the connection gateway" is handled this way (members, permissions, blacklists, ...). But **only data that is read often and changes rarely is worth pulling into a local copy** (such as channel members); for rarely used data (such as the permission check before sending a message) it is cheaper to call the interface every time, without a local copy.

### 6.4 Key differences from the current state (checklist)

> For the complete data flows (uplink / downlink / fan-out / projection / reconnect) see **the sequence diagrams of section 7**. Only "what changed" is listed here.

1. **SB + ws-gateway merge into the connection gateway**: internally split into ① connection core / ② uplink ingress / ③ downlink delivery (see 6.2, D5).
2. **③ downlink delivery becomes generic**: it takes "messages that already state who they are for" from the queue and sends them; calls / wallet / group management / Nostr share this single ③; "who it is for" is computed by the business service and the gateway does not get involved.
3. **The business does not care how the gateway is split into instances**: the business only says "send to pubkey X"; where X is connected is resolved inside the gateway (see 6.2, decoupling shards from instances).
4. **The relay no longer manages connections**: "distributing messages to the individual connections" (`notifyListeners` + `ws.WriteJSON`) is handed over to the connection gateway; the relay keeps only persistence + history queries + publishing events. **Not managing connections ≠ stateless** (it is still the authoritative source of the data), **and it contains no business logic** (protocol processing only).
5. **Downlink has two sources but both go through Redis Streams** (D7): business push messages already state who they are for → put on a **sharded stream** by `hash(pubkey)%N` (the consumer group claims shards, which naturally solves "the message reaches the instance holding the connection"); relay events do not state who they are for and need the inverted-index match of the fan-out → put on the **broadcast stream**. Uplink uses **RPC** (an acknowledgement is required). The target state **no longer uses SQS** (in this system only Switchboard's former SQS mode used it; that mode was retired with E6 and has since been removed).
6. **The red line of the Nostr subscription index**: precise to `(connection,subID)`; different devices of the same person are independent entries and must never be merged by pubkey.
7. **Channel permissions / aggregate subscriptions move out of the gateway**: permissions go through the interface of channel-service; member data goes through the **on-demand projection** (P8, i.e. the business pushes a copy of the data to the gateway for local use). This replaces the "peeking at downlink messages + reading the DB directly" of `legacy` mode.
8. **Adding a field that states the message type (instead of guessing from the first bytes) is a separate task**: it does not block the server-side refactoring and clients need no change; routing keeps the current practice for now (the allow-list of six Nostr prefixes); changing the field requires a client release and long-term compatibility between old and new versions, so it is scheduled separately.

### 6.5 Status of the target in this repository

Which parts of sections 6-7 exist in ws-gateway today (checked against the code of this repository). Everything not listed as present is **target only**.

| Target part | Present in ws-gateway | Not implemented / differs |
|---|---|---|
| ① Connection core | `internal/gateway/conn`: the only holder of client connections; single writer + bounded queue (256) + three drop classes + write deadline (Mosavi-Go-Common `transport`); link encryption; sessions indexed by pubkey | The interface names differ from 6.2 (`Send`, `SessionsOf`, ...) |
| ② Uplink ingress | `internal/gateway/ingress`, `local` mode: `EVENT` / `EVENTS` / `COUNT` and `REQ` admission + history go to the relay's internal HTTP API (HTTP+JSON, D8); `REQ` is split into history + registration in the subscription index; `CLOSE` only touches the index | Routing uses the prefix allow-list, not a message type field. In `ws` (the default) and `shadow` mode frames still pass through a relay WebSocket per client. The send-permission check, the legacy aggregate `REQ` and relay / Switchboard writes still run synchronously on the connection's read loop |
| ③ Downlink delivery | `internal/gateway/delivery`: business pushes from the 64 push shard streams (`pushstream` + `shardlease`, one consumer group, one forwarding hop over Pub/Sub, registry `gwpush:route:{pubkey}`), only with `GW_PUSH_REDIS_URL` | **Switchboard is not merged** (E6 is only done on the push side): every client connection still has its own Switchboard WebSocket for online / offline events and non-Nostr frames |
| Fan-out / subscription index | `internal/gateway/subindex`: keyed by (connID, subID), never by pubkey; each gateway instance reads the relay's broadcast stream and matches every event once against its index | Only in `local` mode (`shadow` builds it without delivering). It stays inside the gateway (D3) |
| Relay without connections (E8) | In `local` mode the gateway opens no relay WebSocket | The relay still accepts WebSocket clients and matches filters for them (direct clients, and gateway clients in `ws` / `shadow` mode) |
| P8 on-demand projection (6.3) | `watch` mode: channel-service watch stream, no member data in the gateway | **The default is `legacy`** (direct channel DB reads + refresh on `channel-chat` frames) |
| Channel permissions through an interface | Send-permission check against channel-service (`GW_CHANNEL_SERVICE_BASE_URL`) | Covers single `["EVENT"` frames of kind 4001 only; `["EVENTS"` batches are not checked; a check that cannot be answered refuses the event unless `GW_SEND_PERM_ON_ERROR=allow` |
| Clients are not kicked (E3) | Relay and Switchboard upstreams are re-dialled without limit; clients stay connected | A failed first relay dial at connect time (`ws` / `shadow`) still rejects that new client. A failed first Switchboard dial leaves that connection without Switchboard until the client reconnects |
| Resend after a disconnect (E7, flow ⑥) | `local` mode: after a Redis read error the stream reader resumes from its in-memory position, and tells all its clients to subscribe again when that position was trimmed. Push shards: pending entries of a dead owner are taken over with `XAUTOCLAIM` | **No replay for a client that reconnects** (new session; it re-sends `REQ` and fetches history itself). A restarted gateway starts at the tail of the broadcast stream. Push entries older than five minutes are dropped; nothing is kept for offline users |
| Rolling restart | Health checks and new connections get `503`; existing clients are closed with code 1001, spread over `GW_DRAIN_TIMEOUT` | Clients are closed (staggered), not handed over; they rebuild their subscriptions themselves |
| Observability (E0) | A `[metrics]` log line every 30 s (see the README) | No metrics endpoint |

---

## 7. Data flows of the target architecture (overview)

The data flows are split into **6 scenarios**, each with one sequence diagram (participants grouped by architecture layer) - **the detailed diagrams are in [`docs/data-flows.md`](docs/data-flows.md)**. Only an overview table is given here.

**Overview of the 6 scenarios**:
| # | Data type | Key mechanism | Transport |
|---|---|---|---|
| ① | Uplink EVENT/EVENTS | Request-response; the OK goes back precisely to the originating connection (no mix-up between devices); the relay publishes the bare event after persisting it | **RPC** |
| ② | Plain REQ / CLOSE | REQ is split into a history query (RPC) + real-time registration; CLOSE unregisters from the subscription index (the relay is not touched); a disconnect = an implicit CLOSE of everything. Index key = `(connection,subID)`, independent per device (❗red line) | RPC + index |
| ③ | Aggregate subscription (with the P8 projection) | On connect, pull the initial channel set (projection) → expand into a #p subscription → when channels change while online, the projection is updated and expanded again. The projection is driven by the gateway, lives in memory with the connection and can be corrected by pulling the full set | Targeted push + index |
| ④ | Nostr downlink | Bare events enter the **broadcast stream** (**no target**) → the fan-out computes `(connID,subID)` by inverted-index matching → delivery | **Redis Streams (broadcast)** |
| ⑤ | Business push downlink (including calls) | The business computes the target → puts on a **sharded stream** by `hash(pubkey)%N` → generic ③ delivers; call uplink goes over HTTP, incoming calls use VoIP/FCM | **Redis Streams (sharded)** |
| ⑥ | Reconnect (clients are not kicked on disconnect) | When the upstream breaks, **client connections are not dropped** (replaces the former "drop after 6 failures" and removes the reconnect storm; already the case, see 6.5); after recovery, both Nostr and push resend what was missed from the Streams consumption position (target; see 6.5 for what exists) | Redis Streams |

> **Two correctness red lines that run through all diagrams**: (a) uplink acknowledgements and Nostr downlink are both **precise to `(connection,subID)`**, with no mix-up between multiple devices of the same pubkey; (b) business push is **targeted by pubkey/deviceID** (sent to a person, all devices by default) - the two addressing granularities differ, and this is the fundamental reason the two links are kept apart.

---

## 8. Key design trade-offs

| Design question | Conclusion | Reason |
|---|---|---|
| **Should SB and ws-gateway be merged** | **Merged into one "connection gateway"** (ws-gateway absorbs SB); internally split into ① connection core / ② uplink ingress / ③ downlink delivery | SB has no business logic and is only one link of the message delivery chain; ws-gateway exists separately only for historical reasons (merging two ws). The two are two halves of the same layer. The high-risk connection management / uplink stay where they are, and the downlink chain of SB is merged in as ③ |
| **Who owns connections and subscriptions** | **The connection gateway exclusively**: it stores the connection identity (pubkey,deviceID,connID) + the subscription index; the relay no longer manages connections | "Whoever holds the connection manages the table"; removes the detour of Switchboard's former SQS mode (since removed), where "the one managing the table (SB) was not the one holding the connection (gateway)" |
| **What downlink delivery ③ looks like** | **Generic, regardless of the business**: it takes "messages whose recipient is already computed" from the queue and sends them; calls / wallet / group management / Nostr share one ③ | ③ only uses the interface of ① ("send to pubkey X"); business decisions such as "who it is for" stay in the surrounding business services and do not enter the gateway (P1). Avoids one extra consumer per business |
| **Does the business need to care about gateway instances** | **No**: the business only says "send to pubkey X" and does not care which instance X is connected to; the gateway resolves it internally (shared registry + forwarding between instances) | In Switchboard's former SQS mode (since removed) "the sender first looked up the route table to compute which instance the user is on", which exposed the internal structure of the gateway to the business; it belongs inside the gateway |
| **Where is the boundary of a relay that does not manage connections** | Cut along uplink / downlink: **keeps** uplink EVENT persistence + OK, REQ history queries, publishing after write; **moves out** downlink filter matching + sending to connections | The relay is not hollowed out, it only drops the burden of "sending to connections"; everything that remains is what it should do anyway and naturally needs no connections |
| **The OK acknowledgement of uplink EVENT/EVENTS** | **Request-response RPC**, with the OK returned as the return value to the originating connection; **a one-way SQS cannot be used** | Uplink is request-response with a definite originator; a one-way queue has no return value, and routing the OK back around is both complex and error-prone |
| **Call link** | Uplink actions use **HTTP REST** (/calls /accept /end); the call WS keeps only downlink signaling; media is hosted by **a third-party video platform**, state is stored in **Postgres**, incoming calls use **VoIP/FCM push** | Only the thin layer of "online signaling downlink during a call" belongs to the real-time part → it reuses the generic ③; the call refactoring and the real-time refactoring are **largely independent and can run in parallel** |
| **Which transport for which kind of message** | Uplink EVENT/REQ → **RPC**; Nostr downlink → **Redis Streams (broadcast stream)**; business push → **Redis Streams (sharded streams)** | Chosen separately by "is an acknowledgement needed × delivery guarantee" (P3): uplink needs an acknowledgement, hence RPC; both kinds of downlink are unified on Streams (D7) |
| **Nostr downlink / business push unified on Streams (✅ decided, SQS dropped)** | **Both use Redis Streams**: Nostr uses the broadcast stream (no target, fan-out matching), business push uses sharded streams (with target, `hash(pubkey)%N`). The former open question "two transports or one" is closed (D7) | The decisive reason = **shard claiming / rebalancing**: the sharding model of 6.2 requires "instances scale → shards are re-claimed", which is a native capability of Streams consumer groups (`XAUTOCLAIM`); SQS has no consumer groups and would need a self-built lease / heartbeat / rebalancing protocol - hand-writing the hardest part (distributed claiming) to save the easiest part (a managed queue) is not worth it. Throughput is not the reason (SQS high-throughput FIFO is sufficient); routing affinity and rebalancing are. The price = carrying reliability ourselves: the delivery guarantee drops to "**replayable, near at-least-once**" (asynchronous primary-replica replication, the tail may be lost on failover; every stream must set a MAXLEN bound = replay window), stated explicitly as P3 requires, and acceptable |
| **Nostr distribution mechanism** | Extract a separate fan-out + subscription index (match once, send to many); Pub/Sub → Streams is **carried out by E7** (a fixed prerequisite of E8, see the revised D3) | Central matching that removes duplicate matching (pain point 6) is the main gain; the switch to Streams no longer waits for a threshold (D3, revised); only the step "split out an independent fan-out service" still depends on a threshold |
| **Isolation of subscriptions across devices** | Subscription index key = **(connID, subID)**, never merged by pubkey; sent to the exact (connection, subscription) pair | The filters of different devices of the same person are independent; merging by pubkey would mix them up (corresponds to the {ws,id} granularity of `notifyListeners` today) |
| **Who owns channel permissions / aggregate subscriptions** | Moved out of ws-gateway: permissions → the interface of channel-service; aggregate expansion → the subscription index layer, with member data through the **on-demand projection** (the gateway registers interest + channel-service pushes the data, P8) | The most serious violation of P1/P4 today (pain points 1/2/3) |
| **Backpressure / single writer / reconnect** | Enforced by the code structure: a single writer goroutine per connection + bounded channel + dropping by priority + degrade by retrying forever | P5; hard-won lessons cannot rely on people remembering |
| **The price of ws-gateway becoming stateful** | Before relying on it, it must be achieved that: old connections fade out naturally during a rolling restart without being dropped + the subscription state can be rebuilt when clients reconnect | ws-gateway changes from "stateless forwarding" into "the most critical layer for high availability" (pain point 4 is amplified) |

---

## 9. Evolution and task breakdown

> This section is the plan **from architecture to execution**: first the phase overview (the main line at a glance), then the list of epics. Infrastructure as code is handled separately and is not listed here.

The phases below are a **coarse overview**; for each phase the corresponding large tasks of 9.1 (E numbers) are marked:

```mermaid
flowchart LR
    S0["Phase 0 · Foundation<br/>add monitoring instrumentation<br/>[E0]"]
    S1["Phase 1 · Gateway hands off business<br/>permissions via interface · stop direct DB reads<br/>(no client change) [E1·E2]"]
    S2["Phase 2 · Stability<br/>do not kick clients on disconnect · extract shared library<br/>[E3·E4]"]
    S3["Phase 3 · Merge into the connection gateway<br/>①②③ layering · SB merged in<br/>[E5·E6]"]
    S4["Phase 4 · Relay downgrade<br/>switch to Streams · subscription index<br/>(mandatory end point) [E7·E8]"]
    SIDE["Scheduled separately · message type field<br/>depends on a client release, does not block the main line"]
    S0 --> S1 --> S2 --> S3 --> S4
    SIDE -.does not block the main line.-> S1
```

> Note: **phase = coarse milestone**, the E numbers of 9.1 are the **concrete tasks**; the actual **execution order** (see the end of 9.1) does not strictly follow the phases - for example E3 (do not kick clients on disconnect) belongs to phase 2 but depends only on E0 and can be done early together with E1.

### 9.1 List of large tasks (ordered by dependencies ready × risk × benefit)

> **This table records only task definitions, risks and dependencies (stable facts). Progress is not tracked here; what exists in this repository is listed in 6.5.**

| No. | Task | Main repository | Risk | Benefit | Must be done first |
|---|---|---|---|---|---|
| **E0** | Add monitoring instrumentation | ws-gateway·SB·relay | Low | Basis for judging later ramp-ups | None (dependencies ready, can start immediately) |
| **E1** | Freeze the permission interface + add tests | gw + channel-svc | Low | Prevents the interfaces of the two sides from drifting apart | E0 |
| **E2** | Stop direct DB reads → call the interface + on-demand projection | gw + channel-svc | **High** | Removes the core debt of pain points 1/2 | E1 |
| **E3** | Do not kick clients on disconnect (retry forever + no drops on rolling restart) | ws-gateway | Medium | Removes the reconnect storm | E0 |
| **E4** | Shared transport library (single writer / backpressure / encryption + shard lease claiming layer) | go-common + gw | Medium | The vehicle of the P5 enforced constraints | Together with E3 |
| **E5** | Internal layering ①②③ of the connection gateway | ws-gateway | Medium | Foundation for merging SB | E4 |
| **E6** | Merge the SB downlink chain into ③ (the business does not care about instances) | gw + SB | **High** | Completes the merge into the connection gateway | E5 |
| **E7** | Switch to Streams + resend after a disconnect | relay + gw | Medium-high | No events lost on reconnect | E3·**fixed prerequisite of E8** |
| **E8** | Relay downgrade (subscription index + REQ split) | relay + gw | **High** | Removes duplicate matching | E5/E6/E7·**target end point (mandatory)** |

**Execution order**: `E0 → E1 → E3 → E5 → E4 → (E2 ∥ E6) → E7 → E8`.
E0 goes first (the basis for judgement must exist first); E1 is low risk and done early for its benefit; E3 is independent, removes the reconnect storm and only needs monitoring in place; E5 is moved ahead of E4 (E5←E4 is a soft dependency; moving it earlier unlocks the hard dependency of E6 sooner); E2 is the dirtiest debt and high risk, done in parallel with E6; E7 follows immediately (in parallel with the old / new comparison observation period of E2); E8 is the mandatory end point, done as two parallel tracks (relay downgrade + REQ split / subscription index + central fan-out).

> **Two disciplines + one decision**:
> - **Stay consistent**: E1 has already switched to "getting data by calling the interface" while E2 still reads the DB directly - the two are halves of the same thing (do not read the database of others); E2 should call the interface just like E1.
> - **Precedent for inter-service calls**: E2~E6 all follow the E1 pattern of HTTP+JSON + contracts shared in go-common and introduce no new RPC framework; the RPC choice for the relay↔gateway uplink **is decided (see D8)**: keep the HTTP+JSON contract, no gRPC.
> - **Decided**: E8 is set as the mandatory target end point; the framing "do E7 when the threshold is reached, E8 optional" is void (the threshold conditions of D2/D3 are retired with it). The former contradiction "the E3 resend depends on E7" is resolved as follows: E3 only does "do not kick clients", resending belongs to E7, and E7 follows this round immediately (no waiting period any more).

### 9.2 Outline of the remaining tasks (E6/E7/E8)

- **E6** = the downlink chain of SB moves into ③ + the transport changes from "one SQS queue per instance" to **sharded Redis Streams** (for stream creation and claiming rules see D7 hard constraint ③; the claiming layer is implemented as the go-common `shardlease` package: producers switch to `pushstream.Publish` (contract in §10 "E6 business push contract") and gateway ③ attaches `ConsumeShard`; the whole CreateQueue / DeleteQueue / orphan reaper machinery of SB is deleted) + implemented according to "decoupling shards from instances" (the business does not care about instances). Note that E6 and E7 share the Streams infrastructure (the same Redis instance); whichever lands first sets up the common pieces such as MAXLEN / monitoring.
- **E7** = the relay publishes events into the **broadcast stream**; every gateway instance independently reads everything and keeps its own offset, and after a disconnect and reconnect it resends from that position (scenario ⑥). The uplink RPC choice is decided: HTTP+JSON contract (D8).
- **E8** = Relay downgrade: the downlink "filter matching + sending to connections" moves out of the relay as a whole and the subscription index matches once centrally; REQ is split into "query history + register the real-time subscription".

---

## 10. Decision records

| Decision | Conclusion | Notes |
|---|---|---|
| **D1 Repository boundaries** | ✅ Existing repositories are not merged for now | The single writer / backpressure / encryption / reconnect of the connection layer become a shared transport library in `Mosavi-Go-Common` (these constraints are enforced by the code structure); the fan-out / subscription index is first built inside the relay repository and split out once it needs to scale independently. |
| **D2 Extent of the Relay changes** | ✅ Step by step: first up to phase 2, **phase 3 (Relay downgrade) is mandatory** (revised; the former "optional" is void) | Finishing phase 2 first yields most of the benefit (the real pain points at the time: clients kicked on disconnect + crash residue, both addressed since, see section 4); phase 3 = E8 is set as the target end point of the refactoring and scheduled right after E7 (no longer conditional on growth of the number of connections). |
| **D3 Final form of the fan-out** | ✅ Switch to Streams (E7, right after this round); an **independent fan-out service** is split out only when a threshold is reached | Pub/Sub → Streams no longer waits for a threshold (E8 is mandatory and E7 is its prerequisite; revised); the only step that still keeps a threshold is "splitting the fan-out into an independent service" (split when the fan-out P99 latency or the Streams throughput hits the ceiling, not built in advance). |
| **D4 Scope of encryption on internal hops** | ⏳ **Open** | Waiting for confirmation from compliance. Current assumption: internal hops between services are not encrypted at the application layer (relying on the VPC + TLS at the load balancer); application-layer encryption only covers the segment from client to gateway. |
| **D5 Merging SB / ws-gateway** | ✅ **By default ws-gateway absorbs SB** | For the reasons see §6. The reverse (SB absorbs ws-gateway) would also work, only the order of work differs. |
| **D6 Call link** | ✅ HTTP uplink + downlink signaling only + media on a third-party video platform, separate service | Largely independent of this refactoring and can run in parallel; only the small piece "online signaling downlink" belongs to the real-time side. |
| **D7 The message pipeline is unified on Redis Streams (business push drops SQS)** | ✅ Nostr downlink (broadcast stream) + business push (sharded streams, `hash(pubkey)%N`) both use Redis Streams; the target state no longer uses SQS | **Reason**: the core capability of the sharding model of 6.2 is "instances scale → shards are re-claimed"; Streams consumer groups natively provide the hardest part of it, safe takeover (PEL/`XACK`/`XAUTOCLAIM`, no in-flight message is lost during takeover), and the assignment policy is only a thin layer on top of registry leases; SQS has no consumer groups, so assignment and safe takeover would have to be built entirely by hand; after unification only one transport is maintained, which closes the former open question "two transports or one" of §8. **Infrastructure prerequisites**: a Redis-compatible engine with full Streams support including `XAUTOCLAIM`, primary / replica with automatic failover, TLS, and an eviction policy such as `volatile-lru` (stream keys have no TTL and are therefore not evicted) - **an existing shared Redis instance that meets these can be used directly** to start with; splitting off a dedicated instance is decided by a capacity threshold (unrelated to the E7/E8 schedule). **Hard constraints**: ① every stream must set an upper bound with `XADD MAXLEN ~` (= the replay window after a disconnect, and protection against OOM of the shared instance); ② the delivery guarantee is stated explicitly as "replayable, near at-least-once" (asynchronous replication, the tail may be lost on failover, not SQS-grade durability, acceptable under P3); ③ the shard count N and the stream names are fixed and the streams are **created idempotently at application startup** (`XGROUP CREATE … MKSTREAM`, already existing counts as success; implemented in go-common `shardlease.EnsureStreams`) - a stream is a Redis data key, not a cloud resource, so it is **not managed as infrastructure as code** and is not created or deleted at runtime as instances scale. A dimension-by-dimension comparison of the three options (SQS/Streams/Kafka) is in the **D7 appendix table** below. |
| **E6 business push contract** | ✅ Following D7 / §6.2: partitioned reads + loose coupling with one forwarding hop; ③ only knows the target | 64 sharded streams `gwpush:shard:{k}` (FNV-1a mod 64); gateway instances claim them through shardlease leases, and the owner delivers locally or forwards one hop through the gateway registry `gwpush:route:{pubkey}` + per-instance Pub/Sub; ACK = enqueued locally or accepted by any holding instance, messages for offline users are ACKed and dropped, and only when all forwarding fails does the message stay in the PEL for retry. Frames are generated by the producer (including SB's application-layer encryption) and sent down unchanged by the gateway, the same frame to every connection of the target whatever its client version; ③ does not read the category and does not hold service private keys; producers use `pushstream.Online` to skip offline users and no longer query the SB route table. An environment that shares the streams with another one but must not consume them does not claim shards (`GW_PUSH_CLAIM=0`). |
| **Disconnect by login** | ✅ Pub/Sub channel `wsgw:close`; every instance closes the matching connections it holds; the `pushstream` contract is unchanged | When the authentication service invalidates a login it publishes `{pubkey, deviceId, tokenId}`; the gateway passes `Token-Id` through in the handshake and closes the connections whose `Device-Id` and `Token-Id` both match, waiting 2 seconds before closing so that the `auth.logout` sent earlier for the same login (through the sharded streams) can be written out. No owner and no registry lookup are involved: it is a low-frequency control message, broadcasting is enough. Pub/Sub is not persistent; a message published while there is no subscriber is dropped (in that case the connections are closed by the restart anyway). Connections made directly to SB are out of scope. |
| **D8 Uplink RPC carrier (relay↔gateway, E8)** | ✅ **HTTP+JSON contract (following the E1 / watch pattern), no gRPC** | **Subject of the decision**: the two kinds of request the gateway makes to the relay after E8 - ① send an event and get the OK acknowledgement; ② query history (one half of the REQ split; the result set can be large). Both ends are Go and communicate through an internal load balancer. **Reason**: none of the problems gRPC solves on this link (multiplexing at high QPS, cross-language, bidirectional streaming) exists today - high-volume downlink goes through Redis Streams and not through this RPC, and the uplink event rate is low (an HTTP/1.1 keep-alive connection pool is sufficient); its costs, however, would all have to be paid: running gRPC through a load balancer requires HTTPS listeners (internally issued certificates / a private CA, or switching to a layer-4 load balancer / service discovery) in every environment, the protoc/buf toolchain has to enter CI, observability integration has to be built from scratch, and none of the existing Go repositories has a protobuf precedent. HTTP+JSON has two ready-made templates: the E1 sendperm (shared structs in go-common + contract tests on both sides, drift turns CI red) and the NDJSON streaming of watch (verified behind a real load balancer). **Implementation constraints**: ① history queries **reuse the existing `/query` endpoint of the relay** (assumption behind the decision: clients query history mostly through the HTTP query service, ws REQ is mainly used to register subscriptions, the remaining history queries are a small amount of compatibility traffic, and collecting in memory is sufficient; upgrade to NDJSON streaming when result sets hit the limit - watch has shown that this path works); ② the call sites are isolated behind the go-common contract layer (as with sendperm: a typed client package for the relay interface, business code only calls functions), so that a future change of carrier stays inside the contract package and the adapters at both ends. **Conditions for re-evaluation (any one reopens the decision)**: uplink RPC sustained above roughly 2000 QPS; a non-Go consumer appears; true bidirectional streaming is needed. |

### D7 appendix table: SQS FIFO vs Redis Streams vs Kafka

| Dimension | SQS FIFO | Redis Streams | Kafka |
|---|---|---|---|
| **Delivery model** | Point-to-point queue, one consumer per message; broadcast needs SNS in addition | The same data can be consumed by multiple groups / multiple readers with independent offsets | Partitioned log, multiple consumer groups coexist naturally |
| **Ordering** | Ordered per MessageGroupId (native) | Total order within one stream; per-key order = hash sharding + single reader (discipline kept by ourselves) | Ordered per partition (native, partitioned by key) |
| **Consumer groups / shard rebalancing** | ❌ No consumer groups; claiming / heartbeat / rebalancing all self-built | 🟡 Safe takeover is native (PEL/`XACK`/`XAUTOCLAIM`), the assignment policy is a thin self-built layer (leases) | ✅ Fully native: the coordinator assigns automatically, rebalances, epochs prevent split brain |
| **Replay after a disconnect** | ❌ No replay once consumed and deleted | ✅ Re-read from any offset within the window (window = MAXLEN) | ✅ Re-read from any offset within the retention period (days or unlimited) |
| **Durability** | ✅ Redundant across AZs, up to 14 days | ❌ Asynchronous primary-replica, the tail may be lost on failover; bounded by memory | ✅ Synchronous ack by multiple replicas (acks=all), disk storage |
| **De-duplication / DLQ / delayed messages** | ✅ All native | ❌ All self-built (idempotency keys / dead-letter stream / scheduler); at least the PEL has a delivery count | 🟡 DLQ by convention, no native delay; exactly-once exists but is complex |
| **Throughput ceiling** | High-throughput FIFO ~70K msg/s per queue (sufficient) | Memory / CPU limit of a single instance; far from being reached at the scale of this project | Practically unlimited (partitions scale horizontally) |
| **Latency** | Long polling, tens of ms | Sub-ms to a few ms (in memory) | A few ms to tens of ms |
| **Infrastructure cost** | Pay per use, no idle cost | ✅ Reuses the existing Redis-compatible cache, practically no additional cost | ❌ A managed Kafka service has a fixed baseline cost (3 brokers minimum), or serverless billing by partition + traffic (small, frequent messages = expensive) |
| **Integration / operations cost** | The SDK is already in use, fully managed | ✅ go-redis is already in use and Redis is operated routinely | ❌ A new SDK + a new operations domain (partition / ISR / lag tuning), stacked on top of a high-risk migration |
| **The crux for this project (shard claiming)** | ❌ The hardest part has to be written entirely by hand | ✅ The hardest part (not losing in-flight messages) is native, only leases are written | ✅ Fully native, the best solution |
| **Fatal weakness (for this project)** | No broadcast, no replay, no claiming - all three core requirements are missing | Weak durability (explicitly accepted under P3 as "replayable, near at-least-once") | Fixed cost + learning curve cannot be amortized at the current small scale |

> In one sentence: SQS wins on being managed and carefree but lacks the three core capabilities this project needs (broadcast / replay / claiming); Kafka is the most capable, but its fixed cost and operations burden cannot be amortized at the current scale; **Redis Streams is the point where "the capabilities just cover the requirements × the marginal cost is about zero"**. The migration path is not closed: the sharding rule and the transport abstraction (the E4 shared library) correspond one to one to the partitioner / coordinator of Kafka, so switching to Kafka when the scale requires it is a change of transport, not of architecture.
>
> Note that Streams **cannot** replace SQS as a general-purpose "durable, unbounded-buffer, maintenance-free" queue (14-day retention, native de-duplication / DLQ / delayed delivery). D7 only retires SQS from **this real-time pipeline**, not from the toolbox - for future billing / audit style workloads SQS is still the right choice.

---

## Appendix: key file references (relay repository `Mosavi-Relay-Service` and storage library `Mosavi-Eventstore`, not this repository)

| Direction | File | Notes |
|---|---|---|
| Fan-out switches to Streams | `main.go`, `fanout_stream.go` | `initRedisPubSubFromEnv` / `BroadcastEvent` / `InjectEvents`; the broadcast stream and `NOSTR_RELAY_FANOUT_MODE` (`pubsub` / `dual` / `migrate` / `stream`) are in `fanout_stream.go` (E7, relay side) |
| Publisher-side change | `relayer/broadcasting.go` | `queuePostCommitBroadcast`/`flushPostCommitBroadcast`, broadcast after the transaction |
| Filter matching migration | `relayer/listener.go` | `GetListeningFilters` / `notifyListeners` (`listener.filters.Match`) (E8 moves it to the subscription index layer) |
| REQ split | `relayer/handlers.go`, `internal_api.go` | `doReq` / `doEvent` / `doClose` (E8); `internal_api.go` serves the `/internal/v1/*` endpoints that ws-gateway's `local` mode calls |
| Simplified WS responsibility | `relayer/start.go` | `ServeHTTP`, which upgrades any request carrying `Upgrade: websocket` |
| Persistence contract | `store.go`, `relay_interface.go`, `negentropy.go` (in `Mosavi-Eventstore`) | The REQ split must stay compatible |

**Across repositories**: `Mosavi-WsGateway-Service` (the main body of the connection gateway · E2/E3/E5), `Mosavi-Channel-Service` (authz + projection push · E1/E2), `Mosavi-Switchboard-Service` (downlink chain merged into ③ · E6; automatic registry expiry is done), `Mosavi-Go-Common` (shared transport library · E4, decision D1), `Mosavi-Gateway-Service` (the single point of edge authentication).
