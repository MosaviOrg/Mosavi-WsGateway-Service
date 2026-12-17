# Real-time architecture · data flows in detail (by scenario)

> Companion to [`ARCHITECTURE-REALTIME.md`](../ARCHITECTURE-REALTIME.md). The data flows of the **target** architecture are taken apart here, with one sequence diagram + explanation per scenario.
> Terminology: internally the connection gateway is split into **① connection core / ② uplink ingress / ③ downlink delivery + fan-out / subscription index** (see 6.2 of the architecture document).
>
> **Status**: the diagrams show the target. Each scenario ends with a **"Today in ws-gateway"** note that says what the code of this repository does now; section 6.5 of the architecture document has the full list. Two differences apply to every scenario: Switchboard is not merged into the gateway (each client connection still has its own Switchboard WebSocket), and the flows of scenarios 1, 2 and 4 exist only in the `local` Nostr link mode (`GW_NOSTR_LINK_MODE=local`); the default `ws` mode still passes Nostr frames through a relay WebSocket per client.

---

## Scenario 1 · Uplink EVENT/EVENTS (acknowledgement required, the OK goes back precisely to the originating connection)

A client sends an event and the server has to return an `OK` telling it whether it succeeded - this OK must go back precisely to **the connection that sent the event** and must not end up on another device of the same user.

```mermaid
sequenceDiagram
    box Client layer
    participant A as Device A (connID_A)
    end
    box Connection layer (connection gateway)
    participant IG as ② Uplink ingress
    end
    box Message pipeline
    participant ST as Redis Streams
    end
    box Processing layer
    participant R as Relay (connectionless)
    end
    box Data layer
    participant DB as PostgreSQL
    end

    A->>IG: ["EVENT", ...] (routed by type, business content is not inspected)
    IG->>R: RPC (request-response)
    R->>DB: persist
    R-->>IG: ["OK", id, true] (synchronous return value)
    IG-->>A: the OK is written back precisely to connID_A (not to other devices)
    R->>ST: publish the bare event after persisting (no target, for the downlink fan-out)
```

- **Uses RPC** (request-response), not a one-way queue - because an acknowledgement has to be awaited.
- The OK is the synchronous return value of the RPC and naturally goes back to the originating connection. **The relay does not need to know about any connection**; it is simply "EVENT in, OK out".
- After persisting successfully, the relay publishes the event to Streams (at this point the event still **has no target**; who should receive it is computed by the downlink fan-out layer, see scenario 4).

**Today in ws-gateway** (`local` mode): `EVENT` goes to `POST /internal/v1/events`, `EVENTS` to `POST /internal/v1/events/batch` (HTTP+JSON, D8), on a per-connection queue; the `OK` frames are written back to the originating connection only. If the relay cannot be reached the client gets `["OK",<id>,false,"error: relay unavailable"]`. Before that, a single `["EVENT"` frame of kind 4001 is checked with channel-service when `GW_CHANNEL_SERVICE_BASE_URL` is set; `["EVENTS"` batches are not checked. Whether the relay writes to the stream depends on its `NOSTR_RELAY_FANOUT_MODE`.

---

## Scenario 2 · Plain REQ / CLOSE (creating and removing a subscription)

A Nostr REQ is really two things sewn together: **pulling history** (the old events before EOSE) + **registering for the future** (new events arriving later must be pushed to me as well). The gateway splits it into two paths. When a client no longer wants a subscription it sends **CLOSE** to remove it - REQ and CLOSE are the two ends of the lifecycle of the same subscription.

```mermaid
sequenceDiagram
    box Client layer
    participant A as Device A (connID_A)
    participant B as Device B (connID_B)
    end
    box Connection layer (connection gateway)
    participant IG as ② Uplink ingress
    participant FO as Fan-out / subscription index
    end
    box Processing layer
    participant R as Relay (connectionless)
    end

    A->>IG: ["REQ", subX, filter=channel X]
    IG->>R: pull history (RPC, before EOSE)
    R-->>IG: historical events + EOSE
    IG-->>A: historical EVENT... + EOSE
    IG->>FO: register for the future: (connID_A, subX) → filters
    B->>IG: ["REQ", subY, filter=channel Y]
    IG->>FO: register (connID_B, subY) → filters
    Note over FO: the key of the subscription index is (connection, subID), not pubkey<br/>❗multiple devices of one user are independent subscription entries and must not be merged
    A->>IG: ["CLOSE", subX] (this subscription is no longer wanted)
    IG->>FO: unregister (connID_A, subX), delete it from the index
    Note over IG,FO: CLOSE does not touch the relay and needs no acknowledgement, it only deletes that one entry from the subscription index
```

- **Pulling history** uses RPC (history + EOSE have to be returned to the originating connection).
- **Registering for the future** writes into the subscription index (used for downlink matching).
- **CLOSE**: only deletes the corresponding `(connID, subID)` from the subscription index - it needs neither the relay (unlike REQ, which pulls history) nor an acknowledgement. Afterwards this connection no longer receives events of that subscription.
- **Connection closed = implicit CLOSE of everything**: when a connection drops, ① the connection core clears all subscription entries of that connection (equivalent to one CLOSE for each of its subIDs); the client does not have to send them one by one.
- **❗Correctness red line**: the subscription index is stored by `(connection, subID)`. Multiple devices of the same pubkey subscribing to different channels are **independent entries** - they must never be merged by pubkey, otherwise they get mixed up (device A receives the content subscribed by device B). CLOSE also deletes precisely by `(connID, subID)` and does not accidentally delete a subID of the same name on another device.

**Today in ws-gateway** (`local` mode): a `REQ` is first admitted by the relay (`POST /internal/v1/req-accept`; unreachable → `CLOSED "error: relay unavailable"`, nothing is registered), then registered in the subscription index under `(connID, subID)`, then answered with history from `POST /query` followed by `EOSE` (all filters `limit: 0` → `EOSE` at once). `CLOSE` only removes the index entry and gets no reply; a closed connection removes all its entries. A failed history query removes the registration without sending `EOSE`.

---

## Scenario 3 · Aggregate subscription + on-demand projection (P8)

An aggregate subscription such as "subscribe to all channels I am in" needs the data "which channels the user is in". This data is held by channel-service; **the gateway does not query the database itself** but obtains it through the "on-demand projection": when a user comes online, the gateway tells channel-service "I am interested in this user", and channel-service pushes data only for online users.

> **Implementation decision**: projection and expansion both stay in channel-service. On receiving a `channel-agg-*` REQ the gateway calls the watch API (`POST /internal/v1/channel-subscriptions/watch`) and receives complete overwrite records generated by the server: in `ws` / `shadow` mode it sends the REQ/CLOSE frames in them unchanged to the Relay, in `local` mode it registers their channel list in its own subscription index after relay admission. It processes no deltas. The diagram below shows the original target form and is for reference only.
>
> **Today in ws-gateway**: the watch API is used only in `watch` mode (`GW_CHANNEL_AGG_MODE=watch`). The **default is `legacy`**: the gateway reads the channel set from the channel database (`channel_members`) when the `REQ` arrives, subscribes to kinds 4001 and 5 with `#p` = that set and `limit: 0`, and reads the set again whenever a frame with the top-level `"category":"channel-chat"` (from Switchboard or from a business push) passes to that connection.

```mermaid
sequenceDiagram
    box Client layer
    participant A as Device A (connID_A)
    end
    box Connection layer (connection gateway)
    participant IG as ② Uplink ingress
    participant FO as Fan-out / subscription index
    end
    box Processing layer
    participant SVC as channel-service
    end

    A->>IG: comes online
    IG->>SVC: I am interested in pubkey P, give me its channel set
    SVC-->>FO: current channel set of P (kept in the memory of this instance, follows the connection)
    A->>IG: ["REQ", subAgg] (subscribe: all channels I am in)
    IG->>FO: expand with the channel set of P → register (connID_A, subAgg) → #p channel list
    Note over SVC: P joins / quits a channel while online
    SVC->>FO: targeted change push (pushed only because the gateway is interested in P)
    FO->>FO: update the channel set of P in memory → re-expand subAgg
    Note over FO: after expansion the granularity is still (connection,subID)<br/>the data authority is channel-service, a full pull corrects suspected inconsistencies
```

- **Driven by the gateway**: the gateway knows "who is online", so it initiates the "interest"; channel-service pushes targeted data only for online users and does not push blindly for a huge number of offline users.
- **The projection lives in memory with the connection**: whichever instance a user is connected to keeps that user's channel set in its memory, and clears it when the user goes offline. No additional database / cache is needed.
- **Correctable**: the projection is a local copy and the authority is channel-service; when an inconsistency is suspected, a full pull realigns it.

---

## Scenario 4 · Nostr downlink (new event → fan-out → targeted delivery)

A new event published by the relay is a "bare event" - it does not know who should receive it. **The fan-out layer takes the event and matches it once against all subscriptions through the inverted index**, computes which `(connection, subID)` pairs it hits, and then delivers it to exactly those.

```mermaid
sequenceDiagram
    box Processing layer
    participant R as Relay
    end
    box Message pipeline
    participant ST as Redis Streams
    end
    box Connection layer (connection gateway)
    participant FO as Fan-out / subscription index
    participant EG as ③ Downlink delivery
    participant CO as ① Connection core
    end
    box Client layer
    participant A as Device A (connID_A)
    participant B as Device B (connID_B)
    end

    R->>ST: publish the new event (with offset)
    FO->>ST: consume (read by offset)
    FO->>FO: one inverted-index match → hits (connID_A, subX)
    FO->>EG: match result
    EG->>CO: deliver to connID_A
    CO-->>A: EVENT (channel X)
    Note over B: the filter of device B does not match → nothing received (isolated per connection)
```

- **A bare event has no target when it enters the pipeline**; "which subscription of which connections it goes to" is only computed after matching in the fan-out layer.
- **Match once, deliver to many**: matching is not run once per connection (that is today's duplicate matching pain point) but computed once centrally.
- **Precise to (connection, subID)**: with different subscriptions on multiple devices, only the matching connection receives the event.

**Today in ws-gateway** (`local` mode): every gateway instance reads the whole broadcast stream (`GW_NOSTR_STREAM`, plain `XREAD` without a consumer group) and matches each event once against its own index; there is no separate fan-out service (D3). In `ws` / `shadow` mode the relay still matches each event separately for every relay WebSocket.

---

## Scenario 5 · Business push downlink (including calls)

For messages that "the server side actively pushes to a user", such as calls and notifications, the business service computes who they are for (the target) and puts them on a **sharded Redis Stream** by `hash(pubkey)%N` (D7); the generic ③ of the gateway instance that has claimed that shard delivers them.

```mermaid
sequenceDiagram
    box Client layer
    participant A as Device A
    participant B as Device B (same pubkey P)
    end
    box Connection layer (connection gateway)
    participant EG as ③ Downlink delivery
    participant CO as ① Connection core
    end
    box Message pipeline
    participant Q as Sharded Redis Stream
    end
    box Processing layer
    participant SVC as Business service (call service etc.)
    end

    A->>SVC: uplink actions go over HTTP (e.g. call /accept /end), not written to the WS
    Note over SVC: calls - media on a third-party video platform, state stored in Postgres
    SVC->>Q: delivery instruction (already carries target=pubkey P) → shard hash(P)%N
    EG->>Q: consumed by the instance that claimed this shard (generic, regardless of the business)
    EG->>CO: send to pubkey P (optionally a specific deviceID)
    CO-->>A: targeted write
    CO-->>B: the other device of the same pubkey receives it too (all devices by default)
    Note over A,B: waking up for an incoming call uses VoIP/FCM push and does not pass through this WS plane
```

- **③ downlink delivery is generic**: it consumes "delivery instructions whose target is already computed"; whether calls, wallet or group management, they share one ③. "Who it is for" is computed in the business service and the gateway does not get involved in the business.
- **Addressing by pubkey/deviceID** (sent to a person) has a different granularity from Nostr addressing by `(connection,subID)` (sent to a subscription) - this is the fundamental reason the two links are kept apart.
- **All devices by default**: when no deviceID is specified, all online devices of that pubkey receive the message (also across instances). For the multi-instance part (decoupling shards from instances, loose / tight coupling) see 6.2 of the architecture document.
- **Calls**: uplink actions go over HTTP; only the thin layer of "online signaling downlink during a call" lands on this plane.

**Today in ws-gateway** (with `GW_PUSH_REDIS_URL`): this flow exists. Producers write with `pushstream.Publish` to 64 streams `gwpush:shard:{k}`; the instance holding the lease of shard `k` reads it with consumer group `gw`, delivers to its own connections of the target and forwards the entry over Pub/Sub (`gwpush:fwd:<instance>`) to the other instances listed in `gwpush:route:{pubkey}`. Device targeting (`device_id` / `exclude_device_id`) is applied per connection; every matching connection receives the same frame, whatever client version it runs. Entries older than five minutes are dropped; nothing is stored for offline users.

---

## Scenario 6 · Reconnect (clients are not kicked when the upstream breaks, missed messages are resent after recovery)

Formerly: after 6 failed retries of the upstream connection the client connections were dropped → large-scale simultaneous reconnects → a storm. Target: **clients are not kicked on a break** (already the case, see below); keep retrying, and after recovery resend the messages missed while disconnected.

```mermaid
sequenceDiagram
    box Connection layer (connection gateway)
    participant FO as Fan-out / subscription index
    participant EG as ③ Downlink delivery
    participant CO as ① Connection core
    end
    box Message pipeline
    participant ST as Broadcast stream (Nostr)
    participant Q as Sharded streams (business)
    end
    box Client layer
    participant A as Device A
    end

    Note over CO: upstream breaks → client connections are kept, retry forever<br/>(growing interval + jitter + circuit breaker), replaces the former "drop after 6 attempts"
    FO->>ST: after recovery, consume again from the offset of the break (Streams keeps the position, no event is lost)
    ST-->>FO: the events from the time of the break
    FO->>EG: match again → hand over to downlink delivery
    EG->>CO: resend
    Note over Q,CO: the same on the push side - the consumption position of the sharded streams is still there, after recovery ③ resumes reading from it and delivers
    CO-->>A: smooth resend, no reconnect storm
```

- **Clients are not kicked**: when the upstream breaks, client connections are kept and enter a "retrying" state instead of being dropped. This removes the reconnect storm (pain point 4).
- **Nostr resend relies on the Streams offset**: Streams keeps the consumption position, so the events from the time of the break can be read again from the last position.
  - ⚠️ This depends on Streams (task E7). Before E7, Pub/Sub is used and resending by offset is not possible - E3 was split accordingly and delivered (only "do not kick clients"), and resending belongs to E7 (see the decisions in §9.1 of the architecture document).
- **Resending business pushes relies on the Streams position as well** (the same mechanism as Nostr after D7): the sharded streams keep the consumption position, and reading simply resumes after recovery.
- **The resend window is limited**: Streams are trimmed by `MAXLEN` (the bound = the replay window), so whatever exceeds the window during a break cannot be recovered; in addition, the asynchronous replication of the Redis service may lose the tail on failover - the overall delivery guarantee is "replayable, near at-least-once" (see D7 of the architecture document); beyond the window, clients fall back to pulling history with a new REQ.

**Today in ws-gateway**:
- **Clients are not kicked** (done): a broken relay or Switchboard WebSocket is re-dialled without limit (exponential backoff from 200 ms up to 30 s with jitter; there is no circuit breaker on this path) while the client stays connected. In `ws` / `shadow` mode the client's active `REQ`s are re-sent on the new relay connection. Only a failed first relay dial at connect time rejects the new client.
- **The gateway's own stream reader resumes** (`local` mode): after a Redis read error it continues from its in-memory position, so events still in the stream are delivered to the subscriptions that are registered at that moment. If the position has been trimmed away it starts from the oldest entry still kept and sends every connected client a `NOTICE` asking it to subscribe again and fetch history. A restarted gateway starts at the tail of the stream.
- **No replay for a reconnecting client**: a client that drops and reconnects gets a new session (new `connID`); the gateway does not resend the events or pushes it missed. The client re-sends its `REQ`s and fetches history itself.
- **Business pushes**: entries still pending when a shard owner dies are taken over by the next owner (`XAUTOCLAIM`); entries older than five minutes are dropped.
