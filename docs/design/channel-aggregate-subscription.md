# Aggregate subscription of channel messages (gateway-side design)

| Item | Content |
| --- | --- |
| Repositories involved | Mosavi-WsGateway-Service (this repository), the relay (Mosavi-Relay-Service, `relayer`), the channel service (Mosavi-Channel-Service), the clients |
| Depends on | ws-gateway as a pass-through between the client and the relay (see ARCHITECTURE-REALTIME.md) |
| Client contract | the `channel-agg-` REQ of §2 / §2.1; clients de-duplicate events by event id. This document covers the gateway-side implementation |

> **Positioning**: this document describes how ws-gateway "builds the channel subscription for the client, aggregated by pubkey", with the focus on **how filters are swapped when the channel set changes**. The client side of the contract (REQ format, subId convention) is summarised in §2 and §2.1.
>
> **Terms**: **pass-through** = the gateway forwards the client's Nostr frames to the relay unchanged and the relay keeps the subscriptions (the `ws` Nostr link mode). **Gateway-managed subscriptions** = the gateway keeps its own subscription index and matches the events of the relay's broadcast stream itself (the target state in ARCHITECTURE-REALTIME.md, implemented as the `local` Nostr link mode).
>
> **Relationship to the target architecture**: the aggregate subscription is a **real-time subscription requirement of the channel feature**; it lands on ws-gateway, but it is **not the gateway-managed subscriptions step**. That work is about merging the client's WebSocket links into one; the aggregate subscription is about "the server side building the subscription for the client" (channel business). The two are orthogonal and merely happen to land on the gateway.

## Status: what the code does today

This is the original design. The code (`internal/gateway/ingress/aggsub.go`, `applyindex.go`, `channel_watch.go`, `channelsource.go`) differs from it in these points:

- **Two modes** (`GW_CHANNEL_AGG_MODE`). `legacy` (the default) follows this document: the gateway reads `channel_members` (schema `GW_CHANNEL_DB_SCHEMA`, rows with `left_at IS NULL`) from the channel database itself. `watch` implements the "final approach" of §4.2 / §7 differently: the gateway calls the channel service's watch endpoint (`POST /internal/v1/channel-subscriptions/watch`, NDJSON) for each aggregate subscription and does not read the database or sniff the downlink. If the channel database is not configured or not reachable at startup, `legacy` is off and a `channel-agg-` `REQ` is handled like any other `REQ`.
- **Filter**: the client's own filter is ignored; the gateway uses `{"kinds":[4001,5],"#p":[<channels>],"limit":0}` (kind 5 = deletions). There is **no `since`** and therefore **no Δ rollback** (§4.3): `limit: 0` subscribes to new events only; history belongs to the inbox, and duplicates are left to the client's de-duplication by event id.
- **Trigger** (legacy): any frame whose top-level `category` is `channel-chat` - from Switchboard or from a business push - that reaches a connection with an aggregate subscription causes a full re-read of the channel set. Action names such as `memberJoin` are not used, because the `data` of these frames is encrypted. There is **no 100-200 ms coalescing window** (§4.6).
- **Empty channel set**: never sent as an empty or missing `#p`. In `ws` / `shadow` mode the gateway sends `["CLOSE", subID]` instead; in `local` mode the registration is removed.
- **Nostr link `ws` / `shadow`** (one relay WebSocket per client): the overwrite `REQ` is sent on the client's relay WebSocket and kept in the REQ replay cache. A refresh is skipped when the set is unchanged and is serialized per connection (mutex + epoch counter). There is **no EOSE timeout or retry** (§5).
- **Nostr link `local`** (no relay WebSocket): the channel set is registered in the gateway's own subscription index. Each change first shrinks the registration to the intersection of the old and new set, then asks the relay to admit the new set (`POST /internal/v1/req-accept`): accepted → replaced and `EOSE` sent; rejected → removed and `CLOSED` sent; relay unreachable → it stays at the intersection and retries with backoff (1 s doubling up to 30 s). Every refresh is applied; there is no "unchanged" shortcut.
- **Synchronous work**: the first `channel-agg-` `REQ` in legacy mode runs on the connection's read loop - the database query (no timeout) and, in `local` mode, the admission call - so later frames of that connection wait for it. Refreshes run on their own goroutines.

## 1. Requirement and classification

### 1.1 Requirement

While a client is online in the foreground it must receive, in real time, the `kind=4001` messages of **all channels** it is in. The client should **no longer enumerate the channels and build the `#p` filter itself**; it only reports its `pubkey` (already contained in the authentication headers), and the gateway builds the subscription for it from "the channel set of that pubkey".

### 1.2 Classification: this goes beyond pass-through - "the right to build downlink subscriptions moves to the server side"

The premise of pass-through is "subscriptions stay on the client, the gateway passes them through blindly". The aggregate subscription **moves the building of the subscription into the gateway**, so the gateway has to maintain the state `pubkey → channel set → subscription` and actively update the subscription when the channel set changes. This is a new responsibility that pass-through does not have.

But it **does not need** the Streams / self-managed sub table / split relay cluster of gateway-managed subscriptions - the chosen implementation route is **"the gateway sends the REQ to the upstream relay on behalf of the client"** (reusing the existing filters / listeners of the relay), the lightest step above pass-through.

## 2. Chosen route: the gateway sends the REQ on behalf of the client (overwrite style)

```text
client → gateway:  ["REQ", "channel-agg-<uuid>", {}]   // empty filter, only the prefix marks it as aggregate
  gateway: recognizes the prefix channel-agg- → looks up the channel set {ch1..chN} of the pubkey
  gateway → upstream relay ws (the one dedicated to this client):
           ["REQ", "channel-agg-<uuid>", {kinds:[4001], #p:[ch1..chN], since:now}]
  relay: Fetch (DB query, with since:now practically an empty set) → EOSE → attaches the real-time listener
  relay → gateway → client:  ["EVENT", "channel-agg-<uuid>", evt] / ["EOSE", ...]
```

Because the gateway **connects 1:1 to the upstream relay ws** in `ws` / `shadow` mode (one dedicated upstream per client), OK / EOSE / downlink EVENTs naturally come back on the line of that client, and **the gateway does not need to maintain `event_id→client` / `sub_id→client` mappings**.

### 2.1 subId convention

- subId = `channel-agg-<uuid>`, **generated by the client** (the owner of the subId); the gateway reuses the same one throughout.
- The gateway only steps in to fill the aggregate for REQs with the `channel-agg-` prefix; other subIds are passed through normally.
- When the channel set changes during the lifetime of the connection, the **same subId is reused** for an overwrite re-subscription (see §4).

## 3. Confirmed relay behaviour (the factual basis of the swap approach)

The swap approach depends on one fact of the relay implementation, which has been confirmed in the code:

**`relayer/listener.go:setListener` (Mosavi-Relay-Service): a repeated REQ with the same subId = atomic replacement of the listener, with no gap window.**

```go
// excerpt of listener.go:60-100
func setListener(id string, ws *WebSocket, filters nostr.Filters) {
    listenersMutex.Lock()
    // ... closingWS gate check ...
    subs[id] = &Listener{filters: filters}   // ← a single map assignment under the lock overwrites the entry, no delete-then-add
    listenersMutex.Unlock()
    // whether it existed only affects the metric (metricReqNew / metricReqUpdate)
}
```

- A REQ sent again with the same subId → directly overwrites the filter of `subs[id]`, **atomically while holding `listenersMutex`, without CLOSE and without delete-then-add** → there is no "gap window" at the moment of the overwrite.
- The complete REQ flow (`relayer/handlers.go`): **concurrent `QueryEvents` for every filter (DB query) → write the historical EVENTs → write `EOSE` → `setListener` attaches the real-time sub**. That is, at the protocol level the relay REQ **is still the standard two phases (Fetch + Sub)** and is not split - Fetch goes to the DB (`store.QueryEvents`).
  - Our filter has `since:now`; the DB query `created_at >= now` is practically an empty set → Fetch reaches EOSE immediately.
  - **Key corollary**: every overwrite re-subscription makes the relay **query the DB once more** with the new filter. If the `since` of the new filter is rolled back (see §4.2), this Fetch **queries and pushes again** the messages inside the rollback window from the DB - **gaps are filled by the DB Fetch as the fallback instead of relying on the real-time stream continuing**, which is more reliable (the DB is the source of truth).
- Other confirmed safe branches:
  - Writing EOSE fails / the ws is closing (`closingWS` gate) → **setListener is never called** (`doReq` in `relayer/handlers.go`); an overwrite re-subscription cannot attach an orphan sub to a half-closed ws.
  - The query of a filter times out → the whole REQ is aborted, **no EOSE is written / setListener is not called** (`doReq`) → the gateway side must be able to detect the "failed re-subscription" and retry (see §5; not implemented in `ws` / `shadow` mode, see the status section).

## 4. Channel set changes → overwrite re-subscription (core)

### 4.1 State model (per v2 connection)

```go
type AggSubState struct {
    SubID     string          // "channel-agg-<uuid>", given by the client, constant within the connection
    Channels  map[string]bool // currently subscribed channel set (in memory)
    LastSince int64           // reference time of the last re-subscription (seconds)
    Epoch     int             // monotonically increasing version number, guards against reordering
    mu        sync.Mutex      // serialization per connection (per pubkey)
}
```

### 4.2 Re-subscription flow

**Trigger** - how the signal "the channel set changed" reaches the gateway. There is a **temporary** and a **final** approach; the temporary one first, the final one later:

- **Temporary approach (implemented first)**: while passing the membership-change push events of the channel service (`memberJoin` / `memberQuit` / `removeMember` / `addBlock`) through to the client, the gateway **intercepts / sniffs** these events as they flow through it and uses them to trigger a re-subscription for that pubkey. The advantage is that these events already pass through the gateway (the SB half has been merged into the gateway), so the channel service does not need to open an extra channel and this is the **fastest to deliver**.

- **Final approach (to be switched to later)**: the above is a makeshift; **the proper way is communication between backend services** - when membership changes, the channel service **actively notifies the gateway** that "the channel set of pubkey X changed", and only then does the gateway re-query + re-subscribe. The concrete form (internal HTTP interface / reusing the existing message bus / something else) is to be agreed with the channel service, see §9.

> **Why the temporary approach is not the final state**: making a generic frame-level gateway **parse membership events with business semantics, hard-code action names such as `memberJoin` and maintain channel business state** welds channel business logic into the gateway - the coupling points the wrong way and is unreliable: it depends on "the change event always flowing through this gateway connection and being recognized by the gateway"; with multiple devices the change event is not necessarily pushed to the connection that triggered the subscription, and as soon as the format of the push events changes the sniffing silently stops working. In the final state the channel service, as the owner of the member data, should **push changes actively**; together with §7 "channel-set data source" these are two sides of the same cross-service contract (data source = query the channel set, change notification = the channel set changed).

Whether temporary or final, the re-subscription logic after the trigger is the same:

```text
on member_change(pubkey):
  mu.Lock()
  newChannels = requery_channel_set(pubkey)   // full re-query, not based on in-memory deltas (see §4.4)
  if newChannels == Channels:             // debounce: no re-subscription when nothing changed
      mu.Unlock(); return
  Epoch++
  since = LastSince - Δ                    // roll back by Δ, better duplicated than missed (see §4.3)
  Apply(SubID, Filter{Kinds:[4001], P:newChannels, Since:since})  // decoupling interface of §6
  Channels  = newChannels
  LastSince = now                          // record the real switch time, not the rolled-back since
  mu.Unlock()
```

### 4.3 Rolling since back by Δ: trading "missed" for "duplicated"

- The new REQ uses `since = LastSince - Δ`, not `now`.
- Effect: on an overwrite re-subscription the relay queries the DB again with the new filter (§3); the rolled-back `since` makes this Fetch **query and push again the messages inside the rollback window**, filling anything that might have been missed.
- Because the overwrite of the same subId in the relay is **atomic** (§3), Δ **does not need to allow for a gap window in the relay**; it only has to cover "the arrival delay of the membership event + the RTT of the re-subscription". **Suggested Δ = 3~5s.**
- Cost: the messages of the last Δ seconds of the old channels are pushed again → **the client absorbs them by de-duplicating on `event_id`**.
- **Design principle: better duplicated than missed.** Pushing again is almost free (the client de-duplicates anyway); a missed push cannot be repaired (the WS only pushes since:now, history belongs to the inbox).

### 4.4 Joining / quitting handled uniformly

Joining and quitting a channel both take the same path of §4.2, "full re-query → overwrite with the same subId", with no branching:

- **Join**: newChannels has ch in addition → after the overwrite it contains ch, and the since rollback guarantees nothing is missed from the moment of joining. History before joining belongs to the inbox and is not filled in by this subscription.
- **Quit**: newChannels lacks ch_k → after the overwrite it no longer contains ch_k → from the moment the relay replaces the filter, ch_k is no longer pushed. **Leak window = arrival of the quit event + the re-subscription taking effect (a few hundred ms), tolerable.**

> **Why incremental REQs are not used (old sub untouched, a separate one for the new channel)**: the `#p` of a nostr filter is an atomic whole of one sub; it can be added or removed as a whole but **a single channel value cannot be removed from it**. An incremental REQ is excellent for joining (zero window), but on quitting a single channel cannot be taken out of a mixed sub → the only options are to CLOSE the whole sub and send it again (back to overwriting) or to leak forever. Hence a single large filter with overwrite is used uniformly: joining and quitting are symmetric and the number of subs is always 1.

### 4.5 Protection against reordering (Epoch)

The per-connection `mu` already serializes re-subscriptions. `Epoch` is a second safeguard: if the asynchronous IO "re-query the channel set" is moved outside the lock as an optimization, `myEpoch == Epoch` is checked before sending the REQ, and a run that is not the latest gives up (letting the latest one send), so that a late old result cannot overwrite a new one.

> **Implement first with a synchronous re-query + REQ inside the lock** (simple, no reordering); Epoch is kept as a hook for making it asynchronous later.

### 4.6 Debounce

Joining and quitting several channels in a row triggers several re-subscriptions. Two measures:

- **Coalescing window**: after a membership event arrives the re-subscription is not done immediately; events are collected for **100~200ms**, then the full set is re-queried once and one REQ is sent (coalesce), collapsing several changes within a short time into one overwrite.
- **Skip when unchanged**: nothing is sent when the re-query result == the current Channels (already part of §4.2).

## 5. Handling a failed re-subscription

When a filter query times out, the relay aborts the whole REQ and attaches no sub (§3). The gateway has to detect this and retry:

- After sending the REQ on behalf of the client, an EOSE is normally received. If no EOSE arrives within the timeout threshold (or the upstream reports an error) → the re-subscription is considered failed → retry after a backoff (still overwriting with the same subId, idempotent).
- During the retry the old listener is still there (if the previous attempt succeeded) or absent (if the first attempt failed); following "better duplicated than missed", the retry uses the rolled-back since.

## 6. Decoupling from gateway-managed subscriptions (so the work is not wasted)

The swap logic of the aggregate subscription (re-querying the channel set, computing Channels, debounce, Epoch) is the **business layer** and is independent of "where the subscription is sent". The send action is reduced to one interface:

```go
// pass-through: send the REQ to the upstream relay ws on behalf of the client
// gateway-managed subscriptions: write the local sub table (downlink managed by the gateway itself)
type NostrSub interface {
    Apply(subID string, filter Filter) error  // overwrite style: idempotent replacement for the same subID
}
```

The step "send the REQ on behalf of the client" in §4.2 always goes through `Apply`. **With gateway-managed subscriptions only the implementation of `Apply` is replaced, and the whole swap logic of §4 is inherited as a block** (uplink and downlink stay decoupled into replaceable modules).

> This repository abstracts the upstream connection as the `upstream.Link` interface (implemented by `upstream.Reconnecting`); `Apply` (`NostrSub` / `applyViaRelay` in `internal/gateway/ingress/aggsub.go`) is built on top of it and reuses the "upstream reconnect + REQ replay" mechanism. In `local` mode `NostrSub` is not used; the aggregate set goes into the gateway's own subscription index (see the status section).

**Deliberately not done here** (belongs to gateway-managed subscriptions; in pass-through the relay does the filtering, so it would be duplicated):

- ❌ A local sub table / local filter matching in the gateway
- ❌ Streams / XREAD
- ❌ Splitting the relay into a cluster

## 7. Channel-set data source (to be agreed)

The gateway needs `pubkey → channel set`. This is a cross-service contract over the same data as the inbox (aggregated pull of channel messages), and **the definition of truth is taken directly from the inbox**:

- **Deciding "is a member"**: `mosavi_channel.channel_members WHERE pubkey = ? AND left_at IS NULL` (note that the column is `pubkey`, not `user_pubkey`; the table is in the `mosavi_channel` schema).
- **No history from before joining**: the inbox limits history with `effective_since = max(since, joined_at)`; this subscription, with `since:now`, **naturally does not subscribe to history from before joining** and needs no `effective_since`; all history belongs to the inbox.

How the data is obtained is to be agreed (it does not affect the client contract):

| Option | Description | Assessment |
| --- | --- | --- |
| The channel service provides lightweight `getChannels(pubkey)` / `isMember` interfaces + a local cache in the gateway | Ownership / consistency stay with the channel service, clear contract | Recommended |
| The channel service double-writes to Redis, the gateway only reads | Fast reads, one more consistency responsibility | Alternative |
| The gateway reads `channel_members` directly across schemas | Fastest, but couples the gateway to the channel schema | Not recommended (the inbox only does this because it lives inside Mosavi-Api-Service) |

**Key insight**: what determines performance is the **local cache** of the gateway (membership changes are rare, subscriptions are frequent), not "interface vs Redis". Cache invalidation: the temporary approach rides on the membership event sniffing of §4.2 (a change invalidates + re-subscribes); in the final state the change pushed actively by the channel service triggers the invalidation; a short TTL is the fallback.

## 8. Self-check of edge cases

| Edge case | Handling | Result |
| --- | --- | --- |
| Messages missed at the moment of the overwrite | since rolled back by Δ → the relay Fetch re-queries the DB + the client de-duplicates on event_id | Nothing missed (duplicates instead) |
| ch_k still received after quitting | The re-subscription removes ch_k, window of a few hundred ms | Tolerable leak |
| History from before joining is pulled | Everything on the WS uses since:now, no history is subscribed | Belongs to the inbox |
| Concurrent reordering when joining / quitting in a row | Per-connection lock + full re-query + Epoch | No channel is lost |
| Jitter from several changes in a short time | 100~200ms coalesce + skip when unchanged | One overwrite |
| Client fills history after a disconnect | Not filled by the WS, reconnect with since:now | Belongs to the inbox |
| The upstream relay flaps and reconnects | Reuses the REQ replay (implemented by `upstream.Reconnecting` and the REQ replay cache in this repository) | Continues |
| The overwrite of the same subId in the relay is not atomic | Confirmed to be atomic (§3 setListener) | No gap window |
| The filter of a re-subscription times out and no sub is attached | The gateway detects the missing EOSE → retry with backoff | §5 |

## 9. Open decisions

1. Form of the aggregate marker: recognition by subId prefix (recommended) vs an explicit marker in the filter
2. Amount of the Δ rollback (initially 3~5s)
3. Coalescing window (initially 100~200ms)
4. Channel-set data source (§7: channel service interface vs double-write to Redis)
5. **Channel-set change notification mechanism (§4.2)**: temporary = the gateway sniffs the membership push events of the channel service that flow through it; **final = the channel service actively notifies the gateway (communication between backend services, the proper way)**. The form of the final communication (internal HTTP interface / reusing the existing message bus / something else) is to be agreed with the channel service and is not fixed yet
6. Local cache invalidation policy: membership event sniffing (temporary) / changes pushed by the channel service (final) / short TTL as fallback
7. Timeout threshold and backoff policy for a failed re-subscription (§5)
8. Agreed upper bound of the short visibility window after quitting (to be aligned with product)

## 10. References

- ARCHITECTURE-REALTIME.md - the target architecture (gateway-managed subscriptions on Redis Streams, downlink managed by the gateway itself)
- `relayer/listener.go` `setListener` (Mosavi-Relay-Service) - evidence for the atomic overwrite of the same subId
- `relayer/handlers.go` `doReq` (Mosavi-Relay-Service) - the two REQ phases (Fetch + EOSE + setListener) and the timeout / closing branches
