package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/lxzan/gws"
)

// aggSubPrefix is the subId prefix of channel aggregate subscriptions. Only when a REQ subId sent by the client starts with it
// does the gateway step in and fill the aggregate; other subIds take the normal nostr pass-through. See docs/design/channel-aggregate-subscription.md §2.1
// (the § references in this file are sections of that document).
const aggSubPrefix = "channel-agg-"

// nostr kinds an aggregate subscription subscribes to:
//   - 4001 channel messages
//   - 5    deletion events (NIP-09, retracting channel messages) - routed by the #p channel tag just like 4001
//     (confirmed by the frontend), so they share the #p of the same filter and need no separate one.
const (
	channelMsgKind    = 4001
	channelDeleteKind = 5
)

// aggKinds returns the nostr kinds an aggregate subscription subscribes to. New kinds are simply added here.
func aggKinds() []int {
	return []int{channelMsgKind, channelDeleteKind}
}

// NostrSub is the decoupling interface for "where the subscription is sent".
//
// The alternation logic of aggregate subscription (re-query the channel set, compute Channels, debounce, Epoch) is business logic, unrelated to the send action.
// Sending converges on Apply:
//   - pass-through (ws / shadow Nostr link): sends the REQ to the upstream relay ws on the client's behalf (applyViaRelay)
//   - gateway-managed subscriptions: write the local sub table (the gateway manages the downlink itself)
//
// Apply is overwrite-style: an idempotent replace for the same subID (relies on the relay's setListener atomically overwriting the same subId, see §3).
type NostrSub interface {
	Apply(subID string, filter aggFilter) error
}

// aggFilter is the nostr filter the aggregate subscription sends to the relay (filled by the gateway, not sent by the client).
//
// No since: a nostr event's created_at is the moment the client signed it and may be < the server's current time
// (clock drift/late arrival); since:now would miss such "late but valid" messages. limit:0 is used instead -
// only a live sub is attached, no history replay (history belongs to inbox). Dedup for overwrite-style resubscription relies on the client's event_id.
type aggFilter struct {
	Kinds []int    `json:"kinds"`
	P     []string `json:"#p"`
	Limit int      `json:"limit"`
}

// aggSub is the channel aggregate subscription state of a single v2 connection (§4.1).
type aggSub struct {
	mu       sync.Mutex
	subID    string          // "channel-agg-<uuid>", given by the client, constant within the connection
	channels map[string]bool // currently subscribed channel set (in memory)
	epoch    int             // monotonically increasing version number, guards against reordering (§4.5)
	// life (local mode): the lifecycle number this aggregate subscription is bound to (issued by the localConn aggregate registry).
	// After a CLOSE terminates that lifecycle, a refresh carrying the old life cannot obtain a producer; only a new client
	// REQ (rebuilding c.agg + reopening the lifecycle) can recover.
	life uint64
}

// sbDownEnvelope is the lightweight envelope of an SB downlink frame (decoded only as far as the fields needed to decide on resubscription).
//
// Note: SB now delivers the data of channel-chat encrypted (data is a ciphertext string,
// with an extra encrypt_key), so data.action cannot be read in plaintext. Hence only the top-level category is decoded here and action is no longer relied on.
type sbDownEnvelope struct {
	Category string `json:"category"`
}

// maybeRefreshOnMemberEvent checks whether an SB downlink frame is a channel-related event (category=channel-chat);
// if so it asynchronously triggers the connection's overwrite-style resubscription (full re-query of the channel set → overwrite with the same subID).
//
// Why category instead of action: the data of channel-chat is now encrypted (see the sbDownEnvelope comment),
// so plaintext cannot tell addMember/removeMember from updateMember/channelNotification. It is therefore relaxed to
// "any channel-chat downlink triggers a re-query" - refreshSubscription debounces with setsEqual: when the channel set
// is unchanged there is no resubscription, only one extra cheap GetChannels (one DB SELECT each; channel-chat downlink is low-frequency,
// so the cost is negligible). This way being added to/removed from a channel (encrypted events) reliably triggers resubscription, with no missed subscriptions.
//
// Acts only when src=="sb", an aggregate subscription has been started (c.agg!=nil), and aggregation is enabled (r.channels!=nil).
// The resubscription runs asynchronously (go) and does not block downlink frame pass-through.
func (r *Router) MaybeRefreshOnMemberEvent(c *Client, src string, data []byte) {
	if src != "sb" || c.agg == nil || r.channels == nil {
		return
	}
	// Cheap pre-filter: skip right away when channel-chat is absent, to avoid JSON-parsing every SB frame.
	if !bytes.Contains(data, []byte(`"channel-chat"`)) {
		return
	}
	// Confirm the top-level category (so "channel-chat" happening to appear in ciphertext/other fields cannot cause a false match).
	var env sbDownEnvelope
	if json.Unmarshal(data, &env) != nil || env.Category != "channel-chat" {
		return
	}
	c.S.Log().Debug("channel-chat event, refreshing the aggregate subscription")
	go func() {
		if err := r.refreshSubscription(c); err != nil {
			c.S.Log().Debug("aggregate subscription refresh failed", "err", logmask.Error(err))
			aggFailLog.Warn(c.S.Log(), "aggregate subscription refresh failed", "err", logmask.Error(err))
		}
	}()
}

// isAggSubReq decides whether a frame is "a REQ whose subId starts with channel-agg-".
// Returns the subID (on a match). Returns "" otherwise.
func isAggSubReq(frame []byte) (subID string, ok bool) {
	var arr []json.RawMessage
	if err := json.Unmarshal(frame, &arr); err != nil || len(arr) < 2 {
		return "", false
	}
	var typ string
	if json.Unmarshal(arr[0], &typ) != nil || typ != "REQ" {
		return "", false
	}
	if json.Unmarshal(arr[1], &subID) != nil {
		return "", false
	}
	if !strings.HasPrefix(subID, aggSubPrefix) {
		return "", false
	}
	return subID, true
}

// applyViaRelay is the pass-through implementation of NostrSub: it builds a standard nostr REQ from the filter and sends it to the upstream relay ws on the client's behalf.
// Overwrite-style for the same subID (the relay's setListener atomically replaces the listener, §3).
type applyViaRelay struct {
	c *Client // reuses this client's dedicated relay upstream (1:1)
}

func (a applyViaRelay) Apply(subID string, filter aggFilter) error {
	req := []any{"REQ", subID, filter}
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	// Record in reqCache for replay after the relay upstream reconnects (overwrite-style: the same subID is updated, see reqcache.note).
	a.c.reqs.note(b)
	return a.c.Relay.Send(gws.OpcodeText, b)
}

// handleAggSubReq handles an aggregate subscription REQ started by the client (first request).
//
// Flow (§2): look up the pubkey's channel set → fill kinds:[4001]/#p:channel set/limit:0 → send via the overwrite-style Apply.
// Sets up the c.agg state so later channel-set changes can resubscribe with the same subID.
//
// Empty channel set: c.agg must be created (empty channels) and no real REQ is sent (see applySubscription) -
// without c.agg, refreshSubscription would be skipped because c.agg==nil when the user is later added to a channel,
// and the user would receive no messages after joining. With an empty c.agg, the addMember downlink triggers the resubscription that fills it in.
func (r *Router) handleAggSubReq(c *Client, subID string) error {
	pubkey := c.S.Pubkey()
	chans, err := r.channels.GetChannels(context.Background(), pubkey)
	if err != nil {
		return err
	}
	var life uint64
	if c.local != nil {
		life = c.local.openAggLifecycle(subID)
	}
	c.agg = &aggSub{
		subID:    subID,
		channels: toSet(chans),
		epoch:    0,
		life:     life,
	}
	return r.applySubscription(c, subID, life, chans)
}

// applySubscription sends the subscription for a channel set, keeping the "an empty set must not over-reach" rule in exactly one place.
//
//   - Non-empty channel set: send a REQ with #p filled with the channel set (overwrite-style).
//   - Empty channel set: never send ["REQ",{"#p":null/[]...}] - the relay applies no constraint for a missing/null #p,
//     which would degrade into "subscribe to every channel" and over-reach (the user receives messages of channels they are not in, a MOS bug).
//     Send ["CLOSE", subID] instead to clear the old listener of that subID on the relay (it may have been subscribed non-empty before),
//     and remove it from reqCache (so a reconnect does not replay the old REQ). No channel to subscribe to == no channel downlink at all.
func (r *Router) applySubscription(c *Client, subID string, life uint64, chans []string) error {
	// local mode: aggregate subscriptions go into the local index, the three-step refresh protocol lives in aggApplier
	// (empty set = remove, explicit rejection = delete all + CLOSED, unreachable = stay at the intersection), no longer via the relay ws.
	if c.local != nil {
		// Lifecycle registry: no producer available = the lifecycle was already
		// terminated by CLOSE or superseded by a newer lifecycle - this overwrite lost to the revocation and is dropped silently.
		// life MUST be captured by the caller at the moment the update was
		// initiated and carried through: re-reading the
		// current c.agg after the query returns would let a stale result
		// borrow the new lifecycle created by CLOSE + a same-ID REQ and
		// clobber the new subscription with an outdated (even empty) set.
		a := c.local.getAggApplier(subID, life)
		if a == nil {
			return nil
		}
		err := a.applySet(chans)
		if errors.Is(err, errAggApplierStopped) {
			return nil // lost to a kill: the revocation wins, no recreation
		}
		return err
	}
	// shadow mode: aggregate registrations are mirrored in parallel into the shadow index (this path does not go through the HandleFrame tap).
	if r.shadow != nil {
		r.shadow.RegisterAgg(c.S.ID(), subID, chans)
	}
	if len(chans) == 0 {
		closeFrame, err := json.Marshal([]any{"CLOSE", subID})
		if err != nil {
			return err
		}
		c.reqs.note(closeFrame) // remove this subID from the replay cache (reqCache deletes on CLOSE)
		return c.Relay.Send(gws.OpcodeText, closeFrame)
	}
	return r.sub(c).Apply(subID, aggFilter{Kinds: aggKinds(), P: chans, Limit: 0})
}

// refreshSubscription triggers an overwrite-style resubscription when the pubkey's channel set may have changed (§4.2).
//
// Full re-query → skip when unchanged → epoch++ → Apply overwrite (same subID, the relay atomically replaces the listener, §3).
// Serialized by the per-connection mu; epoch is a second safeguard against a late old result overwriting a newer one (§4.5).
// Uses limit:0 (no history replay) → no since fallback is needed at the moment of overwrite; dedup relies on the client's event_id.
func (r *Router) refreshSubscription(c *Client) error {
	agg := c.agg
	if agg == nil {
		return nil // no aggregate subscription started yet, nothing to refresh
	}
	// Capture the lifecycle BEFORE the channel query:
	// this refresh belongs to the lifecycle that was current when it started.
	// If a CLOSE + same-ID REQ land while GetChannels is in flight, the
	// captured life no longer resolves to a producer and the stale result is
	// dropped instead of being applied under the new lifecycle.
	subID, life := agg.subID, agg.life
	pubkey := c.S.Pubkey()
	newChans, err := r.channels.GetChannels(context.Background(), pubkey)
	if err != nil {
		return err
	}
	newSet := toSet(newChans)

	if c.local != nil {
		// local mode: the actually registered set is managed by the applier (including automatic retry after failures); the
		// debounce bookkeeping here would drift from the asynchronous retries - no debounce, no bookkeeping, every
		// refresh is applied directly; lifecycle validity is decided by the registry.
		return r.applySubscription(c, subID, life, setToSlice(newSet))
	}

	agg.mu.Lock()
	defer agg.mu.Unlock()

	if setsEqual(agg.channels, newSet) {
		return nil // debounce: no resubscription when unchanged (§4.6)
	}
	agg.epoch++
	// Empty/non-empty is handled uniformly by applySubscription: when every channel has been left (newSet empty) a CLOSE is sent to stop pushes,
	// not #p:[] - the same "an empty set must not over-reach" rule as the first subscription.
	if err := r.applySubscription(c, subID, life, setToSlice(newSet)); err != nil {
		return err
	}
	agg.channels = newSet
	return nil
}

// sub returns this client's NostrSub implementation (pass-through = send to the relay ws on its behalf).
// When subFactory is non-nil it is used (tests inject a capturing NostrSub), otherwise the pass-through default implementation.
func (r *Router) sub(c *Client) NostrSub {
	if r.subFactory != nil {
		return r.subFactory(c)
	}
	return applyViaRelay{c: c}
}

func toSet(s []string) map[string]bool {
	m := make(map[string]bool, len(s))
	for _, v := range s {
		m[v] = true
	}
	return m
}

func setToSlice(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func setsEqual(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}
