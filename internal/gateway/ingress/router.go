// Package ingress is the upstream entry (②): it routes decrypted client
// frames by a prefix allow-list (nostr → relay ws or the local-mode uplink,
// everything else → SB), runs the channel send-permission check and the aggregate
// subscription, and keeps the REQ replay cache (ws/shadow mode).
// It touches the client only through the Conn interface (① enforces the
// single-writer/backpressure/encryption constraints behind it).
package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/channelwatch"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/frame"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/subindex"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/upstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
	"github.com/nbd-wtf/go-nostr"
)

// Conn is the slice of the connection core (①) that ② is allowed to see.
// *conn.Session satisfies it.
type Conn interface {
	Send(opcode gws.Opcode, data []byte, class conn.Class, src string)
	// TrySend is Send with the queue-acceptance result (local mode: the
	// subindex records handover-dedup state only on true).
	TrySend(opcode gws.Opcode, data []byte, class conn.Class, src string) bool
	// ID is the session's process-unique id (subindex key).
	ID() uint64
	// Close closes the client connection (local mode: subscription-lane
	// overflow must not drop revocations, so the connection goes instead).
	Close()
	// CloseWith closes the client connection with a WebSocket close code and reason (e.g. 1009 for a frame that is
	// too large for Switchboard).
	CloseWith(code uint16, reason string)
	// Log is the connection's logger (trace id and masked pubkey attached).
	Log() *slog.Logger
	Header() http.Header
	Pubkey() string
	RemoteAddr() string
}

// Client is the per-connection ingress state, built by the assembly layer
// at session open.
type Client struct {
	S        Conn
	Relay    upstream.Link
	EnsureSB func() upstream.Link

	reqs *reqCache
	// reqCacheFull is set the first time a REQ did not fit the replay cache (logged once per connection).
	reqCacheFull atomic.Bool
	agg          *aggSub // legacy channel aggregate subscription state (non-nil only after the client starts a channel-agg- REQ)
	mu           sync.Mutex
	watches      map[string]*channelWatch
	closed       bool

	// local is this connection's local-mode uplink state; nil in ws/shadow mode.
	local *localConn
}

// Process-wide limits for lines that an outage (relay, Switchboard, channel service, channel database) or overload
// repeats once per frame or per client connection.
var (
	relayUplinkLog   = logging.NewLimiter(30 * time.Second)
	sbUplinkLog      = logging.NewLimiter(30 * time.Second)
	reqCacheFullLog  = logging.NewLimiter(30 * time.Second)
	aggFailLog       = logging.NewLimiter(30 * time.Second)
	watchFailLog     = logging.NewLimiter(30 * time.Second)
	localOverloadLog = logging.NewLimiter(30 * time.Second)
	historyFailLog   = logging.NewLimiter(30 * time.Second)
	admissionLog     = logging.NewLimiter(30 * time.Second)
	rewrittenLog     = logging.NewLimiter(30 * time.Second)
)

// NewClient builds the ingress state for one session.
func NewClient(s Conn, relay upstream.Link, ensureSB func() upstream.Link) *Client {
	return &Client{S: s, Relay: relay, EnsureSB: ensureSB, reqs: newReqCache(0, 0), watches: make(map[string]*channelWatch)}
}

// NewClient builds the ingress state for one session with the router's REQ replay cache bounds.
func (r *Router) NewClient(s Conn, relay upstream.Link, ensureSB func() upstream.Link) *Client {
	c := NewClient(s, relay, ensureSB)
	c.reqs = newReqCache(r.cfg.ReqCacheMaxSubs, r.cfg.ReqCacheMaxBytes)
	return c
}

// NoteRelayFrame looks at one relay downlink frame: a ["CLOSED", <sub>, …] means the relay ended (or refused) that
// subscription, so it leaves the replay cache and is not replayed after a relay reconnect.
func (c *Client) NoteRelayFrame(data []byte) {
	if !frame.HasJSONArrayHead(data, "CLOSED") {
		return
	}
	var arr []json.RawMessage
	if json.Unmarshal(data, &arr) != nil || len(arr) < 2 {
		return
	}
	var subID string
	if json.Unmarshal(arr[1], &subID) != nil {
		return
	}
	c.reqs.forget(subID)
}

// noteREQ records a REQ / CLOSE in the replay cache; a REQ that does not fit is logged once per connection and counted.
func (r *Router) noteREQ(c *Client, b []byte) {
	if !c.reqs.note(b) {
		return
	}
	if r.m != nil {
		r.m.ReqCacheFull.Add(1)
	}
	if c.reqCacheFull.CompareAndSwap(false, true) {
		// once per connection at DEBUG; counted (reqcache_full) and one WARN per 30 s over all connections
		c.S.Log().Debug("REQ replay cache full: further new REQs are forwarded but not replayed after a relay reconnect",
			"max_subs", c.reqs.maxSubs, "max_bytes", c.reqs.maxBytes)
		reqCacheFullLog.Warn(c.S.Log(), "REQ replay cache full: further new REQs are forwarded but not replayed after a relay reconnect",
			"max_subs", c.reqs.maxSubs, "max_bytes", c.reqs.maxBytes)
	}
}

// Replay re-sends the cached active REQs (relay reconnect hook).
func (c *Client) Replay(send func(gws.Opcode, []byte) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	old := make([]*channelWatch, 0, len(c.watches))
	for _, w := range c.watches {
		old = append(old, w)
	}
	// The aggregate listener on the old connection was destroyed with it: no cleanup, no inheritance; the full state is requested again for the new connection.
	for _, w := range old {
		c.stopWatchLocked(w, false)
		c.startWatchLocked(w.router, w.subID, nil)
	}
	replayed := c.reqs.snapshot()
	for _, f := range replayed {
		if err := send(gws.OpcodeText, f); err != nil {
			c.S.Log().Debug("relay REQ replay failed", "err", logmask.Error(err))
		}
	}
	c.S.Log().Debug("relay REQs replayed", "count", len(replayed))
}

// aggModeWatch selects the channel-service watch endpoint; any other value uses legacy (rollout switch).
const aggModeWatch = "watch"

// Config is the ingress slice of config.Env.
type Config struct {
	ChannelAggMode        string
	ChannelDBDSN          string
	ChannelDBSchema       string
	ChannelServiceBaseURL string
	SendPermTimeout       time.Duration
	SendPermCacheTTL      time.Duration
	// SendPermAllowOnError (GW_SEND_PERM_ON_ERROR=allow) lets a channel EVENT through when its send permission cannot
	// be checked (channel service unreachable, timeout, 5xx, unparsable answer, open breaker, unknown sender). Off
	// (default): such an event is refused with "blocked: channel permission check unavailable".
	SendPermAllowOnError bool
	DebugPayload         bool
	// MaxSBFrameBytes bounds a frame forwarded to Switchboard (GW_SB_MAX_FRAME_BYTES); a larger one closes the client
	// with 1009 instead of being forwarded. <= 0 = no gateway-side bound.
	MaxSBFrameBytes int
	// ReqCacheMaxSubs / ReqCacheMaxBytes bound the per-connection REQ replay cache (GW_REQ_CACHE_MAX_SUBS /
	// GW_REQ_CACHE_MAX_BYTES); <= 0 = the defaults.
	ReqCacheMaxSubs  int
	ReqCacheMaxBytes int
}

// Router routes client frames and owns the ② data sources.
type Router struct {
	cfg         Config
	m           *metrics.Metrics
	watchClient *http.Client
	watchSlots  chan struct{}
	// healthyAfter: the watch stream must last this long before the reconnect backoff is reset, to prevent a "drops as soon as established" loop from hammering the channel service.
	// cleanupGrace: grace period after the stream ends during which the old Relay subscription is kept waiting for a new ready to overwrite it atomically; the cleanup frame is sent only if it is still not rebuilt after the timeout.
	healthyAfter time.Duration
	cleanupGrace time.Duration
	// channels is the channel-set data source of the legacy channel aggregate subscription; nil means disabled,
	// and REQs with the channel-agg- prefix degrade to plain pass-through. Always nil in watch mode.
	channels ChannelSource
	// sendPerm is the data source of the channel send-permission check; nil means the send check is disabled,
	// and channel EVENTs degrade to plain pass-through (safe for gradual rollout).
	sendPerm SendPermSource
	// subFactory is injected by tests: replaces the default applyViaRelay (sending to the relay ws) with a capturing NostrSub.
	// nil in production.
	subFactory func(*Client) NostrSub
	// A non-nil shadow means shadow mode: the ws link serves as usual, and subscription registrations are written in parallel
	// into the shadow index for sampled reconciliation; always nil in local mode.
	shadow *subindex.Shadow
}

// WithShadow injects the shadow reconciler (shadow-mode assembly). Returns r for chaining.
func (r *Router) WithShadow(s *subindex.Shadow) *Router {
	r.shadow = s
	return r
}

// NewRouter wires the ② data sources from config (mirrors the old NewHandler
// behavior: missing config disables a feature instead of failing startup).
func NewRouter(cfg Config, m *metrics.Metrics) *Router {
	r := &Router{cfg: cfg, m: m, watchClient: watchHTTPClient(), watchSlots: make(chan struct{}, watchConnectSlots), healthyAfter: channelwatch.IdleTimeout, cleanupGrace: channelwatch.IdleTimeout}
	if cfg.ChannelAggMode == aggModeWatch {
		slog.Info("channel aggregate subscription via channel-service watch")
	} else if cfg.ChannelDBDSN != "" {
		// legacy: a channel database DSN is configured → enable channel aggregate subscription. If the DB cannot be reached, log and degrade.
		schema := cfg.ChannelDBSchema
		if schema == "" {
			schema = config.DefaultChannelDBSchema
		}
		cs, err := newDBChannelSource(cfg.ChannelDBDSN, schema)
		if err != nil {
			// the driver error can quote the DSN (password included) or the server address: sanitised
			slog.Warn("channel db unavailable, aggregate subscription disabled", "schema", schema, "err", logmask.Error(err))
		} else {
			r.channels = cs
			slog.Info("channel aggregate subscription enabled (legacy db source)", "schema", schema)
		}
	}
	// A channel-service address is configured → enable the channel send-permission check. Empty → disabled.
	// Decorator order: cache -> breaker -> HTTP.
	if base := newHTTPSendPermSource(cfg.ChannelServiceBaseURL, cfg.SendPermTimeout); base != nil {
		src := SendPermSource(newBreakerSendPermSource(base))
		if cfg.SendPermCacheTTL > 0 {
			src = newCachedSendPermSource(src, cfg.SendPermCacheTTL)
			slog.Info("channel send-permission check enabled", "channel_service", logmask.URL(cfg.ChannelServiceBaseURL),
				"cache_ttl", cfg.SendPermCacheTTL.String(), "breaker", true)
		} else {
			slog.Info("channel send-permission check enabled", "channel_service", logmask.URL(cfg.ChannelServiceBaseURL),
				"cache_ttl", "off", "breaker", true)
		}
		r.sendPerm = src
	}
	return r
}

// WithChannelSource injects the legacy channel-set data source and enables channel aggregate subscription. Returns r for chaining.
func (r *Router) WithChannelSource(cs ChannelSource) *Router {
	r.channels = cs
	return r
}

// HandleFrame routes one decrypted upstream-bound client frame.
// Routing: only nostr allow-list frames (["REQ"/["EVENT"/["EVENTS"/["CLOSE"/["COUNT"/["AUTH") go to the relay;
// everything else (non-nostr [ frames such as ["AcceptCall", { JSON, short strings ping/pong/SyncCall) goes to SB.
func (r *Router) HandleFrame(c *Client, opcode gws.Opcode, b []byte) {
	if isNostrUpstreamFrame(b) {
		if r.cfg.DebugPayload {
			c.S.Log().Debug("payload up", "dst", "relay", "bytes", len(b))
		}
		if r.cfg.ChannelAggMode == aggModeWatch {
			if kind, id := subscriptionFrame(b); kind == "REQ" {
				r.m.FramesRelay.Add(1)
				r.startWatch(c, id)
				return
			} else if kind == "CLOSE" {
				c.CancelWatch(id)
				return
			}
		} else if subID, ok := isAggSubReq(b); ok && r.channels != nil {
			// legacy channel aggregate subscription: for a REQ whose subId starts with channel-agg-, the gateway looks up the channel set on the client's behalf,
			// fills #p and sends it (overwrite-style). Enabled only when a ChannelSource is injected.
			r.m.FramesRelay.Add(1)
			if err := r.handleAggSubReq(c, subID); err != nil {
				// channel database / relay errors: one WARN per 30 s over all connections
				c.S.Log().Debug("channel-agg REQ failed", "sub", subID, "err", logmask.Error(err))
				aggFailLog.Warn(c.S.Log(), "channel-agg REQ failed", "sub", subID, "err", logmask.Error(err))
			}
			return
		}
		// Channel send-permission check: channel EVENTs (kind=4001) are checked for send permission; on failure
		// ["OK", id, false, "blocked: <reason>"] is returned and the frame is not forwarded to the relay.
		if !r.checkChannelSend(c, b) {
			return // blocked (OK=false already enqueued); not forwarded to the relay, REQ not cached
		}
		r.m.FramesRelay.Add(1)
		// shadow mode: direct REQ/CLOSE are registered in parallel into the shadow index (the taps of the aggregate path
		// are in applySubscription and the watch read - they do not pass through here).
		if r.shadow != nil && c.local == nil {
			r.shadowTapFrame(c, b)
		}
		// local mode: nostr frames are handled locally (admission/index/HTTP uplink); there is no longer
		// a per-session relay ws; the REQ replay cache only serves relay reconnects in ws mode, local does not record.
		if c.local != nil {
			c.HandleLocalFrame(b)
			return
		}
		// Record REQ/CLOSE in the cache for replay after the relay upstream reconnects.
		r.noteREQ(c, b)
		if err := c.Relay.Send(opcode, b); err != nil {
			r.uplinkDropped(c, "relay", err)
		}
		return
	}

	// Everything else goes to SB (ping/pong/SyncCall are part of the Switchboard protocol and handled by SB).
	if r.cfg.DebugPayload {
		c.S.Log().Debug("payload up", "dst", "sb", "bytes", len(b))
	}
	if r.cfg.MaxSBFrameBytes > 0 && len(b) > r.cfg.MaxSBFrameBytes {
		// Switchboard writes every client frame into a shared Redis stream: a frame above its limit is not forwarded,
		// and the client is told with the standard "message too big" close code.
		if r.m != nil {
			r.m.SBFramesTooLarge.Add(1)
		}
		c.S.Log().Debug("client frame for switchboard too large, closing with 1009", "bytes", len(b), "max", r.cfg.MaxSBFrameBytes)
		c.S.CloseWith(1009, "frame too large")
		return
	}
	r.m.FramesSB.Add(1)
	sb := c.EnsureSB()
	if sb == nil {
		r.uplinkDropped(c, "sb", upstream.ErrDown)
		return
	}
	if err := sb.Send(opcode, b); err != nil {
		r.uplinkDropped(c, "sb", err)
	}
}

// uplinkDropped handles a client frame that could not be forwarded (the upstream link is down or reconnecting, or
// the write failed): DEBUG per frame, counted (uplink_dropped in the metrics line), one WARN per 30 s per upstream
// over all connections.
func (r *Router) uplinkDropped(c *Client, dst string, err error) {
	lim := relayUplinkLog
	if r.m != nil {
		if dst == "sb" {
			r.m.UplinkDroppedSB.Add(1)
		} else {
			r.m.UplinkDroppedRelay.Add(1)
		}
	}
	if dst == "sb" {
		lim = sbUplinkLog
	}
	c.S.Log().Debug("client frame dropped, upstream unavailable", "dst", dst, "err", logmask.Error(err))
	lim.Warn(nil, "client frames dropped, upstream unavailable", "dst", dst, "err", logmask.Error(err))
}

// checkChannelSend performs the channel send-permission check on channel message EVENTs (kind=4001).
//
// Returns true to allow (the caller goes on passing it to the relay); false means blocked (OK=false already enqueued).
// Allowed: disabled / not a channel EVENT / check passed / check unavailable with GW_SEND_PERM_ON_ERROR=allow.
// Blocked: denied by the channel service / a rejected check (any well-formed answer that is not an allow) / a p tag
// that is not a channel id / check unavailable (default, also while the breaker is open) / unknown sender (default).
func (r *Router) checkChannelSend(c *Client, b []byte) bool {
	if r.sendPerm == nil {
		return true // disabled, pass through
	}
	id, channelID, ok := parseChannelEvent(b)
	if !ok {
		return true // not a channel EVENT, pass through
	}
	if !isChannelID(channelID) {
		// Cannot be a channel: refused without calling the channel service (never feeds the breaker).
		return r.blockSend(c, id, channelID, sendPermInvalidReason)
	}
	pubkey := c.S.Pubkey()
	if pubkey == "" {
		// Sender unknown: the check cannot be made.
		return r.sendPermUnavailable(c, id, channelID, errors.New("sendperm: no sender pubkey"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.SendPermTimeout)
	defer cancel()
	permStart := time.Now()
	allowed, reason, err := r.sendPerm.CheckSend(ctx, channelID, pubkey)
	// Breaker fast-fails are excluded from latency (near-zero samples dilute the average); counted separately.
	if r.m != nil && !errors.Is(err, errBreakerOpen) {
		r.m.ObserveSendPermLatency(time.Since(permStart))
	}
	switch {
	case err != nil && errors.Is(err, errSendPermRejected):
		c.S.Log().Debug("send permission: check rejected", "err", logmask.Error(err))
		return r.blockSend(c, id, channelID, sendPermRejectedReason)
	case err != nil:
		return r.sendPermUnavailable(c, id, channelID, err)
	case allowed:
		if r.m != nil {
			r.m.SendPermAllowed.Add(1)
		}
		return true
	default:
		return r.blockSend(c, id, channelID, reason)
	}
}

// sendPermUnavailable applies GW_SEND_PERM_ON_ERROR when the check could not be answered: deny by default, allow only
// when explicitly configured.
func (r *Router) sendPermUnavailable(c *Client, id, channelID string, err error) bool {
	if r.m != nil {
		if errors.Is(err, errBreakerOpen) {
			r.m.SendPermBreakerOpen.Add(1)
		} else {
			r.m.SendPermFallback.Add(1)
		}
	}
	// per message while the channel service is down: DEBUG; the breaker logs OPEN / CLOSED and the metrics line counts
	// fallback / breaker_open
	if r.cfg.SendPermAllowOnError {
		c.S.Log().Debug("send permission: check unavailable, allowed (GW_SEND_PERM_ON_ERROR=allow)", "err", logmask.Error(err))
		return true
	}
	c.S.Log().Debug("send permission: check unavailable, blocked", "err", logmask.Error(err))
	return r.blockSend(c, id, channelID, sendPermUnavailableReason)
}

// blockSend replies OK=false and keeps the event from the relay.
func (r *Router) blockSend(c *Client, id, channelID, reason string) bool {
	if r.m != nil {
		r.m.SendPermDenied.Add(1)
	}
	c.S.Send(gws.OpcodeText, buildOKFalse(id, "blocked: "+reason), conn.Noticeable, "gateway")
	c.S.Log().Debug("send permission: blocked", "channel", logmask.Pubkey(channelID), "reason", reason)
	return false
}

// shadowTapFrame mirrors direct REQ/CLOSE into the shadow index (parse failures are skipped silently -
// the real relay answers those with a NOTICE, and reconciliation only cares about successfully registered subscriptions).
func (r *Router) shadowTapFrame(c *Client, b []byte) {
	var arr []json.RawMessage
	if json.Unmarshal(b, &arr) != nil || len(arr) < 2 {
		return
	}
	var typ, id string
	if json.Unmarshal(arr[0], &typ) != nil || json.Unmarshal(arr[1], &id) != nil || id == "" {
		return
	}
	switch typ {
	case "REQ":
		if len(arr) < 3 {
			return
		}
		filters := make(nostr.Filters, len(arr)-2)
		for i, raw := range arr[2:] {
			if json.Unmarshal(raw, &filters[i]) != nil {
				return
			}
		}
		r.shadow.Register(c.S.ID(), id, filters)
	case "CLOSE":
		r.shadow.Remove(c.S.ID(), id)
	}
}

// buildOKFalse builds a nostr ["OK", <id>, false, <message>] frame (NIP-01).
func buildOKFalse(id, message string) []byte {
	arr := []any{"OK", id, false, message}
	b, err := json.Marshal(arr)
	if err != nil {
		// id/message are plain strings, so Marshal cannot fail; the fallback returns the simplest form.
		return []byte(`["OK","",false,"blocked"]`)
	}
	return b
}
