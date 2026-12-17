// Package gateway assembles the connection gateway from its layers (6.2):
// ① conn (connection core, the only holder of client connections),
// ② ingress (upstream entry: routing, send check, aggregate subscription),
// ③ delivery (downstream delivery), and the per-session upstream links.
// ② and ③ never import each other; they meet only here, wired through ①'s
// Session interface. The public surface (NewHandler / ServeHTTP / Drain) is
// unchanged from before the split.
package gateway

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/relayrpc"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/delivery"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/ingress"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/subindex"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/upstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
	"github.com/nbd-wtf/go-nostr"
	"github.com/redis/go-redis/v9"
)

// sbDialFailedLog bounds the lazy / eager SB dial failures: while Switchboard is down every new client fails.
var sbDialFailedLog = logging.NewLimiter(30 * time.Second)

// link is the per-session assembly state: the ② client plus the session's
// upstream links (one relay in ws/shadow mode, none in local mode; one SB,
// dialed at open in eager mode or on the first non-nostr frame in lazy mode).
type link struct {
	client *ingress.Client
	relay  *upstream.Reconnecting
	sb     *upstream.Reconnecting
	sbOnce sync.Once
}

// Handler is the assembled gateway. It keeps the pre-split public surface.
type Handler struct {
	cfg    config.Env
	m      *metrics.Metrics
	core   *conn.Core
	router *ingress.Router
	links  sync.Map       // *conn.Session → *link
	push   *delivery.Push // business-push shard streams; nil unless GW_PUSH_REDIS_URL is set

	// E8 nostr link mode. All nil/false in ws mode.
	localNostr *ingress.LocalNostr // local mode: local subscription index + relay HTTP uplink
	shadow     *subindex.Shadow    // shadow mode: shadow reconciliation
	consumer   *subindex.Consumer  // shadow/local mode: broadcast stream consumer
	consumerM  *subindex.Metrics
	nostrReady atomic.Bool // readiness barrier: in local mode no clients are accepted until Start succeeds; a disconnect while running does not clear it
	stopNostr  context.CancelFunc
	nostrRedis *redis.Client
}

func NewHandler(cfg config.Env, m *metrics.Metrics) *Handler {
	h := &Handler{cfg: cfg, m: m}
	h.router = ingress.NewRouter(ingress.Config{
		ChannelAggMode:        cfg.ChannelAggMode,
		ChannelDBDSN:          cfg.ChannelDBDSN,
		ChannelDBSchema:       cfg.ChannelDBSchema,
		ChannelServiceBaseURL: cfg.ChannelServiceBaseURL,
		SendPermTimeout:       cfg.SendPermTimeout,
		SendPermCacheTTL:      cfg.SendPermCacheTTL,
		SendPermAllowOnError:  cfg.SendPermAllowOnError,
		DebugPayload:          cfg.DebugPayload,
		MaxSBFrameBytes:       cfg.SBMaxFrameBytes,
		ReqCacheMaxSubs:       cfg.ReqCacheMaxSubs,
		ReqCacheMaxBytes:      cfg.ReqCacheMaxBytes,
	}, m)
	h.core = conn.NewCore(conn.Config{
		ClientPingInterval: cfg.ClientPingInterval,
		AcceptRate:         cfg.AcceptRate,
		AcceptBurst:        cfg.AcceptBurst,
		WriteTimeout:       cfg.ClientWriteTimeout,
		EncryptionMode:     cfg.EncryptionMode,
		BotPrivateKey:      cfg.BotPrivateKey,
		MaxFrameBytes:      cfg.ClientMaxFrameBytes,
		FrameRate:          cfg.ClientFrameRate,
		FrameBurst:         cfg.ClientFrameBurst,
	}, m, conn.Hooks{
		Opened:  h.opened,
		Frame:   h.frame,
		Closed:  h.closed,
		Indexed: h.indexed,
	})
	h.initNostrLink(cfg, m)
	if cfg.PushRedisURL != "" {
		p, err := delivery.NewPush(delivery.PushConfig{
			RedisURL: cfg.PushRedisURL, Claim: cfg.PushClaim, LeaseTTL: cfg.PushLeaseTTL, CloseGrace: cfg.PushCloseGrace,
		}, h.core, h.tapPush, m)
		if err != nil {
			logging.Fatal("business push cannot start (GW_PUSH_REDIS_URL)", "err", logmask.Error(err))
		}
		h.push = p
	}
	return h
}

// initNostrLink assembles the E8 components according to GW_NOSTR_LINK_MODE.
// ws mode: nothing is built, nostrReady is always true. A missing required setting is fatal at startup (never a silent downgrade).
func (h *Handler) initNostrLink(cfg config.Env, m *metrics.Metrics) {
	config.ValidateNostrLink(cfg)
	if cfg.NostrLinkMode == "" || cfg.NostrLinkMode == "ws" {
		h.nostrReady.Store(true)
		return
	}

	var tlsCfg *tls.Config
	if cfg.RedisTLS {
		tlsCfg = &tls.Config{}
	}
	rc := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, TLSConfig: tlsCfg})
	h.nostrRedis = rc

	var handle func(evt *nostr.Event, raw []byte)
	var onTruncated func()
	if cfg.NostrLinkMode == "local" {
		ix := subindex.New(cfg.DedupGrace, cfg.DedupCap)
		caller := relayrpc.New(cfg.RelayHTTPBaseURL, cfg.RelayHTTPSecret, cfg.RelayPublishTimeout, cfg.RelayQueryTimeout)
		h.localNostr = ingress.NewLocalNostr(ingress.LocalNostrConfig{Index: ix, Caller: caller, HonorRewrittenFilters: cfg.HonorRewrittenFilters}, m)
		handle = func(evt *nostr.Event, raw []byte) {
			for _, tgt := range ix.Match(evt) {
				ix.DeliverIfGen(tgt.ConnID, tgt.SubID, tgt.Gen, evt.ID, raw)
			}
		}
		onTruncated = func() {
			// Truncation = messages outside the window can no longer be fetched from the stream: tell every online client to resubscribe + pull history.
			h.core.Range(func(s *conn.Session) bool {
				delivery.NoticeTruncated(s)
				return true
			})
		}
		slog.Info("nostr link: local mode, subscription index and relay HTTP uplink", "stream", cfg.NostrStream)
	} else { // shadow
		h.shadow = subindex.NewShadow(16, 10*time.Second)
		h.shadow.OnDiff = func(localOnly bool, kind int, connID uint64, subID, eventID string) {
			dir := "relay_only"
			if localOnly {
				dir = "local_only"
			}
			// sampled reconciliation: bounded by the sampling, each difference is worth a look
			slog.Warn("nostr link shadow: difference between local index and relay", "dir", dir, "kind", kind, "conn", connID, "sub", subID, "event", eventID)
		}
		h.router.WithShadow(h.shadow)
		handle = h.shadow.OnStreamEvent
		slog.Info("nostr link: shadow mode, parallel index and sampled reconciliation", "stream", cfg.NostrStream)
	}
	h.consumerM = &subindex.Metrics{}
	h.consumer = subindex.NewConsumer(subindex.ConsumerConfig{
		Client: rc, Stream: cfg.NostrStream, OnTruncated: onTruncated,
	}, handle, h.consumerM)
	// E8 observability wiring: consumer/index/shadow counters go into the periodic metrics log,
	// only then does shadow acceptance (zero unexplained differences in the sample) have evidence from live traffic.
	m.SetExtraSnapshot(h.e8Snapshot)
}

// e8Snapshot produces the E8 section of the periodic log (shadow/local mode; not registered in ws mode).
func (h *Handler) e8Snapshot() string {
	if h.consumer == nil {
		return ""
	}
	seg := fmt.Sprintf("e8 mode=%s consumer(recv/badenv/resume/recovered/truncated)=%d/%d/%d/%d/%d pos=%s",
		h.cfg.NostrLinkMode,
		h.consumerM.Received.Load(), h.consumerM.UnmarshalFail.Load(), h.consumerM.Resumes.Load(),
		h.consumerM.ResumeRecovered.Load(), h.consumerM.ResumeTruncated.Load(), h.consumer.Pos())
	if h.localNostr != nil {
		ix := h.localNostr.Index()
		seg += fmt.Sprintf(" index(entries/dedup_evict/grace_clear/delivered)=%d/%d/%d/%d", ix.Entries(), ix.DedupEvictions(), ix.GraceClears(), ix.Delivered())
	}
	if h.shadow != nil {
		seg += fmt.Sprintf(" shadow(local_match/relay_deliver/sample_diff/entries)=%d/%d/%d/%d",
			h.shadow.LocalMatches(), h.shadow.RelayDelivers(), h.shadow.SampleDiffs(), h.shadow.Index().Entries())
	}
	return seg
}

// StartNostrLink resolves the stream position and starts the consume loop (fx OnStart; see the readiness barrier).
// A failed first Start = instance not ready: local mode rejects business connections. A brief disconnect while running does not clear readiness
// (so a Redis blip cannot take every instance out at once); that case relies on alerts + a manual mode switch.
func (h *Handler) StartNostrLink(ctx context.Context) error {
	if h.consumer == nil {
		return nil
	}
	if err := h.consumer.Start(ctx); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	h.stopNostr = cancel
	go h.consumer.Run(runCtx)
	if h.shadow != nil {
		go h.shadow.Run(runCtx)
	}
	h.nostrReady.Store(true)
	return nil
}

// StopNostrLink stops the consume loop (fx OnStop - this module registers before server, so it runs only after server
// has drained: online clients keep receiving deliveries during the drain window).
func (h *Handler) StopNostrLink() {
	if h.stopNostr != nil {
		h.stopNostr()
	}
	if h.nostrRedis != nil {
		_ = h.nostrRedis.Close()
	}
}

// sbViaHeader / sbViaGateway mark the gateway's SB upstream dials (SB:
// internal/service/switchboard_pushstream.go, same values).
const (
	sbViaHeader  = "X-Mosavi-Via"
	sbViaGateway = "ws-gateway"
)

// indexed keeps the push registry in step with ①'s pubkey index.
func (h *Handler) indexed(pubkey string) {
	if h.push != nil {
		h.push.Touch(pubkey)
	}
}

// tapPush gives business pushes the same side effects onDown gives SB
// downlink frames: payload debug logging, and the legacy channel-aggregate
// refresh that sniffs channel-chat frames (legacy mode, the default).
func (h *Handler) tapPush(s *conn.Session, b []byte) {
	if h.cfg.DebugPayload {
		s.Log().Debug("payload down", "src", "push", "bytes", len(b))
	}
	if v, ok := h.links.Load(s); ok {
		h.router.MaybeRefreshOnMemberEvent(v.(*link).client, "sb", b)
	}
}

// WithChannelSource injects the legacy channel-set data source and enables channel aggregate subscription. Returns h for chaining.
func (h *Handler) WithChannelSource(cs ingress.ChannelSource) *Handler {
	h.router.WithChannelSource(cs)
	return h
}

func (h *Handler) hb() upstream.Heartbeat {
	return upstream.Heartbeat{
		PingInterval:     h.cfg.UpstreamPingInterval,
		Deadline:         h.cfg.UpstreamDeadline,
		ReconnectBackoff: h.cfg.UpstreamReconnectBackoff,
	}
}

// opened (① → assembly layer): builds the relay upstream + ② state for a new session; SB is built eager/lazy.
// If it returns an error, ① rejects the client with 1011.
func (h *Handler) opened(s *conn.Session) error {
	lk := &link{}

	// Upstream downlink → ③: graded by frame class, then written back to the client serially through ①'s single writer.
	// Keeping the legacy channel aggregate subscription fresh: every channel-chat frame in the SB downlink triggers a
	// re-read of the channel set (②) - ② and ③ do not depend on each other, this link exists only in the assembly layer. In watch mode there is no data source, so nothing is triggered.
	onDown := func(opcode gws.Opcode, data []byte, src string) {
		if h.cfg.DebugPayload {
			s.Log().Debug("payload down", "src", src, "bytes", len(data))
		}
		h.router.MaybeRefreshOnMemberEvent(lk.client, src, data)
		if src == "relay" {
			// A CLOSED from the relay ends that subscription: it leaves the REQ replay cache.
			lk.client.NoteRelayFrame(data)
		}
		if h.shadow != nil && src == "relay" {
			// shadow mode: actual deliveries are fed to the reconciler (EOSE confirms a subscription / EVENT records one delivery).
			h.shadow.OnRelayFrame(s.ID(), data)
		}
		delivery.ToSession(s, opcode, data, src)
	}

	// The SB upstream carries a marker header: SB uses it to tell connections via the gateway from direct clients and consumes the shard stream pushes only on behalf of the latter.
	sbHeader := s.Header().Clone()
	sbHeader.Set(sbViaHeader, sbViaGateway)

	// The SB upstream is established lazily (ensureSB). On failure it returns nil and does not affect the relay;
	// as with the relay, an SB failure does not close the client.
	ensureSB := func() upstream.Link {
		lk.sbOnce.Do(func() {
			sb, err := upstream.NewReconnecting("sb", h.cfg.SBURL, sbHeader, h.hb(), onDown, nil, h.m, s.TraceID())
			if err != nil {
				// this client stays without Switchboard until it reconnects; the relay path is unaffected
				s.Log().Debug("switchboard dial failed", "err", logmask.Error(err))
				sbDialFailedLog.Warn(nil, "switchboard dial failed, client continues without switchboard", "err", logmask.Error(err))
				return
			}
			lk.sb = sb
		})
		if lk.sb == nil {
			return nil // explicit nil interface: avoids the non-nil interface trap of (*Reconnecting)(nil)
		}
		return lk.sb
	}

	// Build the ② client BEFORE dialing: the relay read/reconnect goroutines
	// (started inside NewReconnecting) capture lk.client via onDown and the
	// replay hook, so it must be fully assigned first (no late binding race).
	lk.client = h.router.NewClient(s, nil, ensureSB)

	// local mode: no per-session relay ws is built, nostr frames are handled by the local uplink.
	// Readiness barrier: an instance whose consumer position is not ready accepts no clients (it would necessarily give incomplete service).
	if h.localNostr != nil {
		if !h.nostrReady.Load() {
			return &conn.RejectError{Reason: "nostr link not ready"}
		}
		lk.client.StartLocal(h.localNostr)
		h.links.Store(s, lk)
		sbMode := "lazy"
		if h.cfg.SBEager {
			ensureSB()
			sbMode = "eager"
		}
		// per connection: DEBUG (opened / closed counts are in the 30 s metrics line)
		s.Log().Debug("client connected", "nostr_link", "local", "sb", sbMode, "encrypted", s.Encrypted())
		return nil
	}

	// Relay upstream with auto-reconnect + REQ replay. An upstream outage
	// never closes the client: reconnect retries forever with
	// capped backoff, the client stays connected in degraded mode.
	relay, err := upstream.NewReconnecting("relay", h.cfg.RelayURL, s.Header(), h.hb(), onDown,
		func(send func(gws.Opcode, []byte) error) { lk.client.Replay(send) }, h.m, s.TraceID())
	if err != nil {
		// the client gets the fixed reason; the cause is logged once by the core ("client open rejected")
		return &conn.RejectError{Reason: "relay upstream unavailable", Cause: err}
	}
	lk.relay = relay
	// Frames only start flowing after Opened returns (gws calls OnOpen before
	// the read loop), so HandleFrame always sees Relay set.
	lk.client.Relay = relay
	h.links.Store(s, lk)

	//   eager (default): build SB immediately, so Switchboard sees the user online for the whole connection.
	//     lazy: built only when the first non-nostr frame arrives.
	sbMode := "lazy"
	if h.cfg.SBEager {
		ensureSB()
		sbMode = "eager"
	}
	s.Log().Debug("client connected", "nostr_link", "relay", "sb", sbMode, "encrypted", s.Encrypted())
	return nil
}

// frame (① → ②): the decrypted uplink frame is handed to the ② router.
func (h *Handler) frame(s *conn.Session, opcode gws.Opcode, b []byte) {
	if v, ok := h.links.Load(s); ok {
		h.router.HandleFrame(v.(*link).client, opcode, b)
	}
}

// closed (① → assembly layer): tears down the upstream links when the session closes.
func (h *Handler) closed(s *conn.Session) {
	v, ok := h.links.LoadAndDelete(s)
	if !ok {
		return
	}
	lk := v.(*link)
	lk.client.CloseWatches()
	lk.client.CloseLocal()
	if h.shadow != nil {
		h.shadow.RemoveConn(s.ID())
	}
	if lk.relay != nil {
		lk.relay.Close()
	}
	// Wait out any in-flight first SB dial (lazy mode): sync.Once blocks
	// until the running Do returns, so lk.sb is final after this line and a
	// just-established SB link cannot slip past the close below.
	lk.sbOnce.Do(func() {})
	if lk.sb != nil {
		lk.sb.Close()
	}
}

// ServeHTTP upgrades client connections (delegates to ①, which applies the
// draining and accept-rate gates before the upgrade).
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.core.ServeHTTP(w, r) }

// Draining reports whether the gateway is shedding connections for shutdown.
func (h *Handler) Draining() bool { return h.core.Draining() }

// Drain sheds all client connections for a rolling restart.
func (h *Handler) Drain(ctx context.Context, window time.Duration) int {
	return h.core.Drain(ctx, window)
}
