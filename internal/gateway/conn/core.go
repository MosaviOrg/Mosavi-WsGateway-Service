// Package conn is the connection core (①): the only module that holds
// client connections and their state. Everything else (② ingress, ③
// delivery) touches a client exclusively through *Session / *Core methods,
// so the single-writer, backpressure and link-encryption constraints are
// enforced by package boundaries, not by convention (P5).
package conn

import (
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/transport"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// openRejectedLog bounds the "client open rejected" lines: while the relay is down every connecting client is
// rejected.
var openRejectedLog = logging.NewLimiter(30 * time.Second)

// RejectError is returned by Hooks.Opened to reject a client: Reason is the close reason sent to the client (a fixed
// text), Cause is only logged.
type RejectError struct {
	Reason string
	Cause  error
}

func (e *RejectError) Error() string { return e.Reason }
func (e *RejectError) Unwrap() error { return e.Cause }

const (
	sessionStateKey   = "gw_state"
	sessionHeaderKey  = "gw_client_header"
	sessionTraceIDKey = "gw_trace_id"
	sessionEncKeyKey  = "gw_enc_key" // AES session key extracted in the handshake ([]byte, encrypted sessions only)
)

// headerContentEK is the name of the handshake header carrying the NIP44-wrapped AES session key.
const headerContentEK = "X-Content-ek"

// Client auth headers forwarded to the upstream (the SB upgrade needs Pubkey + Device-Id; the signature was already verified by the front Mosavi-Gateway-Service).
// Token-Id identifies this login; closing connections by login matches on it (delivery.CloseLogin).
var forwardedAuthHeaders = []string{"Pubkey", "Device-Id", "Token-Id", "Timestamp", "Sign", "User-Agent"}

// Config is the connection core's tuning knobs (a slice of config.Env kept
// here verbatim so conn does not import the config package).
type Config struct {
	ClientPingInterval time.Duration
	AcceptRate         int
	AcceptBurst        int
	EncryptionMode     string // off / optional / required
	BotPrivateKey      string
	WriterBuf          int           // per-connection write queue size (0 = default 256)
	WriteTimeout       time.Duration // per-write deadline (0 = transport default)
	// MaxFrameBytes is the largest client frame read (gws ReadMaxPayloadSize); a larger one closes the connection
	// with 1009 before its payload is read. <= 0 = DefaultMaxFrameBytes.
	MaxFrameBytes int
	// FrameRate / FrameBurst: per-connection token bucket on client frames; over the rate the read loop waits
	// (see frameLimiter). FrameRate <= 0 = no limit.
	FrameRate  int
	FrameBurst int
}

// DefaultMaxFrameBytes is the client frame limit when Config.MaxFrameBytes is not set.
const DefaultMaxFrameBytes = 4 << 20

// Hooks are the assembly-layer callbacks. Opened builds the session's
// upstream links (② side); returning an error rejects the client (1011).
// Frame hands one decrypted upstream-bound frame to the ingress router.
// Closed tears down whatever Opened built. For one session, Frame and
// Closed are only called after Opened returned; Frame runs on the session's
// read loop while Closed may run concurrently on another goroutine (drain,
// writer failure) — Closed is invoked exactly once.
// Indexed reports that a pubkey's local session set changed (one session
// added or removed; read the new state with SessionsOf). It may run with a
// session's lifecycle lock held, so it must not block.
type Hooks struct {
	Opened  func(s *Session) error
	Frame   func(s *Session, opcode gws.Opcode, data []byte)
	Closed  func(s *Session)
	Indexed func(pubkey string)
}

// Core owns every client connection of this gateway instance.
type Core struct {
	cfg   Config
	m     *metrics.Metrics
	hooks Hooks

	sessions sync.Map // *Session → struct{}
	nextID   atomic.Uint64
	draining atomic.Bool
	accept   *acceptLimiter

	// byPubkey indexes registered sessions by lowercased pubkey so business
	// pushes (③) find a user's local connections.
	pkMu     sync.Mutex
	byPubkey map[string]map[*Session]struct{}
}

func NewCore(cfg Config, m *metrics.Metrics, hooks Hooks) *Core {
	if cfg.WriterBuf <= 0 {
		cfg.WriterBuf = 256
	}
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = DefaultMaxFrameBytes
	}
	return &Core{cfg: cfg, m: m, hooks: hooks, accept: newAcceptLimiter(cfg.AcceptRate, cfg.AcceptBurst),
		byPubkey: make(map[string]map[*Session]struct{})}
}

// SessionsOf returns a snapshot of pubkey's live sessions on this instance.
func (c *Core) SessionsOf(pubkey string) []*Session {
	c.pkMu.Lock()
	defer c.pkMu.Unlock()
	set := c.byPubkey[strings.ToLower(pubkey)]
	out := make([]*Session, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	return out
}

// indexPubkey adds s to (or removes it from) the pubkey index.
func (c *Core) indexPubkey(s *Session, add bool) {
	pk := strings.ToLower(s.Pubkey())
	if pk == "" {
		return
	}
	c.pkMu.Lock()
	set := c.byPubkey[pk]
	if add {
		if set == nil {
			set = make(map[*Session]struct{})
			c.byPubkey[pk] = set
		}
		set[s] = struct{}{}
	} else {
		delete(set, s)
		if len(set) == 0 {
			delete(c.byPubkey, pk)
		}
	}
	c.pkMu.Unlock()
	if c.hooks.Indexed != nil {
		c.hooks.Indexed(pk)
	}
}

// Range visits every live session.
func (c *Core) Range(f func(s *Session) bool) {
	c.sessions.Range(func(k, _ any) bool { return f(k.(*Session)) })
}

// Draining reports whether the gateway is shedding connections for shutdown.
func (c *Core) Draining() bool { return c.draining.Load() }

// Drain sheds all client connections for a rolling restart: it
// flips the draining flag (new upgrades get 503, health checks fail so the
// load balancer reroutes), then closes existing clients one by one spread over the
// window. Returns the number of clients closed. When ctx ends early the
// remaining clients are closed immediately.
func (c *Core) Drain(ctx context.Context, window time.Duration) int {
	c.draining.Store(true)
	var all []*Session
	c.Range(func(s *Session) bool { all = append(all, s); return true })
	if len(all) == 0 {
		return 0
	}
	// Each close runs in its own goroutine: WriteClose has no write deadline
	// in gws, so a stuck socket must not stall the rest of the drain (and
	// blow the fx stop budget).
	closeOne := func(s *Session) {
		go func() {
			// 1001 Going Away: the client should reconnect (it will land on
			// another instance since this one is already out of the load balancer).
			c.closeSession(s, 1001, []byte("server restarting"))
		}()
	}
	step := window / time.Duration(len(all))
	for i, s := range all {
		if i > 0 && step > 0 {
			select {
			case <-ctx.Done():
				for _, q := range all[i:] {
					closeOne(q)
				}
				return len(all)
			case <-time.After(step):
			}
		}
		closeOne(s)
	}
	// Catch clients that raced past the draining flag while we snapshotted.
	c.Range(func(s *Session) bool { closeOne(s); return true })
	return len(all)
}

func (c *Core) encMode() string {
	if c.cfg.BotPrivateKey == "" {
		return "off" // safe for gradual rollout: a misconfiguration must not make required reject every connection
	}
	return c.cfg.EncryptionMode
}

// ServeHTTP upgrades a client connection (gin mounts this on /ws).
func (c *Core) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// While draining (rolling restart) new connections belong on the other
	// instances; the load balancer stops routing here once health checks go 503 too.
	if c.draining.Load() {
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	if !c.accept.allow() {
		c.m.AcceptRejected.Add(1)
		// Jittered hint so clients that honor it do not come back in lockstep.
		w.Header().Set("Retry-After", strconv.Itoa(1+rand.Intn(5)))
		http.Error(w, "too many new connections", http.StatusServiceUnavailable)
		return
	}
	ws, err := c.upgrader().Upgrade(w, r)
	if err != nil {
		http.Error(w, "upgrade failed", http.StatusInternalServerError)
		return
	}
	go logging.ReadLoop(ws, slog.Default().With("trace_id", loadTraceID(ws)), "client")
}

// connLog returns the logger of a client connection (the session's, or one with the trace id before OnOpen).
func connLog(ws *gws.Conn) *slog.Logger {
	if s, ok := loadSession(ws); ok {
		return s.Log()
	}
	return slog.Default().With("trace_id", loadTraceID(ws))
}

func (c *Core) upgrader() *gws.Upgrader {
	// WSEvent: a panic in a callback is logged with its stack and closes only that connection.
	return gws.NewUpgrader(logging.WSEvent{Inner: c, Log: connLog, Name: "client"}, &gws.ServerOption{
		Recovery: logging.GWSRecovery,
		Logger:   logging.GWSLogger{},
		// Bound every client frame: gws checks the frame header (and the running total of a fragmented message)
		// before reading the payload, and closes with 1009 when it is larger.
		ReadMaxPayloadSize: c.cfg.MaxFrameBytes,
		// Capture the client's upgrade request headers and store them in the session so OnOpen can forward them to the upstream.
		Authorize: func(r *http.Request, session gws.SessionStorage) bool {
			fwd := http.Header{}
			for _, k := range forwardedAuthHeaders {
				if v := r.Header.Get(k); v != "" {
					fwd.Set(k, v)
				}
			}
			session.Store(sessionHeaderKey, fwd)
			// trace-id: prefer the Trace-Id header passed through by Mosavi-Gateway-Service (end-to-end tracing),
			// otherwise generate a short id locally (direct connection / no front layer).
			tid := r.Header.Get("Trace-Id")
			if tid == "" {
				tid = genTraceID()
			}
			session.Store(sessionTraceIDKey, tid)

			// WS link encryption: decrypt the handshake X-Content-ek to get the AES session key, gated per environment.
			return c.authorizeEncryption(r, session, fwd, tid)
		},
	})
}

// authorizeEncryption handles X-Content-ek during the handshake: it extracts the AES session key and stores it in the session.
//
//	off      : ignore ek, always allow plaintext.
//	optional : ek present and decrypted → store the key (encrypted); no ek → allow plaintext; ek present but decryption fails → reject.
//	required : ek must be present and decrypted → store the key; otherwise reject.
func (c *Core) authorizeEncryption(r *http.Request, session gws.SessionStorage, fwd http.Header, tid string) bool {
	mode := c.encMode()
	if mode == "off" {
		return true
	}
	// Refused handshakes are client errors: DEBUG, counted (enc_rejected in the metrics line).
	ek := r.Header.Get(headerContentEK)
	if ek == "" {
		if mode == "required" {
			c.encRejected(tid, "missing "+headerContentEK+" (mode=required)")
			return false
		}
		return true // optional: no ek, go plaintext
	}
	pubkey := HeaderPubkey(fwd)
	if pubkey == "" {
		c.encRejected(tid, headerContentEK+" present but no Pubkey header")
		return false
	}
	key, err := transport.DecryptSessionKey(ek, pubkey, c.cfg.BotPrivateKey)
	if err != nil {
		// The library error is not logged: its text can quote the full public key or key material.
		c.encRejected(tid, "decrypt session key failed")
		return false
	}
	session.Store(sessionEncKeyKey, key)
	return true
}

func (c *Core) encRejected(traceID, reason string) {
	if c.m != nil {
		c.m.EncRejected.Add(1)
	}
	slog.Debug("client handshake rejected by link encryption", "trace_id", traceID, "reason", reason)
}

// OnOpen: when a client connects, create the session and let the assembly layer build the upstream links via Hooks.Opened.
func (c *Core) OnOpen(ws *gws.Conn) {
	s := &Session{
		id:       c.nextID.Add(1),
		ws:       ws,
		core:     c,
		traceID:  loadTraceID(ws),
		header:   loadClientHeader(ws),
		aesKey:   loadEncKey(ws),
		stopPing: make(chan struct{}),
		limiter:  newFrameLimiter(c.cfg.FrameRate, c.cfg.FrameBurst),
		openedAt: time.Now(),
	}
	s.log = slog.Default().With("trace_id", s.traceID, "pubkey", logmask.Pubkey(s.Pubkey()))
	// A must-deliver frame (call signalling) that fails to enqueue → close the client. On an encrypted session the writer exit encrypts everything + switches to binary.
	// Asynchronous close: closeSession's WriteClose has to wait for the stuck writer goroutine to release the write lock (up to WriteTimeout),
	// while the caller of Send may be a goroutine shared by the whole instance (the business push consumer), which must not wait with it.
	s.writer = transport.NewWriter(ws, transport.Config{
		Queue:        c.cfg.WriterBuf,
		AESKey:       s.aesKey,
		OnCritical:   func() { go c.closeSession(s, 1000, nil) },
		OnDrop:       func(class Class) { countDrop(c.m, class) },
		DropNotice:   dropNotice,
		WriteTimeout: c.cfg.WriteTimeout,
		// leveled, rate-limited writer lines (drops WARN with a summary at Close, encryption ERROR, write failures DEBUG)
		// with the session's trace id and masked pubkey
		Logger: s.Log(),
	})
	ws.Session().Store(sessionStateKey, s)

	if c.hooks.Opened != nil {
		if err := c.hooks.Opened(s); err != nil {
			args := []any{"reason", err.Error()}
			var re *RejectError
			if errors.As(err, &re) && re.Cause != nil {
				args = append(args, "err", logmask.Error(re.Cause))
			}
			openRejectedLog.Warn(s.Log(), "client open rejected", args...)
			s.writer.Close()
			_ = ws.WriteClose(1011, []byte(err.Error()))
			return
		}
	}
	// Registration handshake: under lifeMu, either this session registers
	// (counted, visible to Drain) or an early closeSession already won (the
	// writer's critical-drop path can fire from the SB goroutine while
	// Opened is still running) and we only clean up what Opened built.
	s.lifeMu.Lock()
	if s.closed {
		s.lifeMu.Unlock()
		if c.hooks.Closed != nil {
			c.hooks.Closed(s) // idempotent: closes upstream links if closeSession ran before they were stored
		}
		return
	}
	s.registered = true
	c.m.ClientConns.Add(1)
	c.m.ConnOpened.Add(1)
	c.sessions.Store(s, struct{}{})
	c.indexPubkey(s, true) // under lifeMu: a racing closeSession removes it after us
	s.lifeMu.Unlock()
	// Re-check after registering: a connection that passed the ServeHTTP
	// draining check before Drain flipped the flag would otherwise be missed
	// by Drain's snapshot and survive into the process exit (hard cut).
	if c.draining.Load() {
		c.closeSession(s, 1001, []byte("server restarting"))
		return
	}
	c.startClientPing(ws, s)
}

// startClientPing pings the downstream client periodically to keep traffic flowing on the client↔gateway↔load balancer leg,
// so it is not cut for being idle longer than the load balancer idle timeout. Exits when the connection closes or a write fails.
func (c *Core) startClientPing(ws *gws.Conn, s *Session) {
	interval := c.cfg.ClientPingInterval
	if interval <= 0 {
		return // 0 explicitly disables the downstream heartbeat
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopPing:
				return
			case <-ticker.C:
				if err := ws.WritePing(nil); err != nil {
					return
				}
			}
		}
	}()
}

// OnClose: one DEBUG line per connection (opened / closed counts are in the 30 s metrics line).
func (c *Core) OnClose(ws *gws.Conn, err error) {
	s, ok := loadSession(ws)
	if !ok {
		slog.Debug("client closed before it was opened", "trace_id", loadTraceID(ws), "err", closeReason(err))
		return
	}
	c.closeSession(s, 1000, nil)
	s.Log().Debug("client closed", "duration", time.Since(s.openedAt).Round(time.Second).String(), "err", closeReason(err))
}

// closeReason is the close error of a connection for a log line: the close code when the peer sent a close frame (its
// reason text is peer data and is not logged), otherwise the error without socket addresses (*net.OpError names the
// client's IP).
func closeReason(err error) string {
	if err == nil {
		return ""
	}
	var ce *gws.CloseError
	if errors.As(err, &ce) {
		return "close code=" + strconv.Itoa(int(ce.Code))
	}
	return logmask.Error(err)
}

func (c *Core) OnPing(ws *gws.Conn, b []byte) { _ = ws.WritePong(b) }
func (c *Core) OnPong(ws *gws.Conn, b []byte) {}

// OnMessage: decrypt (encrypted sessions), then hand the plaintext frame to the ② router (Hooks.Frame).
func (c *Core) OnMessage(ws *gws.Conn, msg *gws.Message) {
	defer msg.Close()
	s, ok := loadSession(ws)
	if !ok {
		return
	}
	// Per-connection send rate: wait for a token (this connection's read loop only; nothing is dropped).
	if d := s.limiter.reserve(); d > 0 {
		if c.m != nil {
			c.m.ClientFramesThrottled.Add(1)
		}
		time.Sleep(d)
	}
	b := msg.Bytes()

	// WS link encryption: an encrypted session must be decrypted first and then routed by plaintext (never route first and decrypt later).
	// The upstream relay/SB always talks plaintext, so forwarding uses OpcodeText instead of the client's binary opcode.
	upOpcode := msg.Opcode
	if s.encrypted() {
		if msg.Opcode != gws.OpcodeBinary {
			s.Log().Debug("client sent a non-binary frame on an encrypted session, closing", "opcode", int(msg.Opcode))
			c.closeSession(s, 1000, nil)
			return
		}
		plain, err := transport.DecryptFrame(b, s.aesKey)
		if err != nil {
			// Decryption failure (padding/length errors included) → close the connection. No distinguishing error is returned (prevents a padding oracle).
			s.Log().Debug("client frame decryption failed, closing")
			c.closeSession(s, 1000, nil)
			return
		}
		b = plain
		upOpcode = gws.OpcodeText
	}
	if c.hooks.Frame != nil {
		c.hooks.Frame(s, upOpcode, b)
	}
}

func (c *Core) closeSession(s *Session, code uint16, reason []byte) {
	s.closeOnce.Do(func() {
		s.lifeMu.Lock()
		s.closed = true
		registered := s.registered
		s.lifeMu.Unlock()
		s.stopPingOnce.Do(func() { close(s.stopPing) }) // stop the downstream heartbeat goroutine
		c.sessions.Delete(s)
		c.indexPubkey(s, false)
		if c.hooks.Closed != nil {
			c.hooks.Closed(s)
		}
		s.writer.Close()
		_ = s.ws.WriteClose(code, reason)
		if registered {
			c.m.ClientConns.Add(-1)
			c.m.ConnClosed.Add(1)
		}
	})
}

func loadSession(ws *gws.Conn) (*Session, bool) {
	v, ok := ws.Session().Load(sessionStateKey)
	if !ok {
		return nil, false
	}
	s, ok := v.(*Session)
	return s, ok
}

func loadClientHeader(ws *gws.Conn) http.Header {
	v, ok := ws.Session().Load(sessionHeaderKey)
	if !ok {
		return nil
	}
	hd, _ := v.(http.Header)
	return hd
}

// loadEncKey returns the AES session key extracted during the handshake (Authorize). Returns nil for unencrypted sessions.
func loadEncKey(ws *gws.Conn) []byte {
	v, ok := ws.Session().Load(sessionEncKeyKey)
	if !ok {
		return nil
	}
	key, _ := v.([]byte)
	return key
}
