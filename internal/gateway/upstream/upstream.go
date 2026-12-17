package upstream

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// Per-upstream (relay / sb) limits for the lines that an upstream outage repeats once per client connection.
var (
	lostLog      = map[string]*logging.Limiter{"relay": logging.NewLimiter(30 * time.Second), "sb": logging.NewLimiter(30 * time.Second)}
	reconnectLog = map[string]*logging.Limiter{"relay": logging.NewLimiter(30 * time.Second), "sb": logging.NewLimiter(30 * time.Second)}
	otherLimiter = logging.NewLimiter(30 * time.Second)
)

func limiter(m map[string]*logging.Limiter, name string) *logging.Limiter {
	if l, ok := m[name]; ok {
		return l
	}
	return otherLimiter
}

// closeReason is the close error of an upstream connection for a log line: the close code, or the error without
// socket addresses.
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

// ErrDown is returned by Send while the upstream link is disconnected.
var ErrDown = errors.New("upstream not connected")

// Link abstracts "one connection to an upstream (relay or SB)".
//
// Decoupling rule: uplink uses send(), downlink enters the client writer through the onDown callback.
// Implementation = pass-through ws (this file), used for SB and, in ws/shadow mode, for the relay. local mode does not
// use a Link for the relay: it talks to the relay's internal HTTP API and reads its broadcast stream (ingress/localnostr.go).
type Link interface {
	Send(opcode gws.Opcode, data []byte) error
	Close()
}

// wsUpstream is the 1:1 pass-through upstream: the gateway opens one ws to relay/SB for each client.
type wsUpstream struct {
	name string // "relay" / "sb", for logging
	conn *gws.Conn
	h    *upstreamHandler // kept so the heartbeat can be stopped on close

	mu     sync.Mutex
	closed bool
}

// Note: the connection-level trace-id is held by upstreamHandler (logging is on the handler); wsUpstream itself does not log.

// stopHeartbeat immediately stops this connection's heartbeat goroutine (idempotent).
func (h *upstreamHandler) stopHeartbeat() {
	h.stopOnce.Do(func() { close(h.stopHB) })
}

// Upstream connection heartbeat: if no frame at all (pong included) is read for longer than deadline the connection is declared dead → gws closes it,
// which triggers OnClose → reconnect/cleanup. This fixes the leak where, when "the upstream TCP is half-dead and the peer sends no close frame", the local ws
// hangs forever and is never released (a hazard exposed by the lifecycle chaos test). Interval/timeout are injected from config.

// upstreamHandler receives upstream downlink frames and hands them to onDown (which points at the client's writer.enqueue).
type upstreamHandler struct {
	name         string
	traceID      string // trace-id of the owning client connection, to correlate logs
	log          *slog.Logger
	m            *metrics.Metrics
	closing      atomic.Bool // set when the gateway closes this connection (client gone, stale link): not a lost upstream
	onDown       func(opcode gws.Opcode, data []byte, src string)
	onExit       func() // notifies the owner when the upstream drops (Reconnecting starts reconnecting; the client is not closed)
	pingInterval time.Duration
	deadline     time.Duration
	stopHB       chan struct{} // closed on OnClose, immediately stops the heartbeat goroutine
	stopOnce     sync.Once
}

func (h *upstreamHandler) OnOpen(ws *gws.Conn) {
	_ = ws.SetReadDeadline(time.Now().Add(h.deadline))
	// Heartbeat goroutine: pings periodically to keep alive; exits immediately when the connection closes (stopHB) or WritePing fails.
	go func() {
		ticker := time.NewTicker(h.pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-h.stopHB:
				return
			case <-ticker.C:
				writeDeadline(ws, h.deadline)
				if err := ws.WritePing(nil); err != nil {
					return
				}
			}
		}
	}()
}
func (h *upstreamHandler) OnPing(ws *gws.Conn, b []byte) {
	_ = ws.SetReadDeadline(time.Now().Add(h.deadline))
	writeDeadline(ws, h.deadline)
	_ = ws.WritePong(b)
}

// writeDeadline gives every write its own limit: reading data only refreshes the read deadline, so when the upstream does not read or is half-open,
// a write must not block forever holding the gws write lock (otherwise the close after the read timeout cannot get the lock either).
func writeDeadline(ws *gws.Conn, d time.Duration) {
	if d > 0 {
		_ = ws.SetWriteDeadline(time.Now().Add(d))
	}
}
func (h *upstreamHandler) OnPong(ws *gws.Conn, b []byte) {
	_ = ws.SetReadDeadline(time.Now().Add(h.deadline))
}
func (h *upstreamHandler) OnClose(ws *gws.Conn, err error) {
	h.stopHeartbeat()
	if h.closing.Load() {
		h.log.Debug("upstream closed", "err", closeReason(err))
	} else {
		// lost without the gateway closing it: during an upstream restart this happens for every client at once,
		// so one WARN per 30 s per upstream (with suppressed) and the upstream_lost counter
		if h.m != nil {
			h.m.UpstreamLost.Add(1)
		}
		h.log.Debug("upstream connection lost", "err", closeReason(err))
		limiter(lostLog, h.name).Warn(nil, "upstream connection lost, reconnecting", "upstream", h.name, "err", closeReason(err))
	}
	if h.onExit != nil {
		h.onExit()
	}
}

func (h *upstreamHandler) OnMessage(ws *gws.Conn, msg *gws.Message) {
	defer msg.Close()
	_ = ws.SetReadDeadline(time.Now().Add(h.deadline))
	h.onDown(msg.Opcode, msg.Bytes(), h.name)
}

// Heartbeat holds the behaviour parameters of upstream connections (heartbeat + reconnect backoff, injected from config).
type Heartbeat struct {
	PingInterval     time.Duration
	Deadline         time.Duration
	ReconnectBackoff time.Duration
}

// dialUpstream opens an upstream ws to url. Downlink frames are passed back to the client through onDown.
// header carries the extra request headers forwarded to the upstream (e.g. the Pubkey/Device-Id SB needs).
func dialUpstream(name, url string, header http.Header, hb Heartbeat, onDown func(gws.Opcode, []byte, string), onExit func(), traceID string, m *metrics.Metrics) (*wsUpstream, error) {
	lg := slog.Default().With("trace_id", traceID, "upstream", name)
	h := &upstreamHandler{name: name, traceID: traceID, log: lg, m: m, onDown: onDown, onExit: onExit, pingInterval: hb.PingInterval, deadline: hb.Deadline, stopHB: make(chan struct{})}
	// WSEvent: a panic in a callback is logged with its stack and closes only this upstream connection (it reconnects).
	ev := logging.WSEvent{Inner: h, Log: func(*gws.Conn) *slog.Logger { return lg }, Name: "upstream " + name}
	conn, _, err := gws.NewClient(ev, &gws.ClientOption{Addr: url, RequestHeader: header, Recovery: logging.GWSRecovery, Logger: logging.GWSLogger{}})
	if err != nil {
		return nil, err
	}
	go logging.ReadLoop(conn, lg, "upstream "+name)
	lg.Debug("upstream connected")
	return &wsUpstream{name: name, conn: conn, h: h}, nil
}

func (u *wsUpstream) send(opcode gws.Opcode, data []byte) error {
	return u.sendWithin(opcode, data, u.h.deadline)
}

// sendWithin writes with this write's own deadline (aggregate subscription frames use a shorter limit).
func (u *wsUpstream) sendWithin(opcode gws.Opcode, data []byte, d time.Duration) error {
	writeDeadline(u.conn, d)
	return u.conn.WriteMessage(opcode, data)
}

func (u *wsUpstream) close() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return
	}
	u.closed = true
	u.h.closing.Store(true)
	u.h.stopHeartbeat() // stop the heartbeat actively instead of relying on OnClose, to avoid a goroutine leak
	writeDeadline(u.conn, u.h.deadline)
	_ = u.conn.WriteClose(1000, nil)
}
