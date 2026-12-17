package upstream

import (
	"log/slog"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// Reconnect policy: retry forever, never kick the client.
// An upstream outage must not cascade into client disconnects (that is what
// caused reconnect storms); the client stays connected in degraded mode while
// we retry with capped exponential backoff + jitter. Per-client cost while
// degraded is bounded: one goroutine sleeping at the capped interval.
const (
	// upstreamBackoffCap caps the exponential backoff between attempts.
	upstreamBackoffCap = 30 * time.Second
	// reconnectLogEvery throttles failure logs: attempt 1, then every Nth.
	reconnectLogEvery = 10
)

// Reconnecting is an upstream connection with "automatic reconnect"; it implements the Link interface.
//
// When the upstream ws drops the client is not closed; it reconnects automatically. Both kinds of upstream share this logic:
//   - relay: onReconnect replays the active REQs (so nostr subscriptions are rebuilt on the relay side without the client noticing)
//   - SB: onReconnect is nil (SB keeps its own per-connection state; the new connection goes through SB's OnOpen
//     like any new client connection, and the gateway has nothing to replay)
//
// Reconnecting is the auto-reconnecting upstream Link.
type Reconnecting struct {
	name        string
	traceID     string // trace-id of the owning client connection, to correlate logs
	url         string
	header      http.Header
	hb          Heartbeat
	onDown      func(gws.Opcode, []byte, string)
	onReconnect func(send func(gws.Opcode, []byte) error) // hook after a successful reconnect (relay replays REQs; nil for SB)
	m           *metrics.Metrics

	mu      sync.Mutex
	conn    *wsUpstream
	closed  bool
	closeCh chan struct{} // closed on close(), to interrupt the reconnect backoff
}

func NewReconnecting(
	name, url string, header http.Header, hb Heartbeat,
	onDown func(gws.Opcode, []byte, string),
	onReconnect func(send func(gws.Opcode, []byte) error), m *metrics.Metrics,
	traceID string,
) (*Reconnecting, error) {
	u := &Reconnecting{
		name: name, traceID: traceID, url: url, header: header, hb: hb,
		onDown: onDown, onReconnect: onReconnect, m: m,
		closeCh: make(chan struct{}),
	}
	if err := u.connect(); err != nil {
		return nil, err
	}
	return u, nil
}

func (u *Reconnecting) connect() error {
	conn, err := dialUpstream(u.name, u.url, u.header, u.hb, u.onDown, u.onUpstreamExit, u.traceID, u.m)
	if err != nil {
		return err
	}
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		// The client went away while we were dialing: discard the fresh
		// connection or it leaks (socket, read loop, upstream subscriptions).
		// Count it first — its exit hook decrements the gauge on close.
		u.gauge(1)
		conn.close()
		return ErrDown
	}
	u.conn = conn
	u.mu.Unlock()
	u.gauge(1)
	return nil
}

// gauge maintains the current upstream connection count metric (relay/sb separately).
func (u *Reconnecting) gauge(delta int64) {
	if u.m == nil {
		return
	}
	if u.name == "relay" {
		u.m.RelayConns.Add(delta)
	} else {
		u.m.SBConns.Add(delta)
	}
}

// onUpstreamExit fires when the upstream drops: if the client did not close on its own, reconnect.
func (u *Reconnecting) onUpstreamExit() {
	u.gauge(-1) // this underlying connection is gone
	u.mu.Lock()
	closed := u.closed
	u.mu.Unlock()
	if closed {
		return
	}
	go u.reconnectLoop()
}

func (u *Reconnecting) reconnectLoop() {
	backoff := u.hb.ReconnectBackoff
	if backoff <= 0 {
		backoff = 200 * time.Millisecond // guard: zero would busy-dial, negative would panic in jitter
	}
	// Degraded gauge: this client's upstream is down and being retried. The
	// gauge counts upstreams, not clients (a client can be degraded on relay
	// and SB independently).
	if u.m != nil {
		u.m.UpstreamDegraded.Add(1)
		defer u.m.UpstreamDegraded.Add(-1)
	}
	for attempt := 1; ; attempt++ {
		u.mu.Lock()
		if u.closed {
			u.mu.Unlock()
			return
		}
		u.mu.Unlock()

		// Interruptible backoff with jitter in [backoff/2, backoff]: spreads
		// retries from many clients after a shared outage (no thundering
		// herd), and aborts immediately when the client closes.
		sleep := backoff/2 + time.Duration(rand.Int63n(int64(backoff/2)+1))
		select {
		case <-u.closeCh:
			return
		case <-time.After(sleep):
		}
		if err := u.connect(); err != nil {
			if attempt == 1 || attempt%reconnectLogEvery == 0 {
				// per client: DEBUG; per upstream: one WARN per 30 s (every degraded client retries)
				u.log().Debug("upstream reconnect failed", "attempt", attempt, "backoff", backoff.String(), "err", logmask.Error(err))
				limiter(reconnectLog, u.name).Warn(nil, "upstream reconnect failed", "upstream", u.name, "attempt", attempt, "err", logmask.Error(err))
			}
			if backoff < upstreamBackoffCap {
				backoff *= 2
				if backoff > upstreamBackoffCap {
					backoff = upstreamBackoffCap
				}
			}
			continue
		}
		u.log().Debug("upstream reconnected", "attempt", attempt)
		if u.m != nil {
			u.m.UpstreamReconnects.Add(1)
		}
		if u.onReconnect != nil {
			u.onReconnect(u.Send)
		}
		return
	}
}

func (u *Reconnecting) log() *slog.Logger {
	return slog.Default().With("trace_id", u.traceID, "upstream", u.name)
}

// ForceReconnect is for demo debugging only: actively drops the current underlying connection to trigger a reconnect.
func (u *Reconnecting) ForceReconnect() {
	u.mu.Lock()
	conn := u.conn
	u.conn = nil
	u.mu.Unlock()
	if conn != nil {
		conn.close()
	}
}

func (u *Reconnecting) Send(opcode gws.Opcode, data []byte) error {
	u.mu.Lock()
	conn := u.conn
	u.mu.Unlock()
	if conn == nil {
		return ErrDown
	}
	return conn.send(opcode, data)
}

func (u *Reconnecting) Close() {
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return
	}
	u.closed = true
	close(u.closeCh) // interrupt a reconnect loop that is backing off
	conn := u.conn
	u.mu.Unlock()
	if conn != nil {
		conn.close()
	}
}
