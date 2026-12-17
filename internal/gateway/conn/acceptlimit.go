package conn

import (
	"sync"
	"time"
)

// acceptLimiter is a token bucket on new client connections.
// After an instance or upstream outage, every client reconnects at nearly
// the same moment; each accepted connection immediately dials relay and SB,
// so an unbounded burst lands on the upstreams too. Rejected dials get a
// cheap 503 before the upgrade (no upstream work) and the client's normal
// reconnect loop retries later. Client-side reconnect jitter is the primary
// smoothing; this is the server-side backstop.
type acceptLimiter struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

// newAcceptLimiter returns nil (no limit) when rate <= 0.
func newAcceptLimiter(rate, burst int) *acceptLimiter {
	if rate <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	l := &acceptLimiter{rate: float64(rate), burst: float64(burst), now: time.Now}
	l.tokens = l.burst
	l.last = l.now()
	return l
}

// allow takes one token if available. A nil limiter always allows.
func (l *acceptLimiter) allow() bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.tokens += now.Sub(l.last).Seconds() * l.rate
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}
