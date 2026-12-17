package conn

import (
	"sync"
	"time"
)

// frameLimiter is the per-connection token bucket on client frames (GW_CLIENT_FRAME_RATE / GW_CLIENT_FRAME_BURST).
// Over the rate the connection's read loop waits for the next token instead of dropping the frame: the client is
// slowed down (TCP backpressure), nothing it sent is lost, and other connections are unaffected. Each wait is at most
// one token interval, because a connection reads one frame at a time.
type frameLimiter struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

// newFrameLimiter returns nil (no limit) when rate <= 0.
func newFrameLimiter(rate, burst int) *frameLimiter {
	if rate <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	l := &frameLimiter{rate: float64(rate), burst: float64(burst), now: time.Now}
	l.tokens = l.burst
	l.last = l.now()
	return l
}

// reserve takes one token and returns how long the caller must wait before using it (0 = now). A nil limiter never waits.
func (l *frameLimiter) reserve() time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.tokens += now.Sub(l.last).Seconds() * l.rate
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
	l.last = now
	l.tokens--
	if l.tokens >= 0 {
		return 0
	}
	return time.Duration(-l.tokens / l.rate * float64(time.Second))
}
