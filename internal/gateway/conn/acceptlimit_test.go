package conn

import (
	"testing"
	"time"
)

func TestAcceptLimiterBurstThenRefill(t *testing.T) {
	now := time.Unix(0, 0)
	l := newAcceptLimiter(10, 3) // 10/s, burst 3
	l.now = func() time.Time { return now }
	l.last = now

	for i := 0; i < 3; i++ {
		if !l.allow() {
			t.Fatalf("dial %d within burst rejected", i)
		}
	}
	if l.allow() {
		t.Fatal("dial beyond burst allowed")
	}
	now = now.Add(100 * time.Millisecond) // refills exactly 1 token at 10/s
	if !l.allow() {
		t.Fatal("dial after refill rejected")
	}
	if l.allow() {
		t.Fatal("second dial after a single-token refill allowed")
	}
	now = now.Add(10 * time.Second) // long idle refills only up to burst
	for i := 0; i < 3; i++ {
		if !l.allow() {
			t.Fatalf("dial %d after idle rejected", i)
		}
	}
	if l.allow() {
		t.Fatal("refill exceeded burst")
	}
}

func TestAcceptLimiterDisabled(t *testing.T) {
	l := newAcceptLimiter(0, 10)
	if l != nil {
		t.Fatal("rate 0 should disable the limiter")
	}
	for i := 0; i < 1000; i++ {
		if !l.allow() {
			t.Fatal("nil limiter rejected a dial")
		}
	}
}
