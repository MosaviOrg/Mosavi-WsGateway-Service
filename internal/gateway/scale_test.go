package gateway

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// TestScaleResourceUsage measures resource usage with N concurrent clients (each builds both relay+SB upstreams = 3N connections):
// goroutine count and heap memory. Skipped by default (heavy test); run it explicitly with -run TestScaleResourceUsage.
//
//	go test -run TestScaleResourceUsage -v ./internal/gateway/
//	GW_SCALE_N=1500 go test -run TestScaleResourceUsage -v ./internal/gateway/
func TestScaleResourceUsage(t *testing.T) {
	if testing.Short() {
		t.Skip("scale test skipped in -short mode")
	}
	n := envInt("GW_SCALE_N", 500)

	clientURL, relay, sb, stop := testGateway(t, 0, 0)
	defer stop()

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	g0 := runtime.NumGoroutine()

	clients := make([]closer, 0, n)
	for i := 0; i < n; i++ {
		c := dialClient(t, clientURL)
		_ = c.WriteString(`["REQ","s",{"kinds":[1]}]`) // builds the relay upstream
		_ = c.WriteString(`{"type":"ping"}`)           // builds the SB upstream
		clients = append(clients, c)
	}

	// Wait until all upstreams are established.
	waitFor(t, 30*time.Second, func() bool {
		return relay.conns.Load() == int64(n) && sb.conns.Load() == int64(n)
	}, func() string {
		return fmt.Sprintf("upstreams not all up: relay=%d sb=%d want=%d", relay.conns.Load(), sb.conns.Load(), n)
	})

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	g1 := runtime.NumGoroutine()

	heapMB := float64(after.HeapAlloc-before.HeapAlloc) / 1024 / 1024
	t.Logf("=== scale N=%d (3N=%d ws) ===", n, 3*n)
	t.Logf("goroutines: %d → %d (Δ%d, ~%.1f/client)", g0, g1, g1-g0, float64(g1-g0)/float64(n))
	t.Logf("heap: +%.1f MB (~%.1f KB/client)", heapMB, heapMB*1024/float64(n))
	t.Logf("upstream conns: relay=%d sb=%d", relay.conns.Load(), sb.conns.Load())

	// Disconnect all and verify everything is reclaimed.
	for _, c := range clients {
		_ = c.WriteClose(1000, nil)
	}
	waitFor(t, 30*time.Second, func() bool {
		return relay.conns.Load() == 0 && sb.conns.Load() == 0
	}, func() string {
		return fmt.Sprintf("upstreams not released: relay=%d sb=%d", relay.conns.Load(), sb.conns.Load())
	})
	runtime.GC()
	g2 := runtime.NumGoroutine()
	t.Logf("after disconnect: goroutines back to %d (started %d)", g2, g0)
}

type closer interface{ WriteClose(uint16, []byte) error }

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}
