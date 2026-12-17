package gateway

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestRaceSBLazyDialVsClose specifically targets gap #1:
// ensureSB writes the SB link inside sbOnce.Do while closeSession reads it on another goroutine.
// Many clients simultaneously "flood { frames (triggering the ensureSB write)" + "disconnect right away (triggering the closeClient read)";
// under -race any data race is detected.
func TestRaceSBLazyDialVsClose(t *testing.T) {
	clientURL, relay, sb, stop := testGateway(t, 0, 0)
	defer stop()

	const n = 150
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := dialClient(t, clientURL)
			// Send several { frames in a row to trigger the lazy SB connection, then disconnect almost at the same time.
			for j := 0; j < 3; j++ {
				_ = c.WriteString(`{"type":"ping"}`)
			}
			_ = c.WriteClose(1000, nil)
		}(i)
	}
	wg.Wait()

	waitFor(t, 5*time.Second, func() bool {
		return relay.conns.Load() == 0 && sb.conns.Load() == 0
	}, func() string {
		return fmt.Sprintf("upstream not released: relay=%d sb=%d", relay.conns.Load(), sb.conns.Load())
	})
}

// TestUpstreamDiesKeepsClient: a permanently dead upstream must
// NOT close the client. The old behavior (6 attempts then give up and close
// the client) caused reconnect storms; now the reconnect loop retries forever
// and the client stays connected in degraded mode. Clients are closed
// explicitly at the end so goleak (TestMain) verifies full cleanup.
func TestUpstreamDiesKeepsClient(t *testing.T) {
	clientURL, relay, sb, stop := testGateway(t, 200*time.Millisecond, 600*time.Millisecond)
	defer stop() // shut the gateway server down last

	const n = 10
	clients := make([]*trackedClient, 0, n)
	for i := 0; i < n; i++ {
		c := dialTrackedClient(t, clientURL)
		_ = c.conn.WriteString(`["REQ","x",{"kinds":[1]}]`)
		_ = c.conn.WriteString(`{"type":"ping"}`)
		clients = append(clients, c)
	}
	// Wait until every upstream link is actually up (robust under CI load).
	waitFor(t, 5*time.Second, func() bool {
		return relay.conns.Load() == n && sb.conns.Load() == n
	}, func() string {
		return fmt.Sprintf("upstreams not established: relay=%d sb=%d", relay.conns.Load(), sb.conns.Load())
	})

	// Kill the upstream cluster for good: drop live connections, then close
	// the mock servers so every reconnect attempt fails.
	relay.disconnectAll()
	sb.disconnectAll()
	relay.close()
	sb.close()

	// With the 20ms test backoff, 2.5s covers far more than the former
	// 6-attempt budget. Every client must still be alive.
	time.Sleep(2500 * time.Millisecond)
	for i, c := range clients {
		select {
		case <-c.closed:
			t.Fatalf("client %d was closed by the gateway after upstream death", i)
		default:
		}
	}

	// Explicit client close must tear everything down (reconnect loops
	// included) — goleak in TestMain verifies no goroutine survives.
	for _, c := range clients {
		_ = c.conn.WriteClose(1000, nil)
	}
	time.Sleep(500 * time.Millisecond)
}

// TestSBUpstreamReconnects verifies that the SB upstream reconnects automatically after dropping (the client is not closed).
// The client connects and sends an SB frame to build the SB upstream → the SB upstream is dropped once → SB should reconnect automatically (accepted +1),
// and the client stays connected throughout. The relay mock stays alive (so the relay side does not trigger a client close that disturbs the observation).
func TestSBUpstreamReconnects(t *testing.T) {
	clientURL, _, sb, stop := testGateway(t, 0, 0)
	defer stop()

	c := dialClient(t, clientURL)
	defer c.WriteClose(1000, nil)

	// Send an SB frame to trigger the lazy SB upstream setup.
	_ = c.WriteString(`{"type":"ping"}`)
	waitFor(t, 3*time.Second, func() bool { return sb.conns.Load() == 1 }, func() string {
		return "SB upstream not established"
	})
	acceptedBefore := sb.accepted.Load()

	// Drop the SB upstream (send a close frame), simulating SB flapping.
	sb.disconnectAll()

	// SB should reconnect automatically: the accepted count increases and there is 1 active connection again in the end.
	waitFor(t, 5*time.Second, func() bool {
		return sb.accepted.Load() > acceptedBefore && sb.conns.Load() == 1
	}, func() string {
		return "SB did not reconnect"
	})
	t.Logf("SB reconnected: accepted %d→%d", acceptedBefore, sb.accepted.Load())
}
