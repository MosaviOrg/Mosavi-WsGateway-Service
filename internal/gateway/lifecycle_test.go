package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
	"go.uber.org/goleak"
)

// TestMain uses goleak to detect goroutine leaks after all tests finish.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		// Allow-list of goroutines that httptest / gws may keep running in the background
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
		// The maintnotifications cleanup loop of go-redis v9.19 stays alive after Close
		// (a singleton-style background task inside the library; production creates one client per process, so nothing accumulates).
		goleak.IgnoreTopFunction("github.com/redis/go-redis/v9/maintnotifications.(*CircuitBreakerManager).cleanupLoop"),
	)
}

// testGateway starts a gateway server + two mock upstreams (relay/SB) and returns the client entry URL.
// hbPing/hbDeadline inject the upstream heartbeat timeouts (0 uses the default).
func testGateway(t *testing.T, hbPing, hbDeadline time.Duration) (clientURL string, relay, sb *mockUpstream, stop func()) {
	t.Helper()
	relay = newMockUpstream()
	sb = newMockUpstream()
	if hbPing == 0 {
		hbPing = 15 * time.Second
	}
	if hbDeadline == 0 {
		hbDeadline = 40 * time.Second
	}
	h := NewHandler(config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: hbPing, UpstreamDeadline: hbDeadline,
		UpstreamReconnectBackoff: 20 * time.Millisecond, // tests use a short backoff throughout
	}, metrics.New())
	srv := httptest.NewServer(h)
	clientURL = "ws" + srv.URL[len("http"):]
	stop = func() {
		srv.Close()
		relay.close()
		sb.close()
	}
	return
}

type silentClient struct{}

func (silentClient) OnOpen(*gws.Conn)                      {}
func (silentClient) OnClose(*gws.Conn, error)              {}
func (silentClient) OnPing(c *gws.Conn, b []byte)          { _ = c.WritePong(b) }
func (silentClient) OnPong(*gws.Conn, []byte)              {}
func (silentClient) OnMessage(c *gws.Conn, m *gws.Message) { m.Close() }

func dialClient(t *testing.T, url string) *gws.Conn {
	t.Helper()
	rh := http.Header{}
	rh.Set("Pubkey", "0000000000000000000000000000000000000000000000000000000000000000")
	rh.Set("Device-Id", "00000000-0000-0000-0000-000000000000")
	c, _, err := gws.NewClient(silentClient{}, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		t.Fatalf("dial client: %v", err)
	}
	go c.ReadLoop()
	return c
}

// trackedClient is a test client that reports when its connection closes
// (used by the keep-alive and drain tests).
type trackedClient struct {
	silentClient
	conn      *gws.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *trackedClient) OnClose(*gws.Conn, error) {
	c.closeOnce.Do(func() { close(c.closed) })
}

func dialTrackedClient(t *testing.T, url string) *trackedClient {
	t.Helper()
	tc := &trackedClient{closed: make(chan struct{})}
	rh := http.Header{}
	rh.Set("Pubkey", "0000000000000000000000000000000000000000000000000000000000000000")
	rh.Set("Device-Id", "00000000-0000-0000-0000-000000000000")
	c, _, err := gws.NewClient(tc, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		t.Fatalf("dial tracked client: %v", err)
	}
	tc.conn = c
	go c.ReadLoop()
	return tc
}

// TestChaosConnectDisconnect connects and disconnects clients repeatedly to create all kinds of timing, then asserts:
// 1. no goroutine leak (TestMain goleak)
// 2. every upstream connection is released (relay/SB conns back to zero)
// Run under go test -race throughout.
func TestChaosConnectDisconnect(t *testing.T) {
	clientURL, relay, sb, stop := testGateway(t, 0, 0)
	defer stop()

	const rounds = 200
	var wg sync.WaitGroup
	for i := 0; i < rounds; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := dialClient(t, clientURL)
			// Send a nostr REQ (builds the relay upstream) + an SB frame (builds the SB upstream), to create both upstreams.
			_ = c.WriteString(fmt.Sprintf(`["REQ","sub-%d",{"kinds":[1]}]`, i))
			if i%2 == 0 {
				_ = c.WriteString(`{"type":"ping"}`)
			}
			// Randomize the disconnect timing: half disconnect immediately, half stay a while.
			if i%3 == 0 {
				time.Sleep(time.Duration(i%7) * time.Millisecond)
			}
			_ = c.WriteClose(1000, nil)
		}(i)
	}
	wg.Wait()

	// Give the gateway time to handle OnClose + clean up the upstreams.
	waitFor(t, 5*time.Second, func() bool {
		return relay.conns.Load() == 0 && sb.conns.Load() == 0
	}, func() string {
		return fmt.Sprintf("upstream not released: relay=%d sb=%d", relay.conns.Load(), sb.conns.Load())
	})
	t.Logf("rounds=%d relay.accepted=%d sb.accepted=%d (all released)",
		rounds, relay.accepted.Load(), sb.accepted.Load())
}

// pingCountClient is a client that counts how many server pings it receives (and answers pong as usual).
type pingCountClient struct{ pings *atomic.Int64 }

func (pingCountClient) OnOpen(*gws.Conn)         {}
func (pingCountClient) OnClose(*gws.Conn, error) {}
func (c pingCountClient) OnPing(ws *gws.Conn, b []byte) {
	c.pings.Add(1)
	_ = ws.WritePong(b)
}
func (pingCountClient) OnPong(*gws.Conn, []byte)              {}
func (pingCountClient) OnMessage(c *gws.Conn, m *gws.Message) { m.Close() }

// TestClientPing verifies that the gateway pings downstream clients:
//  1. the client does receive pings from the gateway within a short interval (keeps client↔gateway alive, prevents load balancer idle disconnects).
//  2. the ping goroutine exits after the connection closes (no leak, backed by TestMain goleak).
func TestClientPing(t *testing.T) {
	relay := newMockUpstream()
	sb := newMockUpstream()
	h := NewHandler(config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
		ClientPingInterval:       50 * time.Millisecond, // very short interval for the test
	}, metrics.New())
	srv := httptest.NewServer(h)
	defer func() { srv.Close(); relay.close(); sb.close() }()
	clientURL := "ws" + srv.URL[len("http"):]

	var pings atomic.Int64
	rh := http.Header{}
	rh.Set("Pubkey", "0000000000000000000000000000000000000000000000000000000000000000")
	rh.Set("Device-Id", "00000000-0000-0000-0000-000000000000")
	c, _, err := gws.NewClient(pingCountClient{pings: &pings}, &gws.ClientOption{Addr: clientURL, RequestHeader: rh})
	if err != nil {
		t.Fatalf("dial client: %v", err)
	}
	go c.ReadLoop()

	// At a 50ms interval, several pings should arrive within 500ms.
	waitFor(t, 2*time.Second, func() bool {
		return pings.Load() >= 3
	}, func() string {
		return fmt.Sprintf("expected >=3 server pings, got %d", pings.Load())
	})
	_ = c.WriteClose(1000, nil)
	// Goroutine exit is verified by TestMain's goleak.
}

// TestCriticalOverflowDoesNotBlockSender: a Critical frame that no longer fits
// a stuck client's queue closes that session without blocking the sender —
// shared goroutines (the business-push consumer) call Send, and the close
// waits for the stuck write's deadline.
func TestCriticalOverflowDoesNotBlockSender(t *testing.T) {
	relay, sb := newMockUpstream(), newMockUpstream()
	defer func() { relay.close(); sb.close() }()
	m := metrics.New()
	h := NewHandler(config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
		ClientWriteTimeout:       3 * time.Second,
	}, m)
	srv := httptest.NewServer(h)
	defer srv.Close()

	pk := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	rh := http.Header{}
	rh.Set("Pubkey", pk)
	rh.Set("Device-Id", "00000000-0000-0000-0000-00000000000f")
	stuck, _, err := gws.NewClient(silentClient{}, &gws.ClientOption{Addr: "ws" + srv.URL[len("http"):], RequestHeader: rh})
	if err != nil {
		t.Fatal(err)
	}
	defer stuck.NetConn().Close() // never reads (no ReadLoop)
	waitFor(t, 3*time.Second, func() bool { return len(h.core.SessionsOf(pk)) == 1 },
		func() string { return "session not registered" })
	s := h.core.SessionsOf(pk)[0]

	// Fill the socket buffers, then the writer queue.
	big := make([]byte, 128<<10)
	for i := 0; m.WriteDropDroppable.Load() == 0; i++ {
		if i > 5000 {
			t.Fatal("writer queue never filled")
		}
		s.Send(gws.OpcodeText, big, conn.Droppable, "test")
	}
	start := time.Now()
	s.Send(gws.OpcodeText, []byte(`{"cmd":"CallInvite"}`), conn.Critical, "test")
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Critical overflow blocked the sender for %s", d)
	}
	waitFor(t, 3*time.Second, func() bool { return len(h.core.SessionsOf(pk)) == 0 },
		func() string { return "session not closed after Critical overflow" })
	_ = stuck.NetConn().Close() // fail the stuck write so the close finishes
	waitFor(t, 5*time.Second, func() bool { return m.ClientConns.Load() == 0 },
		func() string { return fmt.Sprintf("client conns = %d", m.ClientConns.Load()) })
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting: %s", msg())
}

// TestRelayDialFailureRejectsClientNoGaugeDrift (E5 regression): when the
// relay dial fails at open, the client is rejected with 1011 and neither
// ClientConns nor ConnOpened drifts (the session was never registered).
func TestRelayDialFailureRejectsClientNoGaugeDrift(t *testing.T) {
	sb := newMockUpstream()
	defer sb.close()
	m := metrics.New()
	h := NewHandler(config.Env{
		RelayURL: "ws://127.0.0.1:1/unreachable", SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
	}, m)
	srv := httptest.NewServer(h)
	defer srv.Close()

	c := dialTrackedClient(t, "ws"+srv.URL[len("http"):])
	select {
	case <-c.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("client not closed after relay dial failure")
	}
	if got := m.ClientConns.Load(); got != 0 {
		t.Fatalf("ClientConns = %d after rejected open, want 0", got)
	}
	if got := m.ConnClosed.Load(); got != 0 {
		t.Fatalf("ConnClosed = %d after rejected open, want 0 (rejected opens must not count as closes)", got)
	}
}
