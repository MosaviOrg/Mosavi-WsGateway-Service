package gateway

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// limitsGateway starts a gateway with the given uplink limits in front of two mock upstreams.
func limitsGateway(t *testing.T, tune func(*config.Env)) (url string, relay, sb *mockUpstream, stop func()) {
	t.Helper()
	relay, sb = newMockUpstream(), newMockUpstream()
	env := config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL, SBEager: true,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
	}
	tune(&env)
	srv := httptest.NewServer(NewHandler(env, metrics.New()))
	return "ws" + srv.URL[len("http"):], relay, sb, func() { srv.Close(); relay.close(); sb.close() }
}

// closeCodeClient records the close code the gateway sent.
type closeCodeClient struct {
	silentClient
	mu     sync.Mutex
	code   uint16
	closed chan struct{}
	once   sync.Once
}

func (c *closeCodeClient) OnClose(_ *gws.Conn, err error) {
	var ce *gws.CloseError
	c.mu.Lock()
	if errors.As(err, &ce) {
		c.code = ce.Code
	}
	c.mu.Unlock()
	c.once.Do(func() { close(c.closed) })
}

func dialCloseCodeClient(t *testing.T, url string) (*gws.Conn, *closeCodeClient) {
	t.Helper()
	cc := &closeCodeClient{closed: make(chan struct{})}
	rh := http.Header{}
	rh.Set("Pubkey", strings.Repeat("0", 64))
	rh.Set("Device-Id", "00000000-0000-0000-0000-000000000000")
	c, _, err := gws.NewClient(cc, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		t.Fatalf("dial client: %v", err)
	}
	go c.ReadLoop()
	return c, cc
}

func (c *closeCodeClient) waitClose(t *testing.T) uint16 {
	t.Helper()
	select {
	case <-c.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("the gateway did not close the connection")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.code
}

// A client frame above GW_CLIENT_MAX_FRAME_BYTES closes the connection with 1009 and is not forwarded.
func TestClientFrameAboveLimitCloses1009(t *testing.T) {
	url, relay, _, stop := limitsGateway(t, func(e *config.Env) { e.ClientMaxFrameBytes = 1024 })
	defer stop()
	c, cc := dialCloseCodeClient(t, url)
	defer c.NetConn().Close()

	if err := c.WriteString(`["REQ","ok",{"kinds":[1]}]`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return relay.frames.Load() == 1 }, func() string { return "small frame not forwarded" })
	_ = c.WriteString(`["REQ","big",{"search":"` + strings.Repeat("x", 2048) + `"}]`)
	if code := cc.waitClose(t); code != 1009 {
		t.Fatalf("close code %d, want 1009", code)
	}
	time.Sleep(100 * time.Millisecond)
	if n := relay.frames.Load(); n != 1 {
		t.Fatalf("relay received %d frames, the oversized one must not be forwarded", n)
	}
}

// A frame for Switchboard above GW_SB_MAX_FRAME_BYTES is not forwarded (Switchboard writes client frames into a shared
// Redis stream) and the client is closed with 1009; Nostr frames of that size still pass.
func TestSBFrameAboveLimitCloses1009(t *testing.T) {
	url, relay, sb, stop := limitsGateway(t, func(e *config.Env) { e.SBMaxFrameBytes = 512 })
	defer stop()
	c, cc := dialCloseCodeClient(t, url)
	defer c.NetConn().Close()

	if err := c.WriteString(`["REQ","s",{"search":"` + strings.Repeat("y", 1024) + `"}]`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return relay.frames.Load() == 1 }, func() string { return "nostr frame not forwarded" })
	if err := c.WriteString(`{"category":"moments","data":{"pad":"` + strings.Repeat("z", 1024) + `"}}`); err != nil {
		t.Fatal(err)
	}
	if code := cc.waitClose(t); code != 1009 {
		t.Fatalf("close code %d, want 1009", code)
	}
	if n := sb.frames.Load(); n != 0 {
		t.Fatalf("switchboard received %d frames, want 0", n)
	}
}

// Above GW_CLIENT_FRAME_RATE the connection is slowed down, and every frame still arrives.
func TestClientFrameRateSlowsDownWithoutDropping(t *testing.T) {
	url, relay, _, stop := limitsGateway(t, func(e *config.Env) { e.ClientFrameRate, e.ClientFrameBurst = 20, 5 })
	defer stop()
	c := dialClient(t, url)
	defer c.NetConn().Close()

	const n = 15 // 5 from the burst, then 10 at 20/s: at least 0.5 s
	start := time.Now()
	for i := 0; i < n; i++ {
		if err := c.WriteString(`["REQ","s` + string(rune('a'+i)) + `",{"kinds":[1]}]`); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return relay.frames.Load() == n }, func() string { return "frames were dropped" })
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Fatalf("%d frames forwarded in %v: the rate limit did not apply", n, d)
	}
}
