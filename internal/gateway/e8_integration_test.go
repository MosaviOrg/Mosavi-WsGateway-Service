package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/alicebob/miniredis/v2"
	"github.com/lxzan/gws"
)

const e8Pubkey = "0000000000000000000000000000000000000000000000000000000000000000"
const e8Stream = "nostr:events-test"

// capturingClient records every downstream text frame.
type capturingClient struct {
	silentClient
	mu     sync.Mutex
	frames []string
	conn   *gws.Conn
	closed chan struct{}
	once   sync.Once
}

func (c *capturingClient) OnClose(*gws.Conn, error) { c.once.Do(func() { close(c.closed) }) }
func (c *capturingClient) OnMessage(conn *gws.Conn, m *gws.Message) {
	defer m.Close()
	c.mu.Lock()
	c.frames = append(c.frames, string(m.Bytes()))
	c.mu.Unlock()
}

func (c *capturingClient) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.frames...)
}

func dialCapturing(t *testing.T, url string) *capturingClient {
	t.Helper()
	cc := &capturingClient{closed: make(chan struct{})}
	rh := http.Header{}
	rh.Set("Pubkey", e8Pubkey)
	rh.Set("Device-Id", "00000000-0000-0000-0000-000000000000")
	c, _, err := gws.NewClient(cc, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	cc.conn = c
	go c.ReadLoop()
	return cc
}

// fakeRelayHTTPServer: accept-all admission, empty history, publish OK.
func fakeRelayHTTPServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/internal/v1/req-accept":
			fmt.Fprint(w, `{"accepted":true,"reason":""}`)
		case "/query":
			fmt.Fprint(w, `{"code":0,"msg":"ok","data":[]}`)
		case "/internal/v1/events":
			fmt.Fprint(w, `{"event_id":"x","ok":true,"reason":""}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// testLocalGateway builds a local-mode gateway over miniredis + a fake relay
// HTTP API. relayWS (a mock ws upstream) is configured but must never be
// dialed in local mode.
func testLocalGateway(t *testing.T) (clientURL string, mr *miniredis.Miniredis, relayWS *mockUpstream, h *Handler, stop func()) {
	t.Helper()
	mr = miniredis.RunT(t)
	relayHTTP := fakeRelayHTTPServer(t)
	relayWS = newMockUpstream()
	sb := newMockUpstream()

	h = NewHandler(config.Env{
		RelayURL: relayWS.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
		NostrLinkMode:            "local",
		RedisAddr:                mr.Addr(),
		NostrStream:              e8Stream,
		RelayHTTPBaseURL:         relayHTTP.URL,
		RelayHTTPSecret:          "s",
		RelayPublishTimeout:      2 * time.Second,
		RelayQueryTimeout:        2 * time.Second,
		DedupGrace:               time.Second,
		DedupCap:                 64,
	}, metrics.New())
	if err := h.StartNostrLink(context.Background()); err != nil {
		t.Fatalf("StartNostrLink: %v", err)
	}
	srv := httptest.NewServer(h)
	clientURL = "ws" + srv.URL[len("http"):]
	stop = func() {
		srv.Close()
		h.StopNostrLink()
		relayWS.close()
		sb.close()
	}
	return
}

func xaddE8(t *testing.T, mr *miniredis.Miniredis, id, ptag string) {
	t.Helper()
	ev := fmt.Sprintf(`{"id":%q,"pubkey":"%s","created_at":1760000000,"kind":4001,"tags":[["p",%q]],"content":"m","sig":""}`,
		id, strings.Repeat("9", 64), ptag)
	env := fmt.Sprintf(`{"instance":"t","event":%s,"ts_us":1}`, ev)
	if _, err := mr.XAdd(e8Stream, "*", []string{"env", env}); err != nil {
		t.Fatal(err)
	}
}

func waitFrames(t *testing.T, cc *capturingClient, cond func([]string) bool, what string) []string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fs := cc.snapshot()
		if cond(fs) {
			return fs
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s; frames=%q", what, cc.snapshot())
	return nil
}

// ① end-to-end: REQ → EOSE → stream event → EVENT frame → CLOSE stops it.
func TestE8LocalEndToEnd(t *testing.T) {
	clientURL, mr, _, _, stop := testLocalGateway(t)
	defer stop()

	cc := dialCapturing(t, clientURL)
	defer cc.conn.WriteClose(1000, nil)

	req := fmt.Sprintf(`["REQ","s1",{"kinds":[4001],"#p":[%q],"limit":0}]`, e8Pubkey)
	if err := cc.conn.WriteMessage(gws.OpcodeText, []byte(req)); err != nil {
		t.Fatal(err)
	}
	waitFrames(t, cc, func(fs []string) bool {
		return len(fs) > 0 && strings.HasPrefix(fs[len(fs)-1], `["EOSE","s1"]`)
	}, "EOSE")

	xaddE8(t, mr, "ev-1", e8Pubkey)
	waitFrames(t, cc, func(fs []string) bool {
		return strings.Contains(strings.Join(fs, ""), `"ev-1"`)
	}, "stream event delivery")

	if err := cc.conn.WriteMessage(gws.OpcodeText, []byte(`["CLOSE","s1"]`)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	before := len(cc.snapshot())
	xaddE8(t, mr, "ev-2", e8Pubkey)
	time.Sleep(300 * time.Millisecond)
	if after := cc.snapshot(); len(after) != before {
		t.Errorf("after CLOSE no delivery expected: %q", after[before:])
	}
}

// ③ local mode never dials the relay websocket.
func TestE8LocalNoRelayWSConnections(t *testing.T) {
	clientURL, _, relayWS, _, stop := testLocalGateway(t)
	defer stop()

	cc := dialCapturing(t, clientURL)
	defer cc.conn.WriteClose(1000, nil)
	_ = cc.conn.WriteMessage(gws.OpcodeText, []byte(fmt.Sprintf(`["REQ","s1",{"kinds":[4001],"#p":[%q],"limit":0}]`, e8Pubkey)))
	waitFrames(t, cc, func(fs []string) bool { return len(fs) > 0 }, "EOSE")

	if n := relayWS.accepted.Load(); n != 0 {
		t.Errorf("relay ws connections = %d, want 0 in local mode", n)
	}
}

// ④ drain: deliveries continue while Drain is in progress (consumer outlives
// the drain window), and in-flight lane work is cleaned up by session close.
func TestE8DrainKeepsDelivering(t *testing.T) {
	clientURL, mr, _, h, stop := testLocalGateway(t)
	defer stop()

	// Two clients: the drain staggers closes over the window, so the later
	// one is still online when the event lands mid-window.
	cc1 := dialCapturing(t, clientURL)
	cc2 := dialCapturing(t, clientURL)
	for i, cc := range []*capturingClient{cc1, cc2} {
		req := fmt.Sprintf(`["REQ","s%d",{"kinds":[4001],"#p":[%q],"limit":0}]`, i, e8Pubkey)
		_ = cc.conn.WriteMessage(gws.OpcodeText, []byte(req))
		waitFrames(t, cc, func(fs []string) bool { return len(fs) > 0 }, "EOSE")
	}

	drainDone := make(chan int, 1)
	go func() { drainDone <- h.Drain(context.Background(), 1500*time.Millisecond) }()
	time.Sleep(100 * time.Millisecond) // inside the drain window

	xaddE8(t, mr, "ev-drain", e8Pubkey)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		all := strings.Join(append(cc1.snapshot(), cc2.snapshot()...), "")
		if strings.Contains(all, `"ev-drain"`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if all := strings.Join(append(cc1.snapshot(), cc2.snapshot()...), ""); !strings.Contains(all, `"ev-drain"`) {
		t.Fatal("no client received the event during the drain window")
	}

	<-drainDone
	for _, cc := range []*capturingClient{cc1, cc2} {
		select {
		case <-cc.closed:
		case <-time.After(3 * time.Second):
			t.Fatal("client not closed by drain")
		}
	}
	// Index cleanup after the drain closed the session.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.localNostr.Index().Entries() == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("index entries after drain = %d, want 0", h.localNostr.Index().Entries())
}

// ⑤ readiness barrier: a failed Start means the instance refuses clients.
func TestE8ReadinessBarrier(t *testing.T) {
	relayHTTP := fakeRelayHTTPServer(t)
	relayWS := newMockUpstream()
	defer relayWS.close()
	sb := newMockUpstream()
	defer sb.close()

	h := NewHandler(config.Env{
		RelayURL: relayWS.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
		NostrLinkMode:            "local",
		RedisAddr:                "127.0.0.1:1", // unreachable
		NostrStream:              e8Stream,
		RelayHTTPBaseURL:         relayHTTP.URL,
		RelayHTTPSecret:          "s",
	}, metrics.New())
	if err := h.StartNostrLink(context.Background()); err == nil {
		t.Fatal("Start against unreachable Redis must fail")
	}

	srv := httptest.NewServer(h)
	defer srv.Close()
	cc := &capturingClient{closed: make(chan struct{})}
	rh := http.Header{}
	rh.Set("Pubkey", e8Pubkey)
	c, _, err := gws.NewClient(cc, &gws.ClientOption{Addr: "ws" + srv.URL[len("http"):], RequestHeader: rh})
	if err == nil {
		cc.conn = c
		go c.ReadLoop()
		select {
		case <-cc.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("not-ready instance must reject/close client connections")
		}
	}
}

// ② a ws-mode gateway and a local-mode gateway coexist without interference.
func TestE8WsAndLocalCoexist(t *testing.T) {
	wsURL, relay, _, stopWS := testGateway(t, 0, 0)
	defer stopWS()
	localURL, mr, _, _, stopLocal := testLocalGateway(t)
	defer stopLocal()

	wsClient := dialCapturing(t, wsURL)
	defer wsClient.conn.WriteClose(1000, nil)
	localClient := dialCapturing(t, localURL)
	defer localClient.conn.WriteClose(1000, nil)

	// ws path: frame reaches the mock relay upstream (it echoes an EOSE).
	_ = wsClient.conn.WriteMessage(gws.OpcodeText, []byte(`["REQ","w1",{"kinds":[1]}]`))
	waitFrames(t, wsClient, func(fs []string) bool {
		return strings.Contains(strings.Join(fs, ""), `["EOSE","mock"]`)
	}, "relay echo on ws path")
	_ = relay

	// local path: EOSE + stream delivery, untouched by the ws gateway.
	_ = localClient.conn.WriteMessage(gws.OpcodeText, []byte(fmt.Sprintf(`["REQ","s1",{"kinds":[4001],"#p":[%q],"limit":0}]`, e8Pubkey)))
	waitFrames(t, localClient, func(fs []string) bool { return len(fs) > 0 }, "EOSE on local")
	xaddE8(t, mr, "ev-co", e8Pubkey)
	waitFrames(t, localClient, func(fs []string) bool {
		return strings.Contains(strings.Join(fs, ""), `"ev-co"`)
	}, "local delivery")
	if got := wsClient.snapshot(); strings.Contains(strings.Join(got, ""), "ev-co") {
		t.Error("cross-talk: ws client received local-mode event")
	}
}

// Sanity: the local REQ history path fills explicit limits end to end (smoke
// over the assembled stack; detail is unit-tested in ingress).
func TestE8LocalHistorySmoke(t *testing.T) {
	clientURL, _, _, _, stop := testLocalGateway(t)
	defer stop()
	cc := dialCapturing(t, clientURL)
	defer cc.conn.WriteClose(1000, nil)

	req := fmt.Sprintf(`["REQ","h1",{"kinds":[4001],"#p":[%q],"limit":5}]`, e8Pubkey)
	_ = cc.conn.WriteMessage(gws.OpcodeText, []byte(req))
	fs := waitFrames(t, cc, func(fs []string) bool { return len(fs) > 0 }, "EOSE after history")
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(fs[0]), &arr); err != nil {
		t.Fatalf("bad frame %q", fs[0])
	}
}

// E8 counters must reach the periodic metrics line —
// in-memory-only counters cannot carry the shadow acceptance.
func TestE8MetricsSnapshotObservable(t *testing.T) {
	_, mr, _, h, stop := testLocalGateway(t)
	defer stop()

	xaddE8(t, mr, "ev-metrics", e8Pubkey)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(h.e8Snapshot(), "consumer(recv/badenv/resume/recovered/truncated)=1/") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	seg := h.e8Snapshot()
	if !strings.Contains(seg, "mode=local") || !strings.Contains(seg, "index(entries") {
		t.Fatalf("E8 metrics segment incomplete: %q", seg)
	}
}
