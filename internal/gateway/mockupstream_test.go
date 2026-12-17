package gateway

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"

	"github.com/lxzan/gws"
)

// mockUpstream is a minimal ws server that simulates the relay / SB upstream.
// It accepts connections and optionally echoes received frames; used for lifecycle/chaos tests, with no dependency on a live deployment.
type mockUpstream struct {
	srv      *httptest.Server
	wsURL    string
	conns    atomic.Int64 // current number of active upstream connections (to assert no leak)
	accepted atomic.Int64 // total connections accepted
	frames   atomic.Int64 // total data frames received

	mu   sync.Mutex
	live map[*gws.Conn]struct{} // active server-side connections, for dropping them actively

	via atomic.Value // X-Mosavi-Via header of the latest handshake (the gateway sets it only on the SB upstream)
}

// disconnectAll simulates the upstream going down: sends a close frame on every active connection (how a real upstream disconnects).
func (m *mockUpstream) disconnectAll() {
	m.mu.Lock()
	conns := make([]*gws.Conn, 0, len(m.live))
	for c := range m.live {
		conns = append(conns, c)
	}
	m.mu.Unlock()
	for _, c := range conns {
		_ = c.WriteClose(1001, nil)
	}
}

type mockHandler struct{ m *mockUpstream }

func (h *mockHandler) OnOpen(c *gws.Conn) {
	h.m.conns.Add(1)
	h.m.accepted.Add(1)
	h.m.mu.Lock()
	h.m.live[c] = struct{}{}
	h.m.mu.Unlock()
}
func (h *mockHandler) OnClose(c *gws.Conn, err error) {
	h.m.conns.Add(-1)
	h.m.mu.Lock()
	delete(h.m.live, c)
	h.m.mu.Unlock()
}
func (h *mockHandler) OnPing(c *gws.Conn, b []byte) { _ = c.WritePong(b) }
func (h *mockHandler) OnPong(c *gws.Conn, b []byte) {}
func (h *mockHandler) OnMessage(c *gws.Conn, msg *gws.Message) {
	// Echo one frame (simulating the relay's EVENT/EOSE downlink), keeping the frame type valid.
	defer msg.Close()
	h.m.frames.Add(1)
	b := msg.Bytes()
	if len(b) > 0 && b[0] == '[' {
		_ = c.WriteString(`["EOSE","mock"]`)
	} else if len(b) > 0 && b[0] == '{' {
		_ = c.WriteString(`{"type":"mock-ack"}`)
	}
}

func newMockUpstream() *mockUpstream {
	m := &mockUpstream{live: map[*gws.Conn]struct{}{}}
	up := gws.NewUpgrader(&mockHandler{m: m}, &gws.ServerOption{})
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.via.Store(r.Header.Get("X-Mosavi-Via"))
		c, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		go c.ReadLoop()
	}))
	// httptest gives http://, the ws client needs ws://
	m.wsURL = "ws" + m.srv.URL[len("http"):]
	return m
}

func (m *mockUpstream) close() { m.srv.Close() }
