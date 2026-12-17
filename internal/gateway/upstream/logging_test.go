package upstream

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) find(t *testing.T, msg string) []map[string]any {
	t.Helper()
	b.mu.Lock()
	s := b.buf.String()
	b.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		var m map[string]any
		if l == "" || json.Unmarshal([]byte(l), &m) != nil {
			continue
		}
		if m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// greeter is an upstream that sends one frame to every new connection.
type greeter struct{ gws.BuiltinEventHandler }

func (greeter) OnOpen(ws *gws.Conn) { _ = ws.WriteMessage(gws.OpcodeText, []byte("hello")) }

func panicInOnDown() { panic("delivery bug") }

func TestUpstreamCallbackPanicClosesOnlyThatLink(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	buf := &lockedBuffer{}
	slog.SetDefault(slog.New(logging.NewHandler(buf, "json", slog.LevelDebug)))

	up := gws.NewUpgrader(greeter{}, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ws, err := up.Upgrade(w, r); err == nil {
			go ws.ReadLoop()
		}
	}))
	t.Cleanup(srv.Close)

	exited := make(chan struct{}, 1)
	m := metrics.New()
	u, err := dialUpstream("relay", "ws"+strings.TrimPrefix(srv.URL, "http"), nil,
		Heartbeat{PingInterval: time.Hour, Deadline: time.Minute},
		func(gws.Opcode, []byte, string) { panicInOnDown() },
		func() { exited <- struct{}{} }, "trace-1", m)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(u.close)
	select {
	case <-exited: // the link was closed and its exit hook ran (Reconnecting would reconnect)
	case <-time.After(3 * time.Second):
		t.Fatal("upstream link not closed after the panic")
	}
	lines := buf.find(t, "websocket callback panic recovered, closing the connection")
	if len(lines) != 1 {
		t.Fatalf("panic lines = %v", lines)
	}
	l := lines[0]
	if l["level"] != "ERROR" || l["trace_id"] != "trace-1" || l["connection"] != "upstream relay" ||
		!strings.Contains(l["stack"].(string), "panicInOnDown") {
		t.Fatalf("line = %v", l)
	}
	if m.UpstreamLost.Load() != 1 {
		t.Fatalf("upstream_lost = %d", m.UpstreamLost.Load())
	}
}

func TestUpstreamCloseLevels(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	buf := &lockedBuffer{}
	slog.SetDefault(slog.New(logging.NewHandler(buf, "json", slog.LevelDebug)))

	up := gws.NewUpgrader(&gws.BuiltinEventHandler{}, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ws, err := up.Upgrade(w, r); err == nil {
			go ws.ReadLoop()
		}
	}))
	t.Cleanup(srv.Close)
	exited := make(chan struct{}, 1)
	u, err := dialUpstream("sb", "ws"+strings.TrimPrefix(srv.URL, "http"), nil,
		Heartbeat{PingInterval: time.Hour, Deadline: time.Minute},
		func(gws.Opcode, []byte, string) {}, func() { exited <- struct{}{} }, "trace-2", nil)
	if err != nil {
		t.Fatal(err)
	}
	u.close() // the gateway closes it: DEBUG, not "lost"
	<-exited
	if got := buf.find(t, "upstream closed"); len(got) != 1 || got[0]["level"] != "DEBUG" {
		t.Fatalf("close line = %v", got)
	}
	if got := buf.find(t, "upstream connection lost, reconnecting"); len(got) != 0 {
		t.Fatalf("a close by the gateway was logged as lost: %v", got)
	}
}
