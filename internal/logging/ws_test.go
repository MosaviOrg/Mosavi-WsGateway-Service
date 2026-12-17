package logging

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lxzan/gws"
)

// echoPanic echoes text frames and panics on "boom".
type echoPanic struct{ gws.BuiltinEventHandler }

func (echoPanic) OnMessage(ws *gws.Conn, m *gws.Message) {
	defer m.Close()
	if m.Data.String() == "boom" {
		panicInCallback()
	}
	_ = ws.WriteMessage(gws.OpcodeText, m.Bytes())
}

func panicInCallback() { panic("callback bug") }

type openPanic struct{ gws.BuiltinEventHandler }

func (openPanic) OnOpen(*gws.Conn) { panicInOpen() }

func panicInOpen() { panic("open bug") }

type wsClient struct {
	gws.BuiltinEventHandler
	msgs   chan string
	closed chan error
	once   sync.Once
}

func (c *wsClient) OnMessage(_ *gws.Conn, m *gws.Message) {
	defer m.Close()
	c.msgs <- m.Data.String()
}

func (c *wsClient) OnClose(_ *gws.Conn, err error) { c.once.Do(func() { c.closed <- err }) }

func serve(t *testing.T, ev gws.Event) string {
	t.Helper()
	up := gws.NewUpgrader(ev, &gws.ServerOption{Recovery: GWSRecovery, Logger: GWSLogger{}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		go ReadLoop(ws, nil, "client")
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func dial(t *testing.T, url string) (*gws.Conn, *wsClient) {
	t.Helper()
	c := &wsClient{msgs: make(chan string, 8), closed: make(chan error, 1)}
	conn, _, err := gws.NewClient(c, &gws.ClientOption{Addr: url})
	if err != nil {
		t.Fatal(err)
	}
	go conn.ReadLoop()
	t.Cleanup(func() { _ = conn.NetConn().Close() })
	return conn, c
}

func waitFor(t *testing.T, buf *syncBuffer, msg string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, l := range jsonLines(t, buf.String()) {
			if l["msg"] == msg {
				return l
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no %q line in %s", msg, buf)
	return nil
}

func TestWSEventPanicClosesOnlyThatConnection(t *testing.T) {
	buf, _ := capture(t, "info", "json")
	url := serve(t, WSEvent{Inner: echoPanic{}, Name: "client"})
	a, ca := dial(t, url)
	b, cb := dial(t, url)

	if err := a.WriteMessage(gws.OpcodeText, []byte("boom")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ca.closed:
		var ce *gws.CloseError
		if !errors.As(err, &ce) || ce.Code != 1011 {
			t.Fatalf("A closed with %v, want 1011", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("A not closed after the panic")
	}
	if err := b.WriteMessage(gws.OpcodeText, []byte("alive")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-cb.msgs:
		if m != "alive" {
			t.Fatalf("echo = %q", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("B stopped working")
	}
	l := waitFor(t, buf, "websocket callback panic recovered, closing the connection")
	if l["level"] != "ERROR" || l["callback"] != "OnMessage" || l["connection"] != "client" || !strings.Contains(l["stack"].(string), "panicInCallback") {
		t.Fatalf("line = %v", l)
	}
}

func TestGWSRecoveryWithoutWrapper(t *testing.T) {
	buf, _ := capture(t, "info", "json")
	url := serve(t, echoPanic{})
	a, ca := dial(t, url)
	if err := a.WriteMessage(gws.OpcodeText, []byte("boom")); err != nil {
		t.Fatal(err)
	}
	l := waitFor(t, buf, "websocket message callback panic recovered")
	if !strings.Contains(l["stack"].(string), "panicInCallback") {
		t.Fatalf("stack = %v", l["stack"])
	}
	// gws's hook keeps the connection open
	if err := a.WriteMessage(gws.OpcodeText, []byte("again")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-ca.msgs:
		if m != "again" {
			t.Fatalf("echo = %q", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("connection stopped after gws recovery")
	}
}

func TestReadLoopBackstop(t *testing.T) {
	buf, _ := capture(t, "info", "json")
	url := serve(t, openPanic{}) // OnOpen is outside gws's recovery
	_, ca := dial(t, url)
	select {
	case <-ca.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("connection not closed")
	}
	l := waitFor(t, buf, "websocket read loop panic recovered, connection closed")
	if !strings.Contains(l["stack"].(string), "panicInOpen") {
		t.Fatalf("stack = %v", l["stack"])
	}
}
