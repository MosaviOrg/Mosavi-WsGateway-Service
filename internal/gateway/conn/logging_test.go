package conn

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/transport"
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

// lines returns the JSON lines written so far.
func (b *lockedBuffer) lines(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	s := b.buf.String()
	b.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("not JSON: %q", l)
		}
		out = append(out, m)
	}
	return out
}

// captureLogs sends slog.Default() to a buffer (debug and above) for the test.
func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	buf := &lockedBuffer{}
	slog.SetDefault(slog.New(logging.NewHandler(buf, "json", slog.LevelDebug)))
	return buf
}

func countMsg(lines []map[string]any, msg, level string) int {
	n := 0
	for _, l := range lines {
		if l["msg"] == msg && (level == "" || l["level"] == level) {
			n++
		}
	}
	return n
}

// The transport writer of Go-Common logs through the session logger (OnOpen passes Session.Log() as its Logger): drop
// lines at WARN, rate-limited per writer with a summary at Close, a failed write at DEBUG, all with the session's
// trace id.
func TestWriterLinesUseSessionLogger(t *testing.T) {
	buf := captureLogs(t)
	s := &Session{log: slog.Default().With("trace_id", "t-1")}

	// The first frame keeps the writer goroutine busy in WriteMessage, one more fills the queue (size 1): at least
	// four of the six frames are dropped.
	release := make(chan struct{})
	w := transport.NewWriter(blockingConn{release: release}, transport.Config{Queue: 1, Logger: s.Log()})
	for i := 0; i < 6; i++ {
		w.Enqueue(gws.OpcodeText, []byte("frame"), transport.Droppable, "relay")
	}
	w.Close()
	close(release)

	failing := transport.NewWriter(failingConn{}, transport.Config{Logger: s.Log()})
	failing.Enqueue(gws.OpcodeText, []byte("frame"), transport.Droppable, "sb")
	deadline := time.Now().Add(2 * time.Second)
	for countMsg(buf.lines(t), "transport: write failed, writer stopped", "DEBUG") == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	failing.Close()

	l := buf.lines(t)
	if n := countMsg(l, "transport: frame dropped, write queue full", "WARN"); n != 1 {
		t.Fatalf("want 1 drop line (the rest rate-limited), got %d: %v", n, l)
	}
	if n := countMsg(l, "transport: writer closed with dropped frames not logged individually", "WARN"); n != 1 {
		t.Fatalf("want 1 summary line at Close, got %d: %v", n, l)
	}
	if n := countMsg(l, "transport: write failed, writer stopped", "DEBUG"); n != 1 {
		t.Fatalf("want 1 DEBUG write-failure line, got %d: %v", n, l)
	}
	for _, line := range l {
		if line["trace_id"] != "t-1" {
			t.Fatalf("line without the session trace id: %v", line)
		}
	}
}

// blockingConn blocks every write until release is closed.
type blockingConn struct{ release chan struct{} }

func (c blockingConn) WriteMessage(gws.Opcode, []byte) error { <-c.release; return nil }
func (blockingConn) SetWriteDeadline(time.Time) error        { return nil }

// failingConn fails every write as a peer that went away does.
type failingConn struct{}

func (failingConn) WriteMessage(gws.Opcode, []byte) error { return errors.New("broken pipe") }
func (failingConn) SetWriteDeadline(time.Time) error      { return nil }

func TestCloseReasonWithoutAddresses(t *testing.T) {
	if got := closeReason(&gws.CloseError{Code: 1000, Reason: []byte("bye from client")}); got != "close code=1000" {
		t.Fatalf("%q", got)
	}
	op := &net.OpError{Op: "read", Net: "tcp", Source: &net.TCPAddr{IP: net.ParseIP("10.1.1.1"), Port: 9000},
		Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.5"), Port: 55555}, Err: errors.New("connection reset by peer")}
	if got := closeReason(op); got != "read tcp: connection reset by peer" {
		t.Fatalf("%q", got)
	}
}

// A panic in the frame hook (the read loop of one client) is logged with its stack and closes only that client.
func TestFramePanicClosesOnlyThatClient(t *testing.T) {
	buf := captureLogs(t)
	core := NewCore(Config{}, metrics.New(), Hooks{
		Frame: func(s *Session, op gws.Opcode, b []byte) {
			if string(b) == "boom" {
				panicInFrameHook()
			}
			s.Send(gws.OpcodeText, b, Droppable, "test")
		},
	})
	srv := httptest.NewServer(core)
	t.Cleanup(srv.Close)
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	type client struct {
		conn   *gws.Conn
		msgs   chan string
		closed chan error
	}
	dial := func() client {
		h := &recClient{msgs: make(chan string, 8), closed: make(chan error, 1)}
		hdr := http.Header{}
		hdr.Set("Pubkey", strings.Repeat("ab", 32))
		c, _, err := gws.NewClient(h, &gws.ClientOption{Addr: url, RequestHeader: hdr})
		if err != nil {
			t.Fatal(err)
		}
		go c.ReadLoop()
		t.Cleanup(func() { _ = c.NetConn().Close() })
		return client{c, h.msgs, h.closed}
	}
	a, b := dial(), dial()
	if err := a.conn.WriteMessage(gws.OpcodeText, []byte("boom")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-a.closed:
		var ce *gws.CloseError
		if !errors.As(err, &ce) || ce.Code != 1011 {
			t.Fatalf("A closed with %v, want 1011", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("A not closed")
	}
	if err := b.conn.WriteMessage(gws.OpcodeText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-b.msgs:
		if m != "hello" {
			t.Fatalf("echo %q", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("B stopped working")
	}
	var panicLine map[string]any
	for _, l := range buf.lines(t) {
		if l["msg"] == "websocket callback panic recovered, closing the connection" {
			panicLine = l
		}
	}
	if panicLine == nil || panicLine["level"] != "ERROR" || panicLine["pubkey"] != "abab...abab" ||
		!strings.Contains(panicLine["stack"].(string), "panicInFrameHook") {
		t.Fatalf("panic line = %v", panicLine)
	}
}

func panicInFrameHook() { panic("frame hook bug") }

type recClient struct {
	gws.BuiltinEventHandler
	msgs   chan string
	closed chan error
	once   sync.Once
}

func (c *recClient) OnMessage(_ *gws.Conn, m *gws.Message) {
	defer m.Close()
	c.msgs <- m.Data.String()
}

func (c *recClient) OnClose(_ *gws.Conn, err error) { c.once.Do(func() { c.closed <- err }) }
