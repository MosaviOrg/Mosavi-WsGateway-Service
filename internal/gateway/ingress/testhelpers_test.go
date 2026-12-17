package ingress

import (
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/lxzan/gws"
)

// fakeConn is a recording Conn for ingress tests: it captures Send calls.
type fakeConn struct {
	pubkey    string
	sent      chan sentFrame
	mu        sync.Mutex
	closed    bool
	closeCode uint16
}

type sentFrame struct {
	data  []byte
	class conn.Class
	src   string
}

func newFakeConn(pubkey string) *fakeConn {
	return &fakeConn{pubkey: pubkey, sent: make(chan sentFrame, 8)}
}

func (f *fakeConn) Send(_ gws.Opcode, data []byte, class conn.Class, src string) {
	cp := make([]byte, len(data))
	copy(cp, data)
	select {
	case f.sent <- sentFrame{data: cp, class: class, src: src}:
	default:
	}
}
func (f *fakeConn) Log() *slog.Logger { return slog.New(slog.DiscardHandler) }
func (f *fakeConn) Header() http.Header {
	hd := http.Header{}
	if f.pubkey != "" {
		hd.Set("Pubkey", f.pubkey)
	}
	return hd
}
func (f *fakeConn) Pubkey() string     { return f.pubkey }
func (f *fakeConn) RemoteAddr() string { return "test" }

// waitFor polls cond until it holds or the timeout hits (fails the test).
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

// newFakeConnN is newFakeConn with a custom capture capacity (local-mode
// tests replay many frames).
func newFakeConnN(pubkey string, n int) *fakeConn {
	return &fakeConn{pubkey: pubkey, sent: make(chan sentFrame, n)}
}

func (f *fakeConn) ID() uint64 { return 1 }

func (f *fakeConn) TrySend(_ gws.Opcode, data []byte, class conn.Class, src string) bool {
	cp := make([]byte, len(data))
	copy(cp, data)
	select {
	case f.sent <- sentFrame{data: cp, class: class, src: src}:
		return true
	default:
		return false
	}
}

func (f *fakeConn) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
}

func (f *fakeConn) CloseWith(code uint16, _ string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.closeCode = code
}

func (f *fakeConn) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}
