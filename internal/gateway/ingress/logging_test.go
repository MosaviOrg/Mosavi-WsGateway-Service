package ingress

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/upstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureDefault(t *testing.T) *logBuffer {
	t.Helper()
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	buf := &logBuffer{}
	slog.SetDefault(slog.New(logging.NewHandler(buf, "json", slog.LevelDebug)))
	return buf
}

// A malformed channel-database DSN makes lib/pq fail in url.Parse; its error quotes the whole DSN, password
// included. The line logged at start-up must not contain it.
func TestChannelDBErrorIsSanitised(t *testing.T) {
	buf := captureDefault(t)
	const pass = "s3cr3t-pw"
	dsn := "postgres://gw:" + pass + "@bad host:5432/app?sslmode=disable"
	_, err := newDBChannelSource(dsn, "")
	if err == nil {
		t.Fatal("malformed DSN accepted")
	}
	if !strings.Contains(err.Error(), pass) {
		t.Skip("lib/pq no longer quotes the DSN in this error; nothing to sanitise")
	}
	if got := logmask.Error(err); strings.Contains(got, pass) {
		t.Fatalf("sanitised error still contains the password: %q", got)
	}
	NewRouter(Config{ChannelDBDSN: dsn}, metrics.New())
	out := buf.String()
	if !strings.Contains(out, "channel db unavailable, aggregate subscription disabled") || strings.Contains(out, pass) {
		t.Fatalf("log output = %s", out)
	}
}

type downLink struct{}

func (downLink) Send(gws.Opcode, []byte) error { return upstream.ErrDown }
func (downLink) Close()                        {}

// Frames for an upstream that is down: DEBUG per frame, counted, one WARN for all of them.
func TestUplinkDroppedIsCountedAndRateLimited(t *testing.T) {
	buf := captureDefault(t)
	m := metrics.New()
	r := NewRouter(Config{}, m)
	c := r.NewClient(newFakeConn(strings.Repeat("ab", 32)), downLink{}, func() upstream.Link { return nil })
	for i := 0; i < 5; i++ {
		r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","s1",{}]`))
		r.HandleFrame(c, gws.OpcodeText, []byte(`{"category":"x"}`))
	}
	if m.UplinkDroppedRelay.Load() != 5 || m.UplinkDroppedSB.Load() != 5 {
		t.Fatalf("counters relay=%d sb=%d", m.UplinkDroppedRelay.Load(), m.UplinkDroppedSB.Load())
	}
	if n := strings.Count(buf.String(), `"msg":"client frames dropped, upstream unavailable"`); n > 2 {
		t.Fatalf("WARN not rate-limited: %d lines", n)
	}
}
