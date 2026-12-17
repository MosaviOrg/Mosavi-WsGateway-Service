package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
)

// TestServeHTTPRejectsBeyondAcceptBurst: dials beyond the burst get 503 with
// Retry-After before any upgrade (and so before any upstream dial).
func TestServeHTTPRejectsBeyondAcceptBurst(t *testing.T) {
	relay := newMockUpstream()
	sb := newMockUpstream()
	m := metrics.New()
	h := NewHandler(config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
		AcceptRate:               1, AcceptBurst: 2,
	}, m)
	srv := httptest.NewServer(h)
	defer func() {
		srv.Close()
		relay.close()
		sb.close()
	}()
	clientURL := "ws" + srv.URL[len("http"):]

	c1 := dialTrackedClient(t, clientURL)
	c2 := dialTrackedClient(t, clientURL)
	waitFor(t, 3*time.Second, func() bool { return m.ClientConns.Load() == 2 }, func() string {
		return "first two clients not registered"
	})

	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("third dial status = %d, want 503", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("503 without Retry-After")
	}
	if got := m.AcceptRejected.Load(); got != 1 {
		t.Fatalf("AcceptRejected = %d, want 1", got)
	}
	if got := relay.accepted.Load(); got != 2 {
		t.Fatalf("relay dials = %d, want 2 (rejected dial must not reach upstream)", got)
	}

	_ = c1.conn.WriteClose(1000, nil)
	_ = c2.conn.WriteClose(1000, nil)
	waitFor(t, 3*time.Second, func() bool { return m.ClientConns.Load() == 0 }, func() string {
		return "clients not released"
	})
}
