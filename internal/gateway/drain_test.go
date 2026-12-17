package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// TestDrainShedsClientsAndRejectsNew (rolling restart): Drain must
// close every existing client within the window and new upgrades must be
// rejected with 503 while draining.
func TestDrainShedsClientsAndRejectsNew(t *testing.T) {
	relay := newMockUpstream()
	sb := newMockUpstream()
	m := metrics.New()
	h := NewHandler(config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
	}, m)
	srv := httptest.NewServer(h)
	defer func() {
		srv.Close()
		relay.close()
		sb.close()
	}()
	clientURL := "ws" + srv.URL[len("http"):]

	const n = 4
	clients := make([]*trackedClient, 0, n)
	for i := 0; i < n; i++ {
		clients = append(clients, dialTrackedClient(t, clientURL))
	}
	// Wait until every client is registered (OnOpen completed), so the drain
	// snapshot sees all of them regardless of CI load.
	waitFor(t, 3*time.Second, func() bool { return m.ClientConns.Load() == n }, func() string {
		return "clients not all registered before drain"
	})

	closed := h.Drain(context.Background(), 200*time.Millisecond)
	if closed != n {
		t.Fatalf("Drain closed %d clients, want %d", closed, n)
	}
	if !h.Draining() {
		t.Fatal("Draining() = false after Drain")
	}
	for i, c := range clients {
		select {
		case <-c.closed:
		case <-time.After(3 * time.Second):
			t.Fatalf("client %d not closed after drain", i)
		}
	}

	// New upgrades are rejected with 503 while draining (plain GET asserts
	// the status code; a websocket dial error alone could mask other bugs).
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("GET while draining: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status while draining = %d, want 503", resp.StatusCode)
	}
	if _, _, err := gws.NewClient(silentClient{}, &gws.ClientOption{Addr: clientURL}); err == nil {
		t.Fatal("expected new client dial to fail while draining")
	}
}
