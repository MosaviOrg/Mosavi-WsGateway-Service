package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
)

// Only /ws and the health checks are registered: a debug route on the same listener would have no authentication.
func TestEngineHasNoDebugRoutes(t *testing.T) {
	cfg := config.Env{}
	r := NewEngine(cfg, gateway.NewHandler(cfg, metrics.New()))

	for _, path := range []string{"/debug/kill-relay", "/debug/"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusNotFound {
			t.Errorf("GET %s: status %d, want 404", path, w.Code)
		}
	}
	for _, rt := range r.Routes() {
		if rt.Path != "/ws" && rt.Path != "/healthz" && rt.Path != "/health" {
			t.Errorf("unexpected route %s %s", rt.Method, rt.Path)
		}
	}

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Errorf("GET /healthz: status %d, want 200", w.Code)
	}
}
