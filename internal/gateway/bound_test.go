package gateway

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/upstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// On both paths - active reconnect and the upstream dropping by itself - the old binding must not write into the new connection, and cleaning up the old connection must not affect the new one.
func TestBoundRelayCannotCrossReconnect(t *testing.T) {
	for name, drop := range map[string]func(*mockUpstream, *upstream.Reconnecting){
		"force":      func(_ *mockUpstream, u *upstream.Reconnecting) { u.ForceReconnect() },
		"disconnect": func(m *mockUpstream, _ *upstream.Reconnecting) { m.disconnectAll() },
	} {
		t.Run(name, func(t *testing.T) { testBoundAcrossReconnect(t, drop) })
	}
}

func testBoundAcrossReconnect(t *testing.T, drop func(*mockUpstream, *upstream.Reconnecting)) {
	mock := newMockUpstream()
	defer mock.close()
	reconnected := make(chan struct{}, 2)
	u, err := upstream.NewReconnecting("relay", mock.wsURL, http.Header{}, upstream.Heartbeat{PingInterval: time.Hour, Deadline: time.Hour, ReconnectBackoff: 10 * time.Millisecond}, func(gws.Opcode, []byte, string) {}, func(func(gws.Opcode, []byte) error) { reconnected <- struct{}{} }, metrics.New(), "bound-test")
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	waitFor(t, time.Second, func() bool { return mock.conns.Load() == 1 }, func() string { return "upstream not open" })
	old := u.Snapshot()
	drop(mock, u)
	select {
	case <-reconnected:
	case <-time.After(time.Second):
		t.Fatal("no reconnect")
	}
	if err := old.Send(gws.OpcodeText, []byte(`["REQ","old",{}]`)); !errors.Is(err, upstream.ErrDown) {
		t.Fatalf("stale binding accepted: %v", err)
	}
	old.Close()
	if err := u.Snapshot().Send(gws.OpcodeText, []byte(`["REQ","new",{}]`)); err != nil {
		t.Fatalf("old cleanup damaged new connection: %v", err)
	}
}
