package ingress

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/subindex"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// shadow mode: direct REQ/CLOSE and the aggregate apply path mirror into the
// shadow index while the ws path keeps serving.
func TestShadowTaps(t *testing.T) {
	sh := subindex.NewShadow(1, time.Second)
	r := NewRouter(Config{}, metrics.New()).WithShadow(sh)
	relay := &recordingRelay{}
	c := NewClient(newFakeConn(lnPubkey), relay, nil)

	r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","s1",{"kinds":[4001],"#p":["`+lnPubkey+`"],"limit":0}]`))
	if sh.Index().Entries() != 1 {
		t.Fatalf("shadow entries after REQ = %d, want 1", sh.Index().Entries())
	}
	if len(relay.snapshot()) != 1 {
		t.Fatalf("ws path must still forward: %d frames", len(relay.snapshot()))
	}

	r.HandleFrame(c, gws.OpcodeText, []byte(`["CLOSE","s1"]`))
	if sh.Index().Entries() != 0 {
		t.Fatalf("shadow entries after CLOSE = %d, want 0", sh.Index().Entries())
	}

	// Aggregate apply path tap.
	if err := r.applySubscription(c, "channel-agg-1", 0, []string{lnPubkey}); err != nil {
		t.Fatal(err)
	}
	if sh.Index().Entries() != 1 {
		t.Fatalf("shadow entries after agg apply = %d, want 1", sh.Index().Entries())
	}
	if err := r.applySubscription(c, "channel-agg-1", 0, nil); err != nil {
		t.Fatal(err)
	}
	if sh.Index().Entries() != 0 {
		t.Fatalf("shadow entries after empty agg = %d, want 0", sh.Index().Entries())
	}
}
