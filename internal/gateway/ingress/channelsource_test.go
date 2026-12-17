package ingress

import (
	"context"
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
)

func TestNewDBChannelSource_EmptyDSN(t *testing.T) {
	if _, err := newDBChannelSource("", ""); err == nil {
		t.Fatal("expected error for empty dsn")
	}
}

// The schema must be escaped with QuoteIdentifier when concatenated into SQL: it is an identifier and cannot use a $1 placeholder.
func TestChannelMembersQuery_QuotesSchema(t *testing.T) {
	got := channelMembersQuery("other_channel")
	if !strings.Contains(got, `"other_channel".channel_members`) {
		t.Fatalf("schema not quoted correctly: %s", got)
	}
	// A malicious schema name containing double quotes must not escape the identifier boundary
	evil := channelMembersQuery(`x" ; DROP TABLE t; --`)
	if strings.Contains(evil, "DROP TABLE t;") && !strings.Contains(evil, `""`) {
		t.Fatalf("schema not escaped: %s", evil)
	}
}

// With an empty DSN NewHandler does not enable aggregation (channels is nil), and channel-agg- REQ degrades to pass-through.
func TestNewHandler_NoDSN_AggDisabled(t *testing.T) {
	h := NewRouter(Config{}, metrics.New())
	if h.channels != nil {
		t.Fatal("aggregate subscription should be disabled when no DSN")
	}
}

// With a bad DSN (cannot connect) NewHandler degrades without panicking and without enabling aggregation; the gateway can still start.
func TestNewHandler_BadDSN_Degrades(t *testing.T) {
	h := NewRouter(Config{ChannelDBDSN: "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable&connect_timeout=1"}, metrics.New())
	if h.channels != nil {
		t.Fatal("aggregate subscription should be disabled when DB unreachable")
	}
}

// Basic contract of the mock source (GetChannels returns a copy of the injected value).
func TestMockChannelSource(t *testing.T) {
	cs := newMockChannelSource()
	cs.set("pk1", []string{"a", "b"})
	got, err := cs.GetChannels(context.Background(), "pk1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %v", got)
	}
	// Modifying the return value must not affect the internal state
	got[0] = "x"
	again, _ := cs.GetChannels(context.Background(), "pk1")
	if again[0] != "a" {
		t.Fatal("GetChannels must return a copy")
	}
	// Unknown pubkey → empty
	none, _ := cs.GetChannels(context.Background(), "unknown")
	if len(none) != 0 {
		t.Fatalf("unknown pubkey should be empty, got %v", none)
	}
}
