package config

import (
	"strings"
	"testing"
	"time"
)

// E8 (nostr link mode) config surface: parsing, defaults, and the startup
// requirements of each mode. Fatal-on-invalid is implemented via
// validateNostrLink returning an error (NewEnv turns it into log.Fatalf), so
// the error paths are testable.

func TestNostrLinkDefaults(t *testing.T) {
	e := NewEnv()
	if e.NostrLinkMode != "ws" {
		t.Errorf("NostrLinkMode default = %q, want ws", e.NostrLinkMode)
	}
	if e.NostrStream != "nostr:events" {
		t.Errorf("NostrStream default = %q", e.NostrStream)
	}
	if e.RelayPublishTimeout != 5*time.Second || e.RelayQueryTimeout != 8*time.Second {
		t.Errorf("relay timeouts = %v / %v", e.RelayPublishTimeout, e.RelayQueryTimeout)
	}
	if e.DedupGrace != 10*time.Second || e.DedupCap != 1024 {
		t.Errorf("dedup defaults = %v / %d", e.DedupGrace, e.DedupCap)
	}
	if e.RedisAddr != "" || e.RelayHTTPBaseURL != "" || e.RelayHTTPSecret != "" {
		t.Errorf("redis/relay-http must default empty: %+v", e)
	}
}

func TestNostrLinkModeParsing(t *testing.T) {
	for _, mode := range []string{"ws", "shadow", "local"} {
		t.Setenv("GW_NOSTR_LINK_MODE", mode)
		if got, err := nostrLinkMode(); err != nil || got != mode {
			t.Errorf("mode %q: got (%q, %v)", mode, got, err)
		}
	}
	t.Setenv("GW_NOSTR_LINK_MODE", "bogus")
	if _, err := nostrLinkMode(); err == nil {
		t.Error("invalid mode must be rejected, not silently defaulted")
	}
}

func TestNostrLinkEnvOverrides(t *testing.T) {
	t.Setenv("GW_NOSTR_LINK_MODE", "local")
	t.Setenv("GW_REDIS_ADDR", "redis:6379")
	t.Setenv("GW_REDIS_TLS", "1")
	t.Setenv("GW_REDIS_PASSWORD", "pw")
	t.Setenv("GW_NOSTR_STREAM", "nostr:events-test")
	t.Setenv("GW_RELAY_HTTP_BASE_URL", "http://relay:8001")
	t.Setenv("GW_RELAY_HTTP_SECRET", "s3cret")
	t.Setenv("GW_RELAY_PUBLISH_TIMEOUT", "3s")
	t.Setenv("GW_RELAY_QUERY_TIMEOUT", "11s")
	t.Setenv("GW_DEDUP_GRACE", "20s")
	t.Setenv("GW_DEDUP_CAP", "2048")

	e := NewEnv()
	if e.NostrLinkMode != "local" || e.RedisAddr != "redis:6379" || !e.RedisTLS || e.RedisPassword != "pw" {
		t.Errorf("redis surface: %+v", e)
	}
	if e.NostrStream != "nostr:events-test" || e.RelayHTTPBaseURL != "http://relay:8001" || e.RelayHTTPSecret != "s3cret" {
		t.Errorf("relay-http surface: %+v", e)
	}
	if e.RelayPublishTimeout != 3*time.Second || e.RelayQueryTimeout != 11*time.Second {
		t.Errorf("timeouts: %+v", e)
	}
	if e.DedupGrace != 20*time.Second || e.DedupCap != 2048 {
		t.Errorf("dedup: %+v", e)
	}
}

func TestValidateNostrLink(t *testing.T) {
	cases := []struct {
		name    string
		env     Env
		wantErr string
	}{
		{"ws-needs-nothing", Env{NostrLinkMode: "ws"}, ""},
		{"shadow-needs-redis", Env{NostrLinkMode: "shadow"}, "GW_REDIS_ADDR"},
		{"shadow-ok", Env{NostrLinkMode: "shadow", RedisAddr: "r:6379"}, ""},
		{"local-needs-relay-http", Env{NostrLinkMode: "local", RedisAddr: "r:6379"}, "GW_RELAY_HTTP_BASE_URL"},
		{"local-needs-secret", Env{NostrLinkMode: "local", RedisAddr: "r:6379", RelayHTTPBaseURL: "http://r"}, "GW_RELAY_HTTP_SECRET"},
		{"local-ok", Env{NostrLinkMode: "local", RedisAddr: "r:6379", RelayHTTPBaseURL: "http://r", RelayHTTPSecret: "s"}, ""},
	}
	for _, c := range cases {
		err := validateNostrLink(c.env)
		if c.wantErr == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", c.name, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), c.wantErr) {
			t.Errorf("%s: err = %v, want mention of %s", c.name, err, c.wantErr)
		}
	}
}

// GW_HONOR_REWRITTEN_FILTERS defaults to on (the relay's narrowing is honored in local mode); only an explicit
// off / 0 / false / no turns it off, and any other value is rejected instead of silently picking a side.
func TestHonorRewrittenFiltersEnv(t *testing.T) {
	t.Setenv("GW_HONOR_REWRITTEN_FILTERS", "")
	if !NewEnv().HonorRewrittenFilters {
		t.Fatal("default must be on")
	}
	for v, want := range map[string]bool{
		"on": true, "ON": true, "1": true, "true": true, "yes": true, " on ": true,
		"off": false, "OFF": false, "0": false, "false": false, "no": false,
	} {
		t.Setenv("GW_HONOR_REWRITTEN_FILTERS", v)
		if got, err := honorRewrittenFilters(); err != nil || got != want {
			t.Errorf("%q: got (%v, %v), want %v", v, got, err, want)
		}
	}
	for _, v := range []string{"bogus", "enabled", "2"} {
		t.Setenv("GW_HONOR_REWRITTEN_FILTERS", v)
		if _, err := honorRewrittenFilters(); err == nil {
			t.Errorf("%q must be rejected", v)
		}
	}
}

// GW_LISTEN defaults to loopback: the gateway trusts the Pubkey header of the handshake, so it must not listen on every
// interface unless the operator chooses an address explicitly (and isolates it).
func TestListenDefaultsToLoopback(t *testing.T) {
	t.Setenv("GW_LISTEN", "")
	if got := NewEnv().Listen; got != "127.0.0.1:9000" {
		t.Fatalf("Listen default = %q, want 127.0.0.1:9000", got)
	}
	t.Setenv("GW_LISTEN", "0.0.0.0:9000")
	if got := NewEnv().Listen; got != "0.0.0.0:9000" {
		t.Fatalf("explicit GW_LISTEN not honoured: %q", got)
	}
}
