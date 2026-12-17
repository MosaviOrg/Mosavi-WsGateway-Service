package ingress

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/nbd-wtf/go-nostr"
)

// Legacy wire-behavior baseline for the E8 local mode.
//
// testdata/baseline/wire_cases.json records the relay's current reply frames
// for cold nostr paths, read from the relay sources and verified against a
// test deployment with `probe baseline`. The local-mode uplink replays this
// table byte-for-byte; intentional deviations carry a non-empty whitelist_local.
//
// Wire format fact (verified on a test deployment): the relay writes every frame
// through gorilla conn.WriteJSON, i.e. an encoding/json Encoder — frames are
// HTML-escaped (< > & as < etc.) and carry a trailing newline byte.
// This includes EVENT frames pushed to subscribers, so local-mode frame
// building must reproduce both properties. The `want` strings
// below hold the exact wire bytes.
//
// testdata/baseline/match_vectors.json pins filter-match semantics across
// the two go-nostr versions in play (relay v0.51.8, gateway v0.52.3): the
// same vectors run in both repos.

type wireCase struct {
	Name string `json:"name"`
	// Send is the raw client frame. It may be deliberately invalid JSON.
	Send string `json:"send"`
	// Want holds expected reply frames in order. With match=exact each
	// entry is the full frame; with match=prefix a frame prefix; with
	// match=manual the case documents behavior probe cannot assert
	// mechanically (needs signed fixtures or data-dependent replies).
	Want  []string `json:"want"`
	Match string   `json:"match"`
	// Source cites the relay code location the expectation was read from.
	Source string `json:"source"`
	// ProbeVerified flips to true once `probe baseline` confirmed the row
	// against a running relay.
	ProbeVerified bool `json:"probe_verified"`
	// WhitelistLocal, when non-empty, describes the intentional local-mode
	// deviation from this baseline row.
	WhitelistLocal string `json:"whitelist_local,omitempty"`
	Notes          string `json:"notes,omitempty"`
}

type matchVector struct {
	Name   string          `json:"name"`
	Filter json.RawMessage `json:"filter"`
	Event  json.RawMessage `json:"event"`
	Match  bool            `json:"match"`
}

func loadBaselineJSON(t *testing.T, name string, v any) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "baseline", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
}

// requiredWireCases mirrors the recorded wire baseline table; losing a row is a
// regression in the baseline itself.
var requiredWireCases = []string{
	"illegal-json",
	"too-few-params",
	"unknown-type",
	"req-no-id",
	"req-id-not-string",
	"req-bad-filter",
	"req-limit-zero",
	"req-history-empty",
	"req-scope-rejected",
	"req-history-timeout",
	"close-ok",
	"close-no-id",
	"auth-decode-fail",
	"auth-fail",
	"count-no-id",
	"count-bad-filter",
	"count-ok-zero",
	"count-policy-rejected",
	"event-decode-fail",
	"event-bad-id",
	"event-bad-sig",
	"event-nip70-protected",
	"event-future-timestamp",
	"event-duplicate",
	"events-not-array",
	"events-bad-id",
	"events-success",
	"req-limit-variants",
	"req-limit-illegal",
	"req-limit-mixed",
	"req-history-order",
}

func TestBaselineWireCasesWellFormed(t *testing.T) {
	var cases []wireCase
	loadBaselineJSON(t, "wire_cases.json", &cases)

	seen := map[string]bool{}
	for _, c := range cases {
		if c.Name == "" || seen[c.Name] {
			t.Errorf("case name missing or duplicated: %q", c.Name)
		}
		seen[c.Name] = true
		if c.Source == "" {
			t.Errorf("%s: missing source citation", c.Name)
		}
		switch c.Match {
		case "exact":
			for _, w := range c.Want {
				if !json.Valid([]byte(w)) {
					t.Errorf("%s: exact want frame is not valid JSON: %s", c.Name, w)
				}
			}
		case "prefix", "manual":
		default:
			t.Errorf("%s: unknown match mode %q", c.Name, c.Match)
		}
	}
	for _, name := range requiredWireCases {
		if !seen[name] {
			t.Errorf("baseline table lost required case %q", name)
		}
	}
}

func TestFilterMatchVectors(t *testing.T) {
	var vectors []matchVector
	loadBaselineJSON(t, "match_vectors.json", &vectors)
	if len(vectors) < 10 {
		t.Fatalf("expected at least 10 match vectors, got %d", len(vectors))
	}

	seen := map[string]bool{}
	for _, v := range vectors {
		if v.Name == "" || seen[v.Name] {
			t.Errorf("vector name missing or duplicated: %q", v.Name)
		}
		seen[v.Name] = true

		var f nostr.Filter
		if err := json.Unmarshal(v.Filter, &f); err != nil {
			t.Errorf("%s: bad filter: %v", v.Name, err)
			continue
		}
		var e nostr.Event
		if err := json.Unmarshal(v.Event, &e); err != nil {
			t.Errorf("%s: bad event: %v", v.Name, err)
			continue
		}
		if got := f.Matches(&e); got != v.Match {
			t.Errorf("%s: Matches=%v, vector says %v", v.Name, got, v.Match)
		}
	}
}
