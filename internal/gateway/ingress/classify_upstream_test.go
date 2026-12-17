package ingress

import "testing"

func TestIsNostrUpstreamFrame(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		// nostr verbs that go to the relay
		{"REQ", `["REQ","sub1",{"kinds":[1]}]`, true},
		{"EVENT", `["EVENT",{"kind":1}]`, true},
		{"EVENTS", `["EVENTS",{}]`, true},
		{"CLOSE", `["CLOSE","sub1"]`, true},
		{"COUNT", `["COUNT","sub1",{}]`, true},
		{"AUTH", `["AUTH","challenge"]`, true},
		// Note: client nostr frames are compact (no space after [); direct prefix comparison does not tolerate whitespace (performance first).
		// [ array frames that go to SB (non-nostr verbs)
		{"AcceptCall", `["AcceptCall",{"callId":"x"}]`, false},
		{"RejectCall", `["RejectCall",{}]`, false},
		{"unknown verb", `["Foo","bar"]`, false},
		// Edge cases
		{"longer word with the EVENT prefix is not misjudged", `["EVENTXYZ",{}]`, false},
		{"empty", ``, false},
		{"only [", `[`, false},
		{"non-string after [", `[1,2]`, false},
		{"starting with { is not nostr", `{"type":"x"}`, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isNostrUpstreamFrame([]byte(c.in)); got != c.want {
				t.Errorf("isNostrUpstreamFrame(%q) = %v, want %v", c.in, got, c.want)
			}
		})
	}
}

// BenchmarkIsNostrUpstreamFrame verifies that the high-frequency routing path allocates nothing.
func BenchmarkIsNostrUpstreamFrame(b *testing.B) {
	req := []byte(`["REQ","sub-abc",{"kinds":[1,4],"authors":["deadbeef"],"limit":50}]`)
	sb := []byte(`["AcceptCall",{"callId":"abc-123","from":"x"}]`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = isNostrUpstreamFrame(req)
		_ = isNostrUpstreamFrame(sb)
	}
}
