package ingress

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// GW_HONOR_REWRITTEN_FILTERS (LocalNostrConfig.HonorRewrittenFilters).

const rwOther = "2222222222222222222222222222222222222222222222222222222222222222"

func honorOn(c *LocalNostrConfig) { c.HonorRewrittenFilters = true }

func rwEvent(id, p string) json.RawMessage {
	return json.RawMessage(`{"id":"` + id + `","pubkey":"` + rwOther + `","created_at":1,"kind":1059,"tags":[["p","` + p + `"]],"content":"x","sig":""}`)
}

// matchedSubs lists the subIDs the index would push evt to.
func matchedSubs(t *testing.T, h *localHarness, raw json.RawMessage) []string {
	t.Helper()
	var out []string
	for _, tgt := range h.ix.Match(mustEvent(t, raw)) {
		out = append(out, tgt.SubID)
	}
	return out
}

func queryBodies(h *localHarness) []string {
	h.fr.mu.Lock()
	defer h.fr.mu.Unlock()
	var out []string
	for _, b := range h.fr.gotQueryBodies {
		var parts []string
		for _, f := range b.Filters {
			parts = append(parts, string(f))
		}
		out = append(out, strings.Join(parts, ","))
	}
	return out
}

const rwClientREQ = `["REQ","s1",{"kinds":[1059],"#p":["` + lnPubkey + `","` + rwOther + `"],"limit":5}]`

var rwNarrowed = []json.RawMessage{json.RawMessage(`{"kinds":[1059],"#p":["` + lnPubkey + `"],"limit":5}`)}

// observe runs the client REQ and records what the client sees, what the
// gateway queried and what the index would push.
func observeREQ(t *testing.T, h *localHarness, req string) (frames, queries, toMe, toOther []string) {
	t.Helper()
	h.handle(req)
	frames = h.frames(300 * time.Millisecond)
	return frames, queryBodies(h), matchedSubs(t, h, rwEvent("m", lnPubkey)), matchedSubs(t, h, rwEvent("o", rwOther))
}

// Off: the rewrite fields are ignored; everything the client sees, the
// history query and the index are identical to a relay that sends none.
func TestHonorRewriteOffIsUnchanged(t *testing.T) {
	plain := newLocalHarness(t, nil)
	f1, q1, m1, o1 := observeREQ(t, plain, rwClientREQ)

	off := newLocalHarness(t, nil)
	off.fr.set(func(f *fakeRelayHTTP) { f.rewritten = true; f.rewriteTo = rwNarrowed })
	f2, q2, m2, o2 := observeREQ(t, off, rwClientREQ)

	if !reflect.DeepEqual(f1, f2) || !reflect.DeepEqual(q1, q2) || !reflect.DeepEqual(m1, m2) || !reflect.DeepEqual(o1, o2) {
		t.Fatalf("off must ignore the rewrite:\nframes %q / %q\nqueries %q / %q\nmatch me %v / %v\nmatch other %v / %v", f1, f2, q1, q2, m1, m2, o1, o2)
	}
	if len(o2) != 1 {
		t.Fatalf("off: the original #p (incl. other) must stay indexed: %v", o2)
	}
	// all-dropped verdict is ignored too: the original filters run
	off2 := newLocalHarness(t, nil)
	off2.fr.set(func(f *fakeRelayHTTP) { f.rewritten = true; f.rewriteTo = nil })
	f3, q3, m3, o3 := observeREQ(t, off2, rwClientREQ)
	if !reflect.DeepEqual(f1, f3) || !reflect.DeepEqual(q1, q3) || !reflect.DeepEqual(m1, m3) || !reflect.DeepEqual(o1, o3) {
		t.Fatalf("off must ignore an all-dropped verdict: %q %q %v %v", f3, q3, m3, o3)
	}
}

// On + rewritten=true: the relay's filters drive the index and the history.
func TestHonorRewriteOnUsesRelayFilters(t *testing.T) {
	h := newLocalHarness(t, honorOn)
	h.fr.set(func(f *fakeRelayHTTP) { f.rewritten = true; f.rewriteTo = rwNarrowed })
	frames, queries, toMe, toOther := observeREQ(t, h, rwClientREQ)

	if len(frames) != 1 || frames[0] != "[\"EOSE\",\"s1\"]\n" {
		t.Fatalf("frames = %q", frames)
	}
	if len(queries) != 1 || strings.Contains(queries[0], rwOther) || !strings.Contains(queries[0], lnPubkey) {
		t.Fatalf("history must query the rewritten filter only: %q", queries)
	}
	if !reflect.DeepEqual(toMe, []string{"s1"}) || len(toOther) != 0 {
		t.Fatalf("index must hold the rewritten filter: me=%v other=%v", toMe, toOther)
	}

	// limit:0 in the rewritten filter is honoured (subscribe only, no history)
	h.fr.set(func(f *fakeRelayHTTP) {
		f.rewriteTo = []json.RawMessage{json.RawMessage(`{"kinds":[1059],"#p":["` + lnPubkey + `"],"limit":0}`)}
	})
	h.handle(`["REQ","s2",{"kinds":[1059],"#p":["` + lnPubkey + `","` + rwOther + `"],"limit":0}]`)
	if got := h.frames(300 * time.Millisecond); len(got) != 1 || got[0] != "[\"EOSE\",\"s2\"]\n" {
		t.Fatalf("subscribe-only frames = %q", got)
	}
	if n := len(queryBodies(h)); n != 1 {
		t.Fatalf("limit:0 must not query history (queries = %d)", n)
	}
	// a rewritten filter without limit gets the explicit 10000 like any other
	h.fr.set(func(f *fakeRelayHTTP) {
		f.rewriteTo = []json.RawMessage{json.RawMessage(`{"kinds":[1059],"#p":["` + lnPubkey + `"]}`)}
	})
	h.handle(`["REQ","s3",{"kinds":[1059],"#p":["` + rwOther + `"]}]`)
	h.frames(300 * time.Millisecond)
	q := queryBodies(h)
	if len(q) != 2 || !strings.Contains(q[1], `"limit":10000`) || strings.Contains(q[1], rwOther) {
		t.Fatalf("rewritten history filter = %q", q)
	}
}

// On + rewritten=true without filters: every filter was dropped — EOSE,
// nothing registered, no history, and an earlier registration of the same
// subID is replaced (removed).
func TestHonorRewriteOnAllDropped(t *testing.T) {
	h := newLocalHarness(t, honorOn)
	h.handle(`["REQ","s1",{"kinds":[1059],"#p":["` + lnPubkey + `"],"limit":0}]`)
	h.frames(300 * time.Millisecond)
	if h.ix.Entries() != 1 {
		t.Fatalf("setup: entries = %d", h.ix.Entries())
	}

	h.fr.set(func(f *fakeRelayHTTP) { f.rewritten = true; f.rewriteTo = nil })
	frames, queries, toMe, toOther := observeREQ(t, h, rwClientREQ)
	if len(frames) != 1 || frames[0] != "[\"EOSE\",\"s1\"]\n" {
		t.Fatalf("all dropped must reply EOSE: %q", frames)
	}
	if h.ix.Entries() != 0 || len(toMe) != 0 || len(toOther) != 0 {
		t.Fatalf("all dropped must register nothing: entries=%d me=%v other=%v", h.ix.Entries(), toMe, toOther)
	}
	if len(queries) != 0 {
		t.Fatalf("all dropped must not query history: %q", queries)
	}
}

// On + rewritten=false: the client's filters are used as before (the relay
// in shadow / off, or nothing narrowed).
func TestHonorRewriteOnNotRewritten(t *testing.T) {
	plain := newLocalHarness(t, nil)
	f1, q1, m1, o1 := observeREQ(t, plain, rwClientREQ)

	h := newLocalHarness(t, honorOn)
	// filters without rewritten=true are not a rewrite verdict: ignored
	h.fr.set(func(f *fakeRelayHTTP) { f.rewritten = false; f.rewriteTo = rwNarrowed })
	f2, q2, m2, o2 := observeREQ(t, h, rwClientREQ)
	if !reflect.DeepEqual(f1, f2) || !reflect.DeepEqual(q1, q2) || !reflect.DeepEqual(m1, m2) || !reflect.DeepEqual(o1, o2) {
		t.Fatalf("rewritten=false must keep the client filters: %q %q %v %v", f2, q2, m2, o2)
	}
}

// On + an undecodable rewritten filter: fail closed (never register the
// unvetted original filters).
func TestHonorRewriteOnUndecodableFailsClosed(t *testing.T) {
	h := newLocalHarness(t, honorOn)
	h.fr.set(func(f *fakeRelayHTTP) { f.rewritten = true; f.rewriteTo = []json.RawMessage{json.RawMessage(`"x"`)} })
	frames, queries, _, _ := observeREQ(t, h, rwClientREQ)
	if len(frames) != 1 || frames[0] != "[\"CLOSED\",\"s1\",\"error: relay unavailable\"]\n" {
		t.Fatalf("frames = %q", frames)
	}
	if h.ix.Entries() != 0 || len(queries) != 0 {
		t.Fatalf("nothing may be registered or queried: entries=%d queries=%q", h.ix.Entries(), queries)
	}
}
