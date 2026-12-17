package ingress

import (
	"fmt"
	"strings"
	"testing"
)

func reqFrame(id string, pad int) []byte {
	return []byte(`["REQ","` + id + `",{"kinds":[1],"search":"` + strings.Repeat("x", pad) + `"}]`)
}

// A client sending many distinct REQs cannot grow the replay cache past its bounds; the earliest entries are kept.
func TestReqCacheBoundedBySubscriptions(t *testing.T) {
	c := newReqCache(0, 0) // defaults
	full := 0
	for i := 0; i < 5000; i++ {
		if c.note(reqFrame(fmt.Sprintf("s%d", i), 0)) {
			full++
		}
	}
	got := c.snapshot()
	if len(got) != DefaultReqCacheMaxSubs || full != 5000-DefaultReqCacheMaxSubs {
		t.Fatalf("cached %d (full reported %d times), want %d", len(got), full, DefaultReqCacheMaxSubs)
	}
	if !strings.Contains(string(got[0]), `"s0"`) || !strings.Contains(string(got[len(got)-1]), fmt.Sprintf(`"s%d"`, DefaultReqCacheMaxSubs-1)) {
		t.Fatalf("the earliest subscriptions must be kept: first %s last %s", got[0], got[len(got)-1])
	}
}

func TestReqCacheBoundedByBytes(t *testing.T) {
	c := newReqCache(1000, 10<<10)
	for i := 0; i < 100; i++ {
		c.note(reqFrame(fmt.Sprintf("s%d", i), 1000))
	}
	total := 0
	for _, f := range c.snapshot() {
		total += len(f)
	}
	if total > 10<<10 || c.bytes != total {
		t.Fatalf("cached %d bytes (accounted %d), limit %d", total, c.bytes, 10<<10)
	}
	if c.note(reqFrame("huge", 20<<10)) != true {
		t.Fatal("a single REQ larger than the byte bound must not be cached")
	}
}

// CLOSE from the client and CLOSED from the relay free their entries; a replaced REQ keeps one entry.
func TestReqCacheEviction(t *testing.T) {
	c := newReqCache(2, 1<<20)
	c.note(reqFrame("a", 0))
	c.note(reqFrame("b", 0))
	if !c.note(reqFrame("c", 0)) {
		t.Fatal("third subscription must not fit a cache of 2")
	}
	if c.note(reqFrame("a", 10)) {
		t.Fatal("replacing an existing subscription must fit")
	}
	c.note([]byte(`["CLOSE","a"]`))
	if c.note(reqFrame("c", 0)) {
		t.Fatal("after CLOSE there is room again")
	}
	cl := &Client{reqs: c}
	cl.NoteRelayFrame([]byte(`["CLOSED","b","error: rejected"]`))
	cl.NoteRelayFrame([]byte(`["EOSE","c"]`))
	got := c.snapshot()
	if len(got) != 1 || !strings.Contains(string(got[0]), `"c"`) {
		t.Fatalf("after relay CLOSED for b: %q", got)
	}
	if c.bytes != len(got[0]) {
		t.Fatalf("byte accounting %d, want %d", c.bytes, len(got[0]))
	}
}
