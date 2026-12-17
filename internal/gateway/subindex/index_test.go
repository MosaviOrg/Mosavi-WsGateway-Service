package subindex

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

const (
	pkA = "1111111111111111111111111111111111111111111111111111111111111111"
	pkB = "2222222222222222222222222222222222222222222222222222222222222222"
	pkC = "3333333333333333333333333333333333333333333333333333333333333333"
)

func filtersJSON(t *testing.T, raw string) nostr.Filters {
	t.Helper()
	var fs nostr.Filters
	if err := json.Unmarshal([]byte(raw), &fs); err != nil {
		t.Fatal(err)
	}
	return fs
}

func evt(kind int, pubkey string, ptag string, id string) *nostr.Event {
	e := &nostr.Event{ID: id, PubKey: pubkey, Kind: kind, CreatedAt: 1760000000, Tags: nostr.Tags{}}
	if ptag != "" {
		e.Tags = nostr.Tags{nostr.Tag{"p", ptag}}
	}
	return e
}

// collectSink records delivered frames; accept controls the TryEnqueue result.
type collectSink struct {
	mu     sync.Mutex
	got    []string // subID + ":" + eventID marker (raw)
	accept bool
}

func (c *collectSink) sink() Sink {
	return func(subID string, raw []byte) bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.accept {
			return false
		}
		c.got = append(c.got, subID+":"+string(raw))
		return true
	}
}

func (c *collectSink) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.got)
}

func deliverMatches(ix *Index, e *nostr.Event, raw []byte) {
	for _, tgt := range ix.Match(e) {
		ix.DeliverIfGen(tgt.ConnID, tgt.SubID, tgt.Gen, e.ID, raw)
	}
}

// ---- red line: no pubkey merging, multi-device isolation ----

func TestMultiDeviceIsolation(t *testing.T) {
	ix := New(0, 0)
	s1, s2 := &collectSink{accept: true}, &collectSink{accept: true}
	// Same pubkey on two devices (two connections) with DIFFERENT filters.
	ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[4001],"#p":["`+pkA+`"]}]`), s1.sink())
	ix.Set(2, "sub", filtersJSON(t, `[{"kinds":[4001],"#p":["`+pkB+`"]}]`), s2.sink())

	deliverMatches(ix, evt(4001, pkC, pkA, "e1"), []byte("r1"))
	if s1.count() != 1 || s2.count() != 0 {
		t.Errorf("event for A: s1=%d s2=%d, want 1/0", s1.count(), s2.count())
	}
}

// ---- red line: empty #p never indexed ----

func TestEmptyPTagBranchDropped(t *testing.T) {
	ix := New(0, 0)
	s := &collectSink{accept: true}
	// One empty-#p branch plus one good branch: only the good branch indexes.
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[4001],"#p":[]},{"kinds":[4001],"#p":["`+pkA+`"]}]`), s.sink())
	if gen == 0 {
		t.Fatal("good branch must register")
	}
	deliverMatches(ix, evt(4001, pkC, pkB, "e1"), []byte("r1"))
	if s.count() != 0 {
		t.Errorf("empty-#p branch must not match anything: got %d", s.count())
	}

	// A REQ whose only branch has an empty #p registers NOTHING.
	gen2 := ix.Set(2, "sub", filtersJSON(t, `[{"kinds":[4001],"#p":[]}]`), s.sink())
	if gen2 != 0 || ix.Entries() != 1 {
		t.Errorf("empty-only REQ: gen=%d entries=%d, want 0/1", gen2, ix.Entries())
	}

	// Replacing an existing entry with an empty-only REQ removes it.
	if gen3 := ix.Set(1, "sub", filtersJSON(t, `[{"#p":[]}]`), s.sink()); gen3 != 0 {
		t.Errorf("gen3 = %d, want 0", gen3)
	}
	if ix.Entries() != 0 {
		t.Errorf("entries = %d, want 0", ix.Entries())
	}
}

// ---- bucket coverage: fallback bucket and single delivery on multi-branch hit ----

func TestFallbackBucketAndSingleDelivery(t *testing.T) {
	ix := New(0, 0)
	s := &collectSink{accept: true}
	// Branch 1 selects by #p, branch 2 by author only (fallback bucket).
	ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]},{"authors":["`+pkB+`"]}]`), s.sink())

	// Author event without p-tag: only reachable via the fallback bucket.
	deliverMatches(ix, evt(1, pkB, "", "e1"), []byte("r1"))
	if s.count() != 1 {
		t.Fatalf("author event: delivered %d, want 1", s.count())
	}

	// An event matching BOTH branches must be delivered once.
	deliverMatches(ix, evt(1, pkB, pkA, "e2"), []byte("r2"))
	if s.count() != 2 {
		t.Errorf("multi-branch hit: total %d, want 2 (one more)", s.count())
	}
}

// ---- barrier cases: generation vs Set/Remove interleavings ----

func TestGenerationBarriers(t *testing.T) {
	ix := New(0, 0)
	s1, s2 := &collectSink{accept: true}, &collectSink{accept: true}

	gen1 := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s1.sink())
	gen2 := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s2.sink())
	if gen2 <= gen1 {
		t.Fatalf("generations must be monotonic: %d then %d", gen1, gen2)
	}

	// A slow callback holding the OLD gen must be rejected after the new Set.
	if ix.DeliverIfGen(1, "sub", gen1, "e1", []byte("r1")) {
		t.Error("old-gen deliver must be rejected")
	}
	if s1.count() != 0 || s2.count() != 0 {
		t.Errorf("nothing may be written: s1=%d s2=%d", s1.count(), s2.count())
	}
	if ix.EOSEIfGen(1, "sub", gen1, func() { t.Error("old-gen EOSE ran") }) {
		t.Error("old-gen EOSE must be rejected")
	}

	// Old-gen remove must NOT delete the new generation.
	if ix.RemoveIfGen(1, "sub", gen1) {
		t.Error("old-gen remove must be rejected")
	}
	if ix.Entries() != 1 {
		t.Errorf("entries = %d, want 1", ix.Entries())
	}

	// Delete + recreate never reuses a generation value.
	if !ix.RemoveIfGen(1, "sub", gen2) {
		t.Error("current-gen remove must succeed")
	}
	gen3 := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s1.sink())
	if gen3 <= gen2 {
		t.Errorf("recreated gen %d must exceed %d (no ABA)", gen3, gen2)
	}
}

// ---- handover dedup ----

func TestHandoverDedupBothDirections(t *testing.T) {
	ix := New(10*time.Second, 0)
	s := &collectSink{accept: true}
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())

	// History copy first, live copy second: one delivery.
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("hist"))
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("live"))
	if s.count() != 1 {
		t.Fatalf("history→live: %d deliveries, want 1", s.count())
	}

	// Live copy during history phase first, history copy second: still one.
	ix.DeliverIfGen(1, "sub", gen, "e2", []byte("live"))
	ix.DeliverIfGen(1, "sub", gen, "e2", []byte("hist"))
	if s.count() != 2 {
		t.Fatalf("live→history: total %d, want 2", s.count())
	}

	// Inside the grace window after EOSE the dedup set still applies.
	eoseRan := false
	ix.EOSEIfGen(1, "sub", gen, func() { eoseRan = true })
	if !eoseRan {
		t.Fatal("EOSE callback must run")
	}
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("late"))
	if s.count() != 2 {
		t.Errorf("grace window: total %d, want 2 (late dup suppressed)", s.count())
	}
}

// A rejected enqueue must NOT record the event as seen — the
// other copy must still deliver.
func TestRejectedEnqueueNotRecorded(t *testing.T) {
	ix := New(10*time.Second, 0)
	s := &collectSink{accept: false}
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())

	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("live")) // queue full: dropped
	s.mu.Lock()
	s.accept = true
	s.mu.Unlock()
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("hist")) // history copy must land
	if s.count() != 1 {
		t.Errorf("deliveries = %d, want 1 (dropped copy must not suppress)", s.count())
	}
}

func TestGraceExpiryReleasesDedup(t *testing.T) {
	ix := New(10*time.Second, 0)
	now := time.Unix(1000, 0)
	ix.nowFn = func() time.Time { return now }

	s := &collectSink{accept: true}
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("hist"))
	ix.EOSEIfGen(1, "sub", gen, func() {})

	// Time passes beyond the grace window — purely time-based, no stream
	// position involved (an idle stream must still release the memory).
	now = now.Add(11 * time.Second)
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("live-again"))
	if s.count() != 2 {
		t.Errorf("after grace: %d deliveries, want 2 (duplicates allowed by contract)", s.count())
	}
}

func TestDedupCapEvictsOldest(t *testing.T) {
	ix := New(10*time.Second, 3)
	s := &collectSink{accept: true}
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())

	for i := 0; i < 4; i++ { // e0..e3 — cap 3 evicts e0
		ix.DeliverIfGen(1, "sub", gen, fmt.Sprintf("e%d", i), []byte("x"))
	}
	if ix.DedupEvictions() == 0 {
		t.Error("cap overflow must be counted")
	}
	ix.DeliverIfGen(1, "sub", gen, "e0", []byte("dup-of-evicted"))
	if s.count() != 5 {
		t.Errorf("deliveries = %d, want 5 (evicted id no longer suppressed)", s.count())
	}
	ix.DeliverIfGen(1, "sub", gen, "e3", []byte("dup-of-kept"))
	if s.count() != 5 {
		t.Errorf("deliveries = %d, want 5 (kept id still suppressed)", s.count())
	}
}

// ---- RemoveConn ----

func TestRemoveConn(t *testing.T) {
	ix := New(0, 0)
	s := &collectSink{accept: true}
	ix.Set(1, "a", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())
	ix.Set(1, "b", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkB+`"]}]`), s.sink())
	ix.Set(2, "a", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())

	ix.RemoveConn(1)
	if ix.Entries() != 1 {
		t.Fatalf("entries = %d, want 1", ix.Entries())
	}
	deliverMatches(ix, evt(1, pkC, pkA, "e1"), []byte("r1"))
	if s.count() != 1 {
		t.Errorf("only conn 2 may receive: %d", s.count())
	}
}

// ---- match semantics: shared vectors + fuzz against linear scan ----

func TestMatchSemanticsVectors(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "ingress", "testdata", "baseline", "match_vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Name   string          `json:"name"`
		Filter json.RawMessage `json:"filter"`
		Event  json.RawMessage `json:"event"`
		Match  bool            `json:"match"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		ix := New(0, 0)
		s := &collectSink{accept: true}
		var fs nostr.Filters
		if err := json.Unmarshal([]byte("["+string(v.Filter)+"]"), &fs); err != nil {
			t.Fatal(err)
		}
		var e nostr.Event
		if err := json.Unmarshal(v.Event, &e); err != nil {
			t.Fatal(err)
		}
		gen := ix.Set(1, "sub", fs, s.sink())
		hit := false
		for _, tgt := range ix.Match(&e) {
			if tgt.ConnID == 1 && tgt.Gen == gen {
				hit = true
			}
		}
		if hit != v.Match {
			t.Errorf("%s: Match=%v, vector says %v", v.Name, hit, v.Match)
		}
	}
}

func TestMatchFuzzAgainstLinearScan(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	pks := []string{pkA, pkB, pkC}
	kinds := []int{1, 4001, 39302}

	ix := New(0, 0)
	type reg struct {
		conn    uint64
		filters nostr.Filters
		gen     uint64
	}
	var regs []reg
	for i := 0; i < 60; i++ {
		var parts []string
		for b := 0; b <= rng.Intn(2); b++ {
			switch rng.Intn(3) {
			case 0:
				parts = append(parts, `{"kinds":[`+fmt.Sprint(kinds[rng.Intn(3)])+`],"#p":["`+pks[rng.Intn(3)]+`"]}`)
			case 1:
				parts = append(parts, `{"kinds":[`+fmt.Sprint(kinds[rng.Intn(3)])+`]}`)
			default:
				parts = append(parts, `{"authors":["`+pks[rng.Intn(3)]+`"]}`)
			}
		}
		fs := filtersJSON(t, "["+strings.Join(parts, ",")+"]")
		conn := uint64(i)
		gen := ix.Set(conn, "sub", fs, (&collectSink{accept: true}).sink())
		regs = append(regs, reg{conn: conn, filters: fs, gen: gen})
	}

	for i := 0; i < 200; i++ {
		e := evt(kinds[rng.Intn(3)], pks[rng.Intn(3)], pks[rng.Intn(3)], fmt.Sprintf("e%d", i))
		got := map[uint64]bool{}
		for _, tgt := range ix.Match(e) {
			if got[tgt.ConnID] {
				t.Fatalf("duplicate target for conn %d", tgt.ConnID)
			}
			got[tgt.ConnID] = true
		}
		for _, r := range regs {
			want := false
			for _, f := range r.filters {
				if f.Matches(e) {
					want = true
				}
			}
			if got[r.conn] != want {
				t.Fatalf("event %d conn %d: index=%v linear=%v (filters %v)", i, r.conn, got[r.conn], want, r.filters)
			}
		}
	}
}

// ---- concurrency under -race ----

func TestConcurrentSetDeliverRemove(t *testing.T) {
	ix := New(time.Second, 64)
	var wg sync.WaitGroup
	stop := make(chan struct{})

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			conn := uint64(w)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				gen := ix.Set(conn, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), (&collectSink{accept: true}).sink())
				ix.DeliverIfGen(conn, "sub", gen, fmt.Sprintf("e%d-%d", w, i), []byte("r"))
				ix.EOSEIfGen(conn, "sub", gen, func() {})
				if i%3 == 0 {
					ix.RemoveIfGen(conn, "sub", gen)
				}
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		e := evt(1, pkC, pkA, "em")
		for {
			select {
			case <-stop:
				return
			default:
				for _, tgt := range ix.Match(e) {
					ix.DeliverIfGen(tgt.ConnID, tgt.SubID, tgt.Gen, "em", []byte("r"))
				}
				ix.RemoveConn(99)
			}
		}
	}()

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// The dedup set must be released on grace expiry even when
// the stream is idle (no delivery triggers the lazy path).
func TestDedupSeenClearedWhileIdle(t *testing.T) {
	ix := New(60*time.Millisecond, 0)
	s := &collectSink{accept: true}
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())
	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("hist"))
	ix.EOSEIfGen(1, "sub", gen, func() {})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ix.GraceClears() > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("idle grace expiry must clear the dedup set (no delivery needed)")
}

// Local-mode observability: Delivered counts only frames the sink accepted —
// suppressed duplicates and rejected enqueues stay out, so the metric mirrors
// what actually reached client write queues.
func TestDeliveredCounter(t *testing.T) {
	ix := New(10*time.Second, 0)
	s := &collectSink{accept: true}
	gen := ix.Set(1, "sub", filtersJSON(t, `[{"kinds":[1],"#p":["`+pkA+`"]}]`), s.sink())

	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("hist"))
	if got := ix.Delivered(); got != 1 {
		t.Fatalf("after accepted delivery: Delivered() = %d, want 1", got)
	}

	ix.DeliverIfGen(1, "sub", gen, "e1", []byte("live")) // dedup-suppressed
	if got := ix.Delivered(); got != 1 {
		t.Fatalf("after suppressed duplicate: Delivered() = %d, want 1", got)
	}

	s.mu.Lock()
	s.accept = false
	s.mu.Unlock()
	ix.DeliverIfGen(1, "sub", gen, "e2", []byte("live")) // sink rejects
	if got := ix.Delivered(); got != 1 {
		t.Fatalf("after rejected enqueue: Delivered() = %d, want 1", got)
	}
}
