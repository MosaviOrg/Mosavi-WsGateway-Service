package ingress

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// E8 local mode: aggregate subscriptions enter the index through aggApplier —
// one per subID, with its own mutex as the producer's atomic section
// and the three-step refresh protocol:
// ① shrink to old∩new immediately (revocation needs no admission),
// ② ReqAccept the new set, ③ replace on success / remove-all + CLOSED on an
// explicit rejection / stay at the intersection when unreachable.

const (
	chanA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	chanB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	chanC = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

func aggEvent(ch, id string) string {
	return fmt.Sprintf(`{"id":%q,"pubkey":"%s","created_at":1,"kind":4001,"tags":[["p",%q]],"content":"m","sig":""}`, id, lnPubkey, ch)
}

// deliverAgg pushes one event through Match→DeliverIfGen like the consumer.
func (h *localHarness) deliverAgg(t *testing.T, ch, id string) {
	t.Helper()
	raw := []byte(aggEvent(ch, id))
	for _, tgt := range h.ix.Match(mustEvent(t, raw)) {
		h.ix.DeliverIfGen(tgt.ConnID, tgt.SubID, tgt.Gen, id, raw)
	}
}

// openApplier opens a fresh lifecycle for subID and returns its producer.
func openApplier(h *localHarness, subID string) *aggApplier {
	life := h.c.local.openAggLifecycle(subID)
	return h.c.local.getAggApplier(subID, life)
}

func countEOSE(frames []string) int {
	n := 0
	for _, f := range frames {
		if strings.HasPrefix(f, `["EOSE"`) {
			n++
		}
	}
	return n
}

func countEvents(frames []string) int {
	n := 0
	for _, f := range frames {
		if strings.HasPrefix(f, `["EVENT"`) {
			n++
		}
	}
	return n
}

// ---- ①⑧ empty set and first-failure semantics ----

func TestAggApplyAndEmptySetRemoves(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")

	if err := a.applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 1 {
		t.Fatalf("entries = %d, want 1", h.ix.Entries())
	}
	got := h.frames(150 * time.Millisecond)
	if countEOSE(got) != 1 {
		t.Fatalf("EOSE per successful apply: %q", got)
	}

	// Empty set = removal (red line), and NO EOSE (current CLOSE-path parity).
	if err := a.applySet(nil); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 0 {
		t.Error("empty set must remove the entry")
	}
	if extra := h.frames(150 * time.Millisecond); len(extra) != 0 {
		t.Errorf("empty-set apply must be silent: %q", extra)
	}
}

func TestAggFirstFailureNoEntry(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })
	a := openApplier(h, "channel-agg-1")
	_ = a.applySet([]string{chanA})
	if h.ix.Entries() != 0 {
		t.Error("first registration failure must leave no entry")
	}
}

// ---- ② replacement semantics ----

func TestAggReplaceOldStopsNewDelivers(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	if err := a.applySet([]string{chanB}); err != nil {
		t.Fatal(err)
	}
	frames := h.frames(150 * time.Millisecond)
	if countEOSE(frames) != 1 {
		t.Errorf("one EOSE per cover frame: %q", frames)
	}

	h.deliverAgg(t, chanA, "ea")
	h.deliverAgg(t, chanB, "eb")
	got := h.frames(200 * time.Millisecond)
	if countEvents(got) != 1 || !strings.Contains(strings.Join(got, ""), `"eb"`) {
		t.Errorf("only the new channel may deliver: %q", got)
	}
}

// ---- ④ shrink first, explicit rejection removes all + CLOSED ----

func TestAggShrinkThenRejectRemovesAll(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA, chanB}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	// Slow + rejecting admission for the refresh.
	h.fr.set(func(f *fakeRelayHTTP) {
		f.acceptDelay = 300 * time.Millisecond
		f.acceptReq = false
		f.rejectReason = "blocked: filter not accepted"
	})

	done := make(chan error, 1)
	go func() { done <- a.applySet([]string{chanA, chanC}) }()
	time.Sleep(100 * time.Millisecond) // inside the admission window

	// ① must already be in effect: B (revoked) silent, A (intersection) alive.
	h.deliverAgg(t, chanB, "eb")
	h.deliverAgg(t, chanA, "ea")
	mid := h.frames(150 * time.Millisecond)
	if countEvents(mid) != 1 || !strings.Contains(strings.Join(mid, ""), `"ea"`) {
		t.Errorf("during admission: want only intersection channel A, got %q", mid)
	}

	<-done
	// ③ explicit rejection: everything removed, CLOSED sent.
	if h.ix.Entries() != 0 {
		t.Error("explicit rejection must remove all")
	}
	tail := h.frames(150 * time.Millisecond)
	if !strings.Contains(strings.Join(tail, ""), `["CLOSED","channel-agg-1","blocked: filter not accepted"]`) {
		t.Errorf("missing CLOSED: %q", tail)
	}
}

// ---- ⑤ blacklist: same-set refresh rejected → removed + CLOSED ----

func TestAggBlacklistedRefreshRemovesAll(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.acceptReq = false; f.rejectReason = "blocked: pubkey blacklisted" })
	_ = a.applySet([]string{chanA})
	if h.ix.Entries() != 0 {
		t.Error("blacklisted refresh must remove the subscription")
	}
	got := h.frames(150 * time.Millisecond)
	if !strings.Contains(strings.Join(got, ""), "blocked: pubkey blacklisted") {
		t.Errorf("missing CLOSED with reason: %q", got)
	}
}

// ---- ⑥ unreachable: stay at the intersection, recover on re-push ----

func TestAggUnreachableStaysAtIntersection(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA, chanB}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })
	_ = a.applySet([]string{chanA, chanC})

	h.deliverAgg(t, chanB, "eb") // revoked: silent
	h.deliverAgg(t, chanA, "ea") // intersection: delivers
	h.deliverAgg(t, chanC, "ec") // not yet admitted: silent
	got := h.frames(200 * time.Millisecond)
	if countEvents(got) != 1 || !strings.Contains(strings.Join(got, ""), `"ea"`) {
		t.Errorf("intersection-only delivery expected: %q", got)
	}

	// Watch re-push recovers the full set once the relay is back.
	h.fr.set(func(f *fakeRelayHTTP) { f.down = false })
	if err := a.applySet([]string{chanA, chanC}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)
	h.deliverAgg(t, chanC, "ec2")
	got = h.frames(200 * time.Millisecond)
	if countEvents(got) != 1 {
		t.Errorf("recovered set must deliver C: %q", got)
	}
}

// ---- ⑦ stop during the admission gap: the late Set must not land ----

func TestAggStopDuringApplyGap(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })

	done := make(chan error, 1)
	go func() { done <- a.applySet([]string{chanA}) }()
	time.Sleep(100 * time.Millisecond) // admission in flight, check already passed
	a.stop()
	<-done

	if h.ix.Entries() != 0 {
		t.Error("a stopped applier must not register a fresh entry")
	}
}

// ---- legacy path wiring: applySubscription in local mode ----

func TestLegacyApplySubscriptionLocal(t *testing.T) {
	h := newLocalHarness(t, nil)
	r := newTestRouter(t).WithChannelSource(fakeChans{chanA})

	// The real entry point: handleAggSubReq opens the lifecycle, then applies.
	if err := r.handleAggSubReq(h.c, "channel-agg-legacy"); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 1 {
		t.Fatalf("entries = %d, want 1", h.ix.Entries())
	}
	got := h.frames(150 * time.Millisecond)
	if countEOSE(got) != 1 {
		t.Errorf("EOSE expected: %q", got)
	}

	// Empty channel set: removal, no relay ws involved, no EOSE.
	if err := r.applySubscription(h.c, "channel-agg-legacy", h.c.agg.life, nil); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 0 {
		t.Error("empty set must remove")
	}
	if extra := h.frames(150 * time.Millisecond); len(extra) != 0 {
		t.Errorf("empty-set path must be silent: %q", extra)
	}
}

// Client CLOSE of the aggregate subID stops the refresh source first: a
// refresh completing after the CLOSE must not resurrect the entry.
func TestLegacyCloseStopsRefreshSource(t *testing.T) {
	h := newLocalHarness(t, nil)
	r := newTestRouter(t)
	life := h.c.local.openAggLifecycle("channel-agg-legacy")
	if err := r.applySubscription(h.c, "channel-agg-legacy", life, []string{chanA}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })
	done := make(chan error, 1)
	go func() { done <- r.applySubscription(h.c, "channel-agg-legacy", life, []string{chanA, chanB}) }()
	time.Sleep(100 * time.Millisecond)

	h.c.HandleLocalFrame([]byte(`["CLOSE","channel-agg-legacy"]`))
	<-done
	time.Sleep(100 * time.Millisecond)
	if h.ix.Entries() != 0 {
		t.Error("refresh completing after CLOSE must not resurrect the subscription")
	}
}

func newTestRouter(t *testing.T) *Router {
	t.Helper()
	return NewRouter(Config{}, nil)
}

// ---- watch-path wiring: cover frames drive the index, End removes ----

func TestWatchLocalCoverFramesDriveIndex(t *testing.T) {
	h := newLocalHarness(t, nil)

	step := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		writeLine(t, w, fmt.Sprintf(`{"code":0,"data":{"type":"ready","cleanupFrame":["CLOSE","channel-agg-1"],"frame":["REQ","channel-agg-1",{"kinds":[4001,5],"#p":[%q],"limit":0}],"channels":[%q]}}`, chanA, chanA))
		step <- "ready"
		time.Sleep(150 * time.Millisecond)
		writeLine(t, w, fmt.Sprintf(`{"code":0,"data":{"type":"frame","frame":["REQ","channel-agg-1",{"kinds":[4001,5],"#p":[%q],"limit":0}],"channels":[%q]}}`, chanB, chanB))
		step <- "frame"
		time.Sleep(300 * time.Millisecond)
		writeLine(t, w, `{"code":0,"data":{"type":"end","reason":"invalid_subscription","permanent":true}}`)
		step <- "end"
		time.Sleep(100 * time.Millisecond)
	}))
	defer srv.Close()

	r := NewRouter(Config{ChannelAggMode: aggModeWatch, ChannelServiceBaseURL: srv.URL}, h.m())
	r.startWatch(h.c, "channel-agg-1")

	<-step
	waitFor(t, 2*time.Second, func() bool { return h.ix.Entries() == 1 }, func() string { return "ready not applied" })
	h.deliverAgg(t, chanA, "ea")
	got := h.frames(200 * time.Millisecond)
	if countEvents(got) != 1 {
		t.Fatalf("ready set must deliver: %q", got)
	}

	<-step // cover frame replacing A with B
	waitFor(t, 2*time.Second, func() bool {
		h.deliverAgg(t, chanB, fmt.Sprintf("eb-%d", time.Now().UnixNano()))
		return countEvents(h.frames(100*time.Millisecond)) >= 1
	}, func() string { return "cover frame not applied" })

	<-step // permanent end removes everything
	waitFor(t, 2*time.Second, func() bool { return h.ix.Entries() == 0 }, func() string {
		return fmt.Sprintf("entries after end = %d", h.ix.Entries())
	})
}

// ---- regression tests ----

// An admission returning AFTER connection teardown must not register a
// zombie entry (the Set barrier is atomic with CloseLocal's sweep).
func TestLocalCloseDuringAdmissionNoZombie(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })

	h.handle(fmt.Sprintf(`["REQ","s1",{"kinds":[4001],"#p":[%q],"limit":0}]`, lnPubkey))
	time.Sleep(100 * time.Millisecond) // admission in flight
	h.c.CloseLocal()
	time.Sleep(400 * time.Millisecond) // admission has returned by now
	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("zombie entry after close: entries = %d, want 0", n)
	}
}

// A stopped aggregate applier must not be permanent — the next cover
// frame (watch re-push after cleanup, or a re-REQ after CLOSE) creates a
// fresh producer and delivery resumes.
func TestAggReapplyAfterStopRecovers(t *testing.T) {
	h := newLocalHarness(t, nil)
	if err := openApplier(h, "channel-agg-1").applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	if !h.c.local.killAggLifecycle("channel-agg-1") {
		t.Fatal("kill must find the lifecycle")
	}
	waitFor(t, time.Second, func() bool { return h.ix.Entries() == 0 }, func() string { return "kill did not remove the entry" })

	// Watch re-push / re-REQ: a NEW lifecycle registers again.
	if err := openApplier(h, "channel-agg-1").applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 1 {
		t.Fatalf("re-apply after stop must register: entries = %d", h.ix.Entries())
	}
	h.frames(150 * time.Millisecond)
	h.deliverAgg(t, chanA, "e-recovered")
	got := h.frames(200 * time.Millisecond)
	if countEvents(got) != 1 {
		t.Errorf("delivery must resume after re-apply: %q", got)
	}
}

// Duplicate channel ids in the new set must not defeat the shrink step —
// a revoked channel stops immediately even when admission is unreachable.
func TestAggDuplicateChannelsStillShrink(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA, chanB}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })
	_ = a.applySet([]string{chanB, chanB}) // duplicates inflate the naive length check

	h.deliverAgg(t, chanA, "e-revoked")
	got := h.frames(200 * time.Millisecond)
	if countEvents(got) != 0 {
		t.Errorf("revoked channel A must stop at step ①: %q", got)
	}
}

// Staleness is last-ISSUED-wins — an older apply whose HTTP returns
// after a newer one must be discarded, not committed.
func TestAggStaleApplyLosesToNewer(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA, chanB}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	// apply-1 (stale: still carries B) is slow; apply-2 (revokes B) is fast
	// and returns first.
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })
	done1 := make(chan error, 1)
	go func() { done1 <- a.applySet([]string{chanA, chanB}) }()
	time.Sleep(50 * time.Millisecond)
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 0 })
	if err := a.applySet([]string{chanA}); err != nil { // issued later, returns first
		t.Fatal(err)
	}
	<-done1
	h.frames(200 * time.Millisecond)

	h.deliverAgg(t, chanB, "e-b")
	got := h.frames(200 * time.Millisecond)
	if countEvents(got) != 0 {
		t.Errorf("stale apply must not resurrect the revoked channel: %q", got)
	}
}

// ---- empty-set invalidation, CLOSE handling and admission retry ----

// An empty-set update must invalidate in-flight non-empty applies —
// the revocation is last-issued-wins too.
func TestAggEmptySetInvalidatesInflightApply(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	if err := a.applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })
	done := make(chan error, 1)
	go func() { done <- a.applySet([]string{chanA, chanB}) }()
	time.Sleep(100 * time.Millisecond)
	if err := a.applySet(nil); err != nil { // revoke everything (no HTTP)
		t.Fatal(err)
	}
	<-done

	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("stale apply resurrected a revoked subscription: entries = %d", n)
	}
	h.deliverAgg(t, chanA, "ea")
	if got := h.frames(200 * time.Millisecond); countEvents(got) != 0 {
		t.Errorf("revoked subscription must not deliver: %q", got)
	}
}

// A client CLOSE of the legacy aggregate subID stops the refresh
// SOURCE, not just the applier — later SB-triggered refreshes must not
// resurrect the subscription; only a fresh client REQ opens a new lifecycle.
func TestLegacyCloseStopsRefreshLifecycle(t *testing.T) {
	h := newLocalHarness(t, nil)
	r := newTestRouter(t).WithChannelSource(fakeChans{chanA})

	if err := r.handleAggSubReq(h.c, "channel-agg-1"); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)
	if h.ix.Entries() != 1 {
		t.Fatal("initial aggregate registration missing")
	}

	h.c.HandleLocalFrame([]byte(`["CLOSE","channel-agg-1"]`))
	waitFor(t, time.Second, func() bool { return h.ix.Entries() == 0 }, func() string { return "CLOSE did not remove" })

	// SB membership event triggers a refresh with MORE channels: must not
	// re-register after the CLOSE.
	r.channels = fakeChans{chanA, chanB}
	if err := r.refreshSubscription(h.c); err != nil {
		t.Logf("refresh returned: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("refresh after CLOSE resurrected the subscription: entries = %d", n)
	}

	// A fresh client REQ opens a new lifecycle and works again.
	if err := r.handleAggSubReq(h.c, "channel-agg-1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return h.ix.Entries() == 1 }, func() string { return "re-REQ did not register" })
}

// Admission unreachability is retried with backoff by the applier
// itself — the subscription recovers WITHOUT any further cover events.
func TestAggAdmissionRetryRecovers(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.AggRetryBase = 30 * time.Millisecond })
	a := openApplier(h, "channel-agg-1")

	// First registration fails: no entry yet.
	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })
	_ = a.applySet([]string{chanA})
	if h.ix.Entries() != 0 {
		t.Fatal("failed first registration must leave no entry")
	}

	// Relay recovers; NO further cover events are sent.
	h.fr.set(func(f *fakeRelayHTTP) { f.down = false })
	waitFor(t, 3*time.Second, func() bool { return h.ix.Entries() == 1 }, func() string {
		return "retry did not recover the registration"
	})

	// Intersection case: {A}→{A,B} while down stays at {A}, then recovers.
	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })
	_ = a.applySet([]string{chanA, chanB})
	h.frames(100 * time.Millisecond)
	h.fr.set(func(f *fakeRelayHTTP) { f.down = false })
	waitFor(t, 3*time.Second, func() bool {
		h.deliverAgg(t, chanB, fmt.Sprintf("eb-%d", time.Now().UnixNano()))
		return countEvents(h.frames(80*time.Millisecond)) >= 1
	}, func() string { return "intersection did not recover to the full set" })
}

// Legacy shape: a refresh that failed on admission must not poison the
// debounce — the SAME channel set refreshed again after recovery registers.
func TestLegacyRefreshFailureDoesNotPoisonDebounce(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.AggRetryBase = time.Hour }) // retries out of the picture
	r := newTestRouter(t).WithChannelSource(fakeChans{chanA})
	if err := r.handleAggSubReq(h.c, "channel-agg-1"); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })
	r.channels = fakeChans{chanA, chanB}
	if err := r.refreshSubscription(h.c); err == nil {
		t.Fatal("failed refresh must surface an error (channels must not be recorded)")
	}

	h.fr.set(func(f *fakeRelayHTTP) { f.down = false })
	// Same set again (debounce would skip it if the failed refresh had been
	// recorded as applied).
	if err := r.refreshSubscription(h.c); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)
	h.deliverAgg(t, chanB, "eb")
	if got := h.frames(200 * time.Millisecond); countEvents(got) != 1 {
		t.Errorf("recovered refresh must deliver the new channel: %q", got)
	}
}

// A concurrent stop racing an in-flight apply surfaces as a sentinel
// error so lifecycle-aware callers can retry on a fresh producer.
func TestAggStopRaceSurfacesSentinel(t *testing.T) {
	h := newLocalHarness(t, nil)
	a := openApplier(h, "channel-agg-1")
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })

	done := make(chan error, 1)
	go func() { done <- a.applySet([]string{chanA}) }()
	time.Sleep(100 * time.Millisecond)
	h.c.local.killAggLifecycle("channel-agg-1")
	if err := <-done; !errors.Is(err, errAggApplierStopped) {
		t.Fatalf("err = %v, want errAggApplierStopped", err)
	}

	// Recovery = a NEW lifecycle (watch re-push / fresh REQ), never a silent
	// recreation under the killed one.
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 0 })
	if err := openApplier(h, "channel-agg-1").applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 1 {
		t.Fatal("fresh producer must register")
	}
}

// fakeChans is a static ChannelSource.
type fakeChans []string

func (f fakeChans) GetChannels(ctx context.Context, pubkey string) ([]string, error) {
	return f, nil
}

// ---- lifecycle-registry regressions ----

// A scheduled retry must carry the ORIGINAL ticket — an empty-set
// revocation landing while the retry's admission is in flight wins.
func TestAggRetryCannotOvertakeRevocation(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.AggRetryBase = 50 * time.Millisecond })
	life := h.c.local.openAggLifecycle("channel-agg-1")
	a := h.c.local.getAggApplier("channel-agg-1", life)

	// First admission dies (schedules the retry); the retry's admission is
	// SLOW and succeeds — but a revocation lands while it is in flight.
	h.fr.set(func(f *fakeRelayHTTP) {
		f.acceptSteps = []acceptStep{{down: true}, {delay: 250 * time.Millisecond}}
	})
	_ = a.applySet([]string{chanA})
	time.Sleep(120 * time.Millisecond) // retry fired, its admission in flight
	if err := a.applySet(nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond) // retry admission returned by now

	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("retry overtook the revocation: entries = %d", n)
	}
	h.deliverAgg(t, chanA, "ea")
	if got := h.frames(200 * time.Millisecond); countEvents(got) != 0 {
		t.Errorf("revoked subscription delivered: %q", got)
	}
}

// After an admission retry succeeded, a later authoritative
// shrink must still take effect (no stale debounce bookkeeping may skip it).
func TestLegacyRetrySuccessThenShrinkApplies(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.AggRetryBase = 40 * time.Millisecond })
	r := newTestRouter(t).WithChannelSource(fakeChans{chanA})
	if err := r.handleAggSubReq(h.c, "channel-agg-1"); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	// Refresh to {A,B} fails once; the applier's retry then succeeds.
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptSteps = []acceptStep{{down: true}} })
	r.channels = fakeChans{chanA, chanB}
	_ = r.refreshSubscription(h.c)
	waitFor(t, 3*time.Second, func() bool {
		h.deliverAgg(t, chanB, fmt.Sprintf("eb-%d", time.Now().UnixNano()))
		return countEvents(h.frames(80*time.Millisecond)) >= 1
	}, func() string { return "retry did not recover {A,B}" })

	// User leaves B: the authoritative set shrinks back to {A}. The refresh
	// must APPLY (debounce must not believe {A} is already current).
	r.channels = fakeChans{chanA}
	if err := r.refreshSubscription(h.c); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)
	h.deliverAgg(t, chanB, "eb-after-leave")
	if got := h.frames(250 * time.Millisecond); countEvents(got) != 0 {
		t.Errorf("B kept delivering after leaving: %q", got)
	}
}

// CLOSE landing INSIDE a refresh (after its liveness check) must
// still win — no new producer may be created by the losing refresh.
func TestLegacyCloseDuringInflightRefresh(t *testing.T) {
	h := newLocalHarness(t, nil)
	r := newTestRouter(t).WithChannelSource(fakeChans{chanA})
	if err := r.handleAggSubReq(h.c, "channel-agg-1"); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })
	r.channels = fakeChans{chanA, chanB}
	done := make(chan error, 1)
	go func() { done <- r.refreshSubscription(h.c) }()
	time.Sleep(100 * time.Millisecond) // refresh admission in flight

	h.c.HandleLocalFrame([]byte(`["CLOSE","channel-agg-1"]`))
	<-done
	time.Sleep(200 * time.Millisecond)
	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("refresh losing to CLOSE recreated the subscription: entries = %d", n)
	}
}

// A kill landing between a frame-apply's liveness check and its
// registration must win, and the stale lifecycle can never mint a new
// producer afterwards.
func TestAggKillDuringInflightApply(t *testing.T) {
	h := newLocalHarness(t, nil)
	life := h.c.local.openAggLifecycle("channel-agg-1")
	a := h.c.local.getAggApplier("channel-agg-1", life)
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 300 * time.Millisecond })

	done := make(chan error, 1)
	go func() { done <- a.applySet([]string{chanA}) }()
	time.Sleep(100 * time.Millisecond)
	h.c.local.killAggLifecycle("channel-agg-1")
	<-done

	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("killed lifecycle registered an entry: %d", n)
	}
	if got := h.c.local.getAggApplier("channel-agg-1", life); got != nil {
		t.Fatal("stale lifecycle must not mint a producer after kill")
	}
	// A NEW lifecycle works again (watch re-push / fresh REQ).
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 0 })
	life2 := h.c.local.openAggLifecycle("channel-agg-1")
	if err := h.c.local.getAggApplier("channel-agg-1", life2).applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	if h.ix.Entries() != 1 {
		t.Fatal("new lifecycle must register")
	}
}

// ---- commit atomicity and stale-refresh lifecycle capture ----

// funcChans is a ChannelSource driven by a closure (per-call behavior).
type funcChans func(ctx context.Context, pubkey string) ([]string, error)

func (f funcChans) GetChannels(ctx context.Context, pubkey string) ([]string, error) {
	return f(ctx, pubkey)
}

// The lifecycle currency check and the index write must be ONE
// atomic section. A supersession landing between them (new REQ: new life,
// new producer, new registration) must not let the old producer overwrite
// the new registration — which its own pending stop() would then erase,
// losing the new subscription entirely.
func TestAggCommitAtomicWithLifecycle(t *testing.T) {
	h := newLocalHarness(t, nil)
	const subID = "channel-agg-1"
	a1 := openApplier(h, subID)
	if err := a1.applySet([]string{chanA}); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	// Pause point: a1's next commit is past its liveness check and about to
	// write the index. Supersede the lifecycle and land the NEW producer's
	// registration inside that window.
	superseded := make(chan struct{})
	h.c.local.aggTestPreCommit = func() {
		h.c.local.aggTestPreCommit = nil // the new producer commits normally
		a2 := openApplier(h, subID)
		if err := a2.applySet([]string{chanB}); err != nil {
			t.Errorf("new producer apply: %v", err)
		}
		close(superseded)
	}
	_ = a1.applySet([]string{chanA, chanC}) // grow: no shrink, one commit
	<-superseded

	// a1's stop (spawned by the supersession) runs once a1.mu is free; wait
	// for it so its RemoveIfGen has already done whatever it will do.
	waitFor(t, 2*time.Second, func() bool {
		a1.lock()
		defer a1.unlock()
		return a1.stopped
	}, func() string { return "old producer never stopped" })

	// The new lifecycle's subscription must survive: chanB delivers, the old
	// producer's set does not.
	h.deliverAgg(t, chanB, "r3-eb")
	if got := h.frames(300 * time.Millisecond); countEvents(got) != 1 {
		t.Fatalf("new subscription lost to the stale commit: %q", got)
	}
	h.deliverAgg(t, chanC, "r3-ec")
	if got := h.frames(200 * time.Millisecond); countEvents(got) != 0 {
		t.Errorf("stale producer's channel set landed: %q", got)
	}
}

// A legacy refresh must bind to the lifecycle that was current when
// it STARTED. If a CLOSE + same-ID REQ happen while its GetChannels is in
// flight, the old result must be dropped — not applied under the new life
// (where an older/empty answer would clobber or delete the new subscription).
func TestStaleRefreshCannotBorrowNewLifecycle(t *testing.T) {
	h := newLocalHarness(t, nil)
	const subID = "channel-agg-1"
	gate := make(chan struct{})
	var calls int32
	src := funcChans(func(ctx context.Context, pubkey string) ([]string, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			return []string{chanA}, nil // initial REQ
		case 2:
			<-gate // the stale refresh: blocks, then answers with the OLD set
			return []string{chanA}, nil
		default:
			return []string{chanB}, nil // re-REQ after CLOSE
		}
	})
	r := newTestRouter(t).WithChannelSource(src)
	if err := r.handleAggSubReq(h.c, subID); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- r.refreshSubscription(h.c) }()
	waitFor(t, 2*time.Second, func() bool { return atomic.LoadInt32(&calls) >= 2 },
		func() string { return "refresh never queried" })

	// CLOSE + same-ID re-REQ while the refresh query is still in flight. The
	// CLOSE is processed on the sub lane: wait for it to land (entry removed)
	// before re-subscribing, as a real client's in-order frames would.
	h.c.HandleLocalFrame([]byte(`["CLOSE","` + subID + `"]`))
	waitFor(t, 2*time.Second, func() bool { return h.ix.Entries() == 0 },
		func() string { return "CLOSE never landed" })
	if err := r.handleAggSubReq(h.c, subID); err != nil {
		t.Fatal(err)
	}
	h.frames(150 * time.Millisecond)

	close(gate) // stale refresh returns {chanA}: it must be dropped
	<-done

	h.deliverAgg(t, chanB, "r3-stale-eb")
	if got := h.frames(300 * time.Millisecond); countEvents(got) != 1 {
		t.Fatalf("stale refresh clobbered the new lifecycle's subscription: %q", got)
	}
	h.deliverAgg(t, chanA, "r3-stale-ea")
	if got := h.frames(200 * time.Millisecond); countEvents(got) != 0 {
		t.Errorf("stale refresh landed its old channel set: %q", got)
	}
}
