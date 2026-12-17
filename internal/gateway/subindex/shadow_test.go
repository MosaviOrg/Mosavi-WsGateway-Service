package subindex

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

func shadowFilters(t *testing.T, ch string) nostr.Filters {
	t.Helper()
	var fs nostr.Filters
	if err := json.Unmarshal([]byte(`[{"kinds":[4001],"#p":["`+ch+`"],"limit":0}]`), &fs); err != nil {
		t.Fatal(err)
	}
	return fs
}

func shadowEvent(ch, id string) (*nostr.Event, []byte) {
	raw := []byte(`{"id":"` + id + `","pubkey":"` + pkC + `","created_at":1,"kind":4001,"tags":[["p","` + ch + `"]],"content":"x","sig":""}`)
	var e nostr.Event
	_ = json.Unmarshal(raw, &e)
	return &e, raw
}

func newShadowT(window time.Duration) *Shadow {
	s := NewShadow(1, window) // sample every event
	return s
}

// A matched stream event followed by the same relay delivery (after EOSE)
// reconciles cleanly.
func TestShadowReconcilesClean(t *testing.T) {
	s := newShadowT(50 * time.Millisecond)
	s.Register(1, "sub", shadowFilters(t, pkA))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))

	evt, raw := shadowEvent(pkA, "e1")
	s.OnStreamEvent(evt, raw)
	s.OnRelayFrame(1, []byte(`["EVENT","sub",{"id":"e1","kind":4001}]`))

	time.Sleep(80 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("diffs = %d, want 0", d)
	}
	if s.LocalMatches() == 0 || s.RelayDelivers() == 0 {
		t.Error("both sides must be counted")
	}
}

// A local match with no relay delivery is a diff after the window (and vice
// versa), but only for subscriptions whose relay EOSE was observed — an
// un-acknowledged REQ (e.g. relay rejected it) must not pollute the sample.
func TestShadowCountsDiffs(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.Register(1, "sub", shadowFilters(t, pkA))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))

	evt, raw := shadowEvent(pkA, "e-missing")
	s.OnStreamEvent(evt, raw)                                                 // local expects, relay never delivers
	s.OnRelayFrame(1, []byte(`["EVENT","sub",{"id":"e-extra","kind":4001}]`)) // relay-only

	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 2 {
		t.Errorf("diffs = %d, want 2 (one per direction)", d)
	}
}

func TestShadowIgnoresPreEOSEHistoryFrames(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.Register(1, "sub", shadowFilters(t, pkA))

	// History replay arrives BEFORE the relay EOSE: not part of the sample.
	s.OnRelayFrame(1, []byte(`["EVENT","sub",{"id":"hist1","kind":4001}]`))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))

	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("pre-EOSE frames must be excluded: diffs = %d", d)
	}
}

// A subscription that never got a relay EOSE (rejected REQ) contributes no
// diffs even when the local index matches events for it.
func TestShadowSkipsUnconfirmedSubs(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.Register(1, "sub", shadowFilters(t, pkA))

	evt, raw := shadowEvent(pkA, "e1")
	s.OnStreamEvent(evt, raw)

	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("unconfirmed sub must not count diffs: %d", d)
	}
}

func TestShadowRemoveStopsMatching(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.Register(1, "sub", shadowFilters(t, pkA))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))
	s.Remove(1, "sub")

	evt, raw := shadowEvent(pkA, "e1")
	s.OnStreamEvent(evt, raw)
	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("removed sub must not expect deliveries: %d", d)
	}
}

// Aggregate registrations go through the same shadow index.
func TestShadowAggregateRegistration(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.RegisterAgg(1, "channel-agg-1", []string{pkA, pkB})
	s.OnRelayFrame(1, []byte(`["EOSE","channel-agg-1"]`))

	evt, raw := shadowEvent(pkB, "e1")
	s.OnStreamEvent(evt, raw)
	s.OnRelayFrame(1, []byte(`["EVENT","channel-agg-1",{"id":"e1","kind":4001}]`))
	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("agg reconcile diffs = %d, want 0", d)
	}

	// Empty set removes (red line applies in shadow too).
	s.RegisterAgg(1, "channel-agg-1", nil)
	evt2, raw2 := shadowEvent(pkA, "e2")
	s.OnStreamEvent(evt2, raw2)
	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("after empty-set removal diffs = %d, want 0", d)
	}
}

// A re-REQ on the same subID restarts the EOSE handshake: history replay
// frames of the NEW round arrive before the new EOSE and must be excluded,
// exactly like the first round.
func TestShadowReREQResetsEOSE(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.Register(1, "sub", shadowFilters(t, pkA))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))

	// Client refreshes the subscription with the same subID.
	s.Register(1, "sub", shadowFilters(t, pkB))
	// Relay replays history for the new filters before its new EOSE.
	s.OnRelayFrame(1, []byte(`["EVENT","sub",{"id":"hist2","kind":4001}]`))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))

	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("re-REQ history replay must be excluded: diffs = %d", d)
	}
}

// Same for aggregate re-registrations (cover frame refresh).
func TestShadowAggReRegisterResetsEOSE(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	s.RegisterAgg(1, "agg", []string{pkA})
	s.OnRelayFrame(1, []byte(`["EOSE","agg"]`))

	s.RegisterAgg(1, "agg", []string{pkA, pkB})
	s.OnRelayFrame(1, []byte(`["EVENT","agg",{"id":"hist3","kind":4001}]`))
	s.OnRelayFrame(1, []byte(`["EOSE","agg"]`))

	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if d := s.SampleDiffs(); d != 0 {
		t.Errorf("agg re-register history replay must be excluded: diffs = %d", d)
	}
}

// Every graded diff reports direction, kind and identity through OnDiff so
// operators can classify diffs from logs.
func TestShadowDiffCallback(t *testing.T) {
	s := newShadowT(30 * time.Millisecond)
	type diff struct {
		localOnly bool
		kind      int
		connID    uint64
		subID     string
		eventID   string
	}
	var got []diff
	s.OnDiff = func(localOnly bool, kind int, connID uint64, subID, eventID string) {
		got = append(got, diff{localOnly, kind, connID, subID, eventID})
	}
	s.Register(1, "sub", shadowFilters(t, pkA))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))

	evt, raw := shadowEvent(pkA, "e-missing")
	s.OnStreamEvent(evt, raw)                                                 // local-only
	s.OnRelayFrame(1, []byte(`["EVENT","sub",{"id":"e-extra","kind":4005}]`)) // relay-only

	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if len(got) != 2 {
		t.Fatalf("OnDiff calls = %d, want 2", len(got))
	}
	for _, d := range got {
		switch d.eventID {
		case "e-missing":
			if !d.localOnly || d.kind != 4001 || d.connID != 1 || d.subID != "sub" {
				t.Errorf("local-only diff misreported: %+v", d)
			}
		case "e-extra":
			if d.localOnly || d.kind != 4005 || d.connID != 1 || d.subID != "sub" {
				t.Errorf("relay-only diff misreported: %+v", d)
			}
		default:
			t.Errorf("unexpected diff event %q", d.eventID)
		}
	}
}

// Sampling: with mod N only a deterministic subset of event ids is tracked.
func TestShadowSampling(t *testing.T) {
	s := NewShadow(1<<30, 30*time.Millisecond) // effectively sample nothing
	s.Register(1, "sub", shadowFilters(t, pkA))
	s.OnRelayFrame(1, []byte(`["EOSE","sub"]`))
	evt, raw := shadowEvent(pkA, "e1")
	s.OnStreamEvent(evt, raw)
	time.Sleep(60 * time.Millisecond)
	s.reconcile(time.Now())
	if s.SampleDiffs() != 0 || s.pendingLen() != 0 {
		t.Error("nothing may be tracked when sampled out")
	}
}
