package ingress

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// captureSub is a capturing NostrSub: it records the subID + filter of every Apply for assertions.
type captureSub struct {
	mu     sync.Mutex
	calls  []captureCall
	failOn int // when >0 the failOn-th Apply returns an error (tests the failure path)
}

type captureCall struct {
	subID  string
	filter aggFilter
}

func (c *captureSub) Apply(subID string, filter aggFilter) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, captureCall{subID: subID, filter: filter})
	return nil
}

func (c *captureSub) last() captureCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[len(c.calls)-1]
}

func (c *captureSub) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

// fakeRelay is a recording upstream: it captures the CLOSE frame sent by the empty-set branch of applySubscription (which does not go through subFactory).
type fakeRelay struct {
	mu   sync.Mutex
	sent [][]byte
}

func (f *fakeRelay) Send(_ gws.Opcode, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	f.sent = append(f.sent, cp)
	return nil
}
func (f *fakeRelay) Close() {}
func (f *fakeRelay) lastSent() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sent) == 0 {
		return nil
	}
	return f.sent[len(f.sent)-1]
}

// newAggTestHandler builds a Router and Client with a mock data source + capturing sub injected.
// Relay is set to fakeRelay, to assert on the CLOSE sent by the empty-set branch.
func newAggTestHandler(t *testing.T, pubkey string) (*Router, *Client, *mockChannelSource, *captureSub) {
	t.Helper()
	cs := newMockChannelSource()
	cap := &captureSub{}
	r := NewRouter(Config{}, metrics.New()).WithChannelSource(cs)
	r.subFactory = func(*Client) NostrSub { return cap }
	c := NewClient(newFakeConn(pubkey), &fakeRelay{}, nil)
	return r, c, cs, cap
}

func TestIsAggSubReq(t *testing.T) {
	cases := []struct {
		name  string
		frame string
		want  string
		ok    bool
	}{
		{"agg req", `["REQ","channel-agg-abc",{}]`, "channel-agg-abc", true},
		{"normal req", `["REQ","sub-1",{"kinds":[1]}]`, "", false},
		{"not req", `["EVENT","channel-agg-x",{}]`, "", false},
		{"close", `["CLOSE","channel-agg-x"]`, "", false},
		{"malformed", `["REQ"]`, "", false},
		{"garbage", `not json`, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := isAggSubReq([]byte(c.frame))
			if ok != c.ok || got != c.want {
				t.Fatalf("isAggSubReq(%s) = (%q,%v), want (%q,%v)", c.frame, got, ok, c.want, c.ok)
			}
		})
	}
}

func TestHandleAggSubReq_FillsFilter(t *testing.T) {
	r, c, cs, cap := newAggTestHandler(t, "pk1")
	cs.set("pk1", []string{"ch1", "ch2"})

	if err := r.handleAggSubReq(c, "channel-agg-xyz"); err != nil {
		t.Fatalf("handleAggSubReq: %v", err)
	}
	if cap.count() != 1 {
		t.Fatalf("expected 1 Apply, got %d", cap.count())
	}
	call := cap.last()
	if call.subID != "channel-agg-xyz" {
		t.Errorf("subID = %q", call.subID)
	}
	if len(call.filter.Kinds) != 2 || call.filter.Kinds[0] != channelMsgKind || call.filter.Kinds[1] != channelDeleteKind {
		t.Errorf("kinds = %v, want [4001 5]", call.filter.Kinds)
	}
	if len(call.filter.P) != 2 {
		t.Errorf("#p = %v, want 2 channels", call.filter.P)
	}
	if call.filter.Limit != 0 {
		t.Errorf("filter Limit = %d, want 0 (limit:0, no since)", call.filter.Limit)
	}
	if c.agg == nil || c.agg.subID != "channel-agg-xyz" {
		t.Errorf("agg state not established")
	}
}

func TestRefresh_NoChangeSkips(t *testing.T) {
	r, c, cs, cap := newAggTestHandler(t, "pk1")
	cs.set("pk1", []string{"ch1", "ch2"})
	_ = r.handleAggSubReq(c, "channel-agg-1")

	// Channel set unchanged → refresh should skip, no second Apply.
	if err := r.refreshSubscription(c); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if cap.count() != 1 {
		t.Fatalf("no-change refresh should skip, got %d Applys", cap.count())
	}
}

func TestRefresh_JoinChannel(t *testing.T) {
	r, c, cs, cap := newAggTestHandler(t, "pk1")
	cs.set("pk1", []string{"ch1"})
	_ = r.handleAggSubReq(c, "channel-agg-1")

	// Join ch2 → full set becomes {ch1,ch2} → overwrite-style resubscription.
	cs.set("pk1", []string{"ch1", "ch2"})
	if err := r.refreshSubscription(c); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if cap.count() != 2 {
		t.Fatalf("join should trigger resubscribe, got %d Applys", cap.count())
	}
	call := cap.last()
	if call.subID != "channel-agg-1" {
		t.Errorf("resubscribe must reuse same subID, got %q", call.subID)
	}
	if len(call.filter.P) != 2 {
		t.Errorf("#p should now have 2 channels, got %v", call.filter.P)
	}
	if c.agg.epoch != 1 {
		t.Errorf("epoch should bump to 1, got %d", c.agg.epoch)
	}
}

func TestRefresh_LeaveChannel(t *testing.T) {
	r, c, cs, cap := newAggTestHandler(t, "pk1")
	cs.set("pk1", []string{"ch1", "ch2"})
	_ = r.handleAggSubReq(c, "channel-agg-1")

	// Leave ch2 → full set becomes {ch1} → overwrite-style resubscription, the new filter has no ch2.
	cs.set("pk1", []string{"ch1"})
	if err := r.refreshSubscription(c); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if cap.count() != 2 {
		t.Fatalf("leave should trigger resubscribe, got %d", cap.count())
	}
	call := cap.last()
	if len(call.filter.P) != 1 || call.filter.P[0] != "ch1" {
		t.Errorf("#p should be [ch1] after leaving ch2, got %v", call.filter.P)
	}
}

// The filter uses limit:0 and no since (created_at may be < now, so
// since would miss late messages; limit:0 attaches only a live sub).
func TestFilter_UsesLimitZeroNoSince(t *testing.T) {
	r, c, cs, cap := newAggTestHandler(t, "pk1")
	cs.set("pk1", []string{"ch1"})

	_ = r.handleAggSubReq(c, "channel-agg-1")
	f := cap.last().filter
	if f.Limit != 0 {
		t.Errorf("first filter Limit = %d, want 0", f.Limit)
	}

	cs.set("pk1", []string{"ch1", "ch2"})
	_ = r.refreshSubscription(c)
	f = cap.last().filter
	if f.Limit != 0 {
		t.Errorf("resubscribe filter Limit = %d, want 0", f.Limit)
	}
}

// Member change events trigger resubscription: driven by sample frames captured on a test deployment, asserting Apply is called after the channel set changes.
// maybeRefreshOnMemberEvent refreshes asynchronously inside, so waitFor is used to wait for the result.
func TestMemberEvent_TriggersRefresh(t *testing.T) {
	addMember := []byte(`{"category":"channel-chat","data":{"action":"addMember","data":{"metadata":{"channelId":"ch2"},"memberList":[]}}}`)
	removeMember := []byte(`{"category":"channel-chat","data":{"action":"removeMember","data":{"channelId":"ch2"}}}`)
	updateMember := []byte(`{"category":"channel-chat","data":{"action":"updateMember","data":{"memberList":[]}}}`)
	groupChat := []byte(`{"category":"group-chat","data":{"action":"applyOwner","data":[]}}`)

	t.Run("addMember triggers resubscribe", func(t *testing.T) {
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1") // 1 Apply, channels={ch1}
		cs.set("pk1", []string{"ch1", "ch2"})     // simulate the full DB set after joining
		r.MaybeRefreshOnMemberEvent(c, "sb", addMember)
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 2 },
			func() string { return "addMember should trigger 2nd Apply" })
		if len(cap.last().filter.P) != 2 {
			t.Errorf("expected 2 channels after addMember, got %v", cap.last().filter.P)
		}
	})

	t.Run("createChannel triggers resubscribe", func(t *testing.T) {
		// New channel: the creator gains one channel; this was once missed, so member messages of a new channel were not received.
		createChannel := []byte(`{"category":"channel-chat","data":{"action":"createChannel","data":{"metadata":{"channelId":"ch2"},"memberList":[]}}}`)
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1")
		cs.set("pk1", []string{"ch1", "ch2"}) // full DB set after creating ch2
		r.MaybeRefreshOnMemberEvent(c, "sb", createChannel)
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 2 },
			func() string { return "createChannel should trigger 2nd Apply" })
		if len(cap.last().filter.P) != 2 {
			t.Errorf("expected 2 channels after createChannel, got %v", cap.last().filter.P)
		}
	})

	t.Run("memberJoin triggers resubscribe", func(t *testing.T) {
		// memberJoin = joining on one's own initiative (once missed, so new channel messages were not received after joining voluntarily).
		memberJoin := []byte(`{"category":"channel-chat","data":{"action":"memberJoin","data":{"metadata":{"channelId":"ch2"},"memberList":[]}}}`)
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1")
		cs.set("pk1", []string{"ch1", "ch2"})
		r.MaybeRefreshOnMemberEvent(c, "sb", memberJoin)
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 2 },
			func() string { return "memberJoin should trigger 2nd Apply" })
		if len(cap.last().filter.P) != 2 {
			t.Errorf("expected 2 channels after memberJoin, got %v", cap.last().filter.P)
		}
	})

	t.Run("addBlock triggers resubscribe", func(t *testing.T) {
		addBlock := []byte(`{"category":"channel-chat","data":{"action":"addBlock","data":{"channelId":"ch2"}}}`)
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1", "ch2"})
		_ = r.handleAggSubReq(c, "channel-agg-1")
		cs.set("pk1", []string{"ch1"}) // full DB set after being blocked (already removed from ch2)
		r.MaybeRefreshOnMemberEvent(c, "sb", addBlock)
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 2 },
			func() string { return "addBlock should trigger 2nd Apply" })
		if len(cap.last().filter.P) != 1 {
			t.Errorf("expected 1 channel after addBlock, got %v", cap.last().filter.P)
		}
	})

	t.Run("removeMember triggers resubscribe", func(t *testing.T) {
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1", "ch2"})
		_ = r.handleAggSubReq(c, "channel-agg-1")
		cs.set("pk1", []string{"ch1"}) // full DB set after being kicked
		r.MaybeRefreshOnMemberEvent(c, "sb", removeMember)
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 2 },
			func() string { return "removeMember should trigger 2nd Apply" })
		if len(cap.last().filter.P) != 1 {
			t.Errorf("expected 1 channel after removeMember, got %v", cap.last().filter.P)
		}
	})

	t.Run("updateMember triggers a re-query but debounce skips the resubscription", func(t *testing.T) {
		// New contract: any channel-chat triggers a refresh (data is encrypted, action cannot be read).
		// updateMember does not change the channel set → GetChannels returns the same → setsEqual debounces → no new Apply.
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1")
		r.MaybeRefreshOnMemberEvent(c, "sb", updateMember)
		time.Sleep(200 * time.Millisecond)
		if cap.count() != 1 {
			t.Errorf("channel set unchanged should debounce and not resubscribe, got %d Applys", cap.count())
		}
	})

	t.Run("group-chat does NOT trigger", func(t *testing.T) {
		// A non channel-chat category does not trigger (the gateway only cares about channel member/channel set events).
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1")
		r.MaybeRefreshOnMemberEvent(c, "sb", groupChat)
		time.Sleep(200 * time.Millisecond)
		if cap.count() != 1 {
			t.Errorf("group-chat must not resubscribe, got %d", cap.count())
		}
	})

	t.Run("encrypted member change frame (ciphertext data) still triggers resubscription", func(t *testing.T) {
		// Core of the regression: SB delivers the data of channel-chat encrypted (ciphertext + encrypt_key),
		// so action cannot be read in plaintext. The old logic used a data.action allow-list → not recognized once encrypted → the subscription was missed when added to a channel.
		// The new logic only looks at category=channel-chat → an encrypted frame still triggers a re-query → the subscription is filled in after joining.
		encryptedMemberEvent := []byte(`{"category":"channel-chat","encrypt_key":"fake-key-0000001","data":"ZmFrZS1jaXBoZXJ0ZXh0LWZvci10ZXN0cy1vbmx5"}`)
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1") // 1 Apply, {ch1}
		cs.set("pk1", []string{"ch1", "ch2"})     // added to ch2 (full DB set)
		r.MaybeRefreshOnMemberEvent(c, "sb", encryptedMemberEvent)
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 2 },
			func() string { return "encrypted member change frame should trigger a resubscription that adds ch2" })
		if len(cap.last().filter.P) != 2 {
			t.Errorf("expected 2 channels after the encrypted event, got %v", cap.last().filter.P)
		}
	})

	t.Run("no agg state → no-op", func(t *testing.T) {
		r, c, _, cap := newAggTestHandler(t, "pk1")
		// No aggregate subscription started (c.agg==nil)
		r.MaybeRefreshOnMemberEvent(c, "sb", addMember)
		time.Sleep(100 * time.Millisecond)
		if cap.count() != 0 {
			t.Errorf("no agg state should be no-op, got %d", cap.count())
		}
	})
}

// Empty channel set over-reach regression (this bug): when the user is in no channel, a REQ without a #p constraint must never be sent
// (the relay does not filter on #p:null/missing → subscribes to every channel → receives messages of channels the user is not in).
// An empty set must: send no real REQ, send CLOSE instead to clear the relay listener, yet still create c.agg so a later join can fill in the subscription.
func TestAggSub_EmptyChannelSet_NoOverreach(t *testing.T) {
	t.Run("first subscription with an empty set: no REQ, sends CLOSE, creates agg state", func(t *testing.T) {
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{}) // the user is in no channel

		if err := r.handleAggSubReq(c, "channel-agg-1"); err != nil {
			t.Fatalf("handleAggSubReq: %v", err)
		}
		// Key point: there must be no REQ Apply at all (otherwise it is the #p:null over-reach).
		if cap.count() != 0 {
			t.Fatalf("empty set must NOT send REQ, got %d Apply(s): %+v", cap.count(), cap.calls)
		}
		// One CLOSE should be sent to clear the listener on the relay.
		fr := c.Relay.(*fakeRelay)
		last := fr.lastSent()
		if last == nil {
			t.Fatal("empty set should send a CLOSE frame to relay")
		}
		var arr []json.RawMessage
		var typ string
		if json.Unmarshal(last, &arr) != nil || len(arr) < 2 || json.Unmarshal(arr[0], &typ) != nil || typ != "CLOSE" {
			t.Fatalf("expected CLOSE frame, got %s", string(last))
		}
		// Key point: c.agg is still created (otherwise refresh is skipped by c.agg==nil when the user is added to a channel).
		if c.agg == nil {
			t.Fatal("empty set must still establish c.agg for later refresh on join")
		}
		// CLOSE should remove it from reqCache, so it is not replayed.
		if len(c.reqs.snapshot()) != 0 {
			t.Errorf("CLOSE must not remain in reqCache, got %d", len(c.reqs.snapshot()))
		}
	})

	t.Run("added to a channel after an empty set: refresh sends the correct #p", func(t *testing.T) {
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{})
		_ = r.handleAggSubReq(c, "channel-agg-1") // empty set: 0 Apply, agg created

		cs.set("pk1", []string{"ch1"}) // added to ch1
		r.MaybeRefreshOnMemberEvent(c, "sb",
			[]byte(`{"category":"channel-chat","data":{"action":"addMember","data":{"metadata":{"channelId":"ch1"},"memberList":[]}}}`))
		waitFor(t, 2*time.Second, func() bool { return cap.count() == 1 },
			func() string { return "join after empty set should trigger REQ with #p=[ch1]" })
		call := cap.last()
		if len(call.filter.P) != 1 || call.filter.P[0] != "ch1" {
			t.Errorf("#p should be [ch1] after join, got %v", call.filter.P)
		}
	})

	t.Run("left every channel: sends CLOSE, not #p:[]", func(t *testing.T) {
		r, c, cs, cap := newAggTestHandler(t, "pk1")
		cs.set("pk1", []string{"ch1"})
		_ = r.handleAggSubReq(c, "channel-agg-1") // 1 Apply, #p=[ch1]
		if cap.count() != 1 {
			t.Fatalf("setup expected 1 Apply, got %d", cap.count())
		}

		cs.set("pk1", []string{}) // left every channel
		if err := r.refreshSubscription(c); err != nil {
			t.Fatalf("refresh: %v", err)
		}
		// After leaving every channel there must be no more REQ Apply (otherwise #p:[] may be treated by the relay as no filter).
		if cap.count() != 1 {
			t.Fatalf("leaving all channels must NOT send REQ, got %d Applys", cap.count())
		}
		fr := c.Relay.(*fakeRelay)
		var arr []json.RawMessage
		var typ string
		last := fr.lastSent()
		if last == nil || json.Unmarshal(last, &arr) != nil || len(arr) < 2 || json.Unmarshal(arr[0], &typ) != nil || typ != "CLOSE" {
			t.Fatalf("leaving all channels should send CLOSE, got %v", string(last))
		}
	})
}
