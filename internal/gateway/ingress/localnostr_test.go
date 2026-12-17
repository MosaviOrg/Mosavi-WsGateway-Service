package ingress

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/relayrpc"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/subindex"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/nbd-wtf/go-nostr"
)

const lnPubkey = "6f43388545884eec260910f43248034d16358b3e187f4bf978261d7f6de726b7"

// ---- fake relay internal HTTP API ----

type fakeRelayHTTP struct {
	mu sync.Mutex
	// behavior knobs
	acceptReq    bool
	rejectReason string
	acceptDelay  time.Duration
	queryEvents  []json.RawMessage // returned for every /query
	queryFail    bool              // /query returns failed_filters:1
	queryBlock   chan struct{}     // when non-nil, /query waits for it
	publishOK    relayrpc.OKResult
	acceptSteps  []acceptStep // consumed one per req-accept call; empty → default fields
	batchResp    relayrpc.BatchResponse
	countResp    relayrpc.CountResponse
	down         bool // simulate unreachable relay (connection refused)
	// added to every accepted req-accept verdict
	rewritten bool
	rewriteTo []json.RawMessage

	gotQueryBodies []relayrpc.FiltersRequest
	qCancelled     atomic.Int64
	srv            *httptest.Server
}

func newFakeRelay(t *testing.T) *fakeRelayHTTP {
	f := &fakeRelayHTTP{acceptReq: true, publishOK: relayrpc.OKResult{OK: true}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		down := f.down
		f.mu.Unlock()
		if down {
			hj, _ := w.(http.Hijacker)
			c, _, _ := hj.Hijack()
			c.Close()
			return
		}
		switch r.URL.Path {
		case relayrpc.PathReqAccept:
			f.mu.Lock()
			d, ok, reason, down := f.acceptDelay, f.acceptReq, f.rejectReason, false
			rewritten, rewriteTo := f.rewritten, f.rewriteTo
			if len(f.acceptSteps) > 0 {
				st := f.acceptSteps[0]
				f.acceptSteps = f.acceptSteps[1:]
				d, ok, reason, down = st.delay, !st.reject && !st.down, st.reason, st.down
			}
			f.mu.Unlock()
			if down {
				hj, _ := w.(http.Hijacker)
				c, _, _ := hj.Hijack()
				c.Close()
				return
			}
			if d > 0 {
				time.Sleep(d)
			}
			resp := relayrpc.ReqAcceptResponse{Accepted: ok, Reason: reason}
			if ok {
				resp.Rewritten, resp.Filters = rewritten, rewriteTo
			}
			writeJSON(w, resp)
		case relayrpc.PathQuery:
			var req relayrpc.FiltersRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			f.mu.Lock()
			f.gotQueryBodies = append(f.gotQueryBodies, req)
			events, fail, block := f.queryEvents, f.queryFail, f.queryBlock
			f.mu.Unlock()
			if block != nil {
				select {
				case <-block:
				case <-r.Context().Done():
					f.qCancelled.Add(1)
					return
				}
			}
			resp := relayrpc.QueryResponse{Code: 0, Msg: "ok", Data: events}
			if fail {
				resp.FailedFilters = 1
				resp.Data = []json.RawMessage{}
			}
			writeJSON(w, resp)
		case relayrpc.PathEvents:
			var evt struct {
				ID string `json:"id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&evt)
			f.mu.Lock()
			res := f.publishOK
			f.mu.Unlock()
			if res.EventID == "" {
				res.EventID = evt.ID
			}
			writeJSON(w, res)
		case relayrpc.PathEventsBatch:
			f.mu.Lock()
			res := f.batchResp
			f.mu.Unlock()
			writeJSON(w, res)
		case relayrpc.PathCount:
			f.mu.Lock()
			res := f.countResp
			f.mu.Unlock()
			writeJSON(w, res)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (f *fakeRelayHTTP) set(mod func(*fakeRelayHTTP)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	mod(f)
}

// ---- harness ----

type localHarness struct {
	fr *fakeRelayHTTP
	ln *LocalNostr
	ix *subindex.Index
	fc *fakeConn
	c  *Client
	mm *metrics.Metrics
}

// m exposes the harness metrics for building Routers in tests.
func (h *localHarness) m() *metrics.Metrics { return h.mm }

func newLocalHarness(t *testing.T, tune func(*LocalNostrConfig)) *localHarness {
	t.Helper()
	fr := newFakeRelay(t)
	ix := subindex.New(0, 0)
	cfg := LocalNostrConfig{
		Index:          ix,
		Caller:         relayrpc.New(fr.srv.URL, "s", 2*time.Second, 2*time.Second),
		HistorySlots:   4,
		HistoryPending: 8,
		LaneCap:        64,
	}
	if tune != nil {
		tune(&cfg)
	}
	mm := metrics.New()
	ln := NewLocalNostr(cfg, mm)
	fc := newFakeConnN(lnPubkey, 64)
	c := NewClient(fc, nil, nil)
	c.StartLocal(ln)
	t.Cleanup(c.CloseLocal)
	return &localHarness{fr: fr, ln: ln, ix: ix, fc: fc, c: c, mm: mm}
}

func (h *localHarness) handle(frame string) {
	h.c.HandleLocalFrame([]byte(frame))
}

// frames drains everything already queued plus whatever lands within the
// quiet window.
// framesWant waits generously for n expected frames (-race slows signature
// verification roughly tenfold, so a fixed quiet window alone flakes), then
// drains a quiet window to catch unexpected extras.
func (h *localHarness) framesWant(n int, quiet time.Duration) []string {
	var out []string
	deadline := time.After(5 * time.Second)
	for len(out) < n {
		select {
		case f := <-h.fc.sent:
			out = append(out, string(f.data))
		case <-deadline:
			return out
		}
	}
	return append(out, h.frames(quiet)...)
}

func (h *localHarness) frames(quiet time.Duration) []string {
	var out []string
	timer := time.NewTimer(quiet)
	defer timer.Stop()
	for {
		select {
		case f := <-h.fc.sent:
			out = append(out, string(f.data))
			timer.Reset(quiet)
		case <-timer.C:
			return out
		}
	}
}

// ---- ① scope rejection, no registration, no exemption ----

func TestLocalScopeRejectedNotRegistered(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptReq = false; f.rejectReason = "blocked: filter not accepted" })

	h.handle(`["REQ","s1",{"kinds":[65535],"limit":1}]`)
	got := h.frames(200 * time.Millisecond)
	want := "[\"CLOSED\",\"s1\",\"blocked: filter not accepted\"]\n"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("frames = %q, want [%q]", got, want)
	}
	if h.ix.Entries() != 0 {
		t.Error("rejected REQ must not register")
	}

	// A client-forged aggregate prefix gets no exemption: same admission path.
	h.handle(`["REQ","channel-agg-forged",{"kinds":[4001],"#p":["` + lnPubkey + `"],"limit":0}]`)
	got = h.frames(200 * time.Millisecond)
	if len(got) != 1 || !strings.HasPrefix(got[0], `["CLOSED","channel-agg-forged"`) {
		t.Fatalf("forged agg prefix must be CLOSED too: %q", got)
	}
	if h.ix.Entries() != 0 {
		t.Error("forged agg REQ must not register")
	}
}

// ---- ② relay HTTP unreachable ----

func TestLocalRelayUnreachable(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.down = true })

	// EVENT: explicit OK false, connection NOT closed.
	h.handle(`["EVENT",{"id":"a1","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[],"content":"x","sig":""}]`)
	got := h.frames(300 * time.Millisecond)
	want := "[\"OK\",\"a1\",false,\"error: relay unavailable\"]\n"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("frames = %q, want [%q]", got, want)
	}
	if h.fc.isClosed() {
		t.Error("relay outage must not close the client connection")
	}

	// REQ with history: admission unreachable → fail-closed, CLOSED and no entry.
	h.handle(`["REQ","s1",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":1}]`)
	h.frames(300 * time.Millisecond)
	if h.ix.Entries() != 0 {
		t.Error("admission-unreachable REQ must not register")
	}
}

// History query failure (failed_filters>0): silent + removed.
func TestLocalHistoryFailureSilentRemove(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.queryFail = true })

	h.handle(`["REQ","s1",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":5}]`)
	got := h.frames(300 * time.Millisecond)
	if len(got) != 0 {
		t.Fatalf("history failure must be silent (no EOSE, no CLOSED): %q", got)
	}
	waitFor(t, time.Second, func() bool { return h.ix.Entries() == 0 }, func() string { return "entry not removed" })
}

// ---- ③ handover dedup across history and stream ----

func TestLocalHandoverDedup(t *testing.T) {
	h := newLocalHarness(t, nil)
	raw := json.RawMessage(`{"id":"ev1","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[["p","` + lnPubkey + `"]],"content":"h","sig":""}`)
	h.fr.set(func(f *fakeRelayHTTP) { f.queryEvents = []json.RawMessage{raw} })

	h.handle(`["REQ","s1",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":5}]`)
	got := h.frames(300 * time.Millisecond)
	if len(got) != 2 || !strings.HasPrefix(got[0], `["EVENT","s1",`) || got[1] != "[\"EOSE\",\"s1\"]\n" {
		t.Fatalf("history replay frames = %q", got)
	}

	// The same event arriving from the stream within the grace window is
	// suppressed; a different event is delivered.
	var ev struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &ev)
	for _, tgt := range h.ix.Match(mustEvent(t, raw)) {
		h.ix.DeliverIfGen(tgt.ConnID, tgt.SubID, tgt.Gen, ev.ID, raw)
	}
	if extra := h.frames(200 * time.Millisecond); len(extra) != 0 {
		t.Errorf("duplicate within grace delivered: %q", extra)
	}
}

// ---- ④ barrier interleavings ----

func TestLocalCloseDuringSlowAdmission(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 250 * time.Millisecond })

	h.handle(`["REQ","s1",{"kinds":[4001],"#p":["` + lnPubkey + `"],"limit":0}]`)
	h.handle(`["CLOSE","s1"]`) // queued behind the REQ on the same lane

	// After both are processed the subscription must be gone: the CLOSE ran
	// after the slow admission completed (lane order), not before.
	waitFor(t, 2*time.Second, func() bool { return len(h.frames(50*time.Millisecond)) > 0 || true }, func() string { return "" })
	time.Sleep(400 * time.Millisecond)
	if h.ix.Entries() != 0 {
		t.Error("CLOSE after slow admission must not resurrect the subscription")
	}
}

func TestLocalSlowQueryOldGenSuppressed(t *testing.T) {
	h := newLocalHarness(t, nil)
	raw := json.RawMessage(`{"id":"old1","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[["p","` + lnPubkey + `"]],"content":"old","sig":""}`)
	block := make(chan struct{})
	h.fr.set(func(f *fakeRelayHTTP) { f.queryEvents = []json.RawMessage{raw}; f.queryBlock = block })

	h.handle(`["REQ","s1",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":5}]`)
	time.Sleep(100 * time.Millisecond) // query in flight, holding the old gen
	h.handle(`["CLOSE","s1"]`)
	time.Sleep(100 * time.Millisecond)
	close(block) // query returns AFTER the close

	got := h.frames(300 * time.Millisecond)
	if len(got) != 0 {
		t.Errorf("old-gen history frames/EOSE must not be written: %q", got)
	}
}

// ---- ⑤ explicit limit fill ----

func TestLocalQueryLimitFilled(t *testing.T) {
	h := newLocalHarness(t, nil)

	// No limit field → explicit 10000 goes out (the /query default is 5000).
	h.handle(`["REQ","s1",{"kinds":[1],"#p":["` + lnPubkey + `"]}]`)
	h.frames(300 * time.Millisecond)
	// Client limit is preserved as-is.
	h.handle(`["REQ","s2",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":7}]`)
	h.frames(300 * time.Millisecond)

	h.fr.mu.Lock()
	defer h.fr.mu.Unlock()
	if len(h.fr.gotQueryBodies) != 2 {
		t.Fatalf("queries = %d, want 2", len(h.fr.gotQueryBodies))
	}
	var f1, f2 map[string]json.RawMessage
	_ = json.Unmarshal(h.fr.gotQueryBodies[0].Filters[0], &f1)
	_ = json.Unmarshal(h.fr.gotQueryBodies[1].Filters[0], &f2)
	if string(f1["limit"]) != "10000" {
		t.Errorf("default limit sent = %s, want 10000", f1["limit"])
	}
	if string(f2["limit"]) != "7" {
		t.Errorf("client limit sent = %s, want 7", f2["limit"])
	}
}

// ---- ⑦ lanes: pub lane lives while sub lane is stuck; handle never blocks ----

func TestLocalLanesIndependent(t *testing.T) {
	h := newLocalHarness(t, nil)
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 600 * time.Millisecond })

	h.handle(`["REQ","s1",{"kinds":[4001],"#p":["` + lnPubkey + `"],"limit":0}]`) // sub lane busy
	start := time.Now()
	h.handle(`["EVENT",{"id":"a1","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[],"content":"x","sig":""}]`)
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("handle must enqueue and return, not block")
	}
	got := h.frames(400 * time.Millisecond) // well before the REQ admission ends
	foundOK := false
	for _, f := range got {
		if strings.HasPrefix(f, `["OK","a1"`) {
			foundOK = true
		}
	}
	if !foundOK {
		t.Errorf("publish lane must answer while sub lane is busy: %q", got)
	}
}

func TestLocalHistoryPendingCap(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.HistorySlots = 1; cfg.HistoryPending = 1 })
	block := make(chan struct{})
	h.fr.set(func(f *fakeRelayHTTP) { f.queryBlock = block })

	// First REQ occupies the slot; second exceeds pending cap → treated as a
	// history failure: silent + removed.
	h.handle(`["REQ","s1",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":5}]`)
	time.Sleep(100 * time.Millisecond)
	h.handle(`["REQ","s2",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":5}]`)
	time.Sleep(100 * time.Millisecond)
	h.handle(`["REQ","s3",{"kinds":[1],"#p":["` + lnPubkey + `"],"limit":5}]`)

	waitFor(t, 2*time.Second, func() bool { return h.ix.Entries() <= 2 }, func() string {
		return fmt.Sprintf("entries = %d", h.ix.Entries())
	})
	close(block)
	got := h.frames(400 * time.Millisecond)
	eose := 0
	for _, f := range got {
		if strings.HasPrefix(f, `["EOSE"`) {
			eose++
		}
	}
	if eose > 2 {
		t.Errorf("over-cap REQ must fail silently: %d EOSE", eose)
	}
}

// ---- ⑧ overflow policies ----

func TestLocalSubLaneOverflowClosesConnection(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.LaneCap = 2 })
	h.fr.set(func(f *fakeRelayHTTP) { f.acceptDelay = 400 * time.Millisecond })

	// Fill the lane: one in flight + two queued, then overflow.
	for i := 0; i < 5; i++ {
		h.handle(fmt.Sprintf(`["REQ","s%d",{"kinds":[4001],"#p":["%s"],"limit":0}]`, i, lnPubkey))
	}
	waitFor(t, 2*time.Second, h.fc.isClosed, func() string { return "connection not closed on sub-lane overflow" })
	// Hardening: wait PAST the in-flight admission delay — a late
	// admission return must not land a zombie entry after the cleanup.
	time.Sleep(500 * time.Millisecond)
	if n := h.ix.Entries(); n != 0 {
		t.Fatalf("cleanup incomplete after late admission: %d entries", n)
	}
}

func TestLocalPubLaneOverflowTypedReplies(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.LaneCap = 1 })
	block := make(chan struct{})
	defer close(block)
	h.fr.set(func(f *fakeRelayHTTP) { f.queryBlock = block }) // unused; keep relay healthy

	// Stall the pub lane by occupying its worker directly (in-package test).
	holding := make(chan struct{})
	h.c.local.pubLane <- func() { close(holding); time.Sleep(500 * time.Millisecond) } // occupy the lane worker
	<-holding                                                                          // the worker is now inside the job; the queue slot is free

	h.handle(`["EVENT",{"id":"a1","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[],"content":"x","sig":""}]`)    // fills queue (cap 1)
	h.handle(`["EVENT",{"id":"a2","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[],"content":"y","sig":""}]`)    // overflow → OK false
	h.handle(`["EVENTS",[{"id":"a3","pubkey":"` + lnPubkey + `","created_at":1,"kind":1,"tags":[],"content":"z","sig":""}]]`) // overflow → abort form
	h.handle(`["COUNT","c1",{"kinds":[1],"#p":["` + lnPubkey + `"]}]`)                                                        // overflow → CLOSED

	got := h.frames(900 * time.Millisecond)
	joined := strings.Join(got, "")
	for _, want := range []string{
		"[\"OK\",\"a2\",false,\"error: gateway overloaded\"]\n",
		"[\"OK\",\"\",false,\"error: gateway overloaded\"]\n",
		"[\"CLOSED\",\"c1\",\"error: gateway overloaded\"]\n",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing typed overflow reply %q in %q", want, got)
		}
	}
	if h.fc.isClosed() {
		t.Error("pub lane overflow must not close the connection")
	}
}

// ---- ⑥ baseline replay ----

func TestLocalBaselineReplay(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "baseline", "wire_cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name           string   `json:"name"`
		Send           string   `json:"send"`
		Want           []string `json:"want"`
		Match          string   `json:"match"`
		WhitelistLocal string   `json:"whitelist_local"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}

	for _, tc := range cases {
		if tc.Match == "manual" {
			continue
		}
		t.Run(tc.Name, func(t *testing.T) {
			h := newLocalHarness(t, nil)
			want := tc.Want

			// Per-case fake relay behavior and whitelisted deviations.
			switch tc.Name {
			case "auth-decode-fail", "auth-fail":
				want = nil // whitelisted: local mode swallows AUTH frames
			case "req-scope-rejected":
				h.fr.set(func(f *fakeRelayHTTP) { f.acceptReq = false; f.rejectReason = "blocked: filter not accepted" })
			case "count-policy-rejected":
				h.fr.set(func(f *fakeRelayHTTP) {
					f.countResp = relayrpc.CountResponse{ClosedReason: "blocked: filter not accepted"}
				})
			case "count-ok-zero":
				h.fr.set(func(f *fakeRelayHTTP) { f.countResp = relayrpc.CountResponse{Count: 0} })
			case "event-bad-id", "event-bad-sig", "event-nip70-protected", "event-future-timestamp", "event-duplicate":
				// Relay-side verdicts: derive the fake reply from the
				// baseline frame (the verdict itself is locked by the relay
				// repo's tests; here we lock the mapping to wire bytes).
				res := okResultFromFrame(t, tc.Want[0])
				if tc.Name == "event-duplicate" {
					// Whitelisted local-mode change: duplicate now carries a reason.
					res.Reason = "duplicate: event already exists"
					want = []string{fmt.Sprintf("[\"OK\",%q,true,\"duplicate: event already exists\"]\n", res.EventID)}
				}
				h.fr.set(func(f *fakeRelayHTTP) { f.publishOK = res })
			case "events-bad-id":
				res := okResultFromFrame(t, tc.Want[0])
				h.fr.set(func(f *fakeRelayHTTP) {
					f.batchResp = relayrpc.BatchResponse{Aborted: true, AbortEventID: res.EventID, AbortReason: res.Reason}
				})
			case "events-success":
				var results []relayrpc.OKResult
				for _, w := range tc.Want[:len(tc.Want)-1] {
					results = append(results, okResultFromFrame(t, w))
				}
				h.fr.set(func(f *fakeRelayHTTP) { f.batchResp = relayrpc.BatchResponse{Results: results} })
			case "req-limit-mixed":
				// The first filter's two newest events come back from /query.
				var evs []json.RawMessage
				for _, w := range tc.Want[:2] {
					evs = append(evs, eventRawFromFrame(t, w))
				}
				h.fr.set(func(f *fakeRelayHTTP) { f.queryEvents = evs })
			}

			h.handle(tc.Send)
			got := h.framesWant(len(want), 350*time.Millisecond)

			if len(got) != len(want) {
				t.Fatalf("frame count = %d, want %d\n got: %q\nwant: %q", len(got), len(want), got, want)
			}
			for i := range want {
				switch tc.Match {
				case "prefix":
					if !strings.HasPrefix(got[i], want[i]) {
						t.Errorf("frame %d: %q lacks prefix %q", i, got[i], want[i])
					}
				default:
					if got[i] != want[i] {
						t.Errorf("frame %d:\n got %q\nwant %q", i, got[i], want[i])
					}
				}
			}
		})
	}
}

// okResultFromFrame parses ["OK",id,ok,reason] baseline bytes.
func okResultFromFrame(t *testing.T, frame string) relayrpc.OKResult {
	t.Helper()
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(frame), &arr); err != nil || len(arr) != 4 {
		t.Fatalf("bad OK frame %q: %v", frame, err)
	}
	var res relayrpc.OKResult
	_ = json.Unmarshal(arr[1], &res.EventID)
	_ = json.Unmarshal(arr[2], &res.OK)
	_ = json.Unmarshal(arr[3], &res.Reason)
	return res
}

// eventRawFromFrame extracts the raw event bytes from ["EVENT",subID,{...}].
func eventRawFromFrame(t *testing.T, frame string) json.RawMessage {
	t.Helper()
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(frame), &arr); err != nil || len(arr) != 3 {
		t.Fatalf("bad EVENT frame %q: %v", frame, err)
	}
	return arr[2]
}

// mustEvent parses raw event bytes with the gateway's go-nostr.
func mustEvent(t *testing.T, raw []byte) *nostr.Event {
	t.Helper()
	var e nostr.Event
	if err := json.Unmarshal(raw, &e); err != nil {
		t.Fatal(err)
	}
	return &e
}

// Queued history work is cancelled on
// CLOSE/replacement — stale requests must not hold semaphore or pending
// budget against live ones.
func TestHistoryCancelledOnCloseFreesSlot(t *testing.T) {
	h := newLocalHarness(t, func(cfg *LocalNostrConfig) { cfg.HistorySlots = 1; cfg.HistoryPending = 4 })
	block := make(chan struct{})
	h.fr.set(func(f *fakeRelayHTTP) { f.queryBlock = block })

	// s1 occupies the only slot (blocked in /query); s2 queues on the sem.
	h.handle(fmt.Sprintf(`["REQ","s1",{"kinds":[1],"#p":[%q],"limit":5}]`, lnPubkey))
	time.Sleep(100 * time.Millisecond)
	h.handle(fmt.Sprintf(`["REQ","s2",{"kinds":[1],"#p":[%q],"limit":5}]`, lnPubkey))
	time.Sleep(100 * time.Millisecond)

	// CLOSE s2 while it waits: its history task must abandon the queue.
	h.handle(`["CLOSE","s2"]`)
	time.Sleep(100 * time.Millisecond)

	// s3 arrives, then the slot frees: s3 must complete (EOSE) even though
	// s2 was ahead of it in the queue.
	h.handle(fmt.Sprintf(`["REQ","s3",{"kinds":[1],"#p":[%q],"limit":5}]`, lnPubkey))
	time.Sleep(50 * time.Millisecond)
	close(block)

	deadline := time.Now().Add(3 * time.Second)
	var all string
	for time.Now().Before(deadline) {
		all += strings.Join(h.frames(100*time.Millisecond), "")
		if strings.Contains(all, `["EOSE","s3"]`) {
			break
		}
	}
	if !strings.Contains(all, `["EOSE","s3"]`) {
		t.Fatalf("s3 must complete after the cancelled s2 freed the queue: %q", all)
	}
	if strings.Contains(all, `["EOSE","s2"]`) {
		t.Errorf("closed s2 must not EOSE: %q", all)
	}
}

// acceptStep scripts one req-accept call (consumed in order).
type acceptStep struct {
	down   bool
	reject bool
	reason string
	delay  time.Duration
}

// queryCancelledCount reports how many blocked /query requests observed
// their context cancelled.
func (f *fakeRelayHTTP) queryCancelledCount() int64 { return f.qCancelled.Load() }

// CloseLocal must cancel RUNNING history HTTP requests,
// not only queued waits — the relay observes the request context die.
func TestCloseLocalCancelsRunningHistory(t *testing.T) {
	h := newLocalHarness(t, nil)
	block := make(chan struct{})
	defer close(block)
	h.fr.set(func(f *fakeRelayHTTP) { f.queryBlock = block })

	h.handle(fmt.Sprintf(`["REQ","s1",{"kinds":[1],"#p":[%q],"limit":5}]`, lnPubkey))
	time.Sleep(150 * time.Millisecond) // /query is blocked server-side
	h.c.CloseLocal()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.fr.queryCancelledCount() > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("running history request not cancelled by CloseLocal")
}
