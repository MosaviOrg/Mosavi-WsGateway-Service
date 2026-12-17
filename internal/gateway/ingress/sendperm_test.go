package ingress

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"

	"github.com/MosaviOrg/Mosavi-Go-Common/sendperm"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
)

// ---- parseChannelEvent ----

func TestParseChannelEvent(t *testing.T) {
	cases := []struct {
		name     string
		frame    string
		wantOK   bool
		wantID   string
		wantChan string
	}{
		{
			name:   "channel message kind=4001 with p tag",
			frame:  `["EVENT",{"id":"e1","pubkey":"pk","kind":4001,"tags":[["p","ch1"],["msg_type","10"]]}]`,
			wantOK: true, wantID: "e1", wantChan: "ch1",
		},
		{
			name:   "non-EVENT frame (REQ) → not recognized",
			frame:  `["REQ","sub1",{}]`,
			wantOK: false,
		},
		{
			name:   "non-channel kind (DM kind=4) → not recognized",
			frame:  `["EVENT",{"id":"e2","pubkey":"pk","kind":4,"tags":[["p","x"]]}]`,
			wantOK: false,
		},
		{
			name:   "channel kind without p tag → not recognized",
			frame:  `["EVENT",{"id":"e3","pubkey":"pk","kind":4001,"tags":[["msg_type","10"]]}]`,
			wantOK: false,
		},
		{
			name:   "bad JSON → not recognized",
			frame:  `["EVENT",{bad`,
			wantOK: false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			id, ch, ok := parseChannelEvent([]byte(c.frame))
			if ok != c.wantOK {
				t.Fatalf("ok=%v want %v", ok, c.wantOK)
			}
			if ok && (id != c.wantID || ch != c.wantChan) {
				t.Errorf("got (id=%q,ch=%q) want (id=%q,ch=%q)", id, ch, c.wantID, c.wantChan)
			}
		})
	}
}

// ---- fake SendPermSource ----

type fakeSendPerm struct {
	allowed bool
	reason  string
	err     error
	calls   atomic.Int64
}

func (f *fakeSendPerm) CheckSend(_ context.Context, _, _ string) (bool, string, error) {
	f.calls.Add(1)
	return f.allowed, f.reason, f.err
}

// ---- cachedSendPermSource ----

func TestCachedSendPerm_HitAndExpire(t *testing.T) {
	inner := &fakeSendPerm{allowed: true}
	c := newCachedSendPermSource(inner, 50*time.Millisecond)

	for i := 0; i < 3; i++ {
		if a, _, err := c.CheckSend(context.Background(), "ch", "pk"); err != nil || !a {
			t.Fatalf("unexpected: a=%v err=%v", a, err)
		}
	}
	if got := inner.calls.Load(); got != 1 {
		t.Errorf("expected 1 inner call (cached), got %d", got)
	}

	time.Sleep(60 * time.Millisecond) // expired
	if _, _, err := c.CheckSend(context.Background(), "ch", "pk"); err != nil {
		t.Fatal(err)
	}
	if got := inner.calls.Load(); got != 2 {
		t.Errorf("expected 2 inner calls after expire, got %d", got)
	}
}

func TestCachedSendPerm_ErrorNotCached(t *testing.T) {
	inner := &fakeSendPerm{err: errors.New("boom")}
	c := newCachedSendPermSource(inner, time.Minute)
	_, _, _ = c.CheckSend(context.Background(), "ch", "pk")
	_, _, _ = c.CheckSend(context.Background(), "ch", "pk")
	if got := inner.calls.Load(); got != 2 {
		t.Errorf("error must not be cached, expected 2 calls, got %d", got)
	}
}

// ---- httpSendPermSource (origin call + parsing) ----

func TestHTTPSendPerm(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("pubkey") == "" {
			t.Error("missing pubkey query")
		}
		_, _ = w.Write([]byte(`{"code":0,"data":{"allowed":false,"reason":"all members muted"}}`))
	}))
	defer srv.Close()

	src := newHTTPSendPermSource(srv.URL, time.Second)
	allowed, reason, err := src.CheckSend(context.Background(), "ch1", "pk1")
	if err != nil {
		t.Fatal(err)
	}
	if allowed || reason != "all members muted" {
		t.Errorf("got (allowed=%v, reason=%q)", allowed, reason)
	}
}

func TestNewHTTPSendPerm_EmptyBaseURL(t *testing.T) {
	if newHTTPSendPermSource("", time.Second) != nil {
		t.Error("empty baseURL should return nil")
	}
}

// ---- checkChannelSend (end to end: recognize + check + enqueue OK=false / pass through / degrade) ----

// newSendPermTestState builds a Client + Router with a capturing Conn.
func newSendPermTestState(pubkey string, sp SendPermSource) (*Router, *Client, chan sentFrame) {
	r := &Router{cfg: Config{SendPermTimeout: time.Second}, m: metrics.New(), sendPerm: sp}
	fc := newFakeConn(pubkey)
	c := NewClient(fc, &fakeRelay{}, nil)
	return r, c, fc.sent
}

// testChannelID has the shape of a channel id (lower-case 64-hex).
const testChannelID = "7c3a5e0b9d14f6a28e5b0c7d93f1a4e6b8d2c05f7a1e39b6d4c8f02a5e7b1d3c"

func TestCheckChannelSend(t *testing.T) {
	chanEvent := []byte(`["EVENT",{"id":"e1","pubkey":"pk","kind":4001,"tags":[["p","` + testChannelID + `"]]}]`)
	nonChan := []byte(`["EVENT",{"id":"e2","pubkey":"pk","kind":1,"tags":[]}]`)

	t.Run("sendPerm disabled → pass through", func(t *testing.T) {
		r, c, _ := newSendPermTestState("pk", nil)
		if !r.checkChannelSend(c, chanEvent) {
			t.Error("nil sendPerm should pass through")
		}
	})

	t.Run("non-channel EVENT → pass through", func(t *testing.T) {
		r, c, _ := newSendPermTestState("pk", &fakeSendPerm{allowed: false})
		if !r.checkChannelSend(c, nonChan) {
			t.Error("non-channel event should pass through")
		}
	})

	t.Run("check passed → pass through", func(t *testing.T) {
		r, c, _ := newSendPermTestState("pk", &fakeSendPerm{allowed: true})
		if !r.checkChannelSend(c, chanEvent) {
			t.Error("allowed should pass through")
		}
		if r.m.SendPermAllowed.Load() != 1 {
			t.Error("allowed metric not incremented")
		}
	})

	t.Run("check rejected → blocked and OK=false enqueued", func(t *testing.T) {
		r, c, ch := newSendPermTestState("pk", &fakeSendPerm{allowed: false, reason: "all members muted"})
		if r.checkChannelSend(c, chanEvent) {
			t.Fatal("denied should be blocked (return false)")
		}
		select {
		case job := <-ch:
			want := `["OK","e1",false,"blocked: all members muted"]`
			if string(job.data) != want {
				t.Errorf("OK frame = %s, want %s", job.data, want)
			}
			if job.class != conn.Noticeable || job.src != "gateway" {
				t.Errorf("OK frame class/src = %v/%s, want Noticeable/gateway", job.class, job.src)
			}
		default:
			t.Error("expected an OK=false frame enqueued")
		}
		if r.m.SendPermDenied.Load() != 1 {
			t.Error("denied metric not incremented")
		}
	})

	// expectBlocked asserts that the event was refused with exactly this OK reason.
	expectBlocked := func(t *testing.T, ok bool, ch chan sentFrame, reason string) {
		t.Helper()
		if ok {
			t.Fatal("want blocked")
		}
		select {
		case job := <-ch:
			if want := `["OK","e1",false,"blocked: ` + reason + `"]`; string(job.data) != want {
				t.Errorf("OK frame = %s, want %s", job.data, want)
			}
		default:
			t.Error("expected an OK=false frame enqueued")
		}
	}

	// The channel service could not answer: refused by default (GW_SEND_PERM_ON_ERROR=deny), never a silent allow.
	for name, err := range map[string]error{
		"transport failure":    fmt.Errorf("%w: http do: connection refused", errSendPermUnavailable),
		"unclassified failure": errors.New("boom"),
		"breaker open":         errBreakerOpen,
	} {
		t.Run(name+" → blocked by default", func(t *testing.T) {
			r, c, ch := newSendPermTestState("pk", &fakeSendPerm{err: err})
			expectBlocked(t, r.checkChannelSend(c, chanEvent), ch, sendPermUnavailableReason)
			if r.m.SendPermFallback.Load()+r.m.SendPermBreakerOpen.Load() != 1 || r.m.SendPermDenied.Load() != 1 {
				t.Errorf("metrics fallback/breaker/denied = %d/%d/%d", r.m.SendPermFallback.Load(), r.m.SendPermBreakerOpen.Load(), r.m.SendPermDenied.Load())
			}
		})
		t.Run(name+" → allowed only with ON_ERROR=allow", func(t *testing.T) {
			r, c, _ := newSendPermTestState("pk", &fakeSendPerm{err: err})
			r.cfg.SendPermAllowOnError = true
			if !r.checkChannelSend(c, chanEvent) {
				t.Error("ON_ERROR=allow should let the event through")
			}
		})
	}

	t.Run("rejected answer (non-zero code / 4xx) → blocked, even with ON_ERROR=allow", func(t *testing.T) {
		r, c, ch := newSendPermTestState("pk", &fakeSendPerm{err: fmt.Errorf("%w: api code=7", errSendPermRejected)})
		r.cfg.SendPermAllowOnError = true
		expectBlocked(t, r.checkChannelSend(c, chanEvent), ch, sendPermRejectedReason)
	})

	t.Run("missing pubkey → blocked by default", func(t *testing.T) {
		src := &fakeSendPerm{allowed: true}
		r, c, ch := newSendPermTestState("", src)
		expectBlocked(t, r.checkChannelSend(c, chanEvent), ch, sendPermUnavailableReason)
		if src.calls.Load() != 0 {
			t.Error("no check can be made without a sender")
		}
	})

	for _, bad := range []string{"ch1", "..", strings.ToUpper(testChannelID), testChannelID[:63] + "g"} {
		t.Run("not a channel id "+bad[:2]+" → blocked without calling the channel service", func(t *testing.T) {
			src := &fakeSendPerm{allowed: true}
			r, c, ch := newSendPermTestState("pk", src)
			ev := []byte(`["EVENT",{"id":"e1","pubkey":"pk","kind":4001,"tags":[["p","` + bad + `"]]}]`)
			expectBlocked(t, r.checkChannelSend(c, ev), ch, sendPermInvalidReason)
			if src.calls.Load() != 0 {
				t.Error("an id that cannot be a channel must not reach the channel service")
			}
		})
	}
}

// The HTTP source tells "could not answer" (counts for the breaker, ON_ERROR applies) from "answered without an allow"
// (a denial), and its errors never carry the request URL (it holds the sender's public key).
func TestHTTPSendPermClassification(t *testing.T) {
	pk := strings.Repeat("ab", 32)
	for name, tc := range map[string]struct {
		status int
		body   string
		want   error
	}{
		"5xx":                 {500, `{}`, errSendPermUnavailable},
		"unparsable":          {200, `<html>`, errSendPermUnavailable},
		"4xx":                 {404, `{}`, errSendPermRejected},
		"non-zero code":       {200, `{"code":5001,"msg":"x","data":null}`, errSendPermRejected},
		"deny without reason": {200, `{"code":0,"data":{"allowed":false,"reason":""}}`, errSendPermRejected},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			_, _, err := newHTTPSendPermSource(srv.URL, time.Second).CheckSend(context.Background(), testChannelID, pk)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}

	t.Run("transport failure: unavailable, no URL in the error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		srv.Close() // nothing listens any more
		_, _, err := newHTTPSendPermSource(srv.URL, time.Second).CheckSend(context.Background(), testChannelID, pk)
		if !errors.Is(err, errSendPermUnavailable) {
			t.Fatalf("err = %v, want unavailable", err)
		}
		if strings.Contains(err.Error(), pk) {
			t.Fatalf("error text carries the sender's public key: %v", err)
		}
	})
}

// rejectingSource answers every call with a definite rejection (as the channel service does for unknown channel ids).
type rejectingSource struct{ calls int }

func (s *rejectingSource) CheckSend(context.Context, string, string) (bool, string, error) {
	s.calls++
	return false, "", fmt.Errorf("%w: api code=5001", errSendPermRejected)
}

// A sender must not be able to open the breaker with requests the channel service answers.
func TestBreaker_RejectionsNeverOpen(t *testing.T) {
	inner := &rejectingSource{}
	b := newBreakerSendPermSource(inner)
	for i := 0; i < 4*breakerFailThreshold; i++ {
		if _, _, err := b.CheckSend(context.Background(), "c", "p"); !errors.Is(err, errSendPermRejected) {
			t.Fatalf("call %d: err = %v, want the rejection passed through", i, err)
		}
	}
	if inner.calls != 4*breakerFailThreshold {
		t.Fatalf("breaker opened on rejections: inner saw %d of %d calls", inner.calls, 4*breakerFailThreshold)
	}
}

// Calls the caller abandoned (canceled context) are not failures of the channel service.
func TestBreaker_CanceledCallsNotCounted(t *testing.T) {
	inner := &failNSource{failsLeft: 1000}
	b := newBreakerSendPermSource(inner)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 2*breakerFailThreshold; i++ {
		_, _, _ = b.CheckSend(ctx, "c", "p")
	}
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); errors.Is(err, errBreakerOpen) {
		t.Fatal("canceled calls opened the breaker")
	}
}

// ---- Contract + breaker tests ----

// TestSendPermContract runs a mock server speaking the shared contract's wire
// format and verifies the client parses per contract. If either side drifts
// from go-common/sendperm, this test or channel-service's counterpart fails.
func TestSendPermContract(t *testing.T) {
	// The mock serves a raw body string in the server's envelope shape instead
	// of marshaling the shared struct — otherwise the client validates itself
	// against itself and drift goes undetected. msg is a neutral placeholder
	// (production emits a localized string; the value is non-contractual).
	const realBody = `{"code":0,"msg":"ok","data":{"allowed":false,"reason":"muted"}}`
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(realBody))
	}))
	defer srv.Close()

	src := newHTTPSendPermSource(srv.URL, time.Second)
	allowed, reason, err := src.CheckSend(context.Background(), "chan1", "pk1")
	if err != nil {
		t.Fatalf("CheckSend: %v", err)
	}
	if allowed || reason != sendperm.DenyMuted {
		t.Fatalf("got allowed=%v reason=%q, want false/%q", allowed, reason, sendperm.DenyMuted)
	}
	if want := sendperm.Path("chan1", "pk1"); gotPath != want {
		t.Fatalf("request path drift: got %s want %s", gotPath, want)
	}
}

// failNSource fails the first n calls, then succeeds.
type failNSource struct {
	failsLeft int
	calls     int
}

func (f *failNSource) CheckSend(ctx context.Context, channelID, pubkey string) (bool, string, error) {
	f.calls++
	if f.failsLeft > 0 {
		f.failsLeft--
		return false, "", fmt.Errorf("upstream down")
	}
	return true, "", nil
}

func TestBreaker_OpensAfterConsecutiveFailures(t *testing.T) {
	inner := &failNSource{failsLeft: 1000}
	b := newBreakerSendPermSource(inner)
	for i := 0; i < breakerFailThreshold; i++ {
		if _, _, err := b.CheckSend(context.Background(), "c", "p"); err == nil {
			t.Fatal("want error")
		}
	}
	// Open: must not reach inner anymore
	callsBefore := inner.calls
	_, _, err := b.CheckSend(context.Background(), "c", "p")
	if err != errBreakerOpen {
		t.Fatalf("want errBreakerOpen, got %v", err)
	}
	if inner.calls != callsBefore {
		t.Fatalf("breaker open but inner called (%d→%d)", callsBefore, inner.calls)
	}
}

func TestBreaker_HalfOpenProbeRecovers(t *testing.T) {
	inner := &failNSource{failsLeft: breakerFailThreshold}
	b := newBreakerSendPermSource(inner)
	for i := 0; i < breakerFailThreshold; i++ {
		_, _, _ = b.CheckSend(context.Background(), "c", "p")
	}
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); err != errBreakerOpen {
		t.Fatalf("want open, got %v", err)
	}
	// Cooldown elapsed (mutate internal time directly to avoid a real 30s wait)
	b.mu.Lock()
	b.openUntil = time.Now().Add(-time.Millisecond)
	b.mu.Unlock()
	// Half-open probe: inner has recovered (failsLeft exhausted) -> succeeds and closes
	allowed, _, err := b.CheckSend(context.Background(), "c", "p")
	if err != nil || !allowed {
		t.Fatalf("probe should succeed: allowed=%v err=%v", allowed, err)
	}
	// Closed again: passes through normally
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); err != nil {
		t.Fatalf("closed breaker should pass through: %v", err)
	}
}

func TestBreaker_ProbeFailureReopens(t *testing.T) {
	inner := &failNSource{failsLeft: 1000}
	b := newBreakerSendPermSource(inner)
	for i := 0; i < breakerFailThreshold; i++ {
		_, _, _ = b.CheckSend(context.Background(), "c", "p")
	}
	b.mu.Lock()
	b.openUntil = time.Now().Add(-time.Millisecond)
	b.mu.Unlock()
	// Probe failure -> re-opens immediately (no need for 5 more failures)
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); err == errBreakerOpen {
		t.Fatal("probe itself should reach inner")
	}
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); err != errBreakerOpen {
		t.Fatalf("want reopened, got %v", err)
	}
}

// gateSource blocks its first call until release is closed (then succeeds);
// all other calls fail immediately. Used to construct "a slow request already
// in flight before the breaker opened".
type gateSource struct {
	mu      sync.Mutex
	first   bool
	release chan struct{}
}

func (g *gateSource) CheckSend(ctx context.Context, channelID, pubkey string) (bool, string, error) {
	g.mu.Lock()
	isFirst := !g.first
	g.first = true
	g.mu.Unlock()
	if isFirst {
		<-g.release
		return true, "", nil
	}
	return false, "", fmt.Errorf("upstream down")
}

// TestBreaker_StaleInflightSuccessDoesNotClose is a regression test: a late
// success from a request already in flight before the breaker opened must not
// close the open breaker (or the breaker is defeated with zero cooldown).
func TestBreaker_StaleInflightSuccessDoesNotClose(t *testing.T) {
	inner := &gateSource{release: make(chan struct{})}
	b := newBreakerSendPermSource(inner)

	done := make(chan struct{})
	go func() { // slow request: enters inner while the breaker is still closed, blocks in flight
		_, _, _ = b.CheckSend(context.Background(), "c", "p")
		close(done)
	}()
	// Wait until the slow request has entered inner
	for {
		inner.mu.Lock()
		entered := inner.first
		inner.mu.Unlock()
		if entered {
			break
		}
		time.Sleep(time.Millisecond)
	}
	// Accumulate consecutive failures to open the breaker
	for i := 0; i < breakerFailThreshold; i++ {
		_, _, _ = b.CheckSend(context.Background(), "c", "p")
	}
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); err != errBreakerOpen {
		t.Fatalf("breaker should be open, got %v", err)
	}
	// Release the slow request: it returns success, but it is not the probe -> must not close the breaker
	close(inner.release)
	<-done
	if _, _, err := b.CheckSend(context.Background(), "c", "p"); err != errBreakerOpen {
		t.Fatalf("stale in-flight success must not close the breaker, got %v", err)
	}
}
