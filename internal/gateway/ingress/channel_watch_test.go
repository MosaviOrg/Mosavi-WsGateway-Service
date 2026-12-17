package ingress

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/channelwatch"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
)

// recordingRelay records the frames the watch sends to the Relay verbatim; fail simulates the Relay being down.
type recordingRelay struct {
	mu     sync.Mutex
	frames []string
	fail   bool
	closes int
}

func (f *recordingRelay) Send(_ gws.Opcode, b []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail {
		return fmt.Errorf("relay down")
	}
	f.frames = append(f.frames, string(b))
	return nil
}
func (f *recordingRelay) Close()          { f.mu.Lock(); defer f.mu.Unlock(); f.closes++ }
func (f *recordingRelay) setFail(v bool)  { f.mu.Lock(); defer f.mu.Unlock(); f.fail = v }
func (f *recordingRelay) closeCalls() int { f.mu.Lock(); defer f.mu.Unlock(); return f.closes }
func (f *recordingRelay) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.frames...)
}

func writeLine(t *testing.T, w io.Writer, line string) {
	if _, err := fmt.Fprintln(w, line); err != nil {
		t.Error(err)
	}
	w.(http.Flusher).Flush()
}

// readyRec builds a ready record whose channel set is {ch} (frame and channels agree).
func readyRec(ch string) string {
	return fmt.Sprintf(`{"code":0,"data":{"type":"ready","cleanupFrame":["CLOSE","channel-agg-1"],"frame":["REQ","channel-agg-1",{"kinds":[4001,5],"#p":[%q],"limit":0}],"channels":[%q]}}`, ch, ch)
}

const closeFrame = `["CLOSE","channel-agg-1"]`

func newWatchRouter(base string) *Router {
	return NewRouter(Config{ChannelAggMode: aggModeWatch, ChannelServiceBaseURL: base}, metrics.New())
}

func newWatchClient(relay *recordingRelay) *Client {
	return NewClient(newFakeConn(strings.Repeat("a", 64)), relay, nil)
}

func TestWatchCancelAndRawTransport(t *testing.T) {
	finished := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		if r.URL.Path != channelwatch.Path {
			t.Error(r.URL.Path)
		}
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec("opaque-channel"))
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","channel-agg-1",{}]`))
	waitFor(t, time.Second, func() bool { return len(relay.snapshot()) == 1 }, func() string { return "initial frame missing" })
	r.HandleFrame(c, gws.OpcodeText, []byte(closeFrame))
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("HTTP was not cancelled")
	}
	got := relay.snapshot()
	if len(got) != 2 || got[1] != closeFrame || !strings.Contains(got[0], "opaque-channel") {
		t.Fatal(got)
	}
	if len(c.reqs.snapshot()) != 0 {
		t.Fatal("aggregate frame cached for stale replay")
	}
}

// After the stream breaks the full state is requested again and a new REQ atomically overwrites the old subscription, with no CLOSE in between (no gap that loses messages).
func TestWatchEOFReopensWithoutClose(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec(fmt.Sprint("c", n)))
		if n > 1 {
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, 2*time.Second, func() bool { return len(relay.snapshot()) >= 2 }, func() string { return "reconnect missing" })
	got := relay.snapshot()
	if len(got) != 2 || !strings.Contains(got[0], `"c1"`) || !strings.Contains(got[1], `"c2"`) {
		t.Fatal(got)
	}
}

// The client re-sends a REQ with the same subID: the live subscription is reused and the new REQ overwrites directly, without a CLOSE first.
func TestReREQReplacesWithoutClose(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec(fmt.Sprint("c", attempts.Add(1))))
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","channel-agg-1",{}]`))
	waitFor(t, time.Second, func() bool { return len(relay.snapshot()) == 1 }, func() string { return "first frame missing" })
	r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","channel-agg-1",{}]`))
	waitFor(t, time.Second, func() bool { return len(relay.snapshot()) == 2 }, func() string { return "second frame missing" })
	if got := relay.snapshot(); got[1] == closeFrame || !strings.Contains(got[1], `"c2"`) {
		t.Fatal(got)
	}
}

// A stream that ends right after being established does not reset the backoff; reconnect intervals keep growing (prevents a request loop against the channel service).
func TestWatchBackoffGrowsForShortStreams(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at = append(at, time.Now())
		mu.Unlock()
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec("c"))
		writeLine(t, w, `{"code":0,"data":{"type":"end","reason":"server_draining"}}`)
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	c := newWatchClient(&recordingRelay{})
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, 5*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(at) >= 5 }, func() string { return "restarts missing" })
	mu.Lock()
	defer mu.Unlock()
	if gap := at[4].Sub(at[3]); gap < 400*time.Millisecond {
		t.Fatalf("backoff reset by a short-lived stream: gap=%v", gap)
	}
}

// After a stream that stayed healthy ends (e.g. a channel service release) the backoff is reset and it is rebuilt quickly.
func TestWatchBackoffResetsAfterHealthyStream(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at = append(at, time.Now())
		mu.Unlock()
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec("c"))
		time.Sleep(80 * time.Millisecond)
		writeLine(t, w, `{"code":0,"data":{"type":"end","reason":"server_draining"}}`)
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	r.healthyAfter = 50 * time.Millisecond
	c := newWatchClient(&recordingRelay{})
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, 3*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(at) >= 5 }, func() string { return "restarts missing" })
	mu.Lock()
	defer mu.Unlock()
	if gap := at[4].Sub(at[3]); gap > 400*time.Millisecond {
		t.Fatalf("backoff kept growing after healthy streams: gap=%v", gap)
	}
}

// Non-parameter errors such as 404 are retried with backoff; the subscription must not become permanently dead.
func TestWatchRetriesNotFound(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec("c"))
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, 2*time.Second, func() bool { return len(relay.snapshot()) == 1 }, func() string { return "404 was treated as permanent" })
}

// 422 (channel set too large) and a permanent end are not retried, and the client is notified.
func TestWatchPermanentRejectionStops(t *testing.T) {
	for _, tc := range []struct {
		name   string
		handle func(http.ResponseWriter)
	}{
		{"422", func(w http.ResponseWriter) { w.WriteHeader(http.StatusUnprocessableEntity) }},
		{"permanent end", func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", channelwatch.ContentType)
			writeLine(t, w, readyRec("c"))
			writeLine(t, w, `{"code":0,"data":{"type":"end","reason":"capacity_exceeded","permanent":true}}`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				tc.handle(w)
			}))
			defer srv.Close()
			r := newWatchRouter(srv.URL)
			conn := newFakeConn(strings.Repeat("a", 64))
			c := NewClient(conn, &recordingRelay{}, nil)
			defer c.CloseWatches()
			r.startWatch(c, "channel-agg-1")
			select {
			case f := <-conn.sent:
				if !strings.Contains(string(f.data), "rejected") {
					t.Fatal(string(f.data))
				}
			case <-time.After(2 * time.Second):
				t.Fatal("no rejection notice")
			}
			time.Sleep(500 * time.Millisecond)
			if attempts.Load() != 1 {
				t.Fatalf("permanent rejection retried: %d attempts", attempts.Load())
			}
		})
	}
}

// The Relay disconnects after the stream is established and a frame arriving afterwards fails to write: suspend without calling the channel service again (no request storm), and close the bound connection to force a reconnect;
// after the Relay reconnects, Replay rebuilds the subscription.
func TestWatchParksWhileRelayDown(t *testing.T) {
	var attempts atomic.Int32
	pushFrame := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec(fmt.Sprint("c", n)))
		if n == 1 {
			<-pushFrame
			writeLine(t, w, `{"code":0,"data":{"type":"frame","frame":["REQ","channel-agg-1",{"kinds":[4001,5],"#p":["c9"],"limit":0}],"channels":["c9"]}}`)
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, time.Second, func() bool { return len(relay.snapshot()) == 1 }, func() string { return "ready missing" })
	relay.setFail(true)
	close(pushFrame)
	waitFor(t, time.Second, func() bool { return relay.closeCalls() == 1 }, func() string { return "bound relay not closed" })
	time.Sleep(500 * time.Millisecond)
	if n := attempts.Load(); n != 1 {
		t.Fatalf("watch kept calling channel-service while relay down: %d", n)
	}
	relay.setFail(false)
	c.Replay(func(gws.Opcode, []byte) error { return nil })
	waitFor(t, 2*time.Second, func() bool { return len(relay.snapshot()) == 2 }, func() string { return "watch not rebuilt by Replay" })
	if got := relay.snapshot(); !strings.Contains(got[1], `"c2"`) {
		t.Fatal(got)
	}
}

// After the Relay reconnects, Replay reopens the watch and fetches the full state again on the new connection.
func TestReplayRebuildsWatch(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec(fmt.Sprint("c", attempts.Add(1))))
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, time.Second, func() bool { return len(relay.snapshot()) == 1 }, func() string { return "first frame missing" })
	c.Replay(func(gws.Opcode, []byte) error { return nil })
	waitFor(t, 2*time.Second, func() bool { return len(relay.snapshot()) == 2 }, func() string { return "watch not rebuilt" })
	if got := relay.snapshot(); !strings.Contains(got[1], `"c2"`) {
		t.Fatal(got)
	}
}

// No new ready within the grace period after a retryable end: clean up the old subscription instead of keeping it indefinitely.
func TestWatchCleansUpAfterGrace(t *testing.T) {
	var attempts atomic.Int32
	ended := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) > 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec("c"))
		ended <- struct{}{}
		writeLine(t, w, `{"code":0,"data":{"type":"end","reason":"server_draining"}}`)
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	r.cleanupGrace = 150 * time.Millisecond
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	<-ended
	time.Sleep(50 * time.Millisecond)
	if got := relay.snapshot(); len(got) != 1 {
		t.Fatalf("cleaned before the grace period: %v", got)
	}
	waitFor(t, 3*time.Second, func() bool { return len(relay.snapshot()) == 2 }, func() string { return "stale subscription not cleaned" })
	if got := relay.snapshot(); got[1] != closeFrame {
		t.Fatal(got)
	}
}

// The server declares the state stale (source_unavailable): clean up the old subscription immediately, then rebuild.
func TestSourceUnavailableCleansUpImmediately(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec(fmt.Sprint("c", n)))
		if n == 1 {
			writeLine(t, w, `{"code":0,"data":{"type":"end","reason":"source_unavailable"}}`)
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	waitFor(t, 2*time.Second, func() bool { return len(relay.snapshot()) == 3 }, func() string { return "rebuild missing" })
	if got := relay.snapshot(); got[1] != closeFrame || !strings.Contains(got[2], `"c2"`) {
		t.Fatal(got)
	}
}

// Empty-set over-reach safeguard: if the server sends a REQ with an empty #p (or channels and #p disagree), the gateway does not forward it to the Relay.
func TestWatchDropsREQWithoutChannels(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, `{"code":0,"data":{"type":"ready","cleanupFrame":["CLOSE","channel-agg-1"],"frame":["REQ","channel-agg-1",{"kinds":[4001,5],"#p":[],"limit":0}],"channels":[]}}`)
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	time.Sleep(300 * time.Millisecond)
	if got := relay.snapshot(); len(got) != 0 {
		t.Fatalf("unbounded filter forwarded: %v", got)
	}
}

// An old read that was replaced (generation invalidated) but whose HTTP request is not yet cancelled: its late frames must not be written to the Relay.
func TestSupersededReaderCannotWriteLateReady(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.Header().Set("Content-Type", channelwatch.ContentType)
		writeLine(t, w, readyRec("late"))
		<-r.Context().Done()
	}))
	defer srv.Close()
	r := newWatchRouter(srv.URL)
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	defer c.CloseWatches()
	r.startWatch(c, "channel-agg-1")
	<-started
	// Replace only the generation without cancelling the old request, so the identity check is the only protection.
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	orig := c.watches["channel-agg-1"]
	c.watches["channel-agg-1"] = &channelWatch{router: r, subID: "channel-agg-1", ctx: ctx, cancel: cancel}
	c.mu.Unlock()
	defer orig.cancel()
	close(release)
	waitFor(t, 2*time.Second, func() bool { return r.m.WatchStaleDropped.Load() == 1 }, func() string { return "late ready not dropped" })
	if got := relay.snapshot(); len(got) != 0 {
		t.Fatalf("superseded reader wrote: %v", got)
	}
}

func TestMissingChannelServiceNeverPassesEmptyFilter(t *testing.T) {
	r := newWatchRouter("")
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","channel-agg-1",{}]`))
	if len(relay.snapshot()) != 0 {
		t.Fatal("raw aggregate request leaked")
	}
}

// legacy mode (default) does not call the watch endpoint; aggregate requests go to the injected data source.
func TestLegacyModeDoesNotCallWatch(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer srv.Close()
	r := NewRouter(Config{ChannelServiceBaseURL: srv.URL}, metrics.New()).WithChannelSource(newMockChannelSource())
	relay := &recordingRelay{}
	c := newWatchClient(relay)
	r.HandleFrame(c, gws.OpcodeText, []byte(`["REQ","channel-agg-1",{}]`))
	if c.agg == nil || calls.Load() != 0 || len(c.watches) != 0 {
		t.Fatalf("legacy mode routed to watch: agg=%v calls=%d watches=%d", c.agg, calls.Load(), len(c.watches))
	}
}
