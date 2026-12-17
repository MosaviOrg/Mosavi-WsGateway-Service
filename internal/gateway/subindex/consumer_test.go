package subindex

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/nbd-wtf/go-nostr"
	"github.com/redis/go-redis/v9"
)

const testStream = "nostr:events-test"

func newStreamEnv(t *testing.T) (*miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

func xaddEvent(t *testing.T, client redis.UniversalClient, id string, kind int, content string) string {
	t.Helper()
	ev := fmt.Sprintf(`{"id":%q,"pubkey":"1111111111111111111111111111111111111111111111111111111111111111","created_at":1760000000,"kind":%d,"tags":[],"content":%q,"sig":""}`, id, kind, content)
	env := fmt.Sprintf(`{"instance":"test-1","event":%s,"ts_us":1}`, ev)
	sid, err := client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: testStream,
		Values: map[string]any{"env": env},
	}).Result()
	if err != nil {
		t.Fatal(err)
	}
	return sid
}

type handled struct {
	mu   sync.Mutex
	ids  []string
	raws []string
}

func (h *handled) add(id, raw string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ids = append(h.ids, id)
	h.raws = append(h.raws, raw)
}

func (h *handled) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.ids...)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not reached in time")
}

func newTestConsumer(client redis.UniversalClient, h *handled, onTrunc func()) (*Consumer, *Metrics) {
	m := &Metrics{}
	c := NewConsumer(ConsumerConfig{
		Client:      client,
		Stream:      testStream,
		OnTruncated: onTrunc,
		ReadBlock:   30 * time.Millisecond,
	}, func(evt *nostr.Event, raw []byte) {
		h.add(evt.ID, string(raw))
	}, m)
	return c, m
}

// ① Order and count; raw bytes pass through verbatim.
func TestConsumerDeliversInOrder(t *testing.T) {
	_, client := newStreamEnv(t)
	h := &handled{}
	c, _ := newTestConsumer(client, h, nil)

	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	xaddEvent(t, client, "e1", 1, "one")
	xaddEvent(t, client, "e2", 1, "two")
	xaddEvent(t, client, "e3", 1, "three")

	waitFor(t, func() bool { return len(h.snapshot()) == 3 })
	ids := h.snapshot()
	if ids[0] != "e1" || ids[1] != "e2" || ids[2] != "e3" {
		t.Errorf("order = %v", ids)
	}
	h.mu.Lock()
	if !json.Valid([]byte(h.raws[0])) || h.raws[0] == "" {
		t.Errorf("raw not passed through: %q", h.raws[0])
	}
	h.mu.Unlock()
}

// Tail-resolved start: entries older than Start are never replayed.
func TestConsumerStartsAtTail(t *testing.T) {
	_, client := newStreamEnv(t)
	xaddEvent(t, client, "old", 1, "pre-existing")

	h := &handled{}
	c, _ := newTestConsumer(client, h, nil)
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	xaddEvent(t, client, "new", 1, "fresh")
	waitFor(t, func() bool { return len(h.snapshot()) == 1 })
	if h.snapshot()[0] != "new" {
		t.Errorf("replayed pre-existing entry: %v", h.snapshot())
	}
}

// ② Stop and restart resumes from the in-memory position: no loss, no dup.
func TestConsumerResumeNoLossNoDup(t *testing.T) {
	_, client := newStreamEnv(t)
	h := &handled{}
	c, m := newTestConsumer(client, h, nil)

	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan struct{})
	go func() { c.Run(ctx1); close(done1) }()
	xaddEvent(t, client, "e1", 1, "one")
	waitFor(t, func() bool { return len(h.snapshot()) == 1 })
	cancel1()
	<-done1

	// Published while the reader was away.
	xaddEvent(t, client, "e2", 1, "two")
	xaddEvent(t, client, "e3", 1, "three")

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	go c.Run(ctx2)
	waitFor(t, func() bool { return len(h.snapshot()) == 3 })
	if ids := h.snapshot(); ids[1] != "e2" || ids[2] != "e3" {
		t.Errorf("resume ids = %v", ids)
	}
	if m.Resumes.Load() == 0 {
		t.Error("restart must count as a resume")
	}
}

// ③ Truncation: window trimmed past the cursor → backlog in the remaining
// window is replayed, OnTruncated fires, counter increments.
func TestConsumerTruncation(t *testing.T) {
	_, client := newStreamEnv(t)
	h := &handled{}
	truncated := make(chan struct{}, 1)
	c, m := newTestConsumer(client, h, func() {
		select {
		case truncated <- struct{}{}:
		default:
		}
	})

	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan struct{})
	go func() { c.Run(ctx1); close(done1) }()
	xaddEvent(t, client, "e1", 1, "one")
	waitFor(t, func() bool { return len(h.snapshot()) == 1 })
	cancel1()
	<-done1

	// While away: two more entries, then trim so the cursor's successor is gone.
	xaddEvent(t, client, "e2", 1, "two")
	xaddEvent(t, client, "e3", 1, "three")
	if err := client.XTrimMaxLen(context.Background(), testStream, 1).Err(); err != nil {
		t.Fatal(err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	go c.Run(ctx2)

	select {
	case <-truncated:
	case <-time.After(3 * time.Second):
		t.Fatal("OnTruncated not called")
	}
	// The remaining window (e3) is replayed as backlog.
	waitFor(t, func() bool { return len(h.snapshot()) == 2 })
	if ids := h.snapshot(); ids[1] != "e3" {
		t.Errorf("backlog replay = %v", ids)
	}
	if m.ResumeTruncated.Load() == 0 {
		t.Error("truncation must be counted")
	}
}

// ④ Bad entries are counted and skipped; the loop keeps going.
func TestConsumerSkipsBadEntries(t *testing.T) {
	_, client := newStreamEnv(t)
	h := &handled{}
	c, m := newTestConsumer(client, h, nil)

	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	// Entry without env field, then garbage env, then a good one.
	if err := client.XAdd(context.Background(), &redis.XAddArgs{Stream: testStream, Values: map[string]any{"other": "x"}}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.XAdd(context.Background(), &redis.XAddArgs{Stream: testStream, Values: map[string]any{"env": "{not-json"}}).Err(); err != nil {
		t.Fatal(err)
	}
	xaddEvent(t, client, "good", 1, "ok")

	waitFor(t, func() bool { return len(h.snapshot()) == 1 })
	if h.snapshot()[0] != "good" {
		t.Errorf("delivered = %v", h.snapshot())
	}
	if m.UnmarshalFail.Load() != 2 {
		t.Errorf("unmarshal failures = %d, want 2", m.UnmarshalFail.Load())
	}
}

// ⑤ Boundaries: empty-stream Start, Start failure, delayed Run.
func TestConsumerBoundaries(t *testing.T) {
	mr, client := newStreamEnv(t)
	h := &handled{}
	c, _ := newTestConsumer(client, h, nil)

	// Empty stream: Start succeeds with position "0".
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("empty-stream Start: %v", err)
	}
	if c.Pos() != "0" {
		t.Errorf("empty-stream pos = %q, want 0", c.Pos())
	}

	// Entries published between Start and Run are delivered (no gap).
	xaddEvent(t, client, "between", 1, "gap")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	waitFor(t, func() bool { return len(h.snapshot()) == 1 })

	// Start failure: unreachable Redis returns an error (readiness barrier).
	mr.Close()
	bad := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond})
	defer bad.Close()
	c2, _ := newTestConsumer(bad, h, nil)
	if err := c2.Start(context.Background()); err == nil {
		t.Error("Start against unreachable Redis must fail")
	}
}
