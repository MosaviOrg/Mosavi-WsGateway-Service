package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/delivery"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
	"github.com/redis/go-redis/v9"
)

const (
	uaNew      = "Version/1.8.5 Build/990 OS/ios"
	uaOld      = "Version/0.0.1 Build/1 OS/android"
	probeFrame = `{"probe":1}`
)

// TestPushForward: the shard owner (A) forwards entries to the
// instance holding the target's connections (B, which claims nothing, like an
// instance with GW_PUSH_CLAIM=0); each device gets its frames in order, with device_id /
// exclude_device_id applied and the same frame for a current and an old
// client version; an entry for a user connected nowhere is acked as offline.
func TestPushForward(t *testing.T) {
	addr := startRedis(t)
	a := newPushGateway(t, addr, true)
	b := newPushGateway(t, addr, false)
	p, q := strings.Repeat("a", 64), strings.Repeat("c", 64)
	devA := dialPushClient(t, b.url, p, "dev-a", uaNew)
	devB := dialPushClient(t, b.url, p, "dev-b", uaOld)
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	waitFor(t, 5*time.Second, func() bool {
		return a.m.PushShards.Load() == pushstream.Shards && rdb.Exists(ctx, pushstream.RouteKey(p)).Val() == 1
	}, func() string { return fmt.Sprintf("owner shards=%d", a.m.PushShards.Load()) })
	probeUntilLive(t, rdb, devA, p, "dev-a", 5*time.Second)
	// SB must tell proxied connections from direct ones: only the SB dial is marked.
	if via, _ := b.sbu.via.Load().(string); via != "ws-gateway" {
		t.Fatalf("SB upstream X-Mosavi-Via = %q, want ws-gateway", via)
	}
	if via, _ := b.relay.via.Load().(string); via != "" {
		t.Fatalf("relay upstream got X-Mosavi-Via = %q", via)
	}

	const sbDevA = "dev-a_2026-10-15T09:00:00.123456789+09:00" // what producers learn from SB
	only, except := pushMsg(p, 4), pushMsg(p, 5)
	only.DeviceID, except.ExcludeDeviceID = sbDevA, sbDevA
	if err := pushstream.Publish(ctx, rdb, pushMsg(p, 1), pushMsg(p, 2), pushMsg(p, 3), only, except, pushMsg(p, 6), pushMsg(q, 0)); err != nil {
		t.Fatal(err)
	}
	// One shard per pubkey and one forward channel per holder keep each device's order. The old client version of
	// dev-b changes nothing: both devices get the very same frames apart from the device-targeted ones.
	for _, f := range []string{`{"n":1}`, `{"n":2}`, `{"n":3}`, `{"n":4}`, `{"n":6}`} {
		devA.expect(t, f)
	}
	for _, f := range []string{`{"n":1}`, `{"n":2}`, `{"n":3}`, `{"n":5}`, `{"n":6}`} {
		devB.expect(t, f)
	}
	waitFor(t, 3*time.Second, func() bool { return a.m.PushOffline.Load() >= 1 && pendingTotal(ctx, rdb) == 0 },
		func() string {
			return fmt.Sprintf("offline=%d pending=%d", a.m.PushOffline.Load(), pendingTotal(ctx, rdb))
		})
	if a.m.PushFwdOut.Load() == 0 || b.m.PushFwdIn.Load() == 0 {
		t.Fatalf("fwd_out=%d fwd_in=%d, want the entries forwarded", a.m.PushFwdOut.Load(), b.m.PushFwdIn.Load())
	}
}

// TestPushTakeover: stopping one owner mid-stream hands its shards to the
// other owner gracefully — every push arrives exactly once and in order, and
// nothing is left pending.
func TestPushTakeover(t *testing.T) {
	addr := startRedis(t)
	a := newPushGateway(t, addr, true)
	waitFor(t, 5*time.Second, func() bool { return a.m.PushShards.Load() == pushstream.Shards },
		func() string { return "first owner did not claim every shard" })
	// Started second, c receives the upper half: p's shard (5) stays on a until a stops.
	c := newPushGateway(t, addr, true)
	b := newPushGateway(t, addr, false)
	p := strings.Repeat("a", 64)
	dev := dialPushClient(t, b.url, p, "dev-a", uaNew)
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	waitFor(t, 5*time.Second, func() bool {
		return a.m.PushShards.Load() == pushstream.Shards/2 && c.m.PushShards.Load() == pushstream.Shards/2
	}, func() string { return fmt.Sprintf("shards a=%d c=%d", a.m.PushShards.Load(), c.m.PushShards.Load()) })
	probeUntilLive(t, rdb, dev, p, "dev-a", 5*time.Second)

	const n = 60
	published := make(chan error, 1)
	go func() {
		for i := 1; i <= n; i++ {
			if err := pushstream.Publish(ctx, rdb, pushMsg(p, i)); err != nil {
				published <- err
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		published <- nil
	}()
	time.Sleep(60 * time.Millisecond)
	if err := a.h.push.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= n; i++ {
		dev.expect(t, fmt.Sprintf(`{"n":%d}`, i))
	}
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-dev.frames:
		if f != probeFrame {
			t.Fatalf("extra frame after the hand-over: %s", f)
		}
	case <-time.After(500 * time.Millisecond):
	}
	waitFor(t, 3*time.Second, func() bool { return c.m.PushShards.Load() == pushstream.Shards && pendingTotal(ctx, rdb) == 0 },
		func() string {
			return fmt.Sprintf("c shards=%d pending=%d", c.m.PushShards.Load(), pendingTotal(ctx, rdb))
		})
}

// TestPushSelfHeal: after the Redis data is wiped (FLUSHDB / failover to an
// empty node) streams, group, leases and registry come back by themselves.
func TestPushSelfHeal(t *testing.T) {
	addr := startRedis(t)
	a := newPushGateway(t, addr, true)
	b := newPushGateway(t, addr, false)
	p := strings.Repeat("a", 64)
	dev := dialPushClient(t, b.url, p, "dev-a", uaNew)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	waitFor(t, 5*time.Second, func() bool { return a.m.PushShards.Load() == pushstream.Shards },
		func() string { return "owner did not claim every shard" })
	probeUntilLive(t, rdb, dev, p, "dev-a", 5*time.Second)

	rdb.FlushDB(context.Background())
	probeUntilLive(t, rdb, dev, p, "dev-a", 10*time.Second)
}

// TestCloseLogin: a close request on CloseChannel closes only the
// sessions of that login (device + handshake Token-Id) on whichever instance
// holds them, after the frames queued before it (the logout notice).
func TestCloseLogin(t *testing.T) {
	addr := startRedis(t)
	a := newPushGateway(t, addr, true)
	b := newPushGateway(t, addr, false)
	p := strings.Repeat("a", 64)
	target := dialLoginClient(t, b.url, p, "dev-a", "tok-1")
	relogin := dialLoginClient(t, b.url, p, "dev-a", "tok-2") // same device, another login
	other := dialLoginClient(t, b.url, p, "dev-b", "tok-1")
	noToken := dialPushClient(t, b.url, p, "dev-a", uaNew)
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	waitFor(t, 5*time.Second, func() bool { return a.m.PushShards.Load() == pushstream.Shards },
		func() string { return "owner did not claim every shard" })
	probeUntilLive(t, rdb, target, p, "dev-a", 5*time.Second)

	notice := pushstream.Message{TargetPubkey: p, DeviceID: "dev-a", Payload: []byte(`{"category":"auth","data":{"type":"logout"}}`)}
	if err := pushstream.Publish(ctx, rdb, notice); err != nil {
		t.Fatal(err)
	}
	req, _ := json.Marshal(delivery.CloseRequest{Pubkey: p, DeviceID: "DEV-A", TokenID: "tok-1"})
	if err := rdb.Publish(ctx, delivery.CloseChannel, req).Err(); err != nil {
		t.Fatal(err)
	}
	target.expect(t, string(notice.Payload))
	select {
	case <-target.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("the login's session was not closed")
	}
	time.Sleep(200 * time.Millisecond)
	for name, c := range map[string]*pushClient{"relogin": relogin, "other device": other, "no token": noToken} {
		select {
		case <-c.closed:
			t.Fatalf("%s session was closed", name)
		default:
		}
	}
	if n := b.m.LoginClosed.Load(); n != 1 {
		t.Fatalf("login_closed = %d, want 1", n)
	}
}

func pushMsg(pubkey string, n int) pushstream.Message {
	return pushstream.Message{TargetPubkey: pubkey, Payload: []byte(fmt.Sprintf(`{"n":%d}`, n))}
}

// pushGW is one gateway instance on the shared test Redis.
type pushGW struct {
	h          *Handler
	m          *metrics.Metrics
	url        string
	relay, sbu *mockUpstream
}

// newPushGateway starts a gateway with the push pipeline on (1s leases:
// rebalancing in well under a second).
func newPushGateway(t *testing.T, redisAddr string, claim bool) *pushGW {
	t.Helper()
	relay, sb := newMockUpstream(), newMockUpstream()
	m := metrics.New()
	h := NewHandler(config.Env{
		RelayURL: relay.wsURL, SBURL: sb.wsURL,
		UpstreamPingInterval: 15 * time.Second, UpstreamDeadline: 40 * time.Second,
		UpstreamReconnectBackoff: 20 * time.Millisecond,
		SBEager:                  true, // as in production: SB is dialed on connect
		PushRedisURL:             "redis://" + redisAddr + "/0",
		PushClaim:                claim,
		PushLeaseTTL:             time.Second,
		PushCloseGrace:           100 * time.Millisecond,
	}, m)
	h.push.Start()
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		_ = h.push.Stop(context.Background())
		srv.Close()
		relay.close()
		sb.close()
	})
	return &pushGW{h: h, m: m, url: "ws" + srv.URL[len("http"):], relay: relay, sbu: sb}
}

// probeUntilLive publishes probes to one device until one arrives: the
// owner, the registry and the holder's subscription are all in place.
func probeUntilLive(t *testing.T, rdb *redis.Client, c *pushClient, pubkey, device string, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, func() bool {
		_ = pushstream.Publish(context.Background(), rdb, pushstream.Message{TargetPubkey: pubkey, DeviceID: device, Payload: []byte(probeFrame)})
		select {
		case f := <-c.frames:
			return f == probeFrame
		case <-time.After(100 * time.Millisecond):
			return false
		}
	}, func() string { return "push pipeline never delivered a probe" })
}

// pendingTotal sums the consumer group's pending entries over every shard.
func pendingTotal(ctx context.Context, rdb *redis.Client) int64 {
	var n int64
	for k := 0; k < pushstream.Shards; k++ {
		if s, err := rdb.XPending(ctx, shardlease.StreamName(pushstream.Prefix, k), pushstream.Group).Result(); err == nil {
			n += s.Count
		}
	}
	return n
}

type pushClient struct {
	silentClient
	frames chan string
	closed chan struct{}
}

func (c *pushClient) OnClose(*gws.Conn, error) { close(c.closed) }

func (c *pushClient) OnMessage(_ *gws.Conn, m *gws.Message) {
	c.frames <- string(m.Bytes())
	m.Close()
}

// expect waits for the next non-probe frame and checks it.
func (c *pushClient) expect(t *testing.T, want string) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case got := <-c.frames:
			if got == probeFrame {
				continue
			}
			if got != want {
				t.Fatalf("got frame %s, want %s", got, want)
			}
			return
		case <-deadline:
			t.Fatalf("timeout waiting for %s", want)
		}
	}
}

func dialPushClient(t *testing.T, url, pubkey, device, ua string) *pushClient {
	t.Helper()
	return dialClientHeader(t, url, pubkey, device, ua, "")
}

// dialLoginClient dials as one login (handshake Token-Id).
func dialLoginClient(t *testing.T, url, pubkey, device, tokenID string) *pushClient {
	t.Helper()
	return dialClientHeader(t, url, pubkey, device, uaNew, tokenID)
}

func dialClientHeader(t *testing.T, url, pubkey, device, ua, tokenID string) *pushClient {
	t.Helper()
	pc := &pushClient{frames: make(chan string, 256), closed: make(chan struct{})}
	rh := http.Header{}
	rh.Set("Pubkey", pubkey)
	rh.Set("Device-Id", device)
	rh.Set("User-Agent", ua)
	if tokenID != "" {
		rh.Set("Token-Id", tokenID)
	}
	c, _, err := gws.NewClient(pc, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		t.Fatalf("dial client: %v", err)
	}
	go c.ReadLoop()
	t.Cleanup(func() { _ = c.WriteClose(1000, nil) })
	return pc
}

// startRedis runs a throwaway redis-server for one test (skipped when the
// binary is missing) and returns its address.
func startRedis(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server not found")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(path, "--port", addr[strings.LastIndex(addr, ":")+1:], "--save", "", "--appendonly", "no")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	c := redis.NewClient(&redis.Options{Addr: addr})
	defer c.Close()
	waitFor(t, 5*time.Second, func() bool { return c.Ping(context.Background()).Err() == nil },
		func() string { return "redis-server did not start" })
	return addr
}
