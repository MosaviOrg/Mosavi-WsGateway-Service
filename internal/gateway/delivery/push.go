package delivery

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/redis/go-redis/v9"
)

const pushMaxAge = 5 * time.Minute // older pushes are dropped, not replayed

// Limits for lines that repeat once per entry or per retry while Redis is down or after a backlog builds up; the
// matching counters are in the metrics line (push_stale, push(...)/dead/err).
var (
	pushBadEntryLog  = logging.NewLimiter(30 * time.Second)
	pushStaleLog     = logging.NewLimiter(30 * time.Second)
	pushDeadLog      = logging.NewLimiter(30 * time.Second)
	pushRedisLog     = logging.NewLimiter(30 * time.Second)
	pushBadForwardLg = logging.NewLimiter(30 * time.Second)
)

// PushConfig configures the business-push pipeline.
type PushConfig struct {
	RedisURL   string        // redis[s]://…: the pushstream streams and the gateway registry
	InstanceID string        // default hostname-<random>: consumer name, registry field, forward channel
	Claim      bool          // claim shards; false = only receive forwards for local clients
	LeaseTTL   time.Duration // default 15s; every other timing derives from it
	CloseGrace time.Duration // default CloseGrace: delay before closing a login's sessions
}

// Push is the business-push pipeline of ③ (E6,
// loose coupling + one forward hop):
//   - shard owners (shardlease leases over one consumer group) read the
//     pushstream shards, deliver to local sessions and forward each entry to
//     the other instances holding the target (gateway registry, over the
//     holder's Pub/Sub channel);
//   - every instance receives forwards on its own channel and keeps the
//     registry (pushstream.RouteKey → instance ids) in step with ①.
//
// An entry is acked once a local session or any holder took it, or when no
// instance holds the user (offline). Only when every holder missed it does
// it stay pending for shardlease's retries (then dead letter), which can
// reorder that user's pushes; takeover replays and the double-owner window
// can duplicate them (D7: near at-least-once).
type Push struct {
	cfg  PushConfig
	rdb  *redis.Client
	core *conn.Core
	tap  func(*conn.Session, []byte) // assembly-layer side effects per delivered frame
	m    *metrics.Metrics
	mgr  *shardlease.Manager // nil unless Claim

	mu     sync.Mutex
	shards map[int]*shardRun // owned shard → its consumer

	reg      *pushstream.Registry // this instance's entries in the gateway registry
	ps       *redis.PubSub
	cancel   context.CancelFunc
	workers  sync.WaitGroup // lease manager + registry
	recv     sync.WaitGroup // forward receiver
	stopOnce sync.Once
}

type shardRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// NewPush builds the pipeline for the Redis at cfg.RedisURL (redis[s]://...).
func NewPush(cfg PushConfig, core *conn.Core, tap func(*conn.Session, []byte), m *metrics.Metrics) (*Push, error) {
	opt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // url.Error quotes the whole URL, password included
		}
		return nil, err
	}
	// One blocking XREADGROUP per owned shard, plus registry, forward and lease traffic.
	opt.PoolSize = pushstream.Shards + 16
	if cfg.InstanceID == "" {
		host, _ := os.Hostname()
		var b [4]byte
		_, _ = rand.Read(b[:])
		cfg.InstanceID = host + "-" + hex.EncodeToString(b[:])
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 15 * time.Second
	}
	if cfg.CloseGrace <= 0 {
		cfg.CloseGrace = CloseGrace
	}
	p := &Push{cfg: cfg, rdb: redis.NewClient(opt), core: core, tap: tap, m: m, shards: map[int]*shardRun{}}
	p.reg = pushstream.NewRegistry(p.rdb, cfg.InstanceID, cfg.LeaseTTL,
		func(pk string) bool { return len(core.SessionsOf(pk)) > 0 },
		func(error) { m.PushErrors.Add(1) })
	if cfg.Claim {
		mgr, err := shardlease.NewManager(shardlease.Config{
			Client: p.rdb, Prefix: pushstream.Prefix, Group: pushstream.Group, Shards: pushstream.Shards,
			InstanceID: cfg.InstanceID, LeaseTTL: cfg.LeaseTTL, Handler: p,
			OnError: func(error) { m.PushErrors.Add(1) },
		})
		if err != nil {
			return nil, err
		}
		p.mgr = mgr
	}
	return p, nil
}

// Start runs the forward receiver, the registry worker and, when claiming,
// the lease manager in the background (never blocks on Redis).
func (p *Push) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.ps = p.rdb.Subscribe(context.Background()) // no channel yet: no round trip
	p.recv.Add(1)
	go func() {
		defer p.recv.Done()
		if err := p.ps.Subscribe(ctx, pushstream.ForwardChannel(p.cfg.InstanceID), CloseChannel); err != nil {
			// forwards and login closes are not received until go-redis subscribes again on reconnect
			slog.Error("push: subscribe failed (subscribes again on reconnect)", "err", logmask.Error(err))
		}
		p.receive(p.ps.Channel(redis.WithChannelSize(1000)))
	}()
	p.workers.Add(1)
	go func() { defer p.workers.Done(); p.reg.Run(ctx) }()
	if p.mgr != nil {
		p.workers.Add(2)
		go func() { defer p.workers.Done(); p.claim(ctx) }()
		go func() { defer p.workers.Done(); p.ensureStreams(ctx) }()
	}
	slog.Info("push: started", "instance", p.cfg.InstanceID, "claim", p.mgr != nil, "redis", logmask.Text(p.rdb.Options().Addr), "db", p.rdb.Options().DB)
}

// Stop releases the shards (peers claim them on their next tick), removes
// this instance from the registry, then stops receiving forwards. It runs
// after the server drained its clients, so they get pushes until the end.
func (p *Push) Stop(ctx context.Context) error {
	var err error
	p.stopOnce.Do(func() {
		p.cancel()
		done := make(chan struct{})
		go func() {
			p.workers.Wait()
			_ = p.ps.Close()
			p.recv.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
		}
		err = p.rdb.Close()
	})
	return err
}

// Touch marks pubkey for a registry update (① Indexed hook; never blocks).
func (p *Push) Touch(pubkey string) { p.reg.Touch(pubkey) }

// Claimed starts the consumer of shard k (shardlease.Handler).
func (p *Push) Claimed(k int) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &shardRun{cancel: cancel, done: make(chan struct{})}
	p.mu.Lock()
	p.shards[k] = r
	p.mu.Unlock()
	p.m.PushShards.Add(1)
	ttl := p.cfg.LeaseTTL
	go func() {
		defer close(r.done)
		_ = shardlease.ConsumeShard(ctx, k, shardlease.ConsumeConfig{
			Client: p.rdb, Prefix: pushstream.Prefix, Group: pushstream.Group, Consumer: p.cfg.InstanceID,
			Grace: ttl / 15, Block: ttl / 8, RetryEvery: ttl / 3, // 1s / ~2s / 5s at the default lease
			Handle: p.handle, OnDrop: p.dead,
		})
	}()
}

// Released stops shard k's consumer and waits for it (shardlease.Handler):
// the lease is handed over only after this returns.
func (p *Push) Released(k int) {
	p.mu.Lock()
	r := p.shards[k]
	delete(p.shards, k)
	p.mu.Unlock()
	if r == nil {
		return
	}
	r.cancel()
	<-r.done
	p.m.PushShards.Add(-1)
}

func (p *Push) claim(ctx context.Context) {
	// The group must exist before the first XREADGROUP (NOGROUP otherwise).
	var backoff time.Duration
	for {
		err := shardlease.EnsureStreams(ctx, p.rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards)
		if err == nil {
			break
		}
		p.m.PushErrors.Add(1)
		if !sleepBackoff(ctx, &backoff, err) {
			return
		}
	}
	p.mgr.Run(ctx) // returns after releasing every owned shard
	// A yield or lost lease still in flight may hold one more consumer.
	p.mu.Lock()
	runs := make([]*shardRun, 0, len(p.shards))
	for _, r := range p.shards {
		runs = append(runs, r)
	}
	p.mu.Unlock()
	for _, r := range runs {
		r.cancel()
		<-r.done
	}
}

// handle processes one shard entry on its owner. Its Redis calls ignore the
// shard ctx: Released cancels that first, and an entry abandoned midway
// stays pending, so the next owner would deliver it a second time.
func (p *Push) handle(ctx context.Context, e shardlease.Message) error {
	ctx = context.WithoutCancel(ctx)
	p.m.PushIn.Add(1)
	m, err := pushstream.Decode(e.Values)
	if err != nil {
		pushBadEntryLog.Warn(nil, "push: bad entry dropped", "id", e.ID, "err", err)
		return nil
	}
	if age := entryAge(e.ID); age > pushMaxAge {
		// after an outage the backlog is dropped entry by entry: counted, one WARN per 30 s
		p.m.PushStale.Add(1)
		slog.Debug("push: stale entry dropped", "id", e.ID, "age", age.Round(time.Second).String(), "category", m.Category, "msg_id", m.MsgID)
		pushStaleLog.Warn(nil, "push: stale entries dropped", "id", e.ID, "age", age.Round(time.Second).String(), "category", m.Category)
		return nil
	}
	local := p.deliver(m, e.ID)
	holders, err := p.rdb.HKeys(ctx, pushstream.RouteKey(m.TargetPubkey)).Result()
	if err != nil {
		if local > 0 {
			return nil // delivered here; a retry would deliver it again
		}
		return err
	}
	body, err := pushstream.EncodeForward(e.ID, e.Values)
	if err != nil {
		return nil // unreachable: stream values are strings
	}
	took, tried := local > 0, 0
	for _, h := range holders {
		if h == p.cfg.InstanceID {
			continue
		}
		tried++
		if n, err := p.rdb.Publish(ctx, pushstream.ForwardChannel(h), body).Result(); err == nil && n > 0 {
			took = true
			p.m.PushFwdOut.Add(1)
		}
	}
	switch {
	case took:
		return nil
	case tried == 0:
		p.m.PushOffline.Add(1)
		return nil
	}
	p.m.PushFail.Add(1)
	return fmt.Errorf("none of %d holder(s) of %s took it", tried, logmask.Pubkey(m.TargetPubkey))
}

func (p *Push) dead(e shardlease.Message) {
	p.m.PushDead.Add(1)
	cat, _ := e.Values["category"].(string)
	id, _ := e.Values["msg_id"].(string)
	// a push lost for good: ERROR (counted in push(.../dead/...), at most one line per 30 s)
	pushDeadLog.Error(nil, "push: entry moved to dead letter, not delivered", "id", e.ID, "shard", e.Shard, "category", cat, "msg_id", id)
}

func (p *Push) receive(ch <-chan *redis.Message) {
	for msg := range ch {
		if msg.Channel == CloseChannel {
			p.closeLogin(msg.Payload)
			continue
		}
		m, id, err := pushstream.DecodeForward([]byte(msg.Payload))
		if err != nil {
			pushBadForwardLg.Warn(nil, "push: bad forward dropped", "id", id, "err", err)
			continue
		}
		p.m.PushFwdIn.Add(1)
		p.deliver(m, id)
	}
}

func (p *Push) deliver(m pushstream.Message, id string) int {
	n := ToPubkey(p.core, m, p.tap)
	if n > 0 {
		p.m.PushDelivered.Add(int64(n))
		p.m.ObservePushLag(entryAge(id))
	}
	return n
}

// ensureStreams re-provisions the streams every 2×LeaseTTL (idempotent):
// after a FLUSHDB or a failover to an empty node producers would otherwise
// get "not provisioned" until a gateway restarts.
func (p *Push) ensureStreams(ctx context.Context) {
	tick := time.NewTicker(2 * p.cfg.LeaseTTL)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := shardlease.EnsureStreams(ctx, p.rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil && ctx.Err() == nil {
				p.m.PushErrors.Add(1)
				pushRedisLog.Warn(nil, "push: ensure streams failed", "err", logmask.Error(err))
			}
		}
	}
}

// entryAge is the time since the entry was appended (its id is <ms>-<seq>).
func entryAge(id string) time.Duration {
	ms, _, _ := strings.Cut(id, "-")
	n, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return 0
	}
	return time.Since(time.UnixMilli(n))
}

func sleepBackoff(ctx context.Context, d *time.Duration, err error) bool {
	*d = min(max(2*(*d), 200*time.Millisecond), 5*time.Second)
	pushRedisLog.Warn(nil, "push: redis error, retrying", "retry_in", d.String(), "err", logmask.Error(err))
	select {
	case <-ctx.Done():
		return false
	case <-time.After(*d):
		return true
	}
}
