package subindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/nbd-wtf/go-nostr"
	"github.com/redis/go-redis/v9"
)

// badEntryLog bounds the lines for unreadable stream entries: a producer format change would otherwise write one WARN
// per entry (they are counted in UnmarshalFail, "badenv" in the metrics line).
var badEntryLog = logging.NewLimiter(30 * time.Second)

// readFailLog bounds the read-failure lines during a Redis outage (the loop retries every few seconds).
var readFailLog = logging.NewLimiter(30 * time.Second)

// Consumer reads the relay's broadcast stream (E7: XADD'd envelopes, one
// `env` field per entry) and hands every event to the matcher. Semantics
// mirror the relay-side E7 reader: tail-resolved concrete start id (never a
// literal "$"), in-memory cursor, exponential backoff on errors, bad entries
// counted and skipped, no instance filtering. Truncation (the MAXLEN window
// trimmed past the cursor) replays the remaining window as backlog, fires
// OnTruncated (the assembly layer notifies active connections) and counts
// resume_truncated.

const (
	consumerBackoffMin   = 200 * time.Millisecond
	consumerBackoffMax   = 5 * time.Second
	consumerReadCount    = 256
	consumerDefaultBlock = 5 * time.Second
)

// Metrics carries the consumer's counters (wired into the gateway's metrics
// log line by the assembly layer).
type Metrics struct {
	Received        atomic.Int64
	UnmarshalFail   atomic.Int64
	Resumes         atomic.Int64
	ResumeRecovered atomic.Int64
	ResumeTruncated atomic.Int64
}

// ConsumerConfig wires the consumer's dependencies.
type ConsumerConfig struct {
	Client redis.UniversalClient
	Stream string
	// OnTruncated fires when the stream window was trimmed past the cursor:
	// events outside the window are unrecoverable from the stream.
	OnTruncated func()
	// ReadBlock bounds each XREAD block (default 5s; tests shorten it).
	ReadBlock time.Duration
}

// envelope is the E7 wire format of one stream entry's `env` field.
type envelope struct {
	Instance string          `json:"instance"`
	Event    json.RawMessage `json:"event"`
	TsUs     int64           `json:"ts_us"`
}

// Consumer is NOT safe for concurrent Run calls; one goroutine owns the loop.
type Consumer struct {
	cfg        ConsumerConfig
	handle     func(evt *nostr.Event, raw []byte)
	m          *Metrics
	lastID     atomic.Value // string
	started    bool
	runEntered bool
}

// NewConsumer builds a consumer. handle receives the parsed event plus the
// envelope's raw event bytes (frames are built from raw to avoid
// cross-version re-marshalling). A nil m gets an internal Metrics.
func NewConsumer(cfg ConsumerConfig, handle func(evt *nostr.Event, raw []byte), m *Metrics) *Consumer {
	if m == nil {
		m = &Metrics{}
	}
	if cfg.ReadBlock <= 0 {
		cfg.ReadBlock = consumerDefaultBlock
	}
	c := &Consumer{cfg: cfg, handle: handle, m: m}
	c.lastID.Store("")
	return c
}

// Start resolves the tail of the stream to a concrete entry id ("0" for an
// empty stream) and returns an error if Redis does not answer — this is the
// readiness barrier: a failed Start means the instance must not accept
// client connections.
func (c *Consumer) Start(ctx context.Context) error {
	tail, err := c.cfg.Client.XRevRangeN(ctx, c.cfg.Stream, "+", "-", 1).Result()
	if err != nil {
		return fmt.Errorf("subindex consumer: resolve stream tail: %w", err)
	}
	if len(tail) == 0 {
		c.lastID.Store("0")
	} else {
		c.lastID.Store(tail[0].ID)
	}
	c.started = true
	return nil
}

// Pos returns the last delivered stream id (the consumed watermark — a debug
// and shadow-reconciliation aid, NOT a backlog boundary).
func (c *Consumer) Pos() string {
	v, _ := c.lastID.Load().(string)
	return v
}

// Run is the blocking read loop; it returns when ctx ends and never disables
// itself on Redis errors. Call Start first.
func (c *Consumer) Run(ctx context.Context) {
	if !c.started {
		slog.Error("subindex consumer: Run called before successful Start")
		return
	}
	// A re-entered Run (restart after a stop) is a resume: check whether the
	// cursor survived the time away.
	if c.runEntered {
		c.prepareResume(ctx)
	}
	c.runEntered = true

	backoff := consumerBackoffMin
	resuming := false
	for ctx.Err() == nil {
		res, err := c.cfg.Client.XRead(ctx, &redis.XReadArgs{
			Streams: []string{c.cfg.Stream, c.Pos()},
			Count:   consumerReadCount,
			Block:   c.cfg.ReadBlock,
		}).Result()
		switch {
		case err == nil:
			recovered := 0
			for _, s := range res {
				for _, msg := range s.Messages {
					if ctx.Err() != nil {
						return
					}
					c.ingest(msg)
					c.lastID.Store(msg.ID)
					recovered++
				}
			}
			if resuming {
				c.m.ResumeRecovered.Add(int64(recovered))
				resuming = false
			}
			backoff = consumerBackoffMin
		case errors.Is(err, redis.Nil):
			// Empty block window. Deliberately does NOT clear `resuming`:
			// ResumeRecovered counts the first non-empty batch after an outage.
			backoff = consumerBackoffMin
		case ctx.Err() != nil:
			return
		default:
			readFailLog.Warn(nil, "subindex consumer: read failed; will resume", "error", logmask.Error(err), "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, consumerBackoffMax)
			c.prepareResume(ctx)
			resuming = true
		}
	}
}

func (c *Consumer) ingest(msg redis.XMessage) {
	c.m.Received.Add(1)
	v, ok := msg.Values["env"].(string)
	if !ok {
		c.m.UnmarshalFail.Add(1)
		badEntryLog.Warn(nil, "subindex consumer: stream entry missing env field", "id", msg.ID)
		return
	}
	var env envelope
	if err := json.Unmarshal([]byte(v), &env); err != nil || len(env.Event) == 0 {
		c.m.UnmarshalFail.Add(1)
		badEntryLog.Warn(nil, "subindex consumer: bad envelope", "id", msg.ID, "error", err)
		return
	}
	var evt nostr.Event
	if err := json.Unmarshal(env.Event, &evt); err != nil {
		c.m.UnmarshalFail.Add(1)
		badEntryLog.Warn(nil, "subindex consumer: bad event in envelope", "id", msg.ID, "error", err)
		return
	}
	c.handle(&evt, env.Event)
}

// prepareResume checks whether the cursor survived the outage: if the oldest
// entry is now newer than the cursor, the window was trimmed past us — the
// gap is unrecoverable from the stream (OnTruncated lets the assembly layer
// tell clients), and the read restarts from the window start so the
// remaining backlog is still delivered.
func (c *Consumer) prepareResume(ctx context.Context) {
	c.m.Resumes.Add(1)
	oldest, err := c.cfg.Client.XRangeN(ctx, c.cfg.Stream, "-", "+", 1).Result()
	if err != nil || len(oldest) == 0 {
		return // can't tell (or empty stream); XREAD from the cursor is safe
	}
	if streamIDLess(c.Pos(), oldest[0].ID) && c.Pos() != "0" {
		c.m.ResumeTruncated.Add(1)
		slog.Warn("subindex consumer: window trimmed past cursor", "cursor", c.Pos(), "oldest", oldest[0].ID)
		c.lastID.Store("0")
		if c.cfg.OnTruncated != nil {
			c.cfg.OnTruncated()
		}
	}
}

// streamIDLess compares two stream entry ids ("ms-seq") numerically.
func streamIDLess(a, b string) bool {
	ams, aseq := splitStreamID(a)
	bms, bseq := splitStreamID(b)
	if ams != bms {
		return ams < bms
	}
	return aseq < bseq
}

func splitStreamID(id string) (ms, seq uint64) {
	dash := strings.IndexByte(id, '-')
	if dash < 0 {
		ms, _ = strconv.ParseUint(id, 10, 64)
		return ms, 0
	}
	ms, _ = strconv.ParseUint(id[:dash], 10, 64)
	seq, _ = strconv.ParseUint(id[dash+1:], 10, 64)
	return ms, seq
}
