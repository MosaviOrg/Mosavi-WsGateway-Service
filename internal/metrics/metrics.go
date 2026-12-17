// Package metrics collects the runtime metrics of ws-gateway.
// Style aligned with Switchboard: atomic counters + periodic log (gauges are read directly, counters are Swap-reset every period).
package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sync/atomic"
	"time"

	"go.uber.org/fx"
)

// Metrics is the process-level metric set. Gauges (current values) are maintained with Add/Sub; counters (cumulative) are Swapped periodically.
type Metrics struct {
	// gauges: current active counts
	ClientConns atomic.Int64 // current number of client connections
	RelayConns  atomic.Int64 // current number of relay upstream connections
	SBConns     atomic.Int64 // current number of SB upstream connections

	// counters: accumulated within the period (Swap-reset when logged)
	ConnOpened atomic.Int64 // client connections opened
	ConnClosed atomic.Int64 // client connections closed

	FramesRelay atomic.Int64 // uplink frames routed to the relay
	FramesSB    atomic.Int64 // uplink frames routed to SB

	UpstreamReconnects atomic.Int64 // successful upstream reconnects
	// UpstreamGiveups is kept only for log-line/query compatibility: since
	// Reconnects retry forever and never give up, so it stays 0.
	UpstreamGiveups atomic.Int64
	// UpstreamDegraded is a gauge of upstream links currently down and being
	// retried (per upstream, not per client). Non-zero = degraded service.
	UpstreamDegraded atomic.Int64
	// AcceptRejected counts new client dials refused by the accept rate
	// limit (503 before upgrade).
	AcceptRejected atomic.Int64

	WriteDropCritical   atomic.Int64 // must-deliver frames dropped because the queue was full / triggering a close
	WriteDropNoticeable atomic.Int64 // EVENT frames dropped because the queue was full (NOTICE sent)
	WriteDropDroppable  atomic.Int64 // droppable frames dropped because the queue was full

	// Channel send-permission check
	SendPermAllowed  atomic.Int64 // channel EVENTs that passed the check
	SendPermDenied   atomic.Int64 // check rejected (OK=false returned)
	SendPermFallback atomic.Int64 // check could not be answered (origin failure / no sender); allowed only with GW_SEND_PERM_ON_ERROR=allow

	// Permission call latency: accumulated within the period, cache hits included (reflects what the uplink hot path actually experiences).
	// Breaker fast-fails are excluded from latency (near-zero samples dilute the average); counted separately in SendPermBreakerOpen.
	SendPermCalls       atomic.Int64 // validation calls (excludes breaker fast-fails)
	SendPermLatUS       atomic.Int64 // total check time (microseconds)
	SendPermMaxUS       atomic.Int64 // maximum single check time within the period (microseconds)
	SendPermBreakerOpen atomic.Int64 // fast-fails while the breaker is open (denied unless GW_SEND_PERM_ON_ERROR=allow)

	// Client uplink limits.
	ClientFramesThrottled atomic.Int64 // client frames that waited for the per-connection rate limit (GW_CLIENT_FRAME_RATE)
	SBFramesTooLarge      atomic.Int64 // frames for Switchboard above GW_SB_MAX_FRAME_BYTES (client closed with 1009)
	ReqCacheFull          atomic.Int64 // new REQs not cached for replay because the connection's cache was full

	// Client and upstream conditions logged at DEBUG (or rate-limited) and counted here.
	EncRejected        atomic.Int64 // handshakes refused by link encryption (missing / undecryptable X-Content-ek)
	UplinkDroppedRelay atomic.Int64 // client frames for the relay dropped because the relay link was down or the write failed
	UplinkDroppedSB    atomic.Int64 // client frames for Switchboard dropped because the SB link was down or the write failed
	UpstreamLost       atomic.Int64 // upstream connections closed without the gateway closing them
	PushStale          atomic.Int64 // business pushes dropped because they were older than five minutes

	// Channel subscription watch stream; only the transport lifecycle is counted, no member business metrics.
	WatchFailures        atomic.Int64 // calls that ended without staying healthy (incl. HTTP errors, disconnects, dropped right after setup)
	WatchRestarts        atomic.Int64 // rebuilds after a stream that stayed healthy ended
	WatchIdleTimeouts    atomic.Int64 // timeouts of the first or a later record
	WatchSendFailures    atomic.Int64 // failures sending verbatim to the Relay
	WatchCleanupFailures atomic.Int64 // cleanup frame send failures (the Relay upstream is closed afterwards)
	WatchStaleDropped    atomic.Int64 // late records of an invalidated generation dropped

	// Business push shard stream: shards claimed by this instance + the one forwarding hop.
	PushIn        atomic.Int64 // entries this instance handled as shard owner
	PushFwdOut    atomic.Int64 // forwarded to other instances holding the connection (received by a subscriber)
	PushFwdIn     atomic.Int64 // entries received from other owners' forwards
	PushDelivered atomic.Int64 // frames written into local session queues (one push to several devices counts several times)
	PushOffline   atomic.Int64 // no instance holds the target user, ACKed and dropped
	PushFail      atomic.Int64 // no holding instance took it, left in the PEL for retry
	PushDead      atomic.Int64 // retries exhausted, moved to dead letter
	PushErrors    atomic.Int64 // Redis errors of the registry / stream creation / lease
	PushShards    atomic.Int64 // gauge: number of shards currently claimed
	PushLagMaxMS  atomic.Int64 // maximum delay from entry write to delivery (within the period)
	LoginClosed   atomic.Int64 // local connections closed by login

	// extra is an optional provider of an extension segment at the end of the line (func() string). E8 uses it to feed
	// the subscription index/consumer/shadow reconciliation counters into the periodic log - a mode without output does not count as accepted.
	extra atomic.Value
}

// SetExtraSnapshot registers the end-of-line extension segment provider (an empty string = no such segment this period).
func (m *Metrics) SetExtraSnapshot(f func() string) {
	m.extra.Store(f)
}

// ObservePushLag records one business push delivery delay (entry written → enters the local write queue).
func (m *Metrics) ObservePushLag(d time.Duration) {
	ms := d.Milliseconds()
	for {
		cur := m.PushLagMaxMS.Load()
		if ms <= cur || m.PushLagMaxMS.CompareAndSwap(cur, ms) {
			return
		}
	}
}

// ObserveSendPermLatency records the duration of one permission check.
func (m *Metrics) ObserveSendPermLatency(d time.Duration) {
	us := d.Microseconds()
	m.SendPermCalls.Add(1)
	m.SendPermLatUS.Add(us)
	for {
		cur := m.SendPermMaxUS.Load()
		if us <= cur || m.SendPermMaxUS.CompareAndSwap(cur, us) {
			return
		}
	}
}

func New() *Metrics { return &Metrics{} }

// logEvery is the periodic log interval.
const logEvery = 30 * time.Second

// runLogger prints one metrics snapshot line periodically. Gauges are read directly, counters are Swap-reset (the value is the "increment over the past 30s").
func runLogger(lc fx.Lifecycle, m *Metrics) {
	ctx, cancel := context.WithCancel(context.Background())
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			go m.loop(ctx)
			return nil
		},
		OnStop: func(context.Context) error {
			cancel()
			return nil
		},
	})
}

func (m *Metrics) loop(ctx context.Context) {
	ticker := time.NewTicker(logEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.logSnapshot()
		}
	}
}

func (m *Metrics) logSnapshot() {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	calls := m.SendPermCalls.Swap(0)
	latUS := m.SendPermLatUS.Swap(0)
	maxUS := m.SendPermMaxUS.Swap(0)
	var avgUS int64
	if calls > 0 {
		avgUS = latUS / calls
	}
	// One INFO line; the message text keeps its earlier format because log queries depend on it.
	slog.Info(fmt.Sprintf("[metrics] client_conns=%d relay_conns=%d sb_conns=%d "+
		"| opened=%d closed=%d frames_relay=%d frames_sb=%d "+
		"| reconnects=%d giveups=%d degraded=%d accept_rejected=%d drops(crit/notice/drop)=%d/%d/%d "+
		"| sendperm(allow/deny/fallback)=%d/%d/%d breaker_open=%d calls=%d lat_us(avg/max)=%d/%d "+
		"| watch(fail/restart/idle/send_fail/cleanup_fail/stale)=%d/%d/%d/%d/%d/%d "+
		"| goroutines=%d heap_mb=%d "+
		"| push(in/fwd_out/fwd_in/delivered/offline/fail/dead/err)=%d/%d/%d/%d/%d/%d/%d/%d shards=%d lag_ms=%d login_closed=%d "+
		"| uplink(throttled/sb_too_large/reqcache_full)=%d/%d/%d "+ // new segments are only appended at the end of the line: existing log queries depend on the format before it
		"| enc_rejected=%d uplink_dropped(relay/sb)=%d/%d upstream_lost=%d push_stale=%d",
		m.ClientConns.Load(), m.RelayConns.Load(), m.SBConns.Load(),
		m.ConnOpened.Swap(0), m.ConnClosed.Swap(0), m.FramesRelay.Swap(0), m.FramesSB.Swap(0),
		m.UpstreamReconnects.Swap(0), m.UpstreamGiveups.Swap(0), m.UpstreamDegraded.Load(), m.AcceptRejected.Swap(0),
		m.WriteDropCritical.Swap(0), m.WriteDropNoticeable.Swap(0), m.WriteDropDroppable.Swap(0),
		m.SendPermAllowed.Swap(0), m.SendPermDenied.Swap(0), m.SendPermFallback.Swap(0),
		m.SendPermBreakerOpen.Swap(0), calls, avgUS, maxUS,
		m.WatchFailures.Swap(0), m.WatchRestarts.Swap(0), m.WatchIdleTimeouts.Swap(0),
		m.WatchSendFailures.Swap(0), m.WatchCleanupFailures.Swap(0), m.WatchStaleDropped.Swap(0),
		runtime.NumGoroutine(), mem.HeapAlloc/1024/1024,
		m.PushIn.Swap(0), m.PushFwdOut.Swap(0), m.PushFwdIn.Swap(0), m.PushDelivered.Swap(0),
		m.PushOffline.Swap(0), m.PushFail.Swap(0), m.PushDead.Swap(0), m.PushErrors.Swap(0),
		m.PushShards.Load(), m.PushLagMaxMS.Swap(0), m.LoginClosed.Swap(0),
		m.ClientFramesThrottled.Swap(0), m.SBFramesTooLarge.Swap(0), m.ReqCacheFull.Swap(0),
		m.EncRejected.Swap(0), m.UplinkDroppedRelay.Swap(0), m.UplinkDroppedSB.Swap(0), m.UpstreamLost.Swap(0), m.PushStale.Swap(0),
	))
	if f, ok := m.extra.Load().(func() string); ok && f != nil {
		if seg := f(); seg != "" {
			slog.Info("[metrics] " + seg)
		}
	}
}

// Module provides *Metrics and registers the periodic log.
func Module() fx.Option {
	return fx.Module("metrics",
		fx.Provide(New),
		fx.Invoke(runLogger),
	)
}
