package ingress

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/relayrpc"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/delivery"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/subindex"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/lxzan/gws"
	"github.com/nbd-wtf/go-nostr"
)

// Local-mode nostr uplink: client nostr frames are handled in
// the gateway — REQ admission via the relay's internal HTTP API, subscription
// registration in the subindex, history via /query, EVENT/EVENTS/COUNT over
// HTTP — instead of a per-session relay websocket.
//
// Replies reproduce the recorded wire baseline byte-for-byte (json-Encoder
// escaping + trailing newline). Whitelisted deviations: AUTH frames are
// swallowed (edge auth happens at the gateway handshake), duplicates carry a
// reason, and lane-overflow replies are new.
//
// Concurrency model (frozen in the design):
// the read path only parses and enqueues. Two serial lanes per connection:
// the subscription lane (REQ/CLOSE in arrival order — admission, Set and
// Remove all happen there, so "CLOSE overtaken by a slow admission" cannot
// resurrect a subscription) and the publish lane (EVENT/EVENTS/COUNT,
// preserving per-connection OK order, parallel to the subscription lane).
// History queries run on their own goroutines gated by an instance-wide
// semaphore plus a pending cap; every wait is cancellable.
//
// Overflow: a full subscription lane closes the connection with full cleanup
// (revocations must never be dropped); a full publish lane answers typed
// overload replies.

const (
	defaultHistorySlots   = 32 // matches the relay's dbSem default
	defaultHistoryPending = 128
	defaultLaneCap        = 64
	defaultHistoryLimit   = 10000 // ws-path storage clamp; /query's own default is 5000
)

// LocalNostrConfig wires the instance-wide local-uplink dependencies.
type LocalNostrConfig struct {
	Index          *subindex.Index
	Caller         *relayrpc.Caller
	HistorySlots   int
	HistoryPending int
	LaneCap        int
	// AggRetryBase is the backoff base for aggregate-admission retries
	// (unreachable relay); doubles up to aggRetryMax. Default 1s.
	AggRetryBase time.Duration
	// HonorRewrittenFilters (GW_HONOR_REWRITTEN_FILTERS, default on in
	// config): when the relay's req-accept verdict says rewritten=true (the
	// relay rewrites filters in enforce mode), index and query the filters
	// it returned instead of the ones the client sent. Off: both fields are
	// ignored and the client's original filters are indexed, so live events
	// the relay meant to hide are delivered.
	HonorRewrittenFilters bool
}

// LocalNostr is the instance-wide part of the local uplink, shared by all
// connections (semaphore, pending budget, index, relay client).
type LocalNostr struct {
	ix      *subindex.Index
	caller  *relayrpc.Caller
	sem     chan struct{}
	pending atomic.Int64
	cfg     LocalNostrConfig
	m       *metrics.Metrics
}

// NewLocalNostr builds the shared local-uplink state.
func NewLocalNostr(cfg LocalNostrConfig, m *metrics.Metrics) *LocalNostr {
	if cfg.HistorySlots <= 0 {
		cfg.HistorySlots = defaultHistorySlots
	}
	if cfg.HistoryPending <= 0 {
		cfg.HistoryPending = defaultHistoryPending
	}
	if cfg.LaneCap <= 0 {
		cfg.LaneCap = defaultLaneCap
	}
	if cfg.AggRetryBase <= 0 {
		cfg.AggRetryBase = time.Second
	}
	return &LocalNostr{
		ix:     cfg.Index,
		caller: cfg.Caller,
		sem:    make(chan struct{}, cfg.HistorySlots),
		cfg:    cfg,
		m:      m,
	}
}

// Index exposes the shared subscription index (consumer wiring, shadow).
func (ln *LocalNostr) Index() *subindex.Index { return ln.ix }

// localConn is the per-connection half: the two serial lanes and the
// subscription-lane-owned generation bookkeeping.
type localConn struct {
	ln     *LocalNostr
	c      *Client
	connID uint64

	subLane chan func()
	pubLane chan func()
	done    chan struct{}
	closing sync.Once

	// gens maps subID → current registration (generation + the history
	// task's cancel). Owned by the subscription lane worker (all
	// reads/writes happen on that single goroutine).
	gens map[string]subReg

	// aggs holds the aggregate-subscription lifecycles of this connection
	// (one per subID; legacy refresh and channel-service watch both drive
	// them). Guarded by aggMu — lifecycle state and producer identity share
	// this one mutex (no check-then-mint windows).
	aggMu sync.Mutex
	aggs  map[string]*aggLife

	// connCtx is cancelled by CloseLocal: running history HTTP requests die
	// with the connection, not just queued waits.
	connCtx    context.Context
	connCancel context.CancelFunc

	// regMu is the registration barrier: every index Set of
	// this connection happens under it with a done re-check, and CloseLocal
	// sweeps under the SAME mutex after closing done — an admission (or
	// aggregate apply) returning after teardown can never land a zombie
	// entry, with no check-then-set window.
	regMu sync.Mutex

	// aggTestPreCommit (test-only, nil in production) fires right before an
	// aggregate applier commits a channel set into the index — the pause
	// point for lifecycle-interleaving regression tests.
	aggTestPreCommit func()
}

// setGuarded registers into the index atomically with the teardown barrier.
// Returns 0 without registering when the connection is already closed.
func (lc *localConn) setGuarded(subID string, filters nostr.Filters, sink subindex.Sink) uint64 {
	lc.regMu.Lock()
	defer lc.regMu.Unlock()
	select {
	case <-lc.done:
		return 0
	default:
	}
	return lc.ln.ix.Set(lc.connID, subID, filters, sink)
}

// StartLocal attaches the local uplink to this client (assembly calls it at
// session open in local mode, before any frame flows).
func (c *Client) StartLocal(ln *LocalNostr) {
	lc := &localConn{
		ln:      ln,
		c:       c,
		connID:  c.S.ID(),
		subLane: make(chan func(), ln.cfg.LaneCap),
		pubLane: make(chan func(), ln.cfg.LaneCap),
		done:    make(chan struct{}),
		gens:    make(map[string]subReg),
		aggs:    make(map[string]*aggLife),
	}
	lc.connCtx, lc.connCancel = context.WithCancel(context.Background())
	c.local = lc
	go lc.laneWorker(lc.subLane)
	go lc.laneWorker(lc.pubLane)
}

// CloseLocal tears the local uplink down: lanes stop, in-flight history
// waits are cancelled, and every registration of this connection is removed.
// Idempotent; safe from both the assembly close hook and the overflow path.
func (c *Client) CloseLocal() {
	lc := c.local
	if lc == nil {
		return
	}
	lc.closing.Do(func() {
		close(lc.done)
		lc.connCancel() // kill running history HTTP requests
		// End every aggregate lifecycle: the dead flag flips under aggMu
		// (in-flight applies fail their commit currency check); producer
		// stops run async (they may block on an in-flight apply's a.mu).
		// Correctness does not depend on their timing: the regMu barrier
		// below guarantees no Set lands after the sweep.
		lc.aggMu.Lock()
		var olds []*aggApplier
		for _, ent := range lc.aggs {
			ent.dead = true
			if ent.applier != nil {
				olds = append(olds, ent.applier)
				ent.applier = nil
			}
		}
		lc.aggMu.Unlock()
		for _, a := range olds {
			go a.stop()
		}
		lc.regMu.Lock()
		lc.ln.ix.RemoveConn(lc.connID)
		lc.regMu.Unlock()
	})
}

// HandleLocalFrame is the read-path entry: parse, reply to malformed input
// per the baseline, and enqueue real work on the lanes. It never blocks.
func (c *Client) HandleLocalFrame(b []byte) {
	lc := c.local
	if lc == nil {
		return
	}
	lc.handle(b)
}

// subReg is the lane-owned bookkeeping of one direct subscription.
type subReg struct {
	gen    uint64
	cancel context.CancelFunc
}

func (lc *localConn) laneWorker(ch chan func()) {
	for {
		select {
		case <-lc.done:
			return
		case job := <-ch:
			job()
		}
	}
}

// ---- reply builders (baseline wire format: Marshal escaping + newline) ----

func noticeFrame(text string) []byte {
	b, _ := json.Marshal([]any{"NOTICE", text})
	return append(b, '\n')
}

func okFrame(id string, ok bool, reason string) []byte {
	b, _ := json.Marshal([]any{"OK", id, ok, reason})
	return append(b, '\n')
}

func closedFrame(id, reason string) []byte {
	b, _ := json.Marshal([]any{"CLOSED", id, reason})
	return append(b, '\n')
}

func countFrame(id string, n int64) []byte {
	b, _ := json.Marshal([]any{"COUNT", id, struct {
		Count int64 `json:"count"`
	}{n}})
	return append(b, '\n')
}

// reply sends one control frame (EOSE/OK/NOTICE/CLOSED/COUNT): Droppable,
// mirroring how relay-sourced non-EVENT frames are classified today.
func (lc *localConn) reply(frame []byte) {
	lc.c.S.Send(gws.OpcodeText, frame, conn.Droppable, "local-nostr")
}

// ---- read path ----

func (lc *localConn) handle(b []byte) {
	var request []json.RawMessage
	if err := json.Unmarshal(b, &request); err != nil {
		return // baseline: unparseable frames are silently ignored
	}
	if len(request) < 2 {
		lc.reply(noticeFrame("request has less than 2 parameters"))
		return
	}
	var typ string
	_ = json.Unmarshal(request[0], &typ)

	switch typ {
	case "REQ":
		lc.readREQ(request)
	case "CLOSE":
		lc.readCLOSE(request)
	case "EVENT":
		lc.readEVENT(request)
	case "EVENTS":
		lc.readEVENTS(request)
	case "COUNT":
		lc.readCOUNT(request)
	case "AUTH":
		// Whitelisted deviation: swallowed. Edge auth happened at the gateway
		// websocket handshake; NIP-42 is unused.
	default:
		lc.reply(noticeFrame("unknown message type " + typ))
	}
}

// parsedFilters carries one REQ/COUNT filter set in both raw and parsed form.
type parsedFilters struct {
	raws      []json.RawMessage
	filters   nostr.Filters
	limitZero []bool
	allZero   bool
}

// parseFilters mirrors the relay's two-step decode: raw map first (limit:0
// must be read from the raw JSON), then the typed filter.
func parseFilters(request []json.RawMessage) (parsedFilters, bool) {
	return parseFilterList(request[2:])
}

// parseFilterList is parseFilters over a bare filter list (the REQ frame's
// filters, or the relay's rewritten filters).
func parseFilterList(raws []json.RawMessage) (parsedFilters, bool) {
	n := len(raws)
	pf := parsedFilters{
		raws:      make([]json.RawMessage, n),
		filters:   make(nostr.Filters, n),
		limitZero: make([]bool, n),
		allZero:   true,
	}
	for i, raw := range raws {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			return pf, false
		}
		if v, ok := m["limit"]; ok {
			var lim int
			if err := json.Unmarshal(v, &lim); err == nil && lim == 0 {
				pf.limitZero[i] = true
			}
		}
		if err := json.Unmarshal(raw, &pf.filters[i]); err != nil {
			return pf, false
		}
		if !pf.limitZero[i] {
			pf.allZero = false
		}
		pf.raws[i] = raw
	}
	return pf, true
}

func subIDOf(request []json.RawMessage) string {
	var id string
	_ = json.Unmarshal(request[1], &id)
	return id
}

func (lc *localConn) readREQ(request []json.RawMessage) {
	id := subIDOf(request)
	if id == "" {
		lc.reply(noticeFrame("REQ has no <id>"))
		return
	}
	pf, ok := parseFilters(request)
	if !ok {
		lc.reply(noticeFrame("failed to decode filter"))
		return
	}
	lc.enqueueSub(func() { lc.doREQ(id, pf) })
}

func (lc *localConn) readCLOSE(request []json.RawMessage) {
	id := subIDOf(request)
	if id == "" {
		lc.reply(noticeFrame("CLOSE has no <id>"))
		return
	}
	lc.enqueueSub(func() { lc.doCLOSE(id) })
}

func (lc *localConn) readEVENT(request []json.RawMessage) {
	raw := request[len(request)-1]
	var evt nostr.Event
	if err := json.Unmarshal(raw, &evt); err != nil {
		lc.reply(noticeFrame("failed to decode event: " + err.Error()))
		return
	}
	if !lc.enqueuePub(func() { lc.doEVENT(evt.ID, raw) }) {
		lc.reply(okFrame(evt.ID, false, "error: gateway overloaded"))
	}
}

func (lc *localConn) readEVENTS(request []json.RawMessage) {
	var events []json.RawMessage
	if err := json.Unmarshal(request[1], &events); err != nil {
		// Abort form, like the relay's own decode failure.
		lc.reply(okFrame("", false, "failed to decode events array: "+err.Error()))
		return
	}
	// Validate the payload parses as events with the gateway's go-nostr; the
	// relay re-validates ids and signatures authoritatively.
	var typed []nostr.Event
	if err := json.Unmarshal(request[1], &typed); err != nil {
		lc.reply(okFrame("", false, "failed to decode events array: "+err.Error()))
		return
	}
	if !lc.enqueuePub(func() { lc.doEVENTS(events) }) {
		lc.reply(okFrame("", false, "error: gateway overloaded"))
	}
}

func (lc *localConn) readCOUNT(request []json.RawMessage) {
	id := subIDOf(request)
	if id == "" {
		lc.reply(noticeFrame("COUNT has no <id>"))
		return
	}
	pf, ok := parseFilters(request)
	if !ok {
		lc.reply(noticeFrame("failed to decode filter"))
		return
	}
	if !lc.enqueuePub(func() { lc.doCOUNT(id, pf) }) {
		lc.reply(closedFrame(id, "error: gateway overloaded"))
	}
}

// enqueueSub queues subscription-lane work. Overflow closes the connection
// with full cleanup: dropping a CLOSE would leave a zombie subscription
// delivering forever, so the whole connection goes instead (clients
// auto-reconnect regardless of close code).
func (lc *localConn) enqueueSub(job func()) {
	select {
	case lc.subLane <- job:
	default:
		lc.c.S.Log().Debug("local nostr: subscription lane overflow, closing the connection")
		localOverloadLog.Warn(lc.c.S.Log(), "local nostr: subscription lane overflow, closing the connection")
		lc.c.CloseLocal()
		lc.c.S.Close()
	}
}

// enqueuePub queues publish-lane work; false lets the caller send the typed
// overload reply for the frame type.
func (lc *localConn) enqueuePub(job func()) bool {
	select {
	case lc.pubLane <- job:
		return true
	default:
		return false
	}
}

// ---- subscription lane ----

func (lc *localConn) identity() relayrpc.Identity {
	return relayrpc.Identity{Pubkey: lc.c.S.Pubkey(), RealIP: lc.c.S.RemoteAddr()}
}

func (lc *localConn) doREQ(id string, pf parsedFilters) {
	select {
	case <-lc.done:
		return
	default:
	}

	// Admission BEFORE registration (red line). No exemptions: aggregate
	// subscriptions and forged aggregate prefixes take this same path.
	res, err := lc.ln.caller.ReqAccept(context.Background(), lc.identity(), pf.raws)
	if err != nil {
		// Endpoint unreachable: fail closed — never register unvetted filters.
		lc.reply(closedFrame(id, "error: relay unavailable"))
		return
	}
	if !res.Accepted {
		lc.reply(closedFrame(id, res.Reason))
		return
	}
	if lc.ln.cfg.HonorRewrittenFilters && res.Rewritten {
		// The relay narrowed the request: its filters drive
		// both the index and the history query, so live pushes and history
		// are narrowed the same way. No filters = every filter was dropped:
		// the empty set registers nothing (and replaces any previous
		// registration of id) and the client gets EOSE below.
		rpf, ok := parseFilterList(res.Filters)
		if !ok {
			// Undecodable verdict: fail closed, never register the unvetted
			// original filters.
			lc.reply(closedFrame(id, "error: relay unavailable"))
			return
		}
		pf = rpf
	}

	// Replacement: cancel the previous registration's history task so stale
	// work stops holding semaphore/pending budget.
	if old, ok := lc.gens[id]; ok && old.cancel != nil {
		old.cancel()
	}

	gen := lc.setGuarded(id, pf.filters, lc.sink())
	select {
	case <-lc.done:
		return // connection torn down while the admission was in flight
	default:
	}
	if gen == 0 {
		// Every branch had an explicit empty #p (red line: never indexed).
		// The subscription registers nothing; reply EOSE so the client's REQ
		// completes instead of hanging.
		lc.reply(delivery.EOSEFrame(id))
		return
	}
	if pf.allZero {
		lc.gens[id] = subReg{gen: gen}
		// Subscribe-only REQ: no history, EOSE straight away.
		lc.ln.ix.EOSEIfGen(lc.connID, id, gen, func() { lc.reply(delivery.EOSEFrame(id)) })
		return
	}
	hctx, hcancel := context.WithCancel(lc.connCtx)
	lc.gens[id] = subReg{gen: gen, cancel: hcancel}
	lc.startHistory(hctx, id, gen, pf)
}

func (lc *localConn) doCLOSE(id string) {
	// Aggregate subscriptions: end the LIFECYCLE — the dead flag and the producer identity flip under one
	// mutex, so a refresh that already passed its liveness check still fails
	// its commit gate. Only a fresh client REQ opens a new lifecycle.
	if lc.killAggLifecycle(id) {
		return
	}
	if reg, ok := lc.gens[id]; ok {
		if reg.cancel != nil {
			reg.cancel() // free queued history work
		}
		lc.ln.ix.RemoveIfGen(lc.connID, id, reg.gen)
		delete(lc.gens, id)
	}
	// Baseline: a normal CLOSE replies nothing.
}

func (lc *localConn) sink() subindex.Sink {
	s := lc.c.S
	return func(subID string, raw []byte) bool {
		return s.TrySend(gws.OpcodeText, delivery.SubscriptionFrame(subID, raw), conn.Noticeable, "subindex")
	}
}

// startHistory launches the history replay for a freshly registered REQ.
// Failure semantics (matching the relay's silent single-filter
// timeout): no EOSE, no reply, registration removed.
func (lc *localConn) startHistory(ctx context.Context, id string, gen uint64, pf parsedFilters) {
	if lc.ln.pending.Add(1) > int64(lc.ln.cfg.HistoryPending) {
		lc.ln.pending.Add(-1)
		lc.c.S.Log().Debug("local nostr: history pending cap exceeded, REQ dropped", "sub", id)
		localOverloadLog.Warn(lc.c.S.Log(), "local nostr: history pending cap exceeded, REQ dropped", "sub", id)
		lc.ln.ix.RemoveIfGen(lc.connID, id, gen)
		return
	}
	go func() {
		defer lc.ln.pending.Add(-1)

		// Cancellable semaphore wait: connection close, CLOSE/replacement of
		// this registration, or a stale generation abandons the slot request
		// (stale work must not hold the budget).
		select {
		case lc.ln.sem <- struct{}{}:
		case <-lc.done:
			lc.ln.ix.RemoveIfGen(lc.connID, id, gen)
			return
		case <-ctx.Done():
			return // revoked while waiting: the revoker already removed it
		}
		defer func() { <-lc.ln.sem }()
		select {
		case <-lc.done:
			lc.ln.ix.RemoveIfGen(lc.connID, id, gen)
			return
		case <-ctx.Done():
			return
		default:
		}
		if !lc.ln.ix.CarriesGen(lc.connID, id, gen) {
			return // replaced while queued: don't spend the slot on a corpse
		}

		events, err := lc.ln.caller.QueryHistory(ctx, lc.identity(), historyFilters(pf))
		if err != nil {
			lc.c.S.Log().Debug("local nostr: history query failed", "sub", id, "err", logmask.Error(err))
			historyFailLog.Warn(lc.c.S.Log(), "local nostr: history query failed", "sub", id, "err", logmask.Error(err))
			lc.ln.ix.RemoveIfGen(lc.connID, id, gen)
			return
		}
		for _, raw := range events {
			var ev struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(raw, &ev) != nil || ev.ID == "" {
				continue
			}
			if !lc.ln.ix.DeliverIfGen(lc.connID, id, gen, ev.ID, raw) {
				return // replaced or closed while replaying: stop silently
			}
		}
		lc.ln.ix.EOSEIfGen(lc.connID, id, gen, func() { lc.reply(delivery.EOSEFrame(id)) })
	}()
}

// historyFilters builds the /query filter set: limit:0 branches are skipped
// (subscribe-only), and every history branch carries an EXPLICIT limit — the
// client's own value, or 10000 (the ws-path storage clamp; /query's default
// of 5000 would silently halve compat-path history).
func historyFilters(pf parsedFilters) []json.RawMessage {
	out := make([]json.RawMessage, 0, len(pf.raws))
	for i, raw := range pf.raws {
		if pf.limitZero[i] {
			continue
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			continue
		}
		if _, ok := m["limit"]; !ok {
			m["limit"] = json.RawMessage("10000")
		}
		b, err := json.Marshal(m)
		if err != nil {
			continue
		}
		out = append(out, b)
	}
	return out
}

// ---- publish lane ----

func (lc *localConn) doEVENT(localID string, raw json.RawMessage) {
	res, err := lc.ln.caller.Publish(context.Background(), lc.identity(), raw)
	if err != nil {
		lc.reply(okFrame(localID, false, "error: relay unavailable"))
		return
	}
	lc.reply(okFrame(res.EventID, res.OK, res.Reason))
}

func (lc *localConn) doEVENTS(events []json.RawMessage) {
	res, err := lc.ln.caller.PublishBatch(context.Background(), lc.identity(), events)
	if err != nil {
		lc.reply(okFrame("", false, "error: relay unavailable"))
		return
	}
	if res.Aborted {
		// Abort form: one OK false, no per-event replies, no trailer.
		lc.reply(okFrame(res.AbortEventID, false, res.AbortReason))
		return
	}
	for _, r := range res.Results {
		lc.reply(okFrame(r.EventID, r.OK, r.Reason))
	}
	lc.reply(okFrame("", true, "batch processed"))
}

func (lc *localConn) doCOUNT(id string, pf parsedFilters) {
	res, err := lc.ln.caller.Count(context.Background(), lc.identity(), pf.raws)
	if err != nil {
		lc.reply(closedFrame(id, "error: relay unavailable"))
		return
	}
	switch {
	case res.ClosedReason != "":
		lc.reply(closedFrame(id, res.ClosedReason))
	case res.Notice != "":
		lc.reply(noticeFrame(res.Notice))
	default:
		lc.reply(countFrame(id, res.Count))
	}
}

// laneTimeoutGuard documents the total-timeout requirement: every relayrpc
// call above carries the Caller's per-call timeout (publish/query), so no
// single request can hold a lane indefinitely.
var _ = time.Second
