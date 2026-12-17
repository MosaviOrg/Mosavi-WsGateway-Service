package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/delivery"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/nbd-wtf/go-nostr"
)

// errAggApplierStopped reports that an apply raced the applier's stop:
// lifecycle-aware callers (the watch read loop) may retry once on a fresh
// producer after re-verifying their own lifecycle is still alive.
var errAggApplierStopped = errors.New("aggregate applier stopped")

// aggRetryMax caps the admission-retry backoff.
const aggRetryMax = 30 * time.Second

// aggApplier drives one aggregate subscription (one subID) into the local
// subscription index. Both aggregate paths — the legacy DB-sourced refresh
// and the channel-service watch stream — converge here in local mode.
//
// Its mutex is the producer's atomic section: the source
// liveness check and the index Set execute under it, and stop() flips the
// dead flag under the SAME mutex, so there is no window where a cancelled
// producer can land a fresh registration. The admission HTTP call happens
// OUTSIDE the mutex; the post-call re-check (stopped + epoch) runs back
// inside it.
//
// Three-step refresh ("keep stale on failure" was rejected —
// a stale set may itself be over-privileged):
//
//	① shrink to old∩new immediately — revocation needs no admission;
//	② ReqAccept the NEW set (zero exemptions);
//	③ accepted → replace; explicit rejection → remove all + CLOSED;
//	  unreachable/timeout → stay at the intersection (never containing a
//	  revoked channel), recovery rides the watch re-push / next refresh.
type aggApplier struct {
	lc    *localConn
	subID string

	// All fields below are guarded by the localConn-level appliersMu via the
	// applier's own mu embedded there; see localConn.aggApplierFor.
	mu       chan struct{} // 1-slot semaphore used as a mutex (select-able)
	stopped  bool
	epoch    uint64
	gen      uint64
	channels map[string]bool // last applied set

	// Admission-retry state: when the admission
	// endpoint is unreachable the applier retries the pending set itself
	// with backoff — recovery must not depend on another cover event.
	retryTimer   *time.Timer
	retryBackoff time.Duration
}

func (a *aggApplier) lock()   { a.mu <- struct{}{} }
func (a *aggApplier) unlock() { <-a.mu }

// aggLife is one aggregate subscription lifecycle:
// the life counter, the dead flag and the producer identity share ONE mutex
// (lc.aggMu), so "check liveness then mint a producer" is a single atomic
// step and a CLOSE landing in between always wins.
type aggLife struct {
	life    uint64
	dead    bool
	applier *aggApplier
}

// openAggLifecycle starts a new lifecycle for subID (client REQ, watch
// ready): the previous producer is superseded and stopped.
func (lc *localConn) openAggLifecycle(subID string) uint64 {
	lc.aggMu.Lock()
	ent := lc.aggs[subID]
	if ent == nil {
		ent = &aggLife{}
		lc.aggs[subID] = ent
	}
	ent.life++
	ent.dead = false
	old := ent.applier
	ent.applier = nil
	life := ent.life
	lc.aggMu.Unlock()
	if old != nil {
		go old.stop() // may block on an in-flight apply's a.mu; never under aggMu
	}
	return life
}

// getAggApplier returns the producer for (subID, life), creating it lazily —
// nil when the lifecycle is dead or superseded (the caller's cover frame
// lost to a revocation and must be dropped).
func (lc *localConn) getAggApplier(subID string, life uint64) *aggApplier {
	lc.aggMu.Lock()
	defer lc.aggMu.Unlock()
	ent := lc.aggs[subID]
	if ent == nil || ent.dead || ent.life != life {
		return nil
	}
	if ent.applier == nil {
		ent.applier = &aggApplier{lc: lc, subID: subID, mu: make(chan struct{}, 1), channels: map[string]bool{}}
	}
	return ent.applier
}

// killAggLifecycle ends the lifecycle (client CLOSE, watch cleanup/End):
// the dead flag flips under aggMu — any apply still in flight fails its
// commit-time currency check — and the producer is stopped. Returns whether
// an aggregate lifecycle existed for subID.
func (lc *localConn) killAggLifecycle(subID string) bool {
	lc.aggMu.Lock()
	ent := lc.aggs[subID]
	if ent == nil {
		lc.aggMu.Unlock()
		return false
	}
	ent.dead = true
	old := ent.applier
	ent.applier = nil
	lc.aggMu.Unlock()
	if old != nil {
		go old.stop()
	}
	return true
}

// applierCurrent reports whether a is still the lifecycle's live producer.
// Called with a.mu held; lock order a.mu→aggMu is safe (aggMu never waits
// on a.mu).
func (lc *localConn) applierCurrent(a *aggApplier) bool {
	lc.aggMu.Lock()
	defer lc.aggMu.Unlock()
	ent := lc.aggs[a.subID]
	return ent != nil && !ent.dead && ent.applier == a
}

// aggFilterRaw builds the aggregate filter JSON for a channel set. A nil
// slice is forced to [] — "#p":null would match EVERYTHING (the historical
// over-reach bug); an explicit [] is dropped by the index instead.
func aggFilterRaw(chans []string) json.RawMessage {
	if chans == nil {
		chans = []string{}
	}
	b, _ := json.Marshal(aggFilter{Kinds: aggKinds(), P: chans, Limit: 0})
	return b
}

// setIndexLocked registers the channel set (an empty set removes — the index
// drops empty-#p branches, red line) and updates the applier bookkeeping.
// Caller holds a.mu.
//
// The lifecycle currency check and the index write form ONE atomic section
// under aggMu: a supersession landing between a
// standalone check and the write would let this stale producer overwrite the
// new lifecycle's registration — which this producer's own pending stop()
// would then erase, losing the new subscription entirely. Returns ok=false
// when this applier is no longer the lifecycle's current producer. Lock
// order a.mu→aggMu→regMu; none of these is ever taken in reverse.
func (a *aggApplier) setIndexLocked(chans []string) (uint64, bool) {
	if hook := a.lc.aggTestPreCommit; hook != nil {
		hook()
	}
	var f nostr.Filter
	_ = json.Unmarshal(aggFilterRaw(chans), &f)
	lc := a.lc
	lc.aggMu.Lock()
	defer lc.aggMu.Unlock()
	ent := lc.aggs[a.subID]
	if ent == nil || ent.dead || ent.applier != a {
		return 0, false
	}
	// setGuarded: atomic with connection teardown — a late
	// apply can never land a registration after CloseLocal's sweep.
	gen := lc.setGuarded(a.subID, nostr.Filters{f}, lc.sink())
	a.gen = gen
	a.channels = toSet(chans)
	return gen, true
}

// applySet runs the three-step protocol towards newChans. An empty newChans
// is a pure revocation: remove and reply nothing (parity with today's
// CLOSE-on-empty, which produces no EOSE either).
func (a *aggApplier) applySet(newChans []string) error {
	a.lock()
	if a.stopped {
		a.unlock()
		return errAggApplierStopped
	}
	if len(newChans) == 0 {
		a.lc.ln.ix.RemoveIfGen(a.lc.connID, a.subID, a.gen)
		a.gen, a.channels = 0, map[string]bool{}
		// The revocation is last-issued-wins too:
		// advance the ticket so an in-flight non-empty apply cannot commit,
		// and drop any pending admission retry.
		a.epoch++
		a.cancelRetryLocked()
		a.unlock()
		return nil
	}

	// ① shrink to the intersection: revocations take effect immediately.
	// Set-based: duplicate ids in the cover set must not
	// defeat the shrink detection.
	newSet := toSet(newChans)
	newChans = setToSlice(newSet)
	inter := make([]string, 0, len(newSet))
	for ch := range newSet {
		if a.channels[ch] {
			inter = append(inter, ch)
		}
	}
	if len(inter) != len(a.channels) {
		// Set with fewer channels; empty removes. A failed currency check
		// means a supersession/kill won the race: the revocation wins.
		if _, ok := a.setIndexLocked(inter); !ok {
			a.unlock()
			return errAggApplierStopped
		}
	}
	// Last-ISSUED-wins: take the ticket at issue time, so
	// an older apply whose HTTP returns later can never overwrite a newer
	// revocation. A newer issue also supersedes any pending admission retry.
	a.epoch++
	token := a.epoch
	a.cancelRetryLocked()
	a.unlock()

	return a.attempt(newChans, token)
}

// attempt runs admission for the pending set and commits under the ORIGINAL
// ticket (a retry must NOT re-issue — the commit check
// against the unchanged token is the only authority, so a revocation landing
// at any point before the commit always wins).
func (a *aggApplier) attempt(pending []string, token uint64) error {
	// ② admission for the NEW set, outside the mutex (HTTP).
	res, err := a.lc.ln.caller.ReqAccept(context.Background(), a.lc.identity(), []json.RawMessage{aggFilterRaw(pending)})

	a.lock()
	defer a.unlock()
	// Commit gate, all under a.mu: producer not stopped, still the
	// lifecycle's CURRENT producer (registry check — a kill flips it before
	// stop() can even acquire a.mu), ticket unchanged.
	if a.stopped || !a.lc.applierCurrent(a) {
		return errAggApplierStopped
	}
	if a.epoch != token {
		return nil
	}

	switch {
	case err != nil:
		// ③ unreachable: stay at the intersection and retry the pending set
		// with backoff — recovery must not wait for
		// another cover event. The error also surfaces to the caller so the
		// legacy refresh does NOT record the set as applied.
		a.lc.c.S.Log().Debug("aggregate admission unreachable, staying at the intersection (retrying)", "sub", a.subID, "err", logmask.Error(err))
		admissionLog.Warn(a.lc.c.S.Log(), "aggregate admission unreachable, staying at the intersection (retrying)", "sub", a.subID, "err", logmask.Error(err))
		a.scheduleRetryLocked(pending, token)
		return fmt.Errorf("agg admission unreachable: %w", err)
	case !res.Accepted:
		// ③ explicit policy rejection: remove everything and tell the client.
		a.lc.ln.ix.RemoveIfGen(a.lc.connID, a.subID, a.gen)
		a.gen, a.channels = 0, map[string]bool{}
		a.lc.reply(closedFrame(a.subID, res.Reason))
		return nil
	default:
		if res.Rewritten {
			// The relay narrowed this aggregate filter, but the
			// aggregate path does not honor rewritten filters (only doREQ does, behind
			// GW_HONOR_REWRITTEN_FILTERS). Expected never to happen unless
			// NOSTR_RELAY_EXPOSURE_OBSERVE_KINDS covers every aggregate kind; log so a
			// config change that triggers it is visible instead of silently ignored.
			rewrittenLog.Warn(a.lc.c.S.Log(), "relay returned rewritten filters for an aggregate subscription; ignored (the aggregate path does not honor rewrites)", "sub", a.subID)
		}
		// ③ accepted: atomic replacement + EOSE per cover frame. The commit
		// itself re-verifies lifecycle currency under aggMu.
		a.retryBackoff = 0
		gen, ok := a.setIndexLocked(pending)
		if !ok {
			return errAggApplierStopped
		}
		if gen != 0 {
			a.lc.ln.ix.EOSEIfGen(a.lc.connID, a.subID, gen, func() {
				a.lc.reply(delivery.EOSEFrame(a.subID))
			})
		}
		return nil
	}
}

// cancelRetryLocked drops a pending admission retry. Caller holds a.mu.
func (a *aggApplier) cancelRetryLocked() {
	if a.retryTimer != nil {
		a.retryTimer.Stop()
		a.retryTimer = nil
	}
}

// scheduleRetryLocked arms the admission retry for the pending set. The
// ticket guards supersession: any newer issue (or stop) advances epoch and
// the retry aborts. Caller holds a.mu.
func (a *aggApplier) scheduleRetryLocked(pending []string, token uint64) {
	if a.retryBackoff <= 0 {
		a.retryBackoff = a.lc.ln.cfg.AggRetryBase
	} else {
		a.retryBackoff = min(a.retryBackoff*2, aggRetryMax)
	}
	a.retryTimer = time.AfterFunc(a.retryBackoff, func() {
		a.lock()
		stale := a.stopped || a.epoch != token
		a.unlock()
		if stale {
			return // cheap pre-check only; attempt's commit gate is authoritative
		}
		_ = a.attempt(pending, token) // SAME ticket: cannot overtake newer updates
	})
}

// stop revokes the subscription and marks the producer dead (client CLOSE,
// watch cleanup/End, connection teardown). Idempotent.
func (a *aggApplier) stop() {
	a.lock()
	a.stopped = true
	a.epoch++
	a.cancelRetryLocked()
	if a.gen != 0 {
		a.lc.ln.ix.RemoveIfGen(a.lc.connID, a.subID, a.gen)
		a.gen = 0
	}
	a.channels = map[string]bool{}
	a.unlock()
	// Registry bookkeeping (who is the current producer) is owned by
	// openAggLifecycle/killAggLifecycle, which stop this applier — never the
	// other way around (a stopped applier is covered by the lifecycle model:
	// a new lifecycle always gets a fresh producer).
}
