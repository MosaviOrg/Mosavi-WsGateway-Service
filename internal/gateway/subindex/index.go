// Package subindex is the gateway-side subscription index:
// who (which connection's which subscription) subscribed to what, with a
// generation number per registration so results of slow asynchronous work
// (history queries, admission calls) can never act on a replaced or closed
// subscription.
//
// Red lines encoded here:
//   - entries are keyed (connID, subID) — NEVER merged by pubkey;
//   - a filter branch with an explicit empty #p list is silently dropped and
//     never indexed (an empty channel set must not match everything);
//   - the generation check and the guarded action happen atomically under the
//     entry lock — "check outside the lock, then enqueue" is forbidden.
package subindex

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

// Sink enqueues one matched event frame for a subscription and reports
// whether the connection's write queue accepted it. It must not block (the
// transport's TryEnqueue semantics): it is called under the entry lock.
type Sink func(subID string, rawEvent []byte) bool

// Target identifies one matching subscription as returned by Match. The
// caller follows up with DeliverIfGen using the snapshot Gen.
type Target struct {
	ConnID uint64
	SubID  string
	Gen    uint64
}

const (
	defaultDedupGrace = 10 * time.Second
	defaultDedupCap   = 1024
)

type connKey struct {
	connID uint64
	subID  string
}

type phase int

const (
	phaseHistory phase = iota
	phaseLive
)

type entry struct {
	mu      sync.Mutex
	removed bool

	connID  uint64
	subID   string
	gen     uint64
	filters nostr.Filters // immutable after creation
	sink    Sink

	// Handover dedup state (guarded by mu): event ids delivered so far,
	// recorded ONLY when the sink accepted the frame. Applies during the
	// history phase and for a grace window after EOSE, bounded by cap
	// throughout (evict-oldest). After the grace deadline the set is
	// discarded — duplicates are allowed by contract from then on.
	ph         phase
	seen       map[string]struct{}
	seenOrder  []string
	graceUntil time.Time
}

// Index is the subscription index. All public methods are safe for
// concurrent use.
type Index struct {
	mu      sync.RWMutex
	entries map[connKey]*entry

	// Inverted buckets: each filter branch is indexed under exactly one
	// dimension (selectivity order: #p > kind > fallback); Match unions the
	// candidate buckets and then runs the full filter match.
	byPTag   map[string]map[connKey]struct{}
	byKind   map[int]map[connKey]struct{}
	fallback map[connKey]struct{}

	genCounter uint64

	dedupGrace     time.Duration
	dedupCap       int
	dedupEvictions atomic.Uint64
	graceClears    atomic.Uint64
	delivered      atomic.Uint64

	// nowFn is injectable for grace-expiry tests.
	nowFn func() time.Time
}

// New builds an empty index. Zero arguments fall back to the 10s/1024
// defaults (both are env-configurable at the assembly layer).
func New(dedupGrace time.Duration, dedupCap int) *Index {
	if dedupGrace <= 0 {
		dedupGrace = defaultDedupGrace
	}
	if dedupCap <= 0 {
		dedupCap = defaultDedupCap
	}
	return &Index{
		entries:    make(map[connKey]*entry),
		byPTag:     make(map[string]map[connKey]struct{}),
		byKind:     make(map[int]map[connKey]struct{}),
		fallback:   make(map[connKey]struct{}),
		dedupGrace: dedupGrace,
		dedupCap:   dedupCap,
		nowFn:      time.Now,
	}
}

// indexableBranches drops filter branches with an explicit empty #p list.
func indexableBranches(filters nostr.Filters) nostr.Filters {
	out := make(nostr.Filters, 0, len(filters))
	for _, f := range filters {
		if vals, ok := f.Tags["p"]; ok && len(vals) == 0 {
			continue
		}
		out = append(out, f)
	}
	return out
}

// bucketOf picks the single most selective dimension for one branch.
func bucketDims(f nostr.Filter) (ptags []string, kinds []int, fallback bool) {
	if vals, ok := f.Tags["p"]; ok && len(vals) > 0 {
		return vals, nil, false
	}
	if len(f.Kinds) > 0 {
		return nil, f.Kinds, false
	}
	return nil, nil, true
}

// Set atomically replaces the (connID, subID) registration and returns its
// generation (from a process-global monotonic counter — delete + recreate
// never reuses a value, so there is no ABA). Filters whose every branch is
// dropped (empty #p) register nothing: any existing entry is removed and the
// returned generation is 0, which no live entry ever carries.
func (ix *Index) Set(connID uint64, subID string, filters nostr.Filters, sink Sink) uint64 {
	usable := indexableBranches(filters)

	ix.mu.Lock()
	defer ix.mu.Unlock()

	key := connKey{connID: connID, subID: subID}
	if old, ok := ix.entries[key]; ok {
		ix.removeLocked(key, old)
	}
	if len(usable) == 0 {
		return 0
	}

	e := &entry{
		connID:  connID,
		subID:   subID,
		gen:     atomic.AddUint64(&ix.genCounter, 1),
		filters: usable,
		sink:    sink,
		ph:      phaseHistory,
		seen:    make(map[string]struct{}),
	}
	ix.entries[key] = e
	for _, f := range usable {
		ptags, kinds, fb := bucketDims(f)
		for _, p := range ptags {
			if ix.byPTag[p] == nil {
				ix.byPTag[p] = make(map[connKey]struct{})
			}
			ix.byPTag[p][key] = struct{}{}
		}
		for _, k := range kinds {
			if ix.byKind[k] == nil {
				ix.byKind[k] = make(map[connKey]struct{})
			}
			ix.byKind[k][key] = struct{}{}
		}
		if fb {
			ix.fallback[key] = struct{}{}
		}
	}
	return e.gen
}

// removeLocked unlinks an entry from all maps and marks it removed so that
// in-flight conditional actions holding its pointer reject. Caller holds
// ix.mu.
func (ix *Index) removeLocked(key connKey, e *entry) {
	e.mu.Lock()
	e.removed = true
	e.seen = nil
	e.seenOrder = nil
	e.mu.Unlock()

	delete(ix.entries, key)
	for _, f := range e.filters {
		ptags, kinds, fb := bucketDims(f)
		for _, p := range ptags {
			if m := ix.byPTag[p]; m != nil {
				delete(m, key)
				if len(m) == 0 {
					delete(ix.byPTag, p)
				}
			}
		}
		for _, k := range kinds {
			if m := ix.byKind[k]; m != nil {
				delete(m, key)
				if len(m) == 0 {
					delete(ix.byKind, k)
				}
			}
		}
		if fb {
			delete(ix.fallback, key)
		}
	}
}

// lookup returns the entry only if it still carries gen.
func (ix *Index) lookup(connID uint64, subID string, gen uint64) *entry {
	ix.mu.RLock()
	e := ix.entries[connKey{connID: connID, subID: subID}]
	ix.mu.RUnlock()
	if e == nil || e.gen != gen {
		return nil
	}
	return e
}

// DeliverIfGen delivers one event to the subscription iff it still carries
// gen. Handover dedup lives here: during the history phase and the grace
// window after EOSE, already-seen event ids are suppressed; an id is
// recorded ONLY when the sink accepted the frame (a dropped live copy must
// not suppress the history copy). The dedup set is capped (evict oldest,
// counted) throughout, history phase included. Returns false when the
// generation no longer matches.
func (ix *Index) DeliverIfGen(connID uint64, subID string, gen uint64, eventID string, raw []byte) bool {
	e := ix.lookup(connID, subID, gen)
	if e == nil {
		return false
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.removed || e.gen != gen {
		return false
	}

	dedupActive := e.seen != nil
	if dedupActive && e.ph == phaseLive && ix.nowFn().After(e.graceUntil) {
		// Grace expired: release the set, duplicates are allowed from now on.
		e.seen = nil
		e.seenOrder = nil
		dedupActive = false
	}
	if dedupActive {
		if _, dup := e.seen[eventID]; dup {
			return true // suppressed duplicate; the entry is still valid
		}
	}

	accepted := e.sink(subID, raw)
	if accepted {
		ix.delivered.Add(1)
	}
	if accepted && dedupActive {
		if len(e.seenOrder) >= ix.dedupCap {
			oldest := e.seenOrder[0]
			e.seenOrder = e.seenOrder[1:]
			delete(e.seen, oldest)
			ix.dedupEvictions.Add(1)
		}
		e.seen[eventID] = struct{}{}
		e.seenOrder = append(e.seenOrder, eventID)
	}
	return true
}

// EOSEIfGen flips the subscription to the live phase, starts the dedup grace
// window and runs eose under the entry lock (so EOSE ordering is serialized
// with deliveries). Returns false when the generation no longer matches.
func (ix *Index) EOSEIfGen(connID uint64, subID string, gen uint64, eose func()) bool {
	e := ix.lookup(connID, subID, gen)
	if e == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.removed || e.gen != gen {
		return false
	}
	e.ph = phaseLive
	e.graceUntil = ix.nowFn().Add(ix.dedupGrace)
	eose()
	// Scheduled release: the lazy release inside
	// DeliverIfGen only runs on the next delivery, so an idle stream would
	// retain the seen set indefinitely. This timer frees it on expiry and
	// counts the clear (observability for the grace sizing).
	genAtEOSE := e.gen
	time.AfterFunc(ix.dedupGrace+50*time.Millisecond, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.removed || e.gen != genAtEOSE || e.ph != phaseLive || e.seen == nil {
			return
		}
		if ix.nowFn().After(e.graceUntil) {
			e.seen, e.seenOrder = nil, nil
			ix.graceClears.Add(1)
		}
	})
	return true
}

// RemoveIfGen removes the subscription iff it still carries gen.
func (ix *Index) RemoveIfGen(connID uint64, subID string, gen uint64) bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	key := connKey{connID: connID, subID: subID}
	e, ok := ix.entries[key]
	if !ok || e.gen != gen {
		return false
	}
	ix.removeLocked(key, e)
	return true
}

// RemoveConnSub removes the registration regardless of generation (shadow
// mirroring of CLOSE frames, where no generation is tracked).
func (ix *Index) RemoveConnSub(connID uint64, subID string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	key := connKey{connID: connID, subID: subID}
	if e, ok := ix.entries[key]; ok {
		ix.removeLocked(key, e)
	}
}

// RemoveConn removes every subscription of a connection (connection close).
func (ix *Index) RemoveConn(connID uint64) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for key, e := range ix.entries {
		if key.connID == connID {
			ix.removeLocked(key, e)
		}
	}
}

// CarriesGen reports whether the registration still carries gen (cheap
// staleness probe for queued history work).
func (ix *Index) CarriesGen(connID uint64, subID string, gen uint64) bool {
	return ix.lookup(connID, subID, gen) != nil
}

// Match returns a snapshot of the subscriptions matching evt (each at most
// once, even when several branches hit). Callers deliver via DeliverIfGen
// with the snapshot generations.
func (ix *Index) Match(evt *nostr.Event) []Target {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	candidates := make(map[connKey]struct{})
	for _, tag := range evt.Tags {
		if len(tag) >= 2 && tag[0] == "p" {
			for key := range ix.byPTag[tag[1]] {
				candidates[key] = struct{}{}
			}
		}
	}
	for key := range ix.byKind[evt.Kind] {
		candidates[key] = struct{}{}
	}
	for key := range ix.fallback {
		candidates[key] = struct{}{}
	}

	var out []Target
	for key := range candidates {
		e := ix.entries[key]
		if e == nil {
			continue
		}
		for _, f := range e.filters {
			if f.Matches(evt) {
				out = append(out, Target{ConnID: e.connID, SubID: e.subID, Gen: e.gen})
				break
			}
		}
	}
	return out
}

// Entries reports the number of live registrations (observability).
func (ix *Index) Entries() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return len(ix.entries)
}

// DedupEvictions reports how many dedup-set entries were evicted by the cap
// (smoke metric: sustained growth means the cap is too small for the
// history volume).
func (ix *Index) DedupEvictions() uint64 {
	return ix.dedupEvictions.Load()
}

// GraceClears reports how many dedup sets were released by the scheduled
// grace-expiry sweep (idle-stream memory release).
func (ix *Index) GraceClears() uint64 {
	return ix.graceClears.Load()
}

// Delivered reports how many frames the per-subscription sinks accepted
// (history and live; suppressed duplicates and rejected enqueues excluded).
// Local mode's only positive evidence that events reach client write queues.
func (ix *Index) Delivered() uint64 {
	return ix.delivered.Load()
}
