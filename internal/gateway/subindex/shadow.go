package subindex

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

// Shadow runs the new subscription machinery next to the live ws path
// without delivering anything: registrations mirror client REQs and
// aggregate cover frames into an internal Index, stream events are matched
// against it, and a sampled event_id×(connID,subID) set is reconciled with
// what the relay actually delivered. Counter diffs are smoke only; the
// sampled set is the acceptance signal (zero unexplained diffs).
//
// Reconciliation only covers subscriptions whose relay EOSE was observed —
// a REQ the relay rejected (CLOSED) never EOSEs, so it cannot pollute the
// sample; relay history replays arrive BEFORE the EOSE and are excluded the
// same way.
type Shadow struct {
	ix        *Index
	sampleMod uint32
	window    time.Duration

	// OnDiff, when set before Run, is invoked once per graded diff with its
	// direction (localOnly: the index expected a delivery the relay never
	// made) and identity, so diffs can be classified from logs. Called with
	// the shadow lock held; keep it cheap.
	OnDiff func(localOnly bool, kind int, connID uint64, subID, eventID string)

	mu      sync.Mutex
	eoseOK  map[connKey]bool
	pending map[shadowKey]*shadowRec

	localMatch   atomic.Int64
	relayDeliver atomic.Int64
	sampleDiff   atomic.Int64

	nowFn func() time.Time
}

type shadowKey struct {
	connID  uint64
	subID   string
	eventID string
}

type shadowRec struct {
	expectLocal bool
	gotRelay    bool
	kind        int
	at          time.Time
}

// NewShadow builds the shadow reconciler. sampleMod N samples roughly 1/N of
// event ids (deterministically by hash); window is how long a sampled pair
// may stay one-sided before it counts as a diff.
func NewShadow(sampleMod int, window time.Duration) *Shadow {
	if sampleMod <= 0 {
		sampleMod = 16
	}
	if window <= 0 {
		window = 10 * time.Second
	}
	return &Shadow{
		ix:        New(0, 0),
		sampleMod: uint32(sampleMod),
		window:    window,
		eoseOK:    make(map[connKey]bool),
		pending:   make(map[shadowKey]*shadowRec),
		nowFn:     time.Now,
	}
}

// Index exposes the shadow's internal index (size metrics).
func (s *Shadow) Index() *Index { return s.ix }

func (s *Shadow) sampled(eventID string) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(eventID))
	return h.Sum32()%s.sampleMod == 0
}

// Register mirrors a direct client REQ (shadow tap at the frame router).
// A re-REQ on a live subID restarts the relay's EOSE handshake, so the
// confirmation is reset: the new round's history replay frames (pre-EOSE)
// must be excluded from the sample like the first round's.
func (s *Shadow) Register(connID uint64, subID string, filters nostr.Filters) {
	s.ix.Set(connID, subID, filters, func(string, []byte) bool { return true })
	s.resetEOSE(connID, subID)
}

func (s *Shadow) resetEOSE(connID uint64, subID string) {
	s.mu.Lock()
	delete(s.eoseOK, connKey{connID: connID, subID: subID})
	s.mu.Unlock()
}

// RegisterAgg mirrors an aggregate registration (legacy apply or watch cover
// frame); an empty channel set removes, same red line as the live path.
func (s *Shadow) RegisterAgg(connID uint64, subID string, chans []string) {
	if len(chans) == 0 {
		// Red line: an empty channel set must never be expressed as a filter —
		// a nil slice would marshal to "#p":null, which matches EVERYTHING
		// (the historical over-reach bug). Empty set = removal, full stop.
		s.Remove(connID, subID)
		return
	}
	type aggF struct {
		Kinds []int    `json:"kinds"`
		P     []string `json:"#p"`
		Limit int      `json:"limit"`
	}
	raw, _ := json.Marshal(aggF{Kinds: []int{channelMsgKindShadow, channelDeleteKindShadow}, P: chans, Limit: 0})
	var f nostr.Filter
	_ = json.Unmarshal(raw, &f)
	s.ix.Set(connID, subID, nostr.Filters{f}, func(string, []byte) bool { return true })
	s.resetEOSE(connID, subID)
}

// Shadow keeps its own copy of the aggregate kinds: the ingress package
// depends on subindex, not the other way around.
const (
	channelMsgKindShadow    = 4001
	channelDeleteKindShadow = 5
)

// Remove mirrors a CLOSE.
func (s *Shadow) Remove(connID uint64, subID string) {
	s.ix.RemoveConnSub(connID, subID)
	s.mu.Lock()
	delete(s.eoseOK, connKey{connID: connID, subID: subID})
	s.mu.Unlock()
}

// RemoveConn mirrors a connection close.
func (s *Shadow) RemoveConn(connID uint64) {
	s.ix.RemoveConn(connID)
	s.mu.Lock()
	for k := range s.eoseOK {
		if k.connID == connID {
			delete(s.eoseOK, k)
		}
	}
	s.mu.Unlock()
}

// OnStreamEvent records the shadow index's would-deliver set for one
// broadcast-stream event (sampled).
func (s *Shadow) OnStreamEvent(evt *nostr.Event, _ []byte) {
	targets := s.ix.Match(evt)
	if len(targets) > 0 {
		s.localMatch.Add(int64(len(targets)))
	}
	if !s.sampled(evt.ID) {
		return
	}
	now := s.nowFn()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tgt := range targets {
		if !s.eoseOK[connKey{connID: tgt.ConnID, subID: tgt.SubID}] {
			continue // unconfirmed sub: not part of the sample
		}
		k := shadowKey{connID: tgt.ConnID, subID: tgt.SubID, eventID: evt.ID}
		rec := s.pending[k]
		if rec == nil {
			rec = &shadowRec{at: now}
			s.pending[k] = rec
		}
		rec.expectLocal = true
		rec.kind = evt.Kind
	}
}

// OnRelayFrame observes one actual relay→client downstream frame for connID
// (assembly tap): EOSE confirms the subscription, EVENT records a delivery.
func (s *Shadow) OnRelayFrame(connID uint64, data []byte) {
	var arr []json.RawMessage
	if json.Unmarshal(data, &arr) != nil || len(arr) < 2 {
		return
	}
	var typ, subID string
	if json.Unmarshal(arr[0], &typ) != nil || json.Unmarshal(arr[1], &subID) != nil {
		return
	}
	switch typ {
	case "EOSE":
		s.mu.Lock()
		s.eoseOK[connKey{connID: connID, subID: subID}] = true
		s.mu.Unlock()
	case "EVENT":
		if len(arr) < 3 {
			return
		}
		var ev struct {
			ID   string `json:"id"`
			Kind int    `json:"kind"`
		}
		if json.Unmarshal(arr[2], &ev) != nil || ev.ID == "" {
			return
		}
		s.relayDeliver.Add(1)
		if !s.sampled(ev.ID) {
			return
		}
		now := s.nowFn()
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.eoseOK[connKey{connID: connID, subID: subID}] {
			return // pre-EOSE history replay: excluded
		}
		k := shadowKey{connID: connID, subID: subID, eventID: ev.ID}
		rec := s.pending[k]
		if rec == nil {
			rec = &shadowRec{at: now}
			s.pending[k] = rec
		}
		rec.gotRelay = true
		if rec.kind == 0 {
			rec.kind = ev.Kind
		}
	}
}

// Run drives periodic reconciliation until ctx ends.
func (s *Shadow) Run(ctx context.Context) {
	tick := time.NewTicker(s.window / 2)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			s.reconcile(s.nowFn())
		}
	}
}

// reconcile grades every sampled pair older than the window: one-sided
// records are diffs (either direction), matched ones are dropped quietly.
func (s *Shadow) reconcile(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, rec := range s.pending {
		if now.Sub(rec.at) < s.window {
			continue
		}
		if rec.expectLocal != rec.gotRelay {
			s.sampleDiff.Add(1)
			if s.OnDiff != nil {
				s.OnDiff(rec.expectLocal, rec.kind, k.connID, k.subID, k.eventID)
			}
		}
		delete(s.pending, k)
	}
}

func (s *Shadow) pendingLen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// LocalMatches / RelayDelivers / SampleDiffs are the shadow smoke counters.
func (s *Shadow) LocalMatches() int64  { return s.localMatch.Load() }
func (s *Shadow) RelayDelivers() int64 { return s.relayDeliver.Load() }
func (s *Shadow) SampleDiffs() int64   { return s.sampleDiff.Load() }
