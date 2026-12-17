package ingress

import (
	"encoding/json"
	"sync"
)

// Defaults of the per-connection REQ replay cache bounds (GW_REQ_CACHE_MAX_SUBS / GW_REQ_CACHE_MAX_BYTES). The apps
// keep a few long-lived subscriptions and close their one-shot fetches after EOSE, far below these.
const (
	DefaultReqCacheMaxSubs  = 256
	DefaultReqCacheMaxBytes = 1 << 20
)

// reqCache records the active nostr REQs of one client (by sub_id).
// Purpose: after the upstream relay ws drops and reconnects, the gateway replays these REQs on the client's behalf,
// so the relay side rebuilds the subscriptions without the client noticing (duplicates are possible at the boundary; the client dedups by event_id).
//
// The cache is bounded per connection by entries (maxSubs) and by the total size of the cached frames (maxBytes). A
// REQ with a new sub_id that does not fit is still forwarded to the relay but not cached (it is not replayed after a
// relay reconnect): the entries already cached are kept, because the earliest subscriptions are the long-lived ones
// (inbox, groups, channels) and a client that keeps opening subscriptions without closing them must not push those out.
// Entries leave the cache when the client sends CLOSE or the relay answers CLOSED (forget).
type reqCache struct {
	mu   sync.Mutex
	subs map[string][]byte // sub_id → original REQ frame
	// order keeps the replay order (maps are unordered; subscription order generally does not matter, but stable output helps debugging).
	order    []string
	bytes    int // total size of the cached frames
	maxSubs  int
	maxBytes int
}

func newReqCache(maxSubs, maxBytes int) *reqCache {
	if maxSubs <= 0 {
		maxSubs = DefaultReqCacheMaxSubs
	}
	if maxBytes <= 0 {
		maxBytes = DefaultReqCacheMaxBytes
	}
	return &reqCache{subs: map[string][]byte{}, maxSubs: maxSubs, maxBytes: maxBytes}
}

// note parses one nostr text frame: a REQ is recorded, a CLOSE deletes. It reports whether a REQ was left out because
// the cache is full (the caller logs / counts it).
func (c *reqCache) note(frame []byte) (full bool) {
	var arr []json.RawMessage
	if err := json.Unmarshal(frame, &arr); err != nil || len(arr) < 2 {
		return false
	}
	var typ string
	if json.Unmarshal(arr[0], &typ) != nil {
		return false
	}
	var subID string
	if json.Unmarshal(arr[1], &subID) != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch typ {
	case "REQ":
		old, exists := c.subs[subID]
		subs, size := len(c.subs), c.bytes+len(frame)
		if exists {
			subs--
			size -= len(old)
		}
		if subs+1 > c.maxSubs || size > c.maxBytes {
			// Does not fit. A replaced REQ no longer describes the client's subscription, so the old entry goes too.
			if exists {
				c.removeLocked(subID)
			}
			return true
		}
		if !exists {
			c.order = append(c.order, subID)
		}
		cp := make([]byte, len(frame))
		copy(cp, frame)
		c.subs[subID] = cp
		c.bytes = size
	case "CLOSE":
		c.removeLocked(subID)
	}
	return false
}

// forget removes subID (the relay answered CLOSED: the subscription no longer exists there, so it is not replayed).
func (c *reqCache) forget(subID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeLocked(subID)
}

func (c *reqCache) removeLocked(subID string) {
	old, exists := c.subs[subID]
	if !exists {
		return
	}
	delete(c.subs, subID)
	c.bytes -= len(old)
	for i, id := range c.order {
		if id == subID {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
}

// snapshot returns the currently active REQ frames (in recorded order), for replay.
func (c *reqCache) snapshot() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, 0, len(c.order))
	for _, id := range c.order {
		if f, ok := c.subs[id]; ok {
			out = append(out, f)
		}
	}
	return out
}
