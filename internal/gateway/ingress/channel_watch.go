package ingress

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/channelwatch"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/upstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/lxzan/gws"
)

const (
	// watchConnectSlots limits the watch connections being established at the same time on this instance (until the first ready),
	// so a mass reconnect proceeds in batches; established long streams hold no slot.
	watchConnectSlots = 64
	// maxWatchesPerClient is the cap of aggregate subscriptions per connection; a normal client uses only one.
	maxWatchesPerClient = 4
	watchBackoffMin     = 200 * time.Millisecond
	watchBackoffMax     = 10 * time.Second
)

var (
	// errRelayDown: the subscription frame cannot be written to the bound Relay connection. No more retries; the connection is closed and Replay rebuilds it after the reconnect.
	errRelayDown = errors.New("bound relay unavailable")
	// errSourceStale: the server declared that the authoritative state exceeded its freshness budget; the old subscription must be cleaned up immediately.
	errSourceStale = errors.New("channel state stale")
)

// channelWatch keeps only the request lifecycle and the opaque cleanup frame, not the channel set.
type channelWatch struct {
	router *Router
	subID  string
	ctx    context.Context
	cancel context.CancelFunc
	// bound/cleanup describe this subID's subscription still alive on the Relay: a non-empty cleanup means there is a listener to clean up.
	bound      upstream.Link
	cleanup    json.RawMessage
	lastRecord time.Time
	// localLife (local mode): the aggregate lifecycle number this watch currently holds (reopened on every ready).
	localLife uint64
}

func watchHTTPClient() *http.Client {
	// The response-header wait is 1 second longer than the server's limit for the first record, so the server's 503 arrives first.
	return &http.Client{Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext, ResponseHeaderTimeout: channelwatch.ReadyTimeout + time.Second, MaxIdleConns: 64, MaxIdleConnsPerHost: 32, IdleConnTimeout: 90 * time.Second, ForceAttemptHTTP2: true}}
}

func subscriptionFrame(b []byte) (string, string) {
	var a []json.RawMessage
	if json.Unmarshal(b, &a) != nil || len(a) < 2 {
		return "", ""
	}
	var kind, id string
	if json.Unmarshal(a[0], &kind) != nil || json.Unmarshal(a[1], &id) != nil || !strings.HasPrefix(id, channelwatch.Prefix) {
		return "", ""
	}
	return kind, id
}

func (r *Router) startWatch(c *Client, id string) {
	request := channelwatch.Request{Pubkey: strings.ToLower(c.S.Pubkey()), SubID: id}
	if request.Validate() != nil || r.cfg.ChannelServiceBaseURL == "" {
		c.notice("channel subscription unavailable")
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	old := c.watches[id]
	if old != nil {
		// The client re-sends a REQ with the same subID: reuse the Relay subscription still alive, the new ready overwrites it atomically, without a CLOSE→REQ gap.
		c.stopWatchLocked(old, false)
	} else if len(c.watches) >= maxWatchesPerClient {
		c.notice("too many channel subscriptions")
		return
	}
	c.startWatchLocked(r, id, old)
}

// startWatchLocked starts a logical subscription; when from is given it inherits its still-alive Relay subscription.
func (c *Client) startWatchLocked(r *Router, id string, from *channelWatch) {
	ctx, cancel := context.WithCancel(context.Background())
	w := &channelWatch{router: r, subID: id, ctx: ctx, cancel: cancel}
	if from != nil {
		w.bound, w.cleanup, w.lastRecord = from.bound, from.cleanup, from.lastRecord
	}
	c.watches[id] = w
	go w.run(c)
}

func (c *Client) notice(message string) {
	b, err := json.Marshal([]any{"NOTICE", message})
	if err != nil {
		return
	}
	c.S.Send(gws.OpcodeText, b, conn.Droppable, "gateway")
}

func (c *Client) stopWatchLocked(w *channelWatch, cleanup bool) {
	delete(c.watches, w.subID)
	w.cancel()
	if cleanup {
		c.cleanupWatchLocked(w)
	}
}

func (c *Client) cleanupWatchLocked(w *channelWatch) {
	if c.local != nil {
		// local mode: cleanup = terminate this subID's aggregate lifecycle (the registry atomically flips the dead flag,
		// and the commit gate of an in-flight apply fails); while the watch is alive the next ready reopens the lifecycle.
		c.local.killAggLifecycle(w.subID)
		w.cleanup = nil
		w.bound = nil
		return
	}
	if w.router.shadow != nil {
		w.router.shadow.Remove(c.S.ID(), w.subID)
	}
	if w.bound != nil && len(w.cleanup) > 0 {
		if err := w.bound.Send(gws.OpcodeText, w.cleanup); err != nil {
			w.router.m.WatchCleanupFailures.Add(1)
			c.S.Log().Debug("channel watch cleanup failed", "sub", w.subID, "err", logmask.Error(err))
			watchFailLog.Warn(c.S.Log(), "channel watch cleanup failed", "sub", w.subID, "err", logmask.Error(err))
			w.bound.Close()
		}
	}
	w.cleanup = nil
	w.bound = nil
}

// CancelWatch cancels the given logical subscription serially; generations are isolated by the identity of the watch pointer.
func (c *Client) CancelWatch(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.watches[id]; w != nil {
		c.stopWatchLocked(w, true)
	}
}

// CloseWatches cancels all HTTP requests when the client disconnects.
func (c *Client) CloseWatches() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for _, w := range c.watches {
		c.stopWatchLocked(w, false)
	}
}

func (w *channelWatch) run(c *Client) {
	backoff := watchBackoffMin
	for w.ctx.Err() == nil {
		permanent, healthy, err := w.read(c)
		c.mu.Lock()
		if c.watches[w.subID] != w || c.closed {
			c.mu.Unlock()
			return
		}
		parked := errors.Is(err, errRelayDown)
		switch {
		case permanent:
			c.stopWatchLocked(w, true)
			c.notice("channel subscription rejected")
		case parked:
			// Closing the bound connection triggers a reconnect and Replay rebuilds this subscription; the channel service is not called again here, to avoid a request storm while the Relay is down.
			if w.bound != nil {
				w.bound.Close()
			}
			w.bound, w.cleanup = nil, nil
		case errors.Is(err, errSourceStale):
			c.cleanupWatchLocked(w)
		}
		c.mu.Unlock()
		// a healthy stream ends on every watch cycle, a cancelled one when the client leaves: DEBUG; a refused
		// subscription is answered with a NOTICE; other failures (channel service down) at most one WARN per 30 s
		switch {
		case healthy || permanent || errors.Is(err, context.Canceled):
			c.S.Log().Debug("channel watch stream ended", "sub", w.subID, "healthy", healthy, "permanent", permanent, "err", logmask.Error(err))
		default:
			c.S.Log().Debug("channel watch stream failed", "sub", w.subID, "err", logmask.Error(err))
			watchFailLog.Warn(c.S.Log(), "channel watch stream failed", "sub", w.subID, "err", logmask.Error(err))
		}
		if healthy {
			backoff = watchBackoffMin
			w.router.m.WatchRestarts.Add(1)
		} else {
			w.router.m.WatchFailures.Add(1)
		}
		if permanent || parked {
			return
		}
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(backoff/2 + rand.N(backoff/2)):
		}
		backoff = min(backoff*2, watchBackoffMax)
		// Still not rebuilt within the grace period: clean up the old Relay subscription instead of keeping a possibly stale channel subscription indefinitely.
		c.mu.Lock()
		if c.watches[w.subID] == w && w.cleanup != nil && time.Since(w.lastRecord) > w.router.cleanupGrace {
			c.cleanupWatchLocked(w)
		}
		c.mu.Unlock()
	}
}

// read performs one watch request: permanent means it should not be retried; healthy means ready was forwarded successfully and the stream lasted healthyAfter.
func (w *channelWatch) read(c *Client) (permanent, healthy bool, err error) {
	var readyAt time.Time
	defer func() { healthy = !readyAt.IsZero() && time.Since(readyAt) >= w.router.healthyAfter }()
	ctx, cancel := context.WithCancel(w.ctx)
	defer cancel()
	data, err := json.Marshal(channelwatch.Request{Pubkey: strings.ToLower(c.S.Pubkey()), SubID: w.subID})
	if err != nil {
		return true, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(w.router.cfg.ChannelServiceBaseURL, "/")+channelwatch.Path, bytes.NewReader(data))
	if err != nil {
		return true, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", channelwatch.ContentType)
	select {
	case w.router.watchSlots <- struct{}{}:
	case <-ctx.Done():
		return false, false, ctx.Err()
	}
	slot := true
	release := func() {
		if slot {
			slot = false
			<-w.router.watchSlots
		}
	}
	defer release()
	c.mu.Lock()
	if c.closed || c.watches[w.subID] != w {
		c.mu.Unlock()
		return false, false, context.Canceled
	}
	if c.local == nil && w.bound == nil {
		// While the old subscription is still alive its connection is reused; only then can the new REQ overwrite it atomically. local mode has no relay ws,
		// so the overwrite frame rewrites the local index directly (see the Ready/Frame branches below).
		if capture, ok := c.Relay.(interface{ Snapshot() upstream.Link }); ok {
			w.bound = capture.Snapshot()
		} else {
			w.bound = c.Relay
		}
	}
	c.mu.Unlock()
	resp, err := w.router.watchClient.Do(req)
	if err != nil {
		return false, false, err
	}
	defer func() {
		if e := resp.Body.Close(); e != nil {
			c.S.Log().Debug("channel watch: close body failed", "err", logmask.Error(e))
		}
	}()
	if resp.StatusCode != http.StatusOK {
		// Only parameter errors, identity errors and an oversized channel set are not retried; 404, 429, 5xx etc. are retried with backoff.
		switch resp.StatusCode {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusUnprocessableEntity:
			permanent = true
		}
		return permanent, false, fmt.Errorf("watch HTTP %d", resp.StatusCode)
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), channelwatch.ContentType) {
		return false, false, fmt.Errorf("invalid watch content type")
	}

	// The cancel object of one attempt is not reusable; a late timer must not cancel the next request.
	timer := time.AfterFunc(channelwatch.ReadyTimeout, func() { w.router.m.WatchIdleTimeouts.Add(1); cancel() })
	defer timer.Stop()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), channelwatch.MaxRecordBytes)
	for scanner.Scan() {
		record, e := channelwatch.Decode(scanner.Bytes(), w.subID, readyAt.IsZero())
		if e == nil && (record.Data.Type == channelwatch.Ready || record.Data.Type == channelwatch.Frame) {
			// Empty-set over-reach safeguard: #p must match channels and an empty set must not be expressed as a REQ, otherwise it is not forwarded to the Relay.
			e = record.Data.CheckChannels()
		}
		if e != nil {
			return false, false, e
		}
		timer.Reset(channelwatch.IdleTimeout)
		c.mu.Lock()
		if c.closed || c.watches[w.subID] != w || ctx.Err() != nil {
			c.mu.Unlock()
			w.router.m.WatchStaleDropped.Add(1)
			return false, false, context.Canceled
		}
		w.lastRecord = time.Now()
		switch record.Data.Type {
		case channelwatch.Ready, channelwatch.Frame:
			if c.local != nil {
				// local mode: the overwrite frame rewrites the local index (the three-step protocol is inside aggApplier).
				// ready = reopen the lifecycle (the watch's own re-registration point); frame = use the current
				// lifecycle to get the producer, and drop the frame when none is available (CLOSE/a newer lifecycle already terminated it)
				// - revocation always wins. HTTP admission is not done under c.mu.
				var chans []string
				if record.Data.Channels != nil {
					chans = *record.Data.Channels
				}
				isReady := record.Data.Type == channelwatch.Ready
				if isReady {
					w.cleanup = bytes.Clone(record.Data.CleanupFrame)
					w.localLife = c.local.openAggLifecycle(w.subID)
				}
				life := w.localLife
				c.mu.Unlock()
				if applier := c.local.getAggApplier(w.subID, life); applier != nil {
					if e := applier.applySet(chans); e != nil && !errors.Is(e, errAggApplierStopped) {
						c.S.Log().Debug("channel watch: local apply failed", "sub", w.subID, "err", logmask.Error(e))
						watchFailLog.Warn(c.S.Log(), "channel watch: local apply failed", "sub", w.subID, "err", logmask.Error(e))
					}
				}
				if isReady {
					readyAt = time.Now()
					release()
				}
				continue
			}
			if w.router.shadow != nil && record.Data.Channels != nil {
				// shadow mode: watch overwrite frames are mirrored in parallel into the shadow index.
				w.router.shadow.RegisterAgg(c.S.ID(), w.subID, *record.Data.Channels)
			}
			if e = w.bound.Send(gws.OpcodeText, record.Data.Frame); e != nil {
				c.mu.Unlock()
				w.router.m.WatchSendFailures.Add(1)
				return false, false, fmt.Errorf("%w: %v", errRelayDown, e)
			}
			if record.Data.Type == channelwatch.Ready {
				w.cleanup = bytes.Clone(record.Data.CleanupFrame)
				readyAt = time.Now()
				release()
			}
		case channelwatch.End:
			c.mu.Unlock()
			if record.Data.Reason == channelwatch.ReasonSourceUnavailable {
				return record.Data.Permanent, false, fmt.Errorf("%w: watch ended: %s", errSourceStale, record.Data.Reason)
			}
			return record.Data.Permanent, false, fmt.Errorf("watch ended: %s", record.Data.Reason)
		}
		c.mu.Unlock()
	}
	if err := scanner.Err(); err != nil {
		return false, false, err
	}
	return false, false, fmt.Errorf("watch EOF")
}
