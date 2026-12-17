package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/sendperm"
)

// SendPermSource provides the check result for "may pubkey send channel messages in channel".
//
// The source of truth is channel-service (member / role / blocklist / mute / dissolved decisions).
// Per the decoupling rule the gateway does not read
// the schema directly and does not re-implement business rules in the gateway; it calls channel-service's internal endpoint through this interface,
// GET /internal/v1/channels/{id}/send-permission, and adds a local TTL cache on the gateway side
// (high-frequency sends hit the cache with zero round trips). The real implementation and the mock are interchangeable; the check logic stays unchanged as a whole.
type SendPermSource interface {
	// CheckSend returns (allowed, reason). When allowed=false, reason is a machine-readable rejection reason
	// (passed through as ["OK", id, false, "blocked: <reason>"]). A non-nil err wraps errSendPermUnavailable (the
	// channel service could not answer: network error, timeout, 5xx, unparsable response, open breaker) or
	// errSendPermRejected (it answered, but not with a usable decision: 4xx, non-zero code, denial without reason).
	// A rejection is always a denial; what the caller does when the service is unavailable is GW_SEND_PERM_ON_ERROR.
	CheckSend(ctx context.Context, channelID, pubkey string) (allowed bool, reason string, err error)
}

var (
	// errSendPermUnavailable: the channel service could not answer. Counts for the breaker; the caller applies
	// GW_SEND_PERM_ON_ERROR (deny by default).
	errSendPermUnavailable = errors.New("sendperm: unavailable")
	// errSendPermRejected: the channel service answered, but not with a usable decision. A denial, never counted
	// by the breaker (a sender must not be able to open the breaker with requests the service answers).
	errSendPermRejected = errors.New("sendperm: rejected")
)

// Reasons sent to the client as ["OK", id, false, "blocked: <reason>"] when no business reason exists.
const (
	sendPermUnavailableReason = "channel permission check unavailable"
	sendPermRejectedReason    = "channel permission check rejected"
	sendPermInvalidReason     = "invalid channel id"
)

// isChannelID reports whether s has the shape of a channel id (lower-case 64-hex, the channel service's ids). Anything
// else cannot be a channel and is refused without calling the channel service.
func isChannelID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// withoutURL drops the request URL from a net/http error: the URL carries the sender's public key in its query, and
// the error text is logged.
func withoutURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}

// ---- HTTP implementation ----

// httpSendPermSource calls the channel-service internal endpoint for the send check.
type httpSendPermSource struct {
	baseURL string
	httpc   *http.Client
}

// newHTTPSendPermSource builds the HTTP implementation. An empty baseURL returns nil (the caller uses that to leave the check disabled).
func newHTTPSendPermSource(baseURL string, timeout time.Duration) *httpSendPermSource {
	if baseURL == "" {
		return nil
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	// A custom Transport, to avoid sharing the connection pool with http.DefaultTransport (sending is a hot path;
	// a cache-miss origin call competing with the default client for connections would cause P99 jitter).
	transport := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
	return &httpSendPermSource{
		baseURL: baseURL,
		httpc:   &http.Client{Timeout: timeout, Transport: transport},
	}
}

func (s *httpSendPermSource) CheckSend(ctx context.Context, channelID, pubkey string) (bool, string, error) {
	if channelID == "" || pubkey == "" {
		return false, "", fmt.Errorf("%w: channelID/pubkey required", errSendPermRejected)
	}
	// Route and response shape come from the authoritative go-common/sendperm contract; no local definitions.
	full := s.baseURL + sendperm.Path(channelID, pubkey)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, full, nil)
	if err != nil {
		return false, "", fmt.Errorf("%w: build request: %v", errSendPermRejected, withoutURL(err))
	}
	resp, err := s.httpc.Do(req)
	if err != nil {
		return false, "", fmt.Errorf("%w: http do: %v", errSendPermUnavailable, withoutURL(err))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return false, "", fmt.Errorf("%w: read body: %v", errSendPermUnavailable, withoutURL(err))
	}
	switch {
	case resp.StatusCode >= 500:
		return false, "", fmt.Errorf("%w: status=%d", errSendPermUnavailable, resp.StatusCode)
	case resp.StatusCode != http.StatusOK:
		return false, "", fmt.Errorf("%w: status=%d", errSendPermRejected, resp.StatusCode)
	}
	var parsed sendperm.Response
	if err := json.Unmarshal(body, &parsed); err != nil {
		return false, "", fmt.Errorf("%w: parse json: %v", errSendPermUnavailable, err)
	}
	switch {
	case parsed.Code != 0:
		// A well-formed answer: a definite decision (deny), not a transport failure.
		return false, "", fmt.Errorf("%w: api code=%d", errSendPermRejected, parsed.Code)
	case !parsed.Data.Allowed && parsed.Data.Reason == "":
		return false, "", fmt.Errorf("%w: denied without reason", errSendPermRejected)
	}
	return parsed.Data.Allowed, parsed.Data.Reason, nil
}

// ---- Circuit-breaker decorator ----

const (
	// breakerFailThreshold: the breaker opens after this many consecutive upstream failures.
	breakerFailThreshold = 5
	// breakerCooldown: how long the breaker stays open; when it elapses, one probe request is let through (half-open).
	breakerCooldown = 30 * time.Second
)

// errBreakerOpen is the fast-fail returned while the breaker is open. It is an
// unavailable answer: the caller (checkChannelSend) denies the event unless
// GW_SEND_PERM_ON_ERROR=allow, so an open breaker never turns the check off by
// default. It skips origin calls that are doomed to time out, protecting the
// upstream hot path (P7). Counted separately from real origin failures
// (SendPermBreakerOpen).
var errBreakerOpen = fmt.Errorf("%w: circuit breaker open", errSendPermUnavailable)

// breakerSendPermSource wraps the underlying source with a circuit breaker:
// consecutive transport failures (errSendPermUnavailable) >= threshold open it;
// while open, calls return errBreakerOpen immediately; after the cooldown exactly
// one probe is let through (half-open) — probe success closes it, probe failure
// re-opens it. Every answer of the channel service (allow, deny, a rejection such
// as a non-zero code) resets the count, so a sender cannot open the breaker with
// requests the service answers; a call the caller abandoned (its context was
// canceled, e.g. the client went away) is not counted either.
type breakerSendPermSource struct {
	inner SendPermSource

	mu          sync.Mutex
	consecFails int       // consecutive failures while closed
	openUntil   time.Time // zero = closed; non-zero = cooldown deadline of the open/half-open phase
	probing     bool      // whether a probe is already in flight during half-open
}

func newBreakerSendPermSource(inner SendPermSource) *breakerSendPermSource {
	return &breakerSendPermSource{inner: inner}
}

func (b *breakerSendPermSource) CheckSend(ctx context.Context, channelID, pubkey string) (bool, string, error) {
	b.mu.Lock()
	now := time.Now()
	if !b.openUntil.IsZero() && now.Before(b.openUntil) {
		b.mu.Unlock()
		return false, "", errBreakerOpen
	}
	wasProbe := false
	if !b.openUntil.IsZero() {
		// Cooldown elapsed -> half-open: let exactly one probe through; everything else still fast-fails.
		if b.probing {
			b.mu.Unlock()
			return false, "", errBreakerOpen
		}
		b.probing = true
		wasProbe = true
	}
	b.mu.Unlock()

	allowed, reason, err := b.inner.CheckSend(ctx, channelID, pubkey)

	b.mu.Lock()
	defer b.mu.Unlock()
	if wasProbe {
		b.probing = false
	}
	if err != nil && !errors.Is(err, errSendPermRejected) {
		// Only transport failures count (anything not marked as a rejection),
		// timeouts included (timeouts are what drag down the hot path). A call the
		// caller canceled says nothing about the channel service: neither counted
		// nor deciding a probe.
		if errors.Is(ctx.Err(), context.Canceled) {
			return false, "", err
		}
		if wasProbe {
			// Probe failed -> re-open immediately.
			b.openUntil = time.Now().Add(breakerCooldown)
		} else {
			b.consecFails++
			if b.consecFails >= breakerFailThreshold {
				b.openUntil = time.Now().Add(breakerCooldown)
				b.consecFails = 0
				slog.Warn("send permission: circuit breaker open, channel service unavailable",
					"consecutive_failures", breakerFailThreshold, "cooldown", breakerCooldown.String())
			}
		}
		return false, "", err
	}
	// Only a successful probe may close the breaker. A non-probe success can be a
	// late response that was already in flight before the breaker opened (slow
	// request sent, then other calls tripped the breaker) — it proves nothing
	// about upstream recovery, and closing on it would defeat the breaker with
	// zero cooldown. Non-probe successes only reset the failure counter.
	// A rejection (err wraps errSendPermRejected) is an answer too: the service is available.
	if wasProbe {
		slog.Info("send permission: circuit breaker closed, probe succeeded")
		b.openUntil = time.Time{}
	}
	b.consecFails = 0
	return allowed, reason, err
}

// ---- TTL cache decorator ----

// permResult is a cache entry.
type permResult struct {
	allowed bool
	reason  string
	expire  time.Time
}

// cachedSendPermSource wraps the underlying source in an in-process TTL cache.
// Member changes are low-frequency and sends are high-frequency: a cache hit costs zero network round trips. A short TTL is the safeguard
// (after leaving/mute/block, sending is still possible within a very short window of ≤TTL seconds, acceptable for the business; there is no exact invalidation).
type cachedSendPermSource struct {
	inner SendPermSource
	ttl   time.Duration
	mu    sync.Mutex
	cache map[string]permResult // key = channelID + "|" + pubkey
}

func newCachedSendPermSource(inner SendPermSource, ttl time.Duration) *cachedSendPermSource {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	return &cachedSendPermSource{
		inner: inner,
		ttl:   ttl,
		cache: make(map[string]permResult),
	}
}

func permCacheKey(channelID, pubkey string) string { return channelID + "|" + pubkey }

func (c *cachedSendPermSource) CheckSend(ctx context.Context, channelID, pubkey string) (bool, string, error) {
	key := permCacheKey(channelID, pubkey)
	now := time.Now()

	c.mu.Lock()
	if r, ok := c.cache[key]; ok && now.Before(r.expire) {
		c.mu.Unlock()
		return r.allowed, r.reason, nil
	}
	c.mu.Unlock()

	allowed, reason, err := c.inner.CheckSend(ctx, channelID, pubkey)
	if err != nil {
		return false, "", err // errors are not cached; the caller decides (checkChannelSend)
	}

	c.mu.Lock()
	c.cache[key] = permResult{allowed: allowed, reason: reason, expire: now.Add(c.ttl)}
	c.mu.Unlock()
	return allowed, reason, nil
}
