package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/redis/go-redis/v9"
	"go.uber.org/fx"
)

// DefaultChannelDBSchema is the default schema that holds the channel_members table.
// It is the value in use on the mosavi side, so deployments that do not set GW_CHANNEL_DB_SCHEMA keep their behaviour.
const DefaultChannelDBSchema = "mosavi_channel"

// DefaultClientMaxFrameBytes is the default of GW_CLIENT_MAX_FRAME_BYTES: well above the largest frame the apps send
// (Nostr REQ / EVENT / EVENTS frames of a few KiB to a few hundred KiB; media goes to object storage, not over the socket).
const DefaultClientMaxFrameBytes = 4 << 20

// Env is the runtime configuration of ws-gateway.
type Env struct {
	// LogLevel (LOG_LEVEL: debug, info, warn or error; default info) and LogFormat (LOG_FORMAT: json or text, default
	// json) are the effective log settings, applied by SetupLogging before anything else logs.
	LogLevel  string
	LogFormat string

	// Listen is the address the gateway listens on for downstream clients.
	Listen string
	// RelayURL is the ws address of the upstream nostr relay. In ws and shadow mode each client connection opens one
	// WebSocket to it and nostr allow-list frames (["REQ", ["EVENT", ["EVENTS", ["CLOSE", ["COUNT", ["AUTH) are forwarded there;
	// local mode does not use it.
	RelayURL string
	// SBURL is the ws address of the upstream Switchboard. Each client connection opens one WebSocket to it; every frame
	// that is not a nostr allow-list frame (JSON objects, other arrays, text ping / SyncCall) is forwarded there.
	SBURL string

	// UpstreamPingInterval is the heartbeat ping interval of upstream connections.
	UpstreamPingInterval time.Duration
	// UpstreamDeadline is the read timeout of upstream connections (dead if no frame at all, pong included, is read). Should be slightly more than 2×ping.
	UpstreamDeadline time.Duration
	// UpstreamReconnectBackoff is the starting point of the upstream reconnect backoff (exponential, capped internally).
	UpstreamReconnectBackoff time.Duration

	// ClientWriteTimeout bounds every single write to a client connection
	// so that a peer that stops reading fails the write instead of
	// blocking the connection's writer forever. 0 uses the transport
	// default (10s). Raise it for clients on very slow links.
	ClientWriteTimeout time.Duration

	// DrainTimeout bounds the graceful drain on shutdown: existing
	// clients are closed staggered over this window so they re-dial other
	// instances gradually (no reconnect storm on rolling restarts). Must fit
	// inside the container stop timeout and the fx stop timeout (15s default).
	DrainTimeout time.Duration

	// AcceptRate / AcceptBurst rate-limit new client connections per instance
	// (token bucket): a reconnect wave after an outage or deploy is
	// absorbed at this pace instead of hitting relay/SB all at once. Excess
	// dials get 503 before the upgrade. AcceptRate <= 0 disables the limit.
	AcceptRate  int
	AcceptBurst int

	// ClientMaxFrameBytes (GW_CLIENT_MAX_FRAME_BYTES, default 4 MiB) is the largest client frame the gateway reads; a
	// larger one closes the connection with 1009 (message too big) before it is read. <= 0 = the default.
	ClientMaxFrameBytes int
	// ClientFrameRate / ClientFrameBurst (GW_CLIENT_FRAME_RATE, default 50 per second; GW_CLIENT_FRAME_BURST, default
	// 200) limit the frames one client connection may send (token bucket). Above the rate the connection's read loop
	// waits, so nothing is dropped: the client is slowed down. ClientFrameRate <= 0 disables the limit.
	ClientFrameRate  int
	ClientFrameBurst int
	// SBMaxFrameBytes (GW_SB_MAX_FRAME_BYTES, default 256 KiB) is the largest frame forwarded to Switchboard, which
	// writes every client frame into a shared Redis stream. A larger one closes the client with 1009. Keep it at or
	// below Switchboard's [Limits] MaxFrameBytes. <= 0 = no gateway-side bound (Switchboard's own limit still applies).
	SBMaxFrameBytes int
	// ReqCacheMaxSubs / ReqCacheMaxBytes (GW_REQ_CACHE_MAX_SUBS, default 256; GW_REQ_CACHE_MAX_BYTES, default 1 MiB)
	// bound the per-connection cache of active REQs that is replayed after a relay reconnect (ws / shadow mode). A new
	// REQ that does not fit is forwarded but not replayed. <= 0 = the default.
	ReqCacheMaxSubs  int
	ReqCacheMaxBytes int

	// ClientPingInterval is the interval at which the gateway pings downstream clients.
	//
	// The gateway is a 1:1 pass-through middle layer: the upstream relay does ping its client every 30s, but that ping
	// terminates on the gateway↔relay upstream connection (consumed by the gateway's upstream handler) and never reaches the real client.
	// If nothing keeps the client↔gateway leg alive, the load balancer drops it once it is idle longer than the load balancer idle timeout (60s)
	// (seen as the client "disconnecting by itself while still in the foreground"). So the gateway must ping downstream clients periodically itself.
	// Default 30s: matches the relay's pingPeriod and is well below the 60s load balancer timeout.
	ClientPingInterval time.Duration

	// ChannelAggMode selects the channel aggregate subscription implementation (rollout switch; legacy is removed once stable):
	//   "legacy" (default): reads the channel database directly (GW_CHANNEL_DB_*) + refresh triggered by channel-chat frames
	//     in the SB downlink and in business pushes.
	//   "watch": calls the channel-service watch endpoint; does not read the database, sniff the downlink or open a channel database connection.
	// Process-level switch: each connection uses one path for its whole lifetime, the two never coexist.
	ChannelAggMode string

	// ChannelDBDSN is the Postgres DSN of the channel database (for the table's schema see ChannelDBSchema); legacy mode only.
	// Aggregate subscription uses the DB as SOT: the gateway reads channel_members across schemas to get a pubkey's channel set
	// (copying the raw SQL pattern of Mosavi-Api-Service inbox). Empty → aggregate subscription disabled (a channel-agg- REQ is handled like any other REQ).
	// Note: this turns the gateway from "pure forwarding without a DB" into one holding a DB connection, an intentional architecture change.
	ChannelDBDSN string

	// ChannelDBSchema is the Postgres schema that holds the channel_members table.
	// The database structure is the same but the schema name differs per system (mosavi uses mosavi_channel, a new system may pick another),
	// so it is configurable instead of hard-coded in SQL. Empty → DefaultChannelDBSchema.
	// With a schema that does not exist the table probe fails → aggregate subscription is degraded, startup is not blocked.
	ChannelDBSchema string

	// ChannelServiceBaseURL is the internal base URL of channel-service (scheme://host:port, no path, e.g. http://127.0.0.1:8200),
	// used by the channel send-permission check to call GET /internal/v1/channels/{id}/send-permission at the origin, and in watch mode
	// for POST /internal/v1/channel-subscriptions/watch.
	// Empty → send check disabled (channel EVENTs degrade to pass-through, safe for gradual rollout); watch mode answers
	// aggregate REQs with a "channel subscription unavailable" NOTICE.
	ChannelServiceBaseURL string
	// SendPermTimeout is the HTTP timeout of the send-check origin call (cache miss path).
	SendPermTimeout time.Duration
	// SendPermCacheTTL is the local cache TTL of send-check results.
	//   <=0 (default): no cache, every channel EVENT is checked at the origin in real time (avoids missed blocks caused by lagging state tightening; correctness first).
	//   >0: enables the local TTL cache (zero round trips on the hot path when hit, at the cost of a lag window of ≤TTL seconds for state tightening).
	//   Set >0 after launch only if the origin call becomes a performance bottleneck.
	SendPermCacheTTL time.Duration
	// SendPermAllowOnError (GW_SEND_PERM_ON_ERROR): what happens to a channel EVENT whose send permission cannot be
	// checked (channel service unreachable, timeout, 5xx, unparsable answer, open breaker, no sender pubkey).
	//   deny (default): refused with ["OK", id, false, "blocked: channel permission check unavailable"].
	//   allow: let through (explicit opt-in; while the breaker is open every channel message then passes unchecked).
	// Any other value is treated as deny with a warning. Answers of the channel service are always definite: a
	// non-zero code or a 4xx is a denial and never counts toward the breaker.
	SendPermAllowOnError bool

	// SBEager controls when the SB upstream is established.
	//   true (default): the SB upstream is opened as soon as the client connects, so Switchboard sees the user online
	//     (and emits its online / offline events) for the whole life of the client connection.
	//   false: lazy, SB is opened only when the first non-nostr frame arrives; until then Switchboard does not see the user.
	// Business pushes do not depend on this: they arrive through the push shard streams (PushRedisURL).
	SBEager bool

	// DebugPayload, when true, writes one DEBUG line per frame with its direction, source and size (never its
	// content); visible only with LOG_LEVEL=debug. Off by default (one line per frame). GW_DEBUG_PAYLOAD=1 turns it on.
	DebugPayload bool

	// BotPrivateKey is the bot private key (hex), used to NIP44v2-decrypt the handshake header X-Content-ek and extract the session AES key
	// (WS link encryption). Reuses the group-bot identity (injected from the secret store).
	// Empty → cannot decrypt, encryption is forced down to off (safe for gradual rollout, see EncryptionMode).
	BotPrivateKey string

	// EncryptionMode controls WS link encryption:
	//   "off"      : no encryption at all, X-Content-ek is ignored (local/fallback).
	//   "optional" : X-Content-ek present and the key can be extracted → encrypted session; absent → plaintext session;
	//                present but not decryptable → the handshake is rejected (gradual rollout).
	//   "required" : X-Content-ek must be present and decryptable, otherwise the handshake is rejected.
	// When BotPrivateKey is empty this is always treated as off regardless of the value (so a misconfiguration cannot reject every connection).
	EncryptionMode string

	// NostrLinkMode selects the nostr link implementation (three-position rollout switch):
	//   "ws" (default): as today - one relay ws per connection, pass-through. None of the new components start.
	//   "shadow"    : the ws link serves clients as usual; subscription index + broadcast stream consumption run alongside idly, only reconciling and recording metrics, never delivering.
	//   "local"     : subscription matching and delivery happen locally in the gateway (subindex + consumer), uplink goes over the relay's internal HTTP,
	//                 and the per-session relay ws is retired.
	// An invalid value fails startup (never a silent downgrade).
	NostrLinkMode string

	// RedisAddr is the address (host:port) of the Redis holding the broadcast stream. Required for shadow/local.
	RedisAddr string
	// RedisTLS, when true, connects to Redis over TLS (managed Redis in-transit encryption).
	RedisTLS bool
	// RedisPassword is the Redis AUTH password (injected via the secret store); empty = no authentication.
	RedisPassword string
	// NostrStream is the key name of the relay's fan-out broadcast stream; must match NOSTR_RELAY_STREAM_NAME on the relay side.
	NostrStream string

	// RelayHTTPBaseURL is the base address of the relay's internal HTTP (with port, no path); required for local.
	RelayHTTPBaseURL string
	// RelayHTTPSecret is the shared secret for /internal/v1/* (NOSTR_RELAY_INTERNAL_SECRET on the relay side);
	// required for local; injected via the secret store.
	RelayHTTPSecret string
	// RelayPublishTimeout bounds the total time of one events/batch/count/req-accept call.
	RelayPublishTimeout time.Duration
	// RelayQueryTimeout bounds the total time of one /query history call.
	RelayQueryTimeout time.Duration
	// HonorRewrittenFilters (GW_HONOR_REWRITTEN_FILTERS, default on): in local mode, when the req-accept response has
	// rewritten=true, the filters returned by the relay are used to register the local index and build the history query
	// (the relay's admission rewrite, e.g. NOSTR_RELAY_EXPOSURE_MODE=enforce narrowing a REQ to what the requester may see).
	// Off (explicit off / 0 / false / no) indexes the client's original filters, so live events the relay meant to hide are
	// delivered; a warning is logged at start-up. Any other value stops start-up.
	HonorRewrittenFilters bool

	// DedupGrace is how long the history/live handover dedup set is kept after EOSE (bounded best-effort dedup;
	// duplicates are allowed outside the grace period, with the client's idempotency on event.id as the fallback).
	DedupGrace time.Duration
	// DedupCap is the maximum number of entries in each subscription's dedup set (in effect throughout, history phase included; on overflow the oldest is evicted and counted).
	DedupCap int

	// PushRedisURL is the Redis holding the business push shard stream and the gateway registry (go-common pushstream), in the form
	// rediss://:<password>@<host>:6379/<db>. It must be the same database the producing side's switchboard SDK uses
	// (i.e. SB's SwitchboardDB). Empty → the whole pipeline is off: clients then receive only what arrives on their relay
	// and SB links, and pushes the services write to the shard streams are not delivered.
	PushRedisURL string
	// PushClaim: whether this instance claims shards (consumer group + lease). Set false on an instance that shares the shard streams and
	// registry with another set of instances: it only receives pushes forwarded for its own clients and does not consume their shards.
	PushClaim bool
	// PushLeaseTTL is the shard lease TTL (0 → 15s); the other timings derive from it. Only shortened in tests, not read from env.
	PushLeaseTTL time.Duration
	// PushCloseGrace is the wait before closing connections by login (0 → delivery.CloseGrace). Only shortened in tests, not read from env.
	PushCloseGrace time.Duration
}

// SetupLogging applies LOG_LEVEL and LOG_FORMAT to the logger (slog.Default(), which the standard log package also
// writes through). main calls it first, so every later line, start-up warnings included, has the configured level.
func SetupLogging() {
	if err := logging.Setup(os.Getenv("LOG_LEVEL"), os.Getenv("LOG_FORMAT")); err != nil {
		slog.Warn("config: invalid log setting", "err", err)
	}
	redis.SetLogger(logging.NewRedisLogger()) // go-redis's own lines: leveled, rate-limited, without addresses
}

// NewEnv loads the configuration from environment variables. The defaults match a relay and Switchboard on their default ports
// on the same host (relay 7447, Switchboard 8017).
func NewEnv() Env {
	e := newEnv()
	slog.Info("config: loaded",
		"listen", e.Listen,
		"relay_url", logmask.URL(e.RelayURL),
		"sb_url", logmask.URL(e.SBURL),
		"nostr_link_mode", e.NostrLinkMode,
		"channel_agg_mode", e.ChannelAggMode,
		"encryption_mode", e.EncryptionMode,
		"push", e.PushRedisURL != "",
		"log_level", e.LogLevel,
		"log_format", e.LogFormat,
	)
	return e
}

func newEnv() Env {
	logLevel, logFormat := logging.Effective()
	return Env{
		LogLevel:                 logLevel,
		LogFormat:                logFormat,
		Listen:                   env("GW_LISTEN", "127.0.0.1:9000"),
		RelayURL:                 env("GW_RELAY_URL", "ws://127.0.0.1:7447/"),
		SBURL:                    env("GW_SB_URL", "ws://127.0.0.1:8017/chat-call/ws"),
		UpstreamPingInterval:     15 * time.Second,
		UpstreamDeadline:         40 * time.Second,
		UpstreamReconnectBackoff: 200 * time.Millisecond,
		DrainTimeout:             envDuration("GW_DRAIN_TIMEOUT", 12*time.Second),
		ClientWriteTimeout:       envDuration("GW_CLIENT_WRITE_TIMEOUT", 0),
		AcceptRate:               envInt("GW_ACCEPT_RATE", 200),
		AcceptBurst:              envInt("GW_ACCEPT_BURST", 400),
		ClientPingInterval:       envDuration("GW_CLIENT_PING_INTERVAL", 30*time.Second),
		ClientMaxFrameBytes:      envInt("GW_CLIENT_MAX_FRAME_BYTES", DefaultClientMaxFrameBytes),
		ClientFrameRate:          envInt("GW_CLIENT_FRAME_RATE", 50),
		ClientFrameBurst:         envInt("GW_CLIENT_FRAME_BURST", 200),
		SBMaxFrameBytes:          envInt("GW_SB_MAX_FRAME_BYTES", 256<<10),
		ReqCacheMaxSubs:          envInt("GW_REQ_CACHE_MAX_SUBS", 256),
		ReqCacheMaxBytes:         envInt("GW_REQ_CACHE_MAX_BYTES", 1<<20),
		ChannelAggMode:           channelAggMode(),
		ChannelDBDSN:             channelDBDSN(),
		ChannelDBSchema:          env("GW_CHANNEL_DB_SCHEMA", DefaultChannelDBSchema),
		ChannelServiceBaseURL:    env("GW_CHANNEL_SERVICE_BASE_URL", ""),
		SendPermTimeout:          envDuration("GW_SEND_PERM_TIMEOUT", 2*time.Second),
		SendPermCacheTTL:         envDuration("GW_SEND_PERM_CACHE_TTL", 0), // no cache by default (see the field comment)
		SendPermAllowOnError:     sendPermAllowOnError(),
		SBEager:                  envBool("GW_SB_EAGER", true),
		DebugPayload:             envBool("GW_DEBUG_PAYLOAD", false),
		BotPrivateKey:            mustBotPrivateKey(),
		EncryptionMode:           encryptionMode(),
		PushRedisURL:             os.Getenv("GW_PUSH_REDIS_URL"),
		PushClaim:                envBool("GW_PUSH_CLAIM", true),
		NostrLinkMode:            mustNostrLinkMode(),
		RedisAddr:                env("GW_REDIS_ADDR", ""),
		RedisTLS:                 envBool("GW_REDIS_TLS", false),
		RedisPassword:            os.Getenv("GW_REDIS_PASSWORD"),
		NostrStream:              env("GW_NOSTR_STREAM", "nostr:events"),
		RelayHTTPBaseURL:         env("GW_RELAY_HTTP_BASE_URL", ""),
		RelayHTTPSecret:          os.Getenv("GW_RELAY_HTTP_SECRET"),
		RelayPublishTimeout:      envDuration("GW_RELAY_PUBLISH_TIMEOUT", 5*time.Second),
		RelayQueryTimeout:        envDuration("GW_RELAY_QUERY_TIMEOUT", 8*time.Second),
		HonorRewrittenFilters:    mustHonorRewrittenFilters(),
		DedupGrace:               envDuration("GW_DEDUP_GRACE", 10*time.Second),
		DedupCap:                 envInt("GW_DEDUP_CAP", 1024),
	}
}

// nostrLinkMode parses GW_NOSTR_LINK_MODE; only ws / shadow / local are accepted.
func nostrLinkMode() (string, error) {
	switch v := env("GW_NOSTR_LINK_MODE", "ws"); v {
	case "ws", "shadow", "local":
		return v, nil
	default:
		return "", fmt.Errorf("invalid GW_NOSTR_LINK_MODE=%q (want ws, shadow or local)", v)
	}
}

func mustNostrLinkMode() string {
	v, err := nostrLinkMode()
	if err != nil {
		logging.Fatal("config: invalid setting", "err", err)
	}
	return v
}

// validateNostrLink checks the settings each mode requires at startup; the assembly layer calls it after NewEnv and fatals.
// Missing configuration must be stopped at startup (a silent downgrade = an instance that looks healthy but drops every subscription message).
func validateNostrLink(e Env) error {
	switch e.NostrLinkMode {
	case "shadow":
		if e.RedisAddr == "" {
			return fmt.Errorf("nostr link mode shadow requires GW_REDIS_ADDR")
		}
	case "local":
		if e.RedisAddr == "" {
			return fmt.Errorf("nostr link mode local requires GW_REDIS_ADDR")
		}
		if e.RelayHTTPBaseURL == "" {
			return fmt.Errorf("nostr link mode local requires GW_RELAY_HTTP_BASE_URL")
		}
		if e.RelayHTTPSecret == "" {
			return fmt.Errorf("nostr link mode local requires GW_RELAY_HTTP_SECRET")
		}
	}
	return nil
}

// ValidateNostrLink is the fatal wrapper of validateNostrLink, for the assembly layer to call early at startup.
func ValidateNostrLink(e Env) {
	if err := validateNostrLink(e); err != nil {
		logging.Fatal("config: incomplete nostr link configuration", "err", err)
	}
}

// sendPermAllowOnError parses GW_SEND_PERM_ON_ERROR: deny (default) | allow. Any other value is deny, with a warning
// (the safe side of a security switch).
func sendPermAllowOnError() bool {
	switch v := strings.ToLower(strings.TrimSpace(os.Getenv("GW_SEND_PERM_ON_ERROR"))); v {
	case "", "deny":
		return false
	case "allow":
		slog.Warn("config: GW_SEND_PERM_ON_ERROR=allow: channel messages are let through unchecked whenever the channel service cannot answer")
		return true
	default:
		slog.Warn("config: GW_SEND_PERM_ON_ERROR is not deny or allow; using deny", "value", v)
		return false
	}
}

// honorRewrittenFilters parses GW_HONOR_REWRITTEN_FILTERS: unset = on; on / 1 / true / yes = on; off / 0 / false / no =
// off. Any other value is an error, so a typo cannot silently turn the narrowing off.
func honorRewrittenFilters() (bool, error) {
	switch v := strings.ToLower(strings.TrimSpace(os.Getenv("GW_HONOR_REWRITTEN_FILTERS"))); v {
	case "", "on", "1", "true", "yes":
		return true, nil
	case "off", "0", "false", "no":
		return false, nil
	default:
		return false, fmt.Errorf("invalid GW_HONOR_REWRITTEN_FILTERS=%q (want on or off)", v)
	}
}

func mustHonorRewrittenFilters() bool {
	v, err := honorRewrittenFilters()
	if err != nil {
		logging.Fatal("config: invalid setting", "err", err)
	}
	if !v {
		slog.Warn("config: GW_HONOR_REWRITTEN_FILTERS is off: in local mode live events are matched against the client's original filters even when the relay narrowed them, so events the relay meant to hide are delivered")
	}
	return v
}

// secp256k1Order is the order n of the secp256k1 group: a private key k is valid when 0 < k < n.
var secp256k1Order, _ = new(big.Int).SetString("fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141", 16)

// checkPrivateKey reports whether s is a usable secp256k1 private key: 64 hex characters with 0 < k < n. The errors never
// contain the key (the crypto libraries' own error texts quote it, so a bad key is stopped here, at start-up).
func checkPrivateKey(s string) error {
	if len(s) != 64 {
		return errors.New("must be 64 hex characters")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return errors.New("must be 64 hex characters")
	}
	if k := new(big.Int).SetBytes(b); k.Sign() == 0 || k.Cmp(secp256k1Order) >= 0 {
		return errors.New("is not a valid secp256k1 private key (0 < k < n)")
	}
	return nil
}

// mustBotPrivateKey reads GW_BOT_PRIVATE_KEY: empty = link encryption off; a configured key that cannot be used stops
// start-up instead of failing every encrypted handshake later.
func mustBotPrivateKey() string {
	v := os.Getenv("GW_BOT_PRIVATE_KEY")
	if v == "" {
		return ""
	}
	if err := checkPrivateKey(v); err != nil {
		logging.Fatal("config: invalid GW_BOT_PRIVATE_KEY", "err", err)
	}
	return v
}

// encryptionMode parses GW_ENCRYPTION_MODE; only off/optional/required are accepted, anything else (unset included) defaults to off.
// Note: the forced downgrade when BotPrivateKey is empty is handled in one place on the gateway side, not here.
func encryptionMode() string {
	switch os.Getenv("GW_ENCRYPTION_MODE") {
	case "optional":
		return "optional"
	case "required":
		return "required"
	default:
		return "off"
	}
}

func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	switch v {
	case "":
		return def
	case "0", "false", "FALSE", "no":
		return false
	default:
		return true
	}
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
		slog.Warn("config: value is not an integer; using the default", "key", key, "value", v, "default", def)
	}
	return def
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// channelAggMode parses GW_CHANNEL_AGG_MODE: only legacy / watch are accepted, any other value fails startup, so a misconfiguration cannot silently fall back to legacy.
func channelAggMode() string {
	switch v := env("GW_CHANNEL_AGG_MODE", "legacy"); v {
	case "legacy", "watch":
		return v
	default:
		logging.Fatal("config: invalid GW_CHANNEL_AGG_MODE (want legacy or watch)", "value", v)
		return ""
	}
}

// channelDBDSN resolves the channel database DSN. Two sources (in priority order):
//  1. GW_CHANNEL_DB_DSN: a ready-made full DSN (convenient for local debugging).
//  2. Assembled from fields: GW_CHANNEL_DB_{HOST,PORT,NAME,USER,PASSWORD,SSLMODE}.
//     Used for container platform deployments - the password is injected via the secret store (never a plaintext env),
//     the other non-sensitive fields are ordinary env. An empty HOST means not configured and returns "" (aggregate subscription disabled).
func channelDBDSN() string {
	if dsn := os.Getenv("GW_CHANNEL_DB_DSN"); dsn != "" {
		return dsn
	}
	host := os.Getenv("GW_CHANNEL_DB_HOST")
	if host == "" {
		return ""
	}
	return buildChannelDBDSN(host, env("GW_CHANNEL_DB_PORT", "5432"), env("GW_CHANNEL_DB_NAME", "mosavi"),
		os.Getenv("GW_CHANNEL_DB_USER"), os.Getenv("GW_CHANNEL_DB_PASSWORD"), env("GW_CHANNEL_DB_SSLMODE", "require"))
}

// buildChannelDBDSN builds the postgres:// URL with url.URL, so that any character of the user or the password
// (@ / ? % : and spaces included) is escaped correctly and round-trips through the driver's URL parsing.
func buildChannelDBDSN(host, port, name, user, pass, sslmode string) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, pass),
		Host:     net.JoinHostPort(host, port),
		Path:     "/" + name,
		RawQuery: url.Values{"sslmode": []string{sslmode}}.Encode(),
	}
	return u.String()
}

// envDuration reads an environment variable in time.Duration form (e.g. "30s"). Uses def when parsing fails or it is unset.
func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		slog.Warn("config: value is not a duration (e.g. 30s); using the default", "key", key, "value", v, "default", def)
		return def
	}
	return d
}

// Module provides Env to the fx container.
func Module() fx.Option {
	return fx.Module("config", fx.Provide(NewEnv))
}
