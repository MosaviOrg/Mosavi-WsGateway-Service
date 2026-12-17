package ingress

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/lib/pq" // postgres driver (aligned with Mosavi-Api-Service) + QuoteIdentifier

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
)

// ChannelSource provides "the set of channels a pubkey is currently in".
//
// Aggregate subscription has the gateway build channel subscriptions by pubkey on the client's behalf, and needs this data to fill
// the #p of the REQ filter. The source of truth is the channel service's mosavi_channel.channel_members; ideally
// the gateway would not read the schema directly but go to the origin through this interface (see docs/design/channel-aggregate-subscription.md §7).
// This interface decouples "where to fetch from" from the aggregate subscription alternation logic:
// the real implementation (dbChannelSource, which reads the table in legacy mode) and the mock implementation are interchangeable,
// the alternation logic stays unchanged as a whole.
//
// The returned channelID is the channel routing value (the ["p", "<channelId>"] tag of kind=4001 events).
type ChannelSource interface {
	// GetChannels returns the set of channels the pubkey is currently in (left_at IS NULL).
	// Order is not guaranteed; callers use it with set semantics.
	GetChannels(ctx context.Context, pubkey string) ([]string, error)
}

// mockChannelSource is an in-memory implementation for development/tests: each pubkey's channel set can be injected,
// and changed dynamically in tests (simulating join/leave). It can be replaced once the real Mosavi-Api-Service implementation lands.
type mockChannelSource struct {
	mu       sync.Mutex
	channels map[string][]string // pubkey → channel set
}

func newMockChannelSource() *mockChannelSource {
	return &mockChannelSource{channels: map[string][]string{}}
}

func (m *mockChannelSource) GetChannels(_ context.Context, pubkey string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	src := m.channels[pubkey]
	out := make([]string, len(src)) // copy, so callers cannot modify the internal slice
	copy(out, src)
	return out, nil
}

// set overwrites a pubkey's channel set (for tests: simulates the new full set after a member change).
func (m *mockChannelSource) set(pubkey string, channels []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]string, len(channels))
	copy(cp, channels)
	m.channels[pubkey] = cp
}

// channelMembersQuery builds the SQL that reads the channel members table across schemas, fetching the set of channels a pubkey is currently in
// (left_at IS NULL). It copies the SOT of Mosavi-Api-Service inbox: <schema>.channel_members,
// where the column is pubkey (not user_pubkey).
//
// schema is an identifier, not a value, so it cannot use a $1 placeholder and has to be concatenated into the SQL - hence it goes through pq.QuoteIdentifier
// before concatenation: that escapes inner double quotes and quotes the whole thing, so concatenation injection does not work here.
// The cost is that the schema name becomes case-sensitive, which does not matter for all-lowercase names such as mosavi_channel.
func channelMembersQuery(schema string) string {
	return fmt.Sprintf(
		`SELECT channel_id FROM %s.channel_members WHERE pubkey = $1 AND left_at IS NULL`,
		pq.QuoteIdentifier(schema),
	)
}

// dbChannelSource is the DB implementation of ChannelSource: channel_members is the SOT, read directly across schemas
// (copying the database/sql + raw SQL pattern of Mosavi-Api-Service's disappearing_message.go).
// Get it working first; local caching and the like are later optimizations.
type dbChannelSource struct {
	db *sql.DB
	// query is built per schema at construction time, to avoid rebuilding it on every query.
	query string
}

// newDBChannelSource opens a Postgres connection pool from the DSN. An empty dsn returns an error (the caller uses that to leave aggregation disabled).
// An empty schema falls back to config.DefaultChannelDBSchema - so callers that construct config.Env{} directly
// (tests, and paths that do not go through NewEnv) need not each remember to fill it in.
func newDBChannelSource(dsn, schema string) (*dbChannelSource, error) {
	if dsn == "" {
		return nil, fmt.Errorf("channel db dsn is empty")
	}
	if schema == "" {
		schema = config.DefaultChannelDBSchema
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open channel db: %w", err)
	}
	// Conservative pool limit: aggregate subscription queries are low-frequency (at connection setup + on member changes), no large pool needed.
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	db.SetConnMaxIdleTime(5 * time.Minute)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping channel db: %w", err)
	}
	// Probe whether the channel_members table exists. When the table is missing (e.g. the channel service is not migrated yet),
	// aggregate subscription is treated as unavailable → the caller degrades (aggregation disabled, channel-agg- REQ degrades to pass-through),
	// instead of being "fake-enabled" with every query failing and the client getting no response. Once the table exists, restarting the gateway enables it automatically.
	// Here schema is a VALUE, not an identifier, so passing it as $1 is enough and QuoteIdentifier is not needed.
	var exists bool
	const tableProbe = `SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=$1 AND table_name='channel_members')`
	if err := db.QueryRow(tableProbe, schema).Scan(&exists); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("probe channel_members: %w", err)
	}
	if !exists {
		_ = db.Close()
		return nil, fmt.Errorf("table %s.channel_members not found (wrong schema name, or the channel service is not migrated yet)", schema)
	}
	return &dbChannelSource{db: db, query: channelMembersQuery(schema)}, nil
}

func (s *dbChannelSource) GetChannels(ctx context.Context, pubkey string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, s.query, pubkey)
	if err != nil {
		return nil, fmt.Errorf("query channel_members: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var ch string
		if err := rows.Scan(&ch); err != nil {
			return nil, fmt.Errorf("scan channel_id: %w", err)
		}
		out = append(out, ch)
	}
	return out, rows.Err()
}

// Close closes the connection pool.
func (s *dbChannelSource) Close() error { return s.db.Close() }
