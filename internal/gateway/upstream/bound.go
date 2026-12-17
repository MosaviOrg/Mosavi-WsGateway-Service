package upstream

import (
	"log/slog"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"

	"github.com/lxzan/gws"
)

// Snapshot captures the current physical connection, so an old HTTP response cannot be written into the new connection after a reconnect.
func (u *Reconnecting) Snapshot() Link {
	u.mu.Lock()
	defer u.mu.Unlock()
	return &boundLink{owner: u, connection: u.conn}
}

type boundLink struct {
	owner      *Reconnecting
	connection *wsUpstream
}

// watchWriteTimeout is the limit of a single write of an aggregate subscription frame to the Relay.
const watchWriteTimeout = 5 * time.Second

// Send only checks, inside the owner lock, that the bound connection is still the current one; the write happens outside the owner lock (every write has its own deadline).
// If a reconnect happens right after the check, the write still goes to the captured old connection, and the old listener is destroyed with it.
func (b *boundLink) Send(op gws.Opcode, data []byte) error {
	b.owner.mu.Lock()
	live := !b.owner.closed && b.connection != nil && b.owner.conn == b.connection
	b.owner.mu.Unlock()
	if !live {
		return ErrDown
	}
	return b.connection.sendWithin(op, data, watchWriteTimeout)
}

// Close destroys only the captured old connection and never closes the new one by mistake.
func (b *boundLink) Close() {
	if b.connection != nil {
		b.connection.h.closing.Store(true)
		b.connection.h.stopHeartbeat()
		if err := b.connection.conn.NetConn().Close(); err != nil {
			slog.Debug("close stale relay connection failed", "trace_id", b.owner.traceID, "err", logmask.Error(err))
		}
	}
}
