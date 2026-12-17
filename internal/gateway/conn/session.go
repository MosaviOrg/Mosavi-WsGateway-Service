package conn

import (
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/transport"
	"github.com/lxzan/gws"
)

// Session is one client connection owned by the connection core (①). Upper
// layers (② ingress, ③ delivery) only reach the client through these
// methods: the raw websocket, the writer and the session key never leave
// this package (single-writer and encryption are enforced structurally).
type Session struct {
	id      uint64
	ws      *gws.Conn
	core    *Core
	writer  *transport.Writer
	traceID string      // connection-level trace-id (Mosavi-Gateway-Service's Trace-Id header, or generated locally)
	header  http.Header // client auth headers captured at the handshake and forwarded to the upstream

	log      *slog.Logger // slog.Default() with trace_id and the masked pubkey
	openedAt time.Time    // for the duration on the close line

	// WS link encryption. A non-nil aesKey (32-byte session key) means an encrypted session:
	// uplink is decrypted at the OnMessage entry, downlink is encrypted at the shared transport.Writer exit. For a plaintext session aesKey is nil.
	aesKey []byte

	closeOnce    sync.Once
	stopPing     chan struct{} // closed to stop the heartbeat ping goroutine of the downstream client
	stopPingOnce sync.Once

	// lifeMu guards the registration handshake between OnOpen and an early
	// closeSession (e.g. the writer's critical-drop path firing from another
	// goroutine while OnOpen is still running). It makes "registered" and
	// "closed" mutually exclusive outcomes so the connection gauge always
	// pairs up and no closed session is left registered.
	lifeMu     sync.Mutex
	registered bool // counted in the connection gauge (guarded by lifeMu)
	closed     bool // closeSession ran (guarded by lifeMu)

	// limiter is the per-connection rate limit on client frames (nil = none); used only on the read loop.
	limiter *frameLimiter
}

// ID is the session's process-unique id.
func (s *Session) ID() uint64 { return s.id }

// TraceID is the connection-level trace id used to correlate logs.
func (s *Session) TraceID() string { return s.traceID }

// Header is the client auth header set forwarded to upstreams.
func (s *Session) Header() http.Header { return s.header }

// Pubkey is the client pubkey (signature already verified by Mosavi-Gateway-Service).
func (s *Session) Pubkey() string { return HeaderPubkey(s.header) }

// RemoteAddr is the client's remote address (for logs).
func (s *Session) RemoteAddr() string { return s.ws.RemoteAddr().String() }

// Send queues a frame for the client through the session's single writer.
// When the queue is full the frame is handled by class (see Class).
func (s *Session) Send(opcode gws.Opcode, data []byte, class Class, src string) {
	s.writer.Enqueue(opcode, data, class, src)
}

// TrySend is Send with the queue-acceptance result: false means the frame
// was handled by the drop policy instead of entering the queue (
// the subscription index records handover-dedup state only on true).
func (s *Session) TrySend(opcode gws.Opcode, data []byte, class Class, src string) bool {
	return s.writer.TryEnqueue(opcode, data, class, src)
}

// Close closes the client connection (idempotent).
func (s *Session) Close() { s.core.closeSession(s, 1000, nil) }

// CloseWith closes the client connection with a close code and reason (idempotent: the first close wins).
func (s *Session) CloseWith(code uint16, reason string) { s.core.closeSession(s, code, []byte(reason)) }

// Log is the session's logger: slog.Default() with trace_id and the masked pubkey of the connection.
func (s *Session) Log() *slog.Logger {
	if s.log == nil {
		return slog.Default()
	}
	return s.log
}

// encrypted reports whether this is an encrypted session.
func (s *Session) encrypted() bool { return len(s.aesKey) != 0 }

// Encrypted reports whether the link is encrypted (for log lines).
func (s *Session) Encrypted() bool { return s.encrypted() }

// HeaderPubkey extracts the Pubkey auth header (Mosavi-Gateway-Service verified it).
func HeaderPubkey(hd http.Header) string {
	if hd == nil {
		return ""
	}
	if v, ok := hd["Pubkey"]; ok && len(v) > 0 {
		return v[0]
	}
	return ""
}
