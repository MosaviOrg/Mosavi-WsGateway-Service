package conn

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/lxzan/gws"
)

// genTraceID generates a connection-level trace-id in UUID v4 form (used when there is no Mosavi-Gateway-Service Trace-Id header).
// Built directly with crypto/rand to avoid a third-party uuid dependency.
// Failure is extremely unlikely (rand.Read almost never errors); if it does, it degrades to an all-zero id and does not block the connection.
func genTraceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "00000000-0000-0000-0000-000000000000"
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:])
}

// loadTraceID reads from the client session the connection-level trace-id stored during Authorize.
// If missing (should not happen in theory, Authorize always Stores) it returns an empty string and the log shows [trace=].
func loadTraceID(ws *gws.Conn) string {
	v, ok := ws.Session().Load(sessionTraceIDKey)
	if !ok {
		return ""
	}
	tid, _ := v.(string)
	return tid
}
