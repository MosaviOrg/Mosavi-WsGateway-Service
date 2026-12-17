package delivery

import (
	"bytes"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/frame"
)

// classifyDownstream cheaply decides the handling class of a downlink frame (used when the queue is full).
// Principle: stay "thin" - look only at the source + first byte/key markers, no full JSON parsing.
//
//   - nostr EVENT downlink from the relay → Noticeable (may be dropped, but a NOTICE is sent so the client re-REQs)
//   - anything else from the relay (EOSE/OK/NOTICE) → Droppable
//   - call signalling from SB (chat-call) → Critical (must deliver; close the client when full)
//   - other notifications from SB → Droppable
func classifyDownstream(src string, data []byte) conn.Class {
	switch src {
	case "relay":
		// A nostr EVENT downlink frame looks like ["EVENT","<sub>",{...}].
		if frame.HasJSONArrayHead(data, "EVENT") {
			return conn.Noticeable
		}
		return conn.Droppable
	case "sb":
		// Call signalling: SB's chat-call category. Cheap match on key markers, no full parse.
		if isCallSignal(data) {
			return conn.Critical
		}
		return conn.Droppable
	default:
		return conn.Droppable
	}
}

// isCallSignal cheaply decides whether an SB downlink is call signalling (must deliver).
// Markers of call signalling: category=chat-call, or a call-related cmd (e.g. NotifyCallState).
func isCallSignal(data []byte) bool {
	return bytes.Contains(data, []byte(`"chat-call"`)) ||
		bytes.Contains(data, []byte(`"NotifyCallState"`)) ||
		bytes.Contains(data, []byte(`"cmd":"Call`))
}
