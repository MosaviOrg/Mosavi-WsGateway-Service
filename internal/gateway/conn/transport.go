package conn

import (
	"github.com/MosaviOrg/Mosavi-Go-Common/transport"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
)

// The write side (single-writer queue, graded backpressure, egress
// encryption, mandatory write deadline) lives in the shared transport
// package: re-export the frame classes so ② and ③ keep
// addressing them as conn.Class without importing the library directly.
type Class = transport.Class

const (
	Droppable  = transport.Droppable
	Noticeable = transport.Noticeable
	Critical   = transport.Critical
)

// dropNotice is the nostr NOTICE queued in place of a dropped Noticeable
// frame (protocol knowledge stays in the gateway, not the library).
var dropNotice = []byte(`["NOTICE","gateway: dropped event due to backpressure, please re-REQ"]`)

// countDrop maps a dropped frame's class to its metrics counter.
func countDrop(m *metrics.Metrics, class Class) {
	if m == nil {
		return
	}
	switch class {
	case Critical:
		m.WriteDropCritical.Add(1)
	case Noticeable:
		m.WriteDropNoticeable.Add(1)
	default:
		m.WriteDropDroppable.Add(1)
	}
}
