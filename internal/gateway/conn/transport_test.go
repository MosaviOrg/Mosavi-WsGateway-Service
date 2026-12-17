package conn

import (
	"testing"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
)

// countDrop must map each class to its own counter (the library reports
// drops through OnDrop; the metrics mapping lives here).
func TestCountDropMapping(t *testing.T) {
	m := metrics.New()
	countDrop(m, Critical)
	countDrop(m, Noticeable)
	countDrop(m, Noticeable)
	countDrop(m, Droppable)
	if m.WriteDropCritical.Load() != 1 || m.WriteDropNoticeable.Load() != 2 || m.WriteDropDroppable.Load() != 1 {
		t.Fatalf("mapping = %d/%d/%d, want 1/2/1",
			m.WriteDropCritical.Load(), m.WriteDropNoticeable.Load(), m.WriteDropDroppable.Load())
	}
	countDrop(nil, Critical) // nil metrics must be safe
}
