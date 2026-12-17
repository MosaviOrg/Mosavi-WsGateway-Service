// Package delivery is the downstream delivery layer (③): it takes frames
// that already name their target and hands them to the connection core (①)
// with a backpressure class. Two sources: the per-session upstream links
// (ToSession) and the business-push shard streams (Push, E6), whose entries
// name a target pubkey (ToPubkey). ③ never reads what a frame is about:
// producers render the frames, ③ only picks by target and device. The
// client's User-Agent plays no part in delivery.
package delivery

import (
	"encoding/json"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/lxzan/gws"
)

// ToSession delivers one downstream frame to a session, classified by
// source so the session's write queue can shed load by priority.
func ToSession(s *conn.Session, opcode gws.Opcode, data []byte, src string) {
	s.Send(opcode, data, classifyDownstream(src, data), src)
}

// Wire format (E8, verified on a test deployment, see the recorded baseline): the relay writes
// every frame through a json Encoder — HTML-escaped and newline-terminated.
// Local-mode frames must be byte-identical, so frame builders live here and
// embed the broadcast envelope's raw event bytes verbatim.

// SubscriptionFrame builds ["EVENT","<subID>",<raw>]\n with the relay's
// encoder escaping for the subID and the raw event bytes untouched.
func SubscriptionFrame(subID string, rawEvent []byte) []byte {
	id, _ := json.Marshal(subID) // Marshal HTML-escapes like the relay encoder
	buf := make([]byte, 0, len(id)+len(rawEvent)+12)
	buf = append(buf, `["EVENT",`...)
	buf = append(buf, id...)
	buf = append(buf, ',')
	buf = append(buf, rawEvent...)
	buf = append(buf, ']', '\n')
	return buf
}

// EOSEFrame builds ["EOSE","<subID>"]\n.
func EOSEFrame(subID string) []byte {
	id, _ := json.Marshal(subID)
	buf := make([]byte, 0, len(id)+10)
	buf = append(buf, `["EOSE",`...)
	buf = append(buf, id...)
	buf = append(buf, ']', '\n')
	return buf
}

// truncatedNotice mirrors the transport DropNotice style: the stream window
// was trimmed past this instance's cursor, clients must re-REQ and refetch
// history to cover the gap.
var truncatedNotice = []byte(`["NOTICE","gateway: event stream truncated, please re-REQ and refetch history"]` + "\n")

// ToSubscription delivers one matched event to a subscription and reports
// whether the session's write queue accepted the frame (the subindex records
// handover-dedup state only on true).
func ToSubscription(s *conn.Session, subID string, rawEvent []byte) bool {
	return s.TrySend(gws.OpcodeText, SubscriptionFrame(subID, rawEvent), conn.Noticeable, "subindex")
}

// NoticeTruncated tells one session the stream was truncated.
func NoticeTruncated(s *conn.Session) {
	s.Send(gws.OpcodeText, truncatedNotice, conn.Droppable, "subindex")
}

// ToPubkey delivers one business push to the target's sessions on this
// instance and reports how many took a frame. The device rule is
// pushstream's (shared with Switchboard's direct-client holder); every
// matching session gets the same frame, whatever client version it runs.
// tap sees every frame before it is queued.
func ToPubkey(core *conn.Core, m pushstream.Message, tap func(*conn.Session, []byte)) int {
	n := 0
	b := []byte(m.Payload)
	if len(b) == 0 {
		return 0
	}
	for _, s := range core.SessionsOf(m.TargetPubkey) {
		if !m.ForDevice(s.Header().Get("Device-Id")) {
			continue
		}
		if tap != nil {
			tap(s, b)
		}
		s.Send(gws.OpcodeText, b, pushClass(m, b), "push")
		n++
	}
	return n
}

// clientCallSignalCategory is the category Switchboard gives a call signal one client sends to another (relayed
// through the push shard streams).
const clientCallSignalCategory = "call-signal"

// pushClass maps the producer's priority; without one the class is
// inferred from the frame, as for SB downlink frames.
//
// A client-to-client call signal is never critical, whatever priority it carries: any user can send one to anyone, and
// a critical frame that does not fit the recipient's write queue closes the recipient's connection. It is dropped
// instead (the sender is not told; the call itself is set up and ended through the call service).
func pushClass(m pushstream.Message, b []byte) conn.Class {
	if m.Category == clientCallSignalCategory || m.Category == "pre-"+clientCallSignalCategory {
		return conn.Droppable
	}
	switch m.Priority {
	case pushstream.PriorityCritical:
		return conn.Critical
	case pushstream.PriorityDroppable:
		return conn.Droppable
	}
	return classifyDownstream("sb", b)
}
