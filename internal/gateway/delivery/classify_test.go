package delivery

import (
	"testing"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
)

func TestClassifyDownstream(t *testing.T) {
	cases := []struct {
		name string
		src  string
		data string
		want conn.Class
	}{
		{"relay EVENT → noticeable", "relay", `["EVENT","sub1",{"kind":1}]`, conn.Noticeable},
		{"relay EVENT with spaces", "relay", `  ["EVENT","s",{}]`, conn.Noticeable},
		{"relay EOSE → droppable", "relay", `["EOSE","sub1"]`, conn.Droppable},
		{"relay OK → droppable", "relay", `["OK","id",true,""]`, conn.Droppable},
		{"sb chat-call → critical", "sb", `{"category":"chat-call","data":{}}`, conn.Critical},
		{"sb NotifyCallState → critical", "sb", `{"code":0,"cmd":"NotifyCallState"}`, conn.Critical},
		{"sb group notice → droppable", "sb", `{"category":"group-chat","data":{}}`, conn.Droppable},
		{"gateway → droppable", "gateway", `pong`, conn.Droppable},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := classifyDownstream(c.src, []byte(c.data)); got != c.want {
				t.Errorf("classifyDownstream(%q, %q) = %d, want %d", c.src, c.data, got, c.want)
			}
		})
	}
}

// A client-to-client call signal never closes the recipient when its queue is full: any user can send one to anyone.
// Producer pushes keep their priority.
func TestPushClassCallSignalNeverCritical(t *testing.T) {
	sig := []byte(`{"category":"call-signal","data":{"from":"x","ct":{"k":"chat-call","cmd":"CallX"}}}`)
	for _, m := range []pushstream.Message{
		{Category: "call-signal", Priority: pushstream.PriorityCritical},
		{Category: "call-signal"},
		{Category: "pre-call-signal", Priority: pushstream.PriorityCritical},
	} {
		if got := pushClass(m, sig); got != conn.Droppable {
			t.Errorf("%+v: class %d, want droppable", m, got)
		}
	}
	if got := pushClass(pushstream.Message{Category: "callsvc", Priority: pushstream.PriorityCritical}, []byte(`{}`)); got != conn.Critical {
		t.Errorf("a service push marked critical: class %d, want critical", got)
	}
	if got := pushClass(pushstream.Message{Category: "chat-call"}, []byte(`{"category":"chat-call","data":{}}`)); got != conn.Critical {
		t.Errorf("a service call frame without priority: class %d, want critical (inferred)", got)
	}
}
