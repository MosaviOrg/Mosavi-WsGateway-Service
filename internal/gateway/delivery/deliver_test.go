package delivery

import (
	"testing"
)

// E8: subscription frame building is byte-exact against the recorded
// baseline wire format — the relay writes frames through a json Encoder, so
// every frame is HTML-escaped and newline-terminated, and EVENT frames embed
// the broadcast envelope's raw event bytes verbatim (no re-marshalling).

func TestSubscriptionFrameBytes(t *testing.T) {
	raw := []byte(`{"kind":1,"id":"abc","pubkey":"def","created_at":1,"tags":[],"content":"x","sig":""}`)
	got := SubscriptionFrame("sub-1", raw)
	want := `["EVENT","sub-1",{"kind":1,"id":"abc","pubkey":"def","created_at":1,"tags":[],"content":"x","sig":""}]` + "\n"
	if string(got) != want {
		t.Errorf("frame:\n got %q\nwant %q", got, want)
	}
}

func TestSubscriptionFrameEscapesSubID(t *testing.T) {
	// A subID containing HTML-escapable characters must match the relay's
	// encoder output (backslash-u003c for the angle bracket).
	got := SubscriptionFrame(`a<b`, []byte(`{}`))
	want := "[\"EVENT\",\"a\\u003cb\",{}]" + "\n"
	if string(got) != want {
		t.Errorf("frame:\n got %q\nwant %q", got, want)
	}
}

func TestEOSEFrameBytes(t *testing.T) {
	if got := EOSEFrame("s1"); string(got) != `["EOSE","s1"]`+"\n" {
		t.Errorf("EOSE frame = %q", got)
	}
}

func TestTruncatedNoticeBytes(t *testing.T) {
	want := `["NOTICE","gateway: event stream truncated, please re-REQ and refetch history"]` + "\n"
	if string(truncatedNotice) != want {
		t.Errorf("notice = %q, want %q", truncatedNotice, want)
	}
}
