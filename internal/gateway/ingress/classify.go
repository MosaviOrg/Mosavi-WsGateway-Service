package ingress

import (
	"bytes"
	"encoding/json"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/frame"
)

// nostrUpstreamPrefixes is the allow-list of uplink frame prefixes that go to the relay (nostr).
// Client nostr frames use the standard compact format (no space after [, e.g. ["REQ"...), so the prefix is compared directly,
// with no parsing, zero allocation and only the first few bytes compared - the fastest path for the high-frequency uplink.
// All other `[` frames (e.g. ["AcceptCall",...] / ["RejectCall",...]) go to SB.
var nostrUpstreamPrefixes = [][]byte{
	[]byte(`["REQ"`),
	[]byte(`["EVENT"`), // note: ["EVENTS" is not matched by this prefix (after EVENT" comes S, not "), so it is listed separately
	[]byte(`["EVENTS"`),
	[]byte(`["CLOSE"`),
	[]byte(`["COUNT"`),
	[]byte(`["AUTH"`),
}

// isNostrUpstreamFrame decides whether an uplink frame is the nostr protocol (goes to the relay).
// Direct prefix comparison (client frames are compact, no spaces); everything else goes to SB.
func isNostrUpstreamFrame(data []byte) bool {
	for _, p := range nostrUpstreamPrefixes {
		if bytes.HasPrefix(data, p) {
			return true
		}
	}
	return false
}

// nostrEventForCheck holds the minimal fields parsed from an uplink ["EVENT", {...}] frame that the channel send-permission check needs.
type nostrEventForCheck struct {
	ID     string     `json:"id"`
	Pubkey string     `json:"pubkey"`
	Kind   int        `json:"kind"`
	Tags   [][]string `json:"tags"`
}

// parseChannelEvent cheaply parses an uplink EVENT frame and decides whether it is a channel message (kind=4001).
//
// Returns (id, channelID, ok):
//   - ok=true means this is a channel EVENT; id is the event id and channelID is taken from the first ["p", <id>] tag;
//   - ok=false means not an EVENT frame / not a channel kind / missing p tag → the caller always passes it through, without the check.
//
// ["EVENT", {event}] is parsed by hand with the standard library (only the fields above; no signature check). Only frames
// that start with ["EVENT" are considered: ["EVENTS" batch frames never reach the check.
func parseChannelEvent(f []byte) (id, channelID string, ok bool) {
	if !frame.HasJSONArrayHead(f, "EVENT") {
		return "", "", false
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(f, &arr); err != nil || len(arr) < 2 {
		return "", "", false
	}
	var evt nostrEventForCheck
	if err := json.Unmarshal(arr[1], &evt); err != nil {
		return "", "", false
	}
	if evt.Kind != channelMsgKind {
		return "", "", false
	}
	for _, tag := range evt.Tags {
		if len(tag) >= 2 && tag[0] == "p" {
			return evt.ID, tag[1], true
		}
	}
	return "", "", false
}
