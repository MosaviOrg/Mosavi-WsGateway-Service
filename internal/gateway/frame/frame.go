// Package frame holds tiny, dependency-free helpers for inspecting raw
// client/upstream frames, shared by the ingress (②) and delivery (③) layers.
package frame

import (
	"bytes"
)

// HasJSONArrayHead reports whether data is a nostr array frame starting with
// ["<typ>" (lightweight prefix check, no full JSON parse).
func HasJSONArrayHead(data []byte, typ string) bool {
	b := bytes.TrimLeft(data, " \t\r\n")
	if len(b) == 0 || b[0] != '[' {
		return false
	}
	b = bytes.TrimLeft(b[1:], " \t\r\n")
	prefix := append([]byte{'"'}, append([]byte(typ), '"')...)
	return bytes.HasPrefix(b, prefix)
}
