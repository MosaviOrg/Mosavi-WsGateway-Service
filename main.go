// Command ws-gateway is the frame-level WebSocket gateway between clients and the nostr relay / Switchboard (SB).
//
// Shape: a single client ws. Frames starting with a nostr allow-list prefix (["REQ", ["EVENT", ["EVENTS", ["CLOSE",
// ["COUNT", ["AUTH") go to the nostr link; every other frame goes to the client's SB connection (one per client).
// The nostr link is a relay ws per client (GW_NOSTR_LINK_MODE=ws or shadow) or the relay's internal HTTP API plus its
// Redis broadcast stream (local). Business pushes are read from the Redis push shard streams (GW_PUSH_REDIS_URL).
// Each client connection serializes writes with "a single writer + a bounded queue".
// It sits behind the front Mosavi-Gateway-Service (Caddy).
//
// Configuration is read from GW_* environment variables (see internal/config); the log level and format from LOG_LEVEL
// and LOG_FORMAT.
package main

import (
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/app"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
)

func main() {
	config.SetupLogging() // first: every later line, start-up warnings included, uses the configured level and format
	app.New().Run()
}
