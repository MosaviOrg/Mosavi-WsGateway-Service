// dualprobe verifies "one ws carries both the nostr and SB protocols" - the essence of the consolidation.
// Usage: go run ./cmd/dualprobe <ws-url> <waitSeconds>  (PROBE_PUBKEY/PROBE_DEVICE_ID via env)
package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/lxzan/gws"
)

type h struct {
	nostr atomic.Int64 // downlink frames starting with [
	sbf   atomic.Int64 // downlink frames starting with {
}

func (x *h) OnOpen(c *gws.Conn)           {}
func (x *h) OnClose(c *gws.Conn, e error) {}
func (x *h) OnPing(c *gws.Conn, b []byte) { _ = c.WritePong(b) }
func (x *h) OnPong(c *gws.Conn, b []byte) {}
func (x *h) OnMessage(c *gws.Conn, m *gws.Message) {
	defer m.Close()
	b := m.Bytes()
	if len(b) == 0 {
		return
	}
	switch b[0] {
	case '[':
		x.nostr.Add(1)
		fmt.Printf("[dual] NOSTR: %.80s\n", string(b))
	case '{':
		x.sbf.Add(1)
		fmt.Printf("[dual] SB   : %.80s\n", string(b))
	default:
		fmt.Printf("[dual] OTHER: %.80s\n", string(b))
	}
}

func main() {
	url := os.Args[1]
	wait, _ := strconv.Atoi(os.Args[2])
	hd := &h{}
	rh := http.Header{}
	rh.Set("Pubkey", os.Getenv("PROBE_PUBKEY"))
	rh.Set("Device-Id", os.Getenv("PROBE_DEVICE_ID"))
	c, _, err := gws.NewClient(hd, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		log.Fatalf("dial failed: %v", err)
	}
	go c.ReadLoop()
	time.Sleep(200 * time.Millisecond)

	// Same ws: send a nostr REQ first, then an SB frame; the downlink of each should be routed back separately.
	_ = c.WriteMessage(gws.OpcodeText, []byte(`["REQ","dual",{"kinds":[1],"limit":3}]`))
	_ = c.WriteMessage(gws.OpcodeText, []byte(`{"type":"ping"}`))

	time.Sleep(time.Duration(wait) * time.Second)
	fmt.Printf("[dual] RESULT nostr_down=%d sb_down=%d\n", hd.nostr.Load(), hd.sbf.Load())
	if hd.nostr.Load() > 0 && hd.sbf.Load() > 0 {
		fmt.Println("[dual] PASS: one ws received both the nostr and SB downlinks, dual-protocol multiplexing works")
	} else {
		fmt.Println("[dual] PARTIAL: see above, one of the two has no downlink")
	}
}
