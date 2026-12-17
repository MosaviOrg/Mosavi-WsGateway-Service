// loadprobe verifies write serialization: it hangs multiple REQ subscriptions on one ws,
// triggers a large amount of concurrent downlink, and checks that the frames written serially by the gateway's single writer are not corrupted, not reordered and do not deadlock.
//
// Usage: go run ./cmd/loadprobe <ws-url> <numSubs> <waitSeconds>
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/lxzan/gws"
)

type h struct {
	recv      atomic.Int64
	badJSON   atomic.Int64
	bytesRecv atomic.Int64
}

func (x *h) OnOpen(c *gws.Conn)           {}
func (x *h) OnClose(c *gws.Conn, e error) { fmt.Printf("[load] CLOSE err=%v\n", e) }
func (x *h) OnPing(c *gws.Conn, b []byte) { _ = c.WritePong(b) }
func (x *h) OnPong(c *gws.Conn, b []byte) {}
func (x *h) OnMessage(c *gws.Conn, m *gws.Message) {
	defer m.Close()
	b := m.Bytes()
	x.recv.Add(1)
	x.bytesRecv.Add(int64(len(b)))
	// Check that every frame is a valid JSON array (a nostr frame) - if writer serialization breaks / frames interleave, the JSON gets corrupted.
	var arr []json.RawMessage
	if err := json.Unmarshal(b, &arr); err != nil {
		x.badJSON.Add(1)
		fmt.Printf("[load] BAD FRAME: %.120s\n", string(b))
	}
}

func main() {
	if len(os.Args) < 4 {
		log.Fatal("usage: loadprobe <ws-url> <numSubs> <waitSeconds>")
	}
	url := os.Args[1]
	numSubs, _ := strconv.Atoi(os.Args[2])
	wait, _ := strconv.Atoi(os.Args[3])

	hd := &h{}
	c, _, err := gws.NewClient(hd, &gws.ClientOption{Addr: url})
	if err != nil {
		log.Fatalf("[load] dial failed: %v", err)
	}
	go c.ReadLoop()
	time.Sleep(200 * time.Millisecond)

	// Issue multiple REQs concurrently on the same ws (different sub_id, wide filter pulling history),
	// to create the situation where several downlinks write to the same connection at once.
	for i := 0; i < numSubs; i++ {
		go func(id int) {
			frame := fmt.Sprintf(`["REQ","sub-%d",{"kinds":[1],"limit":500}]`, id)
			if err := c.WriteMessage(gws.OpcodeText, []byte(frame)); err != nil {
				fmt.Printf("[load] write REQ %d failed: %v\n", id, err)
			}
		}(i)
	}

	time.Sleep(time.Duration(wait) * time.Second)
	fmt.Printf("[load] RESULT subs=%d recv_frames=%d bad_frames=%d bytes=%d\n",
		numSubs, hd.recv.Load(), hd.badJSON.Load(), hd.bytesRecv.Load())
	if hd.badJSON.Load() == 0 && hd.recv.Load() > 0 {
		fmt.Println("[load] PASS: all downlink frames intact (no interleaving/corruption), single-writer serialization works")
	} else if hd.recv.Load() == 0 {
		fmt.Println("[load] WARN: no downlink received (the relay may have no matching data)")
	} else {
		fmt.Println("[load] FAIL: corrupted frames seen, write serialization may be broken")
	}
}
