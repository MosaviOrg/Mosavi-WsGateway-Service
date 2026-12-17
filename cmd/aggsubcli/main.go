// Long-running aggregate-subscription client: connects to the gateway, sends a channel-agg- REQ, then stays connected and prints every frame received.
// Used to manually verify "a phone sends a message to a channel → this subscription receives the EVENT in real time".
//
// Usage:
//
//	go run ./cmd/aggsubcli -pubkey <hex>
//	go run ./cmd/aggsubcli -addr ws://127.0.0.1:9000/ws -pubkey <hex>
//
// Ctrl-C to exit.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lxzan/gws"
)

type handler struct{}

func (handler) OnOpen(c *gws.Conn) { fmt.Println(ts(), "[open] connected") }
func (handler) OnClose(c *gws.Conn, err error) {
	fmt.Println(ts(), "[close]", err)
	os.Exit(0)
}
func (handler) OnPing(c *gws.Conn, b []byte) { _ = c.WritePong(b) }
func (handler) OnPong(c *gws.Conn, b []byte) {}
func (handler) OnMessage(c *gws.Conn, msg *gws.Message) {
	defer msg.Close()
	fmt.Println(ts(), "[recv]", string(msg.Bytes()))
}

func ts() string { return time.Now().Format("15:04:05") }

func main() {
	addr := flag.String("addr", "ws://127.0.0.1:9000/ws", "gateway ws url")
	pubkey := flag.String("pubkey", "", "client pubkey (hex) — required")
	sub := flag.String("sub", "channel-agg-manual-test", "subId (must have the channel-agg- prefix)")
	flag.Parse()

	if *pubkey == "" {
		log.Fatal("need -pubkey")
	}

	rh := http.Header{}
	rh.Set("Pubkey", *pubkey)
	rh.Set("Device-Id", "00000000-0000-0000-0000-000000000000")

	c, _, err := gws.NewClient(handler{}, &gws.ClientOption{Addr: *addr, RequestHeader: rh})
	if err != nil {
		log.Fatalf("dial %s: %v", *addr, err)
	}
	go c.ReadLoop()

	req := fmt.Sprintf(`["REQ","%s",{}]`, *sub)
	fmt.Println(ts(), "[send]", req)
	if err := c.WriteString(req); err != nil {
		log.Fatalf("write: %v", err)
	}

	fmt.Println(ts(), "Waiting for messages... Now send a message to your channel from a phone; you should see [recv] [\"EVENT\",...]. Ctrl-C to exit.")
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	fmt.Println("\n", ts(), "[bye]")
	_ = c.WriteClose(1000, nil)
}
