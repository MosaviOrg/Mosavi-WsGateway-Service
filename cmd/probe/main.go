// probe is a temporary verification client: it connects to one ws address, sends one frame and prints the downlink frames received.
// Usage:
//
//	go run ./cmd/probe <ws-url> <send-frame> [wait-seconds]
//	go run ./cmd/probe baseline <ws-url> [cases-file]        # replay wire_cases.json against a live relay
//	go run ./cmd/probe query <query-url> <filters-json>      # POST /query, print event count per filter set
//
// Environment variables: PROBE_PUBKEY / PROBE_DEVICE_ID are passed through as handshake headers.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lxzan/gws"
)

type h struct {
	done   chan struct{}
	mu     sync.Mutex
	frames []string
	echo   bool
}

func (x *h) OnOpen(c *gws.Conn)           {}
func (x *h) OnClose(c *gws.Conn, e error) { close(x.done) }
func (x *h) OnPing(c *gws.Conn, b []byte) { _ = c.WritePong(b) }
func (x *h) OnPong(c *gws.Conn, b []byte) {}
func (x *h) OnMessage(c *gws.Conn, m *gws.Message) {
	defer m.Close()
	if x.echo {
		fmt.Printf("[probe] RECV opcode=%d: %s\n", m.Opcode, string(m.Bytes()))
	}
	x.mu.Lock()
	x.frames = append(x.frames, string(m.Bytes()))
	x.mu.Unlock()
}

func (x *h) snapshot() []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return append([]string(nil), x.frames...)
}

func dial(url string) (*gws.Conn, *h, error) {
	hd := &h{done: make(chan struct{})}
	rh := http.Header{}
	if pk := os.Getenv("PROBE_PUBKEY"); pk != "" {
		rh.Set("Pubkey", pk)
	}
	if did := os.Getenv("PROBE_DEVICE_ID"); did != "" {
		rh.Set("Device-Id", did)
	}
	c, _, err := gws.NewClient(hd, &gws.ClientOption{Addr: url, RequestHeader: rh})
	if err != nil {
		return nil, nil, err
	}
	go c.ReadLoop()
	return c, hd, nil
}

func main() {
	if len(os.Args) < 3 {
		log.Fatal("usage: probe <ws-url> <send-frame> [wait-seconds] | probe baseline <ws-url> [cases-file] | probe query <query-url> <filters-json>")
	}
	switch os.Args[1] {
	case "baseline":
		runBaseline(os.Args[2], argOr(3, "internal/gateway/ingress/testdata/baseline/wire_cases.json"))
	case "query":
		runQuery(os.Args[2], os.Args[3])
	default:
		runSingle(os.Args[1], os.Args[2], argOr(3, "5"))
	}
}

func argOr(i int, def string) string {
	if len(os.Args) > i {
		return os.Args[i]
	}
	return def
}

func runSingle(url, frame, waitStr string) {
	wait, _ := strconv.Atoi(waitStr)
	if wait <= 0 {
		wait = 5
	}
	c, hd, err := dial(url)
	if err != nil {
		log.Fatalf("[probe] dial %s failed: %v", url, err)
	}
	hd.echo = true
	fmt.Println("[probe] OPEN")
	time.Sleep(200 * time.Millisecond)
	fmt.Printf("[probe] SEND: %s\n", frame)
	if err := c.WriteMessage(gws.OpcodeText, []byte(frame)); err != nil {
		log.Fatalf("[probe] write failed: %v", err)
	}
	select {
	case <-hd.done:
	case <-time.After(time.Duration(wait) * time.Second):
		fmt.Printf("[probe] done waiting %ds\n", wait)
	}
}

type wireCase struct {
	Name  string   `json:"name"`
	Send  string   `json:"send"`
	Want  []string `json:"want"`
	Match string   `json:"match"`
	Notes string   `json:"notes"`
}

// runBaseline replays every non-manual case from the golden table on a fresh
// connection each and diffs the observed frames. Exit code 1 on any diff so
// the run is scriptable.
func runBaseline(url, casesFile string) {
	raw, err := os.ReadFile(casesFile)
	if err != nil {
		log.Fatalf("[probe] read %s: %v", casesFile, err)
	}
	var cases []wireCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		log.Fatalf("[probe] parse %s: %v", casesFile, err)
	}

	failed := 0
	for _, tc := range cases {
		if tc.Match == "manual" {
			fmt.Printf("SKIP  %-24s (manual: %s)\n", tc.Name, firstLine(tc.Notes))
			continue
		}
		got, err := replay(url, tc.Send)
		if err != nil {
			fmt.Printf("ERROR %-24s dial/send: %v\n", tc.Name, err)
			failed++
			continue
		}
		if ok, why := compare(tc, got); ok {
			fmt.Printf("PASS  %-24s\n", tc.Name)
		} else {
			fmt.Printf("DIFF  %-24s %s\n", tc.Name, why)
			fmt.Printf("      sent: %s\n      want: %v\n      got:  %v\n", tc.Send, tc.Want, got)
			failed++
		}
	}
	if failed > 0 {
		os.Exit(1)
	}
}

// replay sends one frame and collects replies until the wire goes quiet.
func replay(url, frame string) ([]string, error) {
	c, hd, err := dial(url)
	if err != nil {
		return nil, err
	}
	defer c.WriteClose(1000, nil)
	time.Sleep(150 * time.Millisecond)
	if err := c.WriteMessage(gws.OpcodeText, []byte(frame)); err != nil {
		return nil, err
	}
	// Quiet-period collection: stop 1200ms after the last frame, 4s overall.
	deadline := time.Now().Add(4 * time.Second)
	last := time.Now()
	n := 0
	for time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
		got := hd.snapshot()
		if len(got) != n {
			n = len(got)
			last = time.Now()
		}
		if n > 0 && time.Since(last) > 1200*time.Millisecond {
			break
		}
	}
	return hd.snapshot(), nil
}

func compare(tc wireCase, got []string) (bool, string) {
	if len(got) != len(tc.Want) {
		return false, fmt.Sprintf("frame count: want %d got %d", len(tc.Want), len(got))
	}
	for i, w := range tc.Want {
		switch tc.Match {
		case "prefix":
			if !strings.HasPrefix(got[i], w) {
				return false, fmt.Sprintf("frame %d prefix mismatch", i)
			}
		default:
			if got[i] != w {
				return false, fmt.Sprintf("frame %d mismatch", i)
			}
		}
	}
	return true, ""
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '.'); i > 0 && i < 60 {
		return s[:i]
	}
	if len(s) > 60 {
		return s[:60]
	}
	return s
}

// runQuery POSTs {"filters": ...} to the relay /query endpoint and prints how
// many events came back, to verify explicit per-filter limits are honored
// (/query's own default is 5000; the ws path clamps at 10000).
func runQuery(url, filtersJSON string) {
	body := fmt.Sprintf(`{"filters":%s}`, filtersJSON)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		log.Fatalf("[probe] build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if pk := os.Getenv("PROBE_PUBKEY"); pk != "" {
		req.Header.Set("Pubkey", pk)
	}
	resp, err := (&http.Client{Timeout: 70 * time.Second}).Do(req)
	if err != nil {
		log.Fatalf("[probe] POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Fatalf("[probe] read body: %v", err)
	}
	var qr struct {
		Code          int             `json:"code"`
		Msg           string          `json:"msg"`
		Data          json.RawMessage `json:"data"`
		FailedFilters int             `json:"failed_filters"`
	}
	if err := json.Unmarshal(raw, &qr); err != nil {
		log.Fatalf("[probe] parse response (%d bytes): %v", len(raw), err)
	}
	var events []json.RawMessage
	dataErr := json.Unmarshal(qr.Data, &events)
	fmt.Printf("[probe] status=%d code=%d msg=%q events=%d failed_filters=%d bytes=%d\n",
		resp.StatusCode, qr.Code, qr.Msg, len(events), qr.FailedFilters, len(raw))
	// Only a well-formed success response may be used for limit verification:
	// anything else (policy rejection, server error, shape mismatch, partial
	// filter failure) exits non-zero so scripts cannot mistake it for 0 events.
	if resp.StatusCode != http.StatusOK || qr.Code != 0 || dataErr != nil || qr.FailedFilters > 0 {
		if dataErr != nil {
			fmt.Printf("[probe] data decode error: %v\n", dataErr)
		}
		os.Exit(1)
	}
}
