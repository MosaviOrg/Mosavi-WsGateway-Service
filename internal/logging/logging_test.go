package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	stdlog "log"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a bytes.Buffer safe for the concurrent writes of connection goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// capture runs Setup into a buffer and restores slog.Default() (and with it the standard log package) afterwards.
func capture(t *testing.T, level, format string) (*syncBuffer, error) {
	t.Helper()
	prev := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(prev)
		_ = setup(&bytes.Buffer{}, "", "")
		slog.SetDefault(prev)
	})
	buf := &syncBuffer{}
	return buf, setup(buf, level, format)
}

func jsonLines(t *testing.T, s string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("not JSON: %q", l)
		}
		out = append(out, m)
	}
	return out
}

func TestSetupLevelsAndFormats(t *testing.T) {
	cases := []struct {
		level, format         string
		wantLevel, wantFormat string
		wantErr               bool
	}{
		{"", "", "info", "json", false},
		{"DEBUG", "text", "debug", "text", false},
		{"warning", "json", "warn", "json", false},
		{"error", "", "error", "json", false},
		{"loud", "", "info", "json", true},
		{"", "xml", "info", "json", true},
	}
	for _, c := range cases {
		_, err := capture(t, c.level, c.format)
		if (err != nil) != c.wantErr {
			t.Errorf("%q/%q: err = %v", c.level, c.format, err)
		}
		if l, f := Effective(); l != c.wantLevel || f != c.wantFormat {
			t.Errorf("%q/%q: effective %s/%s, want %s/%s", c.level, c.format, l, f, c.wantLevel, c.wantFormat)
		}
	}
}

func TestDefaultLoggerSanitisesAndRoutesStdLog(t *testing.T) {
	buf, _ := capture(t, "info", "json")
	slog.Debug("not written")
	slog.Warn("upstream lost", "err", errors.New(`dial tcp 10.0.0.9:7447: connect: connection refused`))
	stdlog.Printf("[pushstream] registry update failed: dial tcp 10.0.0.8:6379: i/o timeout")
	lines := jsonLines(t, buf.String())
	if len(lines) != 2 {
		t.Fatalf("want 2 lines (no DEBUG at info), got %s", buf)
	}
	if lines[0]["level"] != "WARN" || lines[0]["err"] != "dial tcp <ip>: connect: connection refused" {
		t.Fatalf("slog line = %v", lines[0])
	}
	if lines[1]["level"] != "INFO" || strings.Contains(lines[1]["msg"].(string), "10.0.0.8") {
		t.Fatalf("std log line = %v", lines[1])
	}

	buf2, _ := capture(t, "warn", "text")
	stdlog.Printf("library info line")
	slog.Error("bad thing", "n", 1)
	if out := buf2.String(); strings.Contains(out, "library info line") || !strings.Contains(out, `level=ERROR msg="bad thing" n=1`) {
		t.Fatalf("text output at warn = %q", out)
	}
}

func TestRecoveredPanicHasStack(t *testing.T) {
	buf, _ := capture(t, "info", "json")
	func() {
		defer func() {
			if r := recover(); r != nil {
				RecoveredPanic(nil, "worker panic recovered", r, "worker", "push")
			}
		}()
		panicHere()
	}()
	l := jsonLines(t, buf.String())
	if len(l) != 1 || l[0]["level"] != "ERROR" || l[0]["worker"] != "push" || l[0]["panic"] != "boom" {
		t.Fatalf("line = %v", l)
	}
	if !strings.Contains(l[0]["stack"].(string), "panicHere") {
		t.Fatalf("stack without the panicking frame: %v", l[0]["stack"])
	}
}

func panicHere() { panic("boom") }

func TestLimiter(t *testing.T) {
	l := NewLimiter(10 * time.Second)
	t0 := time.Unix(1000, 0)
	if ok, n := l.allowAt(t0); !ok || n != 0 {
		t.Fatal("first call must pass")
	}
	for i := 1; i <= 4; i++ {
		if ok, _ := l.allowAt(t0.Add(time.Duration(i) * time.Second)); ok {
			t.Fatalf("call %d inside the interval passed", i)
		}
	}
	if ok, n := l.allowAt(t0.Add(10 * time.Second)); !ok || n != 4 {
		t.Fatalf("after the interval: %v %d", ok, n)
	}
}

func TestLimiterWarnAppendsSuppressedAndSkipsDisabledLevels(t *testing.T) {
	buf, _ := capture(t, "error", "json")
	l := NewLimiter(time.Hour)
	l.Warn(nil, "dropped") // WARN disabled: must not use the allowance
	l.Error(nil, "lost", "id", 1)
	l.Error(nil, "lost", "id", 2)
	lines := jsonLines(t, buf.String())
	if len(lines) != 1 || lines[0]["msg"] != "lost" || lines[0]["suppressed"] != float64(0) || lines[0]["id"] != float64(1) {
		t.Fatalf("lines = %v", lines)
	}
}

func TestRedisLoggerIsRateLimitedAndSanitised(t *testing.T) {
	buf, _ := capture(t, "info", "json")
	l := NewRedisLogger()
	for i := 0; i < 40; i++ {
		l.Printf(context.Background(), "redis: connection pool: failed to dial after 5 attempts: dial tcp %s: connect: connection refused", "10.2.3.4:6379")
	}
	lines := jsonLines(t, buf.String())
	if len(lines) != 1 || lines[0]["level"] != "WARN" ||
		lines[0]["msg"] != "redis: connection pool: failed to dial after 5 attempts: dial tcp <ip>: connect: connection refused" {
		t.Fatalf("lines = %v", lines)
	}
}
