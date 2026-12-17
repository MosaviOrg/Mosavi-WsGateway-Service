// Package logging sets up the leveled logger of ws-gateway (log/slog) and holds the helpers shared by the packages:
// fatal start-up errors, recovered panics, rate limiting and the gws (WebSocket library) panic guard.
//
// Setup makes slog.Default() the gateway logger: JSON lines on stderr (or key=value text with LOG_FORMAT=text) at the
// level of LOG_LEVEL (default info). slog.SetDefault also sends the standard log package there at INFO, so library
// lines written with log.Printf (Go-Common shardlease / pushstream, gws) follow the same level. Every error attribute
// and every message is passed through logmask (URLs cut to scheme + host, connection-string values and IP addresses
// removed); stack traces are only written for recovered panics.
//
// What may be logged: see package logmask (no message content, keys, tokens, IP addresses or full public keys).
package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
)

var (
	mu        sync.Mutex
	level     = new(slog.LevelVar) // Info until Setup
	effFormat = "json"
)

// Setup configures slog.Default() from the LOG_LEVEL / LOG_FORMAT values: level debug | info | warn | error (default
// info), format json | text (default json). An invalid value is replaced by its default and reported in the returned
// error; the logger is configured either way.
func Setup(levelName, format string) error {
	return setup(os.Stderr, levelName, format)
}

func setup(w io.Writer, levelName, format string) error {
	mu.Lock()
	defer mu.Unlock()
	var errs []string
	lvl := slog.LevelInfo
	switch v := strings.ToLower(strings.TrimSpace(levelName)); v {
	case "", "info":
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		errs = append(errs, fmt.Sprintf("LOG_LEVEL=%q is not debug, info, warn or error; using info", v))
	}
	f := "json"
	switch v := strings.ToLower(strings.TrimSpace(format)); v {
	case "", "json":
	case "text":
		f = "text"
	default:
		errs = append(errs, fmt.Sprintf("LOG_FORMAT=%q is not json or text; using json", v))
	}
	level.Set(lvl)
	effFormat = f
	slog.SetDefault(slog.New(NewHandler(w, f, level)))
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// NewHandler returns the gateway's handler writing to w in the given format ("text" or JSON) at leveler, with
// messages and error values sanitised (see the package comment). Exported for tests that capture log output.
func NewHandler(w io.Writer, format string, leveler slog.Leveler) slog.Handler {
	opts := &slog.HandlerOptions{Level: leveler, ReplaceAttr: sanitize}
	if format == "text" {
		return slog.NewTextHandler(w, opts)
	}
	return slog.NewJSONHandler(w, opts)
}

func sanitize(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && a.Key == slog.MessageKey {
		// library lines (and the standard log package) can quote driver errors with addresses or URLs
		return slog.String(a.Key, logmask.Text(a.Value.String()))
	}
	if err, ok := a.Value.Any().(error); ok {
		return slog.String(a.Key, logmask.Error(err))
	}
	return a
}

// Effective returns the level and the format in use.
func Effective() (string, string) {
	mu.Lock()
	defer mu.Unlock()
	return strings.ToLower(level.Level().String()), effFormat
}

// Fatal logs msg at ERROR and exits with status 1 (start-up failures).
func Fatal(msg string, args ...any) {
	slog.Error(msg, args...)
	os.Exit(1)
}

// RecoveredPanic logs a recovered panic at ERROR on l (slog.Default() when nil) with the panic value and the stack of
// the panicking goroutine. Call it from the deferred function that called recover().
func RecoveredPanic(l *slog.Logger, msg string, recovered any, args ...any) {
	if l == nil {
		l = slog.Default()
	}
	args = append(args, "panic", logmask.Text(fmt.Sprint(recovered)), "stack", string(debug.Stack()))
	l.Error(msg, args...)
}

// Limiter lets one line through per interval and counts the lines held back in between, for conditions that would
// otherwise repeat once per frame, connection or retry (an upstream outage, a full queue). The first occurrence is
// let through at once; add "suppressed", n to the line. The zero value is not usable: use NewLimiter.
type Limiter struct {
	every time.Duration
	mu    sync.Mutex
	last  time.Time
	held  int64
}

// NewLimiter returns a Limiter letting at most one line through per every.
func NewLimiter(every time.Duration) *Limiter { return &Limiter{every: every} }

// Allow reports whether a line may be written now and, if so, how many were held back since the previous one.
func (l *Limiter) Allow() (ok bool, suppressed int64) { return l.allowAt(time.Now()) }

func (l *Limiter) allowAt(now time.Time) (bool, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.every > 0 && !l.last.IsZero() && now.Sub(l.last) < l.every {
		l.held++
		return false, 0
	}
	n := l.held
	l.held, l.last = 0, now
	return true, n
}

// Warn writes msg at WARN on l (slog.Default() when nil) when the limiter allows it, with "suppressed".
func (l *Limiter) Warn(lg *slog.Logger, msg string, args ...any) {
	l.log(lg, slog.LevelWarn, msg, args)
}

// Error writes msg at ERROR on l (slog.Default() when nil) when the limiter allows it, with "suppressed".
func (l *Limiter) Error(lg *slog.Logger, msg string, args ...any) {
	l.log(lg, slog.LevelError, msg, args)
}

func (l *Limiter) log(lg *slog.Logger, lvl slog.Level, msg string, args []any) {
	if lg == nil {
		lg = slog.Default()
	}
	ctx := context.Background()
	if !lg.Enabled(ctx, lvl) {
		return // a disabled level does not use up the allowance
	}
	if ok, n := l.Allow(); ok {
		lg.Log(ctx, lvl, msg, append(args, "suppressed", n)...)
	}
}
