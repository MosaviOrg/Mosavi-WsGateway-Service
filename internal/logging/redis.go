package logging

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
)

// RedisLogger receives go-redis's own diagnostics (pool dial failures, discarded connections); install it with
// redis.SetLogger. go-redis's default logger writes them to stderr with the server address, once per attempt, so an
// outage floods the log; here they are one WARN per 30 s with the addresses removed.
type RedisLogger struct{ lim *Limiter }

// NewRedisLogger returns a RedisLogger writing at most one line per 30 s.
func NewRedisLogger() RedisLogger { return RedisLogger{lim: NewLimiter(30 * time.Second)} }

func (l RedisLogger) Printf(_ context.Context, format string, v ...interface{}) {
	msg := logmask.Text(fmt.Sprintf(format, v...))
	if !strings.HasPrefix(msg, "redis:") {
		msg = "redis: " + msg
	}
	l.lim.Warn(nil, msg)
}
