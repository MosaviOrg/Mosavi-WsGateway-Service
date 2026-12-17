package logging

import (
	"fmt"
	"log/slog"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/lxzan/gws"
)

// WSEvent wraps a gws event handler: a panic in a callback is logged at ERROR with its stack and closes only the
// connection it happened on (close code 1011); the handler's OnClose then runs as for any other close. gws calls the
// callbacks on the connection's read goroutine, where an unrecovered panic would end the process and drop every
// connection. Log returns the logger for a connection (trace id etc.); nil uses slog.Default().
type WSEvent struct {
	Inner gws.Event
	Log   func(ws *gws.Conn) *slog.Logger
	Name  string // what the connection is, for the log line (e.g. "client", "upstream relay")
}

func (e WSEvent) OnOpen(ws *gws.Conn) {
	defer e.recover(ws, "OnOpen")
	e.Inner.OnOpen(ws)
}

func (e WSEvent) OnClose(ws *gws.Conn, err error) {
	defer e.recover(ws, "OnClose")
	e.Inner.OnClose(ws, err)
}

func (e WSEvent) OnPing(ws *gws.Conn, payload []byte) {
	defer e.recover(ws, "OnPing")
	e.Inner.OnPing(ws, payload)
}

func (e WSEvent) OnPong(ws *gws.Conn, payload []byte) {
	defer e.recover(ws, "OnPong")
	e.Inner.OnPong(ws, payload)
}

func (e WSEvent) OnMessage(ws *gws.Conn, message *gws.Message) {
	defer e.recover(ws, "OnMessage")
	e.Inner.OnMessage(ws, message)
}

// recover is deferred directly by each callback (recover() only works there).
func (e WSEvent) recover(ws *gws.Conn, callback string) {
	r := recover()
	if r == nil {
		return
	}
	RecoveredPanic(e.logger(ws), "websocket callback panic recovered, closing the connection", r,
		"connection", e.Name, "callback", callback)
	_ = ws.WriteClose(1011, nil)
}

func (e WSEvent) logger(ws *gws.Conn) *slog.Logger {
	if e.Log != nil {
		if l := e.Log(ws); l != nil {
			return l
		}
	}
	return slog.Default()
}

// ReadLoop runs ws.ReadLoop with a last-resort recover: the callbacks recover their own panics (WSEvent); this catches
// a panic in gws itself so that it ends this connection and not the process.
func ReadLoop(ws *gws.Conn, l *slog.Logger, name string) {
	defer func() {
		if r := recover(); r != nil {
			RecoveredPanic(l, "websocket read loop panic recovered, connection closed", r, "connection", name)
			_ = ws.NetConn().Close()
		}
	}()
	ws.ReadLoop()
}

// GWSRecovery is gws's own recovery hook for the message callback (ServerOption / ClientOption.Recovery; gws's default
// does not call recover). Handlers are wrapped by WSEvent, so this is a second line of defence that logs the panic and
// keeps the process alive.
func GWSRecovery(_ gws.Logger) {
	if r := recover(); r != nil {
		RecoveredPanic(nil, "websocket message callback panic recovered", r)
	}
}

// GWSLogger sends gws's own error lines to slog at ERROR (gws writes to the standard log otherwise).
type GWSLogger struct{}

func (GWSLogger) Error(v ...any) {
	slog.Error("websocket library error", "detail", logmask.Text(fmt.Sprint(v...)))
}
