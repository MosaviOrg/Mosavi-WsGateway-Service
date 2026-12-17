package app

import (
	"log/slog"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/metrics"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/server"
	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
)

// New assembles the fx App of ws-gateway.
func New(additionalOpts ...fx.Option) *fx.App {
	baseOpts := []fx.Option{
		// Shutdown: after the server drains (GW_DRAIN_TIMEOUT 12s + Shutdown ≤5s) business push still has to release its shards (≤5s);
		// fx's default of 15s would exit 1 midway. The container platform default stop timeout is 30s.
		fx.StopTimeout(25 * time.Second),
		// fx events (provide / invoke / start hooks) through the gateway logger: DEBUG, failures at ERROR.
		fx.WithLogger(func() fxevent.Logger {
			l := &fxevent.SlogLogger{Logger: slog.Default()}
			l.UseLogLevel(slog.LevelDebug)
			l.UseErrorLevel(slog.LevelError)
			return l
		}),
		config.Module(),
		metrics.Module(),
		gateway.Module(),
		server.Module(),
	}
	return fx.New(append(baseOpts, additionalOpts...)...)
}
