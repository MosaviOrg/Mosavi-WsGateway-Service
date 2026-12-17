package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

// NewEngine builds the gin engine and mounts the routes.
func NewEngine(cfg config.Env, h *gateway.Handler) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	// gin.Recovery() dumps the request headers on panic (Cookie / Authorization / client IP): log only the panic value and stack.
	r.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, recovered interface{}) {
		logging.RecoveredPanic(nil, "http: handler panic recovered", recovered, "method", c.Request.Method, "path", c.Request.URL.Path)
		c.AbortWithStatus(http.StatusInternalServerError)
	}))

	// Health goes 503 while draining so the load balancer pulls this target and new
	// connections land on the other instances (rolling restart).
	health := func(c *gin.Context) {
		if h.Draining() {
			c.String(http.StatusServiceUnavailable, "draining")
			return
		}
		c.String(http.StatusOK, "ok")
	}
	r.GET("/healthz", health)
	// Some deployments' load balancer target groups use /health as the default health-check path,
	// so both paths answer; otherwise such a target would stay unhealthy forever.
	r.GET("/health", health)
	// The WebSocket upgrade goes through the gateway handler (a standard http.Handler, adapted with gin.WrapH).
	r.GET("/ws", gin.WrapH(h))
	// No debug routes: they would share the /ws listener without authentication, so anyone who can reach the
	// listener could trigger them.
	return r
}

// run starts the HTTP server and installs the fx lifecycle hooks (start listening + graceful shutdown).
func run(lc fx.Lifecycle, cfg config.Env, engine *gin.Engine, h *gateway.Handler) {
	srv := &http.Server{Addr: cfg.Listen, Handler: engine,
		// net/http's own messages (malformed requests, accept errors) are about clients: DEBUG, addresses removed.
		ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelDebug)}
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			go func() {
				slog.Info("ws-gateway listening", "addr", cfg.Listen, "relay_url", logmask.URL(cfg.RelayURL), "sb_url", logmask.URL(cfg.SBURL))
				if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					logging.Fatal("ws-gateway listen failed", "addr", cfg.Listen, "err", err)
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			// Graceful drain: fail health checks + reject new
			// upgrades, then shed existing clients staggered over the drain
			// window so they re-dial other instances gradually. http.Server
			// Shutdown alone does not cover hijacked websocket connections.
			slog.Info("ws-gateway draining", "window", cfg.DrainTimeout.String())
			drainCtx, cancel := context.WithTimeout(ctx, cfg.DrainTimeout)
			defer cancel()
			n := h.Drain(drainCtx, cfg.DrainTimeout)
			slog.Info("ws-gateway drained, shutting down", "clients", n)
			shutdownCtx, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel2()
			return srv.Shutdown(shutdownCtx)
		},
	})
}

// Module provides the gin engine and registers the server lifecycle.
func Module() fx.Option {
	return fx.Module("server",
		fx.Provide(NewEngine),
		fx.Invoke(run),
	)
}
