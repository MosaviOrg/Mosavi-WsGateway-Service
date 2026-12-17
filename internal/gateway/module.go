package gateway

import (
	"context"

	"go.uber.org/fx"
)

// Module provides *Handler to the fx container and hooks up start/stop of the business push shard stream consumption and the E8 broadcast stream
// consumption.
func Module() fx.Option {
	return fx.Module("gateway", fx.Provide(NewHandler), fx.Invoke(runPush), fx.Invoke(runNostrLink))
}

// runNostrLink starts/stops the E8 broadcast stream consumption with the application. Same reasoning as runPush: this module
// registers before server, and fx stops in reverse order = the consumer stops only after server has drained (Drain) -
// online clients keep receiving deliveries during the drain window.
// OnStart failure (e.g. Redis unreachable) = startup failure: local mode would rather not start than give incomplete service.
func runNostrLink(lc fx.Lifecycle, h *Handler) {
	lc.Append(fx.Hook{
		OnStart: h.StartNostrLink,
		OnStop:  func(context.Context) error { h.StopNostrLink(); return nil },
	})
}

// runPush starts/stops the business push shard stream consumption with the application. This module registers before server,
// so OnStop runs only after server has drained its connections: clients still online during the drain window keep receiving pushes.
func runPush(lc fx.Lifecycle, h *Handler) {
	if h.push == nil {
		return
	}
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error { h.push.Start(); return nil },
		OnStop:  h.push.Stop,
	})
}
