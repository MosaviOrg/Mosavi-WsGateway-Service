package delivery

import (
	"encoding/json"
	"log/slog"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/gateway/conn"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
)

// CloseChannel is the Pub/Sub channel for closing one login's connections
// The auth service publishes a CloseRequest when a login goes offline;
// every instance closes its own matching sessions, so no routing is needed.
// Pub/Sub is not per-DB: the name is global on the push Redis.
const CloseChannel = "wsgw:close"

// CloseGrace delays the close so frames already queued for the session (the
// logout notice Auth publishes just before) are written first: the writer
// does not flush on close.
const CloseGrace = 2 * time.Second

// CloseRequest names one login: the device's sessions whose handshake
// Token-Id equals TokenID. Sessions without a Token-Id never match.
type CloseRequest struct {
	Pubkey   string `json:"pubkey"`
	DeviceID string `json:"deviceId"`
	TokenID  string `json:"tokenId"`
}

// CloseLogin closes the local sessions of req after grace and reports how
// many matched.
func CloseLogin(core *conn.Core, req CloseRequest, grace time.Duration) int {
	if req.Pubkey == "" || req.DeviceID == "" || req.TokenID == "" {
		return 0
	}
	n := 0
	for _, s := range core.SessionsOf(req.Pubkey) {
		h := s.Header()
		if !strings.EqualFold(h.Get("Device-Id"), req.DeviceID) || h.Get("Token-Id") != req.TokenID {
			continue
		}
		s.Log().Info("closing the connections of a login", "device", logmask.Pubkey(req.DeviceID), "grace", grace.String())
		time.AfterFunc(grace, s.Close)
		n++
	}
	return n
}

func (p *Push) closeLogin(payload string) {
	var req CloseRequest
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		slog.Warn("push: bad close request dropped", "err", err)
		return
	}
	p.m.LoginClosed.Add(int64(CloseLogin(p.core, req, p.cfg.CloseGrace)))
}
