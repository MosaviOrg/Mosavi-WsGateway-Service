package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logging"
	"github.com/MosaviOrg/Mosavi-WsGateway-Service/internal/logmask"
	"github.com/lib/pq"
)

func TestChannelDBDSNPasswordRoundTrips(t *testing.T) {
	pass := "p@ss/w?rd%:x y"
	dsn := buildChannelDBDSN("db.internal", "5432", "app", "gw user", pass, "require")
	conn, err := pq.ParseURL(dsn) // what lib/pq does with a postgres:// DSN
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"password='" + pass + "'", "user='gw user'", "host='db.internal'", "port='5432'", "dbname='app'", "sslmode='require'"} {
		if !strings.Contains(conn, want) {
			t.Fatalf("parsed DSN %q does not contain %q", conn, want)
		}
	}
	// the DSN in an error text never reaches a log line
	if got := logmask.Text(`parse "` + dsn + `": failed`); strings.Contains(got, "p%40ss") || strings.Contains(got, "rd%25") {
		t.Fatalf("password left in %q", got)
	}
}

func TestChannelDBDSNFromEnv(t *testing.T) {
	t.Setenv("GW_CHANNEL_DB_DSN", "")
	t.Setenv("GW_CHANNEL_DB_HOST", "")
	if channelDBDSN() != "" {
		t.Fatal("no host: aggregation must stay off")
	}
	t.Setenv("GW_CHANNEL_DB_HOST", "10.0.0.5")
	t.Setenv("GW_CHANNEL_DB_USER", "gw")
	t.Setenv("GW_CHANNEL_DB_PASSWORD", "a:b@c")
	if got := channelDBDSN(); got != "postgres://gw:a%3Ab%40c"+"@10.0.0.5:5432/mosavi?sslmode=require" {
		t.Fatalf("dsn = %q", got)
	}
}

func TestSetupLoggingAndInvalidNumbers(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	t.Setenv("LOG_LEVEL", "warn")
	t.Setenv("LOG_FORMAT", "")
	SetupLogging()
	if lvl, format := logging.Effective(); lvl != "warn" || format != "json" {
		t.Fatalf("effective = %s %s", lvl, format)
	}
	var buf bytes.Buffer
	slog.SetDefault(slog.New(logging.NewHandler(&buf, "json", slog.LevelDebug)))
	t.Setenv("GW_ACCEPT_RATE", "fast")
	if got := envInt("GW_ACCEPT_RATE", 200); got != 200 {
		t.Fatalf("envInt = %d", got)
	}
	t.Setenv("GW_DRAIN_TIMEOUT", "12")
	envDuration("GW_DRAIN_TIMEOUT", 0)
	out := buf.String()
	if strings.Count(out, `"level":"WARN"`) != 2 || !strings.Contains(out, `"key":"GW_ACCEPT_RATE"`) || !strings.Contains(out, `"key":"GW_DRAIN_TIMEOUT"`) {
		t.Fatalf("want one WARN per invalid value, got %s", out)
	}
	_ = logging.Setup("", "") // back to info for the other tests
}
