package logmask

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"

	"github.com/lib/pq"
)

func TestErrorURLErrorKeepsNoCredentials(t *testing.T) {
	// a password with the characters that break naive DSN handling
	odd := "p@ss/w?rd%:x"
	u := url.URL{Scheme: "rediss", User: url.UserPassword("svc", odd), Host: "cache.internal:6379", Path: "/1"}
	raw := u.String()
	if parsed, err := url.Parse(raw); err != nil {
		t.Fatal(err)
	} else if p, _ := parsed.User.Password(); p != odd {
		t.Fatalf("password does not round-trip: %q", p)
	}
	err := fmt.Errorf("connect: %w", &url.Error{Op: "Get", URL: raw + "?token=abc", Err: errors.New("timeout")})
	got := Error(err)
	for _, secret := range []string{odd, "p%40ss", "svc", "token", "abc"} {
		if strings.Contains(got, secret) {
			t.Fatalf("Error() = %q still contains %q", got, secret)
		}
	}
	if got != "connect: Get rediss://cache.internal:6379: timeout" {
		t.Fatalf("Error() = %q", got)
	}
}

func TestErrorUnparsableURLInText(t *testing.T) {
	// a malformed URL quoted in an error text, as url.Parse failures do
	err := errors.New(`parse "postgres://user:se cret@db:5432/app": invalid character " " in host name`)
	got := Error(err)
	if strings.Contains(got, "se") && strings.Contains(got, "cret") {
		t.Fatalf("Error() = %q still contains the password", got)
	}
}

func TestErrorPQErrorKeepsOnlySQLSTATE(t *testing.T) {
	pe := &pq.Error{Severity: "FATAL", Code: "28P01", Message: `password authentication failed for user "gateway"`}
	got := Error(fmt.Errorf("ping channel db: %w", pe))
	if got != "ping channel db: pq: SQLSTATE 28P01 (invalid_password)" {
		t.Fatalf("Error() = %q", got)
	}
}

func TestErrorNetOpErrorWithoutAddresses(t *testing.T) {
	op := &net.OpError{
		Op:     "read",
		Net:    "tcp",
		Source: &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 8017},
		Addr:   &net.TCPAddr{IP: net.ParseIP("203.0.113.9"), Port: 51234},
		Err:    errors.New("connection reset by peer"),
	}
	got := Error(fmt.Errorf("write failed: %w", op))
	if got != "write failed: read tcp: connection reset by peer" {
		t.Fatalf("Error() = %q", got)
	}
	if Error(nil) != "" {
		t.Fatal("Error(nil) must be empty")
	}
}

func TestText(t *testing.T) {
	cases := map[string]string{
		"dial tcp 10.1.2.3:6379: connect: connection refused":               "dial tcp <ip>: connect: connection refused",
		"dial tcp [2001:db8::1]:6379: i/o timeout":                          "dial tcp <ip>: i/o timeout",
		"lookup redis on fe80::1%eth0: no such host":                        "lookup redis on <ip>: no such host",
		"host=db.internal user=admin password='a b' dbname=app sslmode=off": "host=<redacted> user=<redacted> password=<redacted> dbname=<redacted> sslmode=off",
		"GET https://user:pw" + "@api.example.org/v1/x?sig=1 failed":        "GET https://api.example.org failed",
		"at 12:30:45 on 2026-12-17T10:00:00Z":                               "at 12:30:45 on 2026-12-17T10:00:00Z",
		"deadbeef:cafe: odd":                                                "deadbeef:cafe: odd",
		"":                                                                  "",
	}
	for in, want := range cases {
		if got := Text(in); got != want {
			t.Errorf("Text(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestURL(t *testing.T) {
	cases := map[string]string{
		"rediss://:pw" + "@cache.internal:6379/1": "rediss://cache.internal:6379",
		"ws://127.0.0.1:7447/":                    "ws://127.0.0.1:7447",
		"https://hooks.example.org/services/ab":   "https://hooks.example.org",
		"not a url":                               "<redacted-url>",
		"postgres://%zz@h/db":                     "postgres://<redacted-url>",
	}
	for in, want := range cases {
		if got := URL(in); got != want {
			t.Errorf("URL(%q) = %q, want %q", in, got, want)
		}
	}
}
