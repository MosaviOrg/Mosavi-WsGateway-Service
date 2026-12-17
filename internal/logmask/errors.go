package logmask

import (
	"errors"
	"net"
	"net/url"
	"regexp"
	"strings"

	"github.com/lib/pq"
)

// Error returns the text of err for a log line, without credentials or addresses: driver and library errors quote
// URLs (a *url.Error carries the whole request or connection URL, user info included), socket addresses (a
// *net.OpError names both ends of the connection, the remote end is often the client) and connection parameters.
// URLs are cut to scheme + host, user=/password=/host=/dbname= values and IP addresses are replaced. A PostgreSQL
// server error (*pq.Error) is reduced to its SQLSTATE: its message can quote values of the statement or the user
// name. nil gives "".
func Error(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	var pe *pq.Error
	if errors.As(err, &pe) {
		msg = strings.Replace(msg, pe.Error(), "pq: SQLSTATE "+string(pe.Code)+" ("+pe.Code.Name()+")", 1)
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		msg = strings.Replace(msg, ue.Error(), ue.Op+" "+URL(ue.URL)+": "+Error(ue.Err), 1)
	}
	var oe *net.OpError
	if errors.As(err, &oe) {
		msg = strings.Replace(msg, oe.Error(), opError(oe), 1)
	}
	return Text(msg)
}

// opError is the text of a *net.OpError without its source and destination addresses.
func opError(oe *net.OpError) string {
	s := oe.Op
	if oe.Net != "" {
		s += " " + oe.Net
	}
	if oe.Err != nil {
		s += ": " + Error(oe.Err)
	}
	return s
}

var (
	// a quoted URL (as url.Error and %q print it) may contain spaces when it is malformed: the whole quoted text is
	// replaced
	quotedURLRe = regexp.MustCompile(`"[A-Za-z][A-Za-z0-9+.\-]*://[^"]*"`)
	urlRe       = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.\-]*://[^\s"'<>]+`)
	// connection-string pairs (key=value DSNs and the like); the value may be quoted
	pairRe = regexp.MustCompile(`(?i)\b(password|passwd|pwd|user|username|host|hostaddr|dbname|sslpassword|sslkey)=('[^']*'|"[^"]*"|[^\s&,;]+)`)
	ipv4Re = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}(?::\d{1,5})?\b`)
	// IPv6 candidates (bracketed or not, optional zone and port); a match is replaced only if it parses as an address
	ipv6Re = regexp.MustCompile(`\[?[0-9A-Fa-f]{0,4}(?::[0-9A-Fa-f]{0,4}){2,7}(?:%[0-9A-Za-z]+)?\]?(?::\d{1,5})?`)
)

// Text removes credentials and addresses from free text (error texts, library log lines): every URL is cut to scheme
// + host (user info, path and query dropped), the values of user=, password=, host=, dbname= and similar pairs are
// replaced by <redacted>, IPv4 and IPv6 addresses (with their port) by <ip>.
func Text(s string) string {
	if s == "" {
		return s
	}
	s = quotedURLRe.ReplaceAllStringFunc(s, func(m string) string { return URL(m[1 : len(m)-1]) })
	s = urlRe.ReplaceAllStringFunc(s, func(m string) string {
		// punctuation that ends a sentence or separates the next part ("…:6379: refused") is not part of the URL
		core := strings.TrimRight(m, ":.,;)")
		return URL(core) + m[len(core):]
	})
	s = pairRe.ReplaceAllString(s, "$1=<redacted>")
	s = ipv4Re.ReplaceAllString(s, "<ip>")
	s = ipv6Re.ReplaceAllStringFunc(s, func(m string) string {
		if isIPv6(m) {
			return "<ip>"
		}
		return m
	})
	return s
}

func isIPv6(m string) bool {
	h := m
	if strings.HasPrefix(h, "[") {
		end := strings.Index(h, "]")
		if end < 0 {
			return false
		}
		h = h[1:end]
	}
	if i := strings.Index(h, "%"); i >= 0 {
		h = h[:i]
	}
	ip := net.ParseIP(h)
	if ip == nil {
		// "addr:port" without brackets: try without the last group
		if i := strings.LastIndex(h, ":"); i > 0 {
			ip = net.ParseIP(h[:i])
		}
	}
	return ip != nil && strings.Contains(h, ":")
}

// URL returns scheme://host[:port] of a URL for a log line: user info, path, query and fragment are dropped (they can
// hold passwords, tokens or signed parameters). An IP address in the host is replaced only by Text. Text that does not
// parse as a URL with a scheme and a host becomes "<redacted-url>" (keeping the scheme when there is one).
func URL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		if i := strings.Index(raw, "://"); i > 0 {
			return raw[:i] + "://<redacted-url>"
		}
		return "<redacted-url>"
	}
	return u.Scheme + "://" + u.Host
}
