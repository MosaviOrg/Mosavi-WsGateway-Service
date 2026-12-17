package config

import (
	"strings"
	"testing"
)

// testPrivateKey is a freshly generated secp256k1 private key used only by this test.
const testPrivateKey = "9b0cf379ecc36f41ba00efe91f52f0a4eb411e855125a828a91e234f59e5e3b9"

// GW_BOT_PRIVATE_KEY must be a usable secp256k1 key (start-up stops otherwise), and the error never quotes the key.
func TestCheckPrivateKey(t *testing.T) {
	for _, ok := range []string{testPrivateKey, strings.ToUpper(testPrivateKey)} {
		if err := checkPrivateKey(ok); err != nil {
			t.Fatalf("%q: unexpected error %v", ok, err)
		}
	}
	for name, bad := range map[string]string{
		"too short":   "abcd",
		"not hex":     strings.Repeat("zz", 32),
		"zero":        strings.Repeat("0", 64),
		"order n":     "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
		"above n":     strings.Repeat("f", 64),
		"with spaces": " " + testPrivateKey + " ",
	} {
		err := checkPrivateKey(bad)
		if err == nil {
			t.Fatalf("%s: want an error", name)
		}
		if trimmed := strings.TrimSpace(bad); len(trimmed) >= 8 && strings.Contains(err.Error(), trimmed[:8]) {
			t.Fatalf("%s: the error quotes the key: %v", name, err)
		}
	}
}
