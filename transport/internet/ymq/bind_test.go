package ymq

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

// btKeys are three HMAC keys of the length Build enforces, in the order of
// a listener's up queues.
var btKeys = [][]byte{
	[]byte("0123456789abcdef0123456789abcdef"),
	[]byte("zxcvbnmasdfghjklqwertyuiop12345678"),
	[]byte("another-key-of-32-bytes-xxxxxxxxx"),
}

func TestBindTokenSignVerify(t *testing.T) {
	id := [16]byte{0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc, 0xfe, 0x0f, 0x1d, 0x2b, 0x39, 0x47, 0x55, 0x63, 0x71}
	key := btKeys[1]

	tok, err := newBindToken(key, id)
	if err != nil {
		t.Fatalf("newBindToken: %v", err)
	}
	if tok.ConnID != id {
		t.Errorf("ConnID = %x, want %x", tok.ConnID, id)
	}
	if tok.Nonce == ([16]byte{}) {
		t.Error("nonce is all zero")
	}
	// The tag is HMAC-SHA256 over the domain, the conn id and the nonce, in
	// that order: the dialer and the listener agree on nothing else.
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("ymq-bind-v1"))
	mac.Write(id[:])
	mac.Write(tok.Nonce[:])
	if !bytes.Equal(mac.Sum(nil), tok.Tag[:]) {
		t.Error("tag is not HMAC-SHA256(key, \"ymq-bind-v1\" || id || nonce)")
	}
	if signBind(key, id, tok.Nonce) != tok.Tag {
		t.Error("signBind is not deterministic")
	}

	// Verify picks the signing key's index out of the list.
	if idx, ok := tok.Verify(btKeys); !ok || idx != 1 {
		t.Errorf("Verify(3 keys) = %d, %v; want 1, true", idx, ok)
	}
	if idx, ok := tok.Verify([][]byte{key}); !ok || idx != 0 {
		t.Errorf("Verify(only the key) = %d, %v; want 0, true", idx, ok)
	}
	// The wrong keys, no keys, a forged tag, a forged nonce and a forged
	// conn id all fail; a forgery never passes for another index.
	for name, keys := range map[string][][]byte{
		"other keys": {btKeys[0], btKeys[2]},
		"nil":        nil,
		"empty key":  {[]byte{}},
	} {
		if idx, ok := tok.Verify(keys); ok {
			t.Errorf("Verify(%s) = %d, true; want false", name, idx)
		}
	}
	forged := tok
	forged.Tag[0] ^= 1
	if idx, ok := forged.Verify(btKeys); ok {
		t.Errorf("forged tag verified at index %d", idx)
	}
	forged = tok
	forged.Nonce[15] ^= 0x80
	if idx, ok := forged.Verify(btKeys); ok {
		t.Errorf("forged nonce verified at index %d", idx)
	}
	forged = tok
	forged.ConnID[0] ^= 1
	if idx, ok := forged.Verify(btKeys); ok {
		t.Errorf("forged conn id verified at index %d", idx)
	}

	// String is 86 characters of unpadded base64url, and parses back.
	s := tok.String()
	if len(s) != BindTokenEncodedLen {
		t.Errorf("String length = %d, want %d", len(s), BindTokenEncodedLen)
	}
	if strings.ContainsAny(s, "+/=") {
		t.Errorf("String %q is not unpadded base64url", s)
	}
	back, err := ParseBindToken(s)
	if err != nil {
		t.Fatalf("ParseBindToken(String): %v", err)
	}
	if back != tok {
		t.Errorf("round trip = %+v, want %+v", back, tok)
	}
	// The layout on the wire is id || nonce || tag.
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(raw) != BindTokenLen {
		t.Fatalf("decoding String: %v, %d bytes", err, len(raw))
	}
	if !bytes.Equal(raw[:16], id[:]) || !bytes.Equal(raw[16:32], tok.Nonce[:]) || !bytes.Equal(raw[32:], tok.Tag[:]) {
		t.Error("String is not base64url(id || nonce || tag)")
	}

	// Everything else is ErrBadBindToken.
	for name, bad := range map[string]string{
		"empty":        "",
		"short":        "abc",
		"one less":     s[:85],
		"padded":       s + "=",
		"extra char":   s + "A",
		"std digits":   strings.Repeat("+/+/", 21) + "+/",
		"not base64":   strings.Repeat("!", 86),
		"truncated 84": s[:84],
	} {
		if _, err := ParseBindToken(bad); !errors.Is(err, ErrBadBindToken) {
			t.Errorf("ParseBindToken(%s) = %v, want ErrBadBindToken", name, err)
		}
	}
	// A well-formed token nobody signed parses fine and verifies false.
	stranger, err := ParseBindToken(base64.RawURLEncoding.EncodeToString(make([]byte, BindTokenLen)))
	if err != nil {
		t.Fatalf("ParseBindToken(zeros): %v", err)
	}
	if idx, ok := stranger.Verify(btKeys); ok {
		t.Errorf("a zero token verified at index %d", idx)
	}

	// Two tokens of the same conn carry different nonces and both verify.
	again, err := newBindToken(key, id)
	if err != nil {
		t.Fatalf("newBindToken again: %v", err)
	}
	if again.Nonce == tok.Nonce {
		t.Error("two tokens share a nonce")
	}
	if idx, ok := again.Verify(btKeys); !ok || idx != 1 {
		t.Errorf("Verify(second token) = %d, %v; want 1, true", idx, ok)
	}

	// bindPath ends the prefix with a slash and appends the token.
	for prefix, want := range map[string]string{
		"/ymq/": "/ymq/" + s,
		"/ymq":  "/ymq/" + s,
		"/":     "/" + s,
		"":      "/" + s,
		"//":    "/" + s,
	} {
		if got := bindPath(prefix, tok); got != want {
			t.Errorf("bindPath(%q) = %q, want %q", prefix, got, want)
		}
	}
}
