// bind.go holds the hybrid mode's proof that a download stream belongs to a
// conn. The client puts a bind token in the GET path of its download stream;
// the server verifies it against the HMAC keys of its up queues before the
// stream goes anywhere near a conn, so a stranger who can reach the HTTP
// listener binds nothing. The token is the conn id, a fresh nonce and an
// HMAC over both: the server needs no state to verify it, and a token
// replayed later still binds nothing twice, because a downlink binds once.
//
// The registry entry the listener and the HTTP hub share is defined here
// too: the listener creates it on SYN, the hub looks it up by the token's
// conn id and binds the entry's downlink to the client's stream.

package ymq

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// bindDomain prefixes every signed bind message, so a key shared with
// another HMAC use cannot be made to sign a bind token.
const bindDomain = "ymq-bind-v1"

// BindTokenLen is the token's decoded length (conn id, nonce, tag) and
// BindTokenEncodedLen its length in a URL path: base64url of 64 bytes
// without padding.
const (
	BindTokenLen        = 16 + 16 + 32
	BindTokenEncodedLen = 86
)

// ErrBadBindToken is the sentinel ParseBindToken returns for every string
// that is not a well-formed token; match with errors.Is.
var ErrBadBindToken = errors.New("ymq: malformed bind token")

// BindToken names the conn a download stream is for and proves the sender
// knows the HMAC key of one of the listener's up queues. Tag is
// signBind(key, ConnID, Nonce); the nonce is fresh per token, so a key
// holder cannot be replayed into binding somebody else's stream twice, and
// the server verifies without remembering issued tokens.
type BindToken struct {
	ConnID [16]byte
	Nonce  [16]byte
	Tag    [32]byte
}

// newBindToken builds the token of the conn id under key, with a random
// nonce. Both sides call it: the dialer for the GET path, the listener for
// the registry entry the GET is matched against.
func newBindToken(key []byte, id [16]byte) (BindToken, error) {
	t := BindToken{ConnID: id}
	if _, err := rand.Read(t.Nonce[:]); err != nil {
		return t, fmt.Errorf("ymq: failed to generate a bind nonce: %w", err)
	}
	t.Tag = signBind(key, id, t.Nonce)
	return t, nil
}

// signBind is the token's tag: HMAC-SHA256 over bindDomain, the conn id and
// the nonce, in that order.
func signBind(key []byte, id, nonce [16]byte) [32]byte {
	msg := make([]byte, 0, len(bindDomain)+len(id)+len(nonce))
	msg = append(msg, bindDomain...)
	msg = append(msg, id[:]...)
	msg = append(msg, nonce[:]...)
	mac := hmac.New(sha256.New, key)
	mac.Write(msg)
	var tag [32]byte
	copy(tag[:], mac.Sum(nil))
	return tag
}

// String is the token as it travels in the URL path: conn id, nonce and
// tag, base64url without padding (BindTokenEncodedLen characters).
func (t BindToken) String() string {
	raw := make([]byte, 0, BindTokenLen)
	raw = append(raw, t.ConnID[:]...)
	raw = append(raw, t.Nonce[:]...)
	raw = append(raw, t.Tag[:]...)
	return base64.RawURLEncoding.EncodeToString(raw)
}

// ParseBindToken reads a String. Anything of another alphabet, shape or
// length is ErrBadBindToken: the hub answers such a GET before it looks at
// any conn.
func ParseBindToken(s string) (BindToken, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return BindToken{}, fmt.Errorf("%w: %v", ErrBadBindToken, err)
	}
	if len(raw) != BindTokenLen {
		return BindToken{}, fmt.Errorf("%w: %d bytes, want %d", ErrBadBindToken, len(raw), BindTokenLen)
	}
	var t BindToken
	copy(t.ConnID[:], raw[:16])
	copy(t.Nonce[:], raw[16:32])
	copy(t.Tag[:], raw[32:])
	return t, nil
}

// Verify reports which of keys signed the token, compared with hmac.Equal;
// ok is false when none did. keys are the HMAC keys of the listener's up
// queues in their configured order, so idx is the queue the conn must have
// arrived on.
func (t BindToken) Verify(keys [][]byte) (idx int, ok bool) {
	for i, key := range keys {
		want := signBind(key, t.ConnID, t.Nonce)
		if hmac.Equal(want[:], t.Tag[:]) {
			return i, true
		}
	}
	return 0, false
}

// bindPath is the URL path of a conn's download stream: the configured
// prefix (GetPathOrDefault), made to end with a slash, then the token. The
// dialer builds its GET with it and the hub strips the prefix to get the
// token back.
func bindPath(prefix string, t BindToken) string {
	return strings.TrimRight(prefix, "/") + "/" + t.String()
}

// connEntry is one hybrid server conn in the listener's registry, keyed by
// conn id. The listener creates it on SYN with the conn, the index of the
// up queue the SYN arrived on (the HMAC key the token was signed with), the
// token and the conn's download stream; the HTTP hub looks it up by the
// conn id of a verified token, refuses a bind whose key index is not the
// entry's, and binds the downlink to the client's stream. The entry leaves
// the registry when the conn is done.
type connEntry struct {
	conn     *Conn
	keyIdx   int
	token    BindToken
	downlink *downlink
}
