package ymq

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func randomPayload(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

func rawBody(t *testing.T, mutate func(h []byte), payload []byte) string {
	t.Helper()
	h := make([]byte, HeaderLen)
	h[0] = Version
	if mutate != nil {
		mutate(h)
	}
	return base64.StdEncoding.EncodeToString(append(h, payload...))
}

func flateBody(t *testing.T, data []byte, claimedOrigLen uint32) string {
	t.Helper()
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.BestSpeed)
	if err != nil {
		t.Fatalf("flate.NewWriter: %v", err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("flate write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("flate close: %v", err)
	}
	return rawBody(t, func(h []byte) {
		h[1] = CodecFlate
		binary.BigEndian.PutUint32(h[28:32], claimedOrigLen)
	}, buf.Bytes())
}

func TestFrameRoundTrip(t *testing.T) {
	var connID [16]byte
	for i := range connID {
		connID[i] = byte(i)
	}
	cases := []struct {
		name      string
		frame     *Frame
		wantCodec byte
		check     func(t *testing.T, got *Frame)
		bodyCheck func(t *testing.T, body string)
	}{
		{"raw 1 byte", &Frame{Dir: DirClientToServer, Payload: []byte{0x7f}}, CodecRaw, nil, nil},
		{"raw max payload", &Frame{Dir: DirServerToClient, Codec: CodecFlate, Payload: randomPayload(t, MaxPayload)}, CodecRaw, nil, nil},
		{
			"flate 8192 zeros", &Frame{Dir: DirClientToServer, Codec: CodecFlate, Payload: make([]byte, 8192)}, CodecFlate,
			func(t *testing.T, got *Frame) {
				if got.OrigLen != 8192 {
					t.Errorf("origLen = %d, want 8192", got.OrigLen)
				}
			},
			func(t *testing.T, body string) {
				msg, err := base64.StdEncoding.DecodeString(body)
				if err != nil {
					t.Fatalf("decode body: %v", err)
				}
				if len(msg) >= 8192 {
					t.Errorf("encoded flate message of %d bytes is not smaller than 8192", len(msg))
				}
			},
		},
		{"8192 random stays raw", &Frame{Dir: DirClientToServer, Codec: CodecFlate, Payload: randomPayload(t, 8192)}, CodecRaw, nil, nil},
		{"syn with payload", &Frame{SYN: true, Dir: DirClientToServer, ConnID: connID, Payload: []byte("hello")}, CodecRaw, nil, nil},
		{"fin at stream length", &Frame{FIN: true, Dir: DirServerToClient, Off: 3 * 8192}, CodecRaw, nil, nil},
		{"rst", &Frame{RST: true, Dir: DirServerToClient}, CodecRaw, nil, nil},
		{"ping", &Frame{PING: true, Dir: DirClientToServer}, CodecRaw, nil, nil},
		{"pong", &Frame{PONG: true, Dir: DirServerToClient}, CodecRaw, nil, nil},
		{"max uint64 offset", &Frame{Dir: DirClientToServer, Off: math.MaxUint64, Payload: []byte("x")}, CodecRaw, nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := Encode(tc.frame)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := Decode(body)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if got.Codec != tc.wantCodec {
				t.Errorf("codec = %d, want %d", got.Codec, tc.wantCodec)
			}
			if got.OrigLen != uint32(len(tc.frame.Payload)) {
				t.Errorf("origLen = %d, want %d", got.OrigLen, len(tc.frame.Payload))
			}
			if got.Dir != tc.frame.Dir || got.Off != tc.frame.Off || got.ConnID != tc.frame.ConnID {
				t.Errorf("header mismatch: dir = %d/%d off = %d/%d connID mismatch",
					got.Dir, tc.frame.Dir, got.Off, tc.frame.Off)
			}
			if got.SYN != tc.frame.SYN || got.FIN != tc.frame.FIN || got.RST != tc.frame.RST ||
				got.PING != tc.frame.PING || got.PONG != tc.frame.PONG {
				t.Errorf("flags mismatch: got SYN=%v FIN=%v RST=%v PING=%v PONG=%v",
					got.SYN, got.FIN, got.RST, got.PING, got.PONG)
			}
			if !bytes.Equal(got.Payload, tc.frame.Payload) {
				t.Errorf("payload mismatch: got %d bytes, want %d", len(got.Payload), len(tc.frame.Payload))
			}
			if tc.check != nil {
				tc.check(t, got)
			}
			if tc.bodyCheck != nil {
				tc.bodyCheck(t, body)
			}
		})
	}
}

func TestFrameDecodeRejections(t *testing.T) {
	setOrigLen := func(n uint32) func(h []byte) {
		return func(h []byte) { binary.BigEndian.PutUint32(h[28:32], n) }
	}
	cases := []struct {
		name string
		body string
	}{
		{"version 2", rawBody(t, func(h []byte) {
			h[0] = 2
			setOrigLen(1)(h)
		}, []byte("a"))},
		{"reserved flag bit 7", rawBody(t, func(h []byte) {
			h[1] |= flagReservedBit
			setOrigLen(1)(h)
		}, []byte("a"))},
		{"reserved codec 2", rawBody(t, func(h []byte) { h[1] = 2 }, nil)},
		{"reserved header byte nonzero", rawBody(t, func(h []byte) {
			h[3] = 1
			setOrigLen(1)(h)
		}, []byte("a"))},
		{"raw origLen mismatch", rawBody(t, setOrigLen(3), []byte("ab"))},
		{"origLen above max", rawBody(t, setOrigLen(MaxPayload+1), []byte("hello"))},
		{"truncated base64", "abc"},
		{"flate shorter than origLen", flateBody(t, []byte("ab"), 5)},
		{"flate trailing garbage", flateBody(t, []byte("abcdefgh"), 5)},
		{"rst with payload", rawBody(t, func(h []byte) {
			h[1] |= flagRST
			setOrigLen(1)(h)
		}, []byte("x"))},
		{"ping with payload", rawBody(t, func(h []byte) {
			h[1] |= flagPING
			setOrigLen(1)(h)
		}, []byte("x"))},
		{"pong with payload", rawBody(t, func(h []byte) {
			h[1] |= flagPONG
			setOrigLen(1)(h)
		}, []byte("x"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Decode(tc.body)
			if !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("Decode error = %v, want ErrInvalidFrame", err)
			}
		})
	}
}

func TestFrameEncodeRejections(t *testing.T) {
	cases := []struct {
		name  string
		frame *Frame
	}{
		{"payload over max", &Frame{Payload: make([]byte, MaxPayload+1)}},
		{"reserved codec", &Frame{Codec: 2}},
		{"syn with nonzero off", &Frame{SYN: true, Off: 1}},
		{"rst with payload", &Frame{RST: true, Payload: []byte("x")}},
		{"ping with payload", &Frame{PING: true, Payload: []byte("x")}},
		{"pong with payload", &Frame{PONG: true, Payload: []byte("x")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Encode(tc.frame)
			if !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("Encode error = %v, want ErrInvalidFrame", err)
			}
		})
	}
}

func TestFrameValidateFor(t *testing.T) {
	c2s := &Frame{Dir: DirClientToServer}
	s2c := &Frame{Dir: DirServerToClient}
	if err := c2s.ValidateFor(true); err != nil {
		t.Errorf("server should accept c2s: %v", err)
	}
	if err := s2c.ValidateFor(false); err != nil {
		t.Errorf("client should accept s2c: %v", err)
	}
	if err := c2s.ValidateFor(false); !errors.Is(err, ErrInvalidFrame) {
		t.Errorf("client receiving c2s: err = %v, want ErrInvalidFrame", err)
	}
	if err := s2c.ValidateFor(true); !errors.Is(err, ErrInvalidFrame) {
		t.Errorf("server receiving s2c: err = %v, want ErrInvalidFrame", err)
	}
	bogus := &Frame{Dir: 2}
	if err := bogus.ValidateFor(true); !errors.Is(err, ErrInvalidFrame) {
		t.Errorf("server receiving dir 2: err = %v, want ErrInvalidFrame", err)
	}
	if err := bogus.ValidateFor(false); !errors.Is(err, ErrInvalidFrame) {
		t.Errorf("client receiving dir 2: err = %v, want ErrInvalidFrame", err)
	}
}

func TestFrameGolden(t *testing.T) {
	var connID [16]byte
	for i := range connID {
		connID[i] = byte(i)
	}
	const want = "AQAAAAABAgMEBQYHCAkKCwwNDg8AAAAAAAAAAQAAAANhYmM="
	body, err := Encode(&Frame{Dir: DirClientToServer, ConnID: connID, Off: 1, Payload: []byte("abc")})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	t.Logf("golden body: %s", body)
	t.Logf("golden body length: %d", len(body))
	if body != want {
		t.Fatalf("golden body mismatch:\n got %s\nwant %s", body, want)
	}
	if len(body) != 48 {
		t.Fatalf("golden body length = %d, want 48", len(body))
	}
}
