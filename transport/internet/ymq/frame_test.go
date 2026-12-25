package ymq

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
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

func flateBytes(t *testing.T, data []byte) []byte {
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
	return buf.Bytes()
}

func flateBody(t *testing.T, data []byte, claimedOrigLen uint32) string {
	t.Helper()
	return rawBody(t, func(h []byte) {
		h[1] = CodecFlate
		binary.BigEndian.PutUint32(h[28:32], claimedOrigLen)
	}, flateBytes(t, data))
}

// ackBody builds a raw ACK body that also sets extraFlags and carries payload.
func ackBody(t *testing.T, extraFlags byte, payload []byte) string {
	t.Helper()
	return rawBody(t, func(h []byte) {
		h[1] = flagACK | CodecRaw | extraFlags
		binary.BigEndian.PutUint32(h[28:32], uint32(len(payload)))
	}, payload)
}

// sackPayload packs SACK ranges of (start, length) into an ACK payload.
func sackPayload(ranges ...[2]uint64) []byte {
	b := make([]byte, len(ranges)*SACKRangeLen)
	for i, r := range ranges {
		binary.BigEndian.PutUint64(b[i*SACKRangeLen:], r[0])
		binary.BigEndian.PutUint32(b[i*SACKRangeLen+8:], uint32(r[1]))
	}
	return b
}

func mustEncodeBinary(t *testing.T, f *Frame) []byte {
	t.Helper()
	wire, err := EncodeBinary(f)
	if err != nil {
		t.Fatalf("EncodeBinary: %v", err)
	}
	return wire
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
				got.PING != tc.frame.PING || got.PONG != tc.frame.PONG || got.ACK != tc.frame.ACK {
				t.Errorf("flags mismatch: got SYN=%v FIN=%v RST=%v PING=%v PONG=%v ACK=%v",
					got.SYN, got.FIN, got.RST, got.PING, got.PONG, got.ACK)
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
		{"ack payload not multiple of 12", ackBody(t, 0, make([]byte, 13))},
		{"ack with 17 ranges", ackBody(t, 0, make([]byte, 17*SACKRangeLen))},
		{"ack with syn", ackBody(t, flagSYN, sackPayload([2]uint64{20, 100}))},
		{"ack with fin", ackBody(t, flagFIN, sackPayload([2]uint64{20, 100}))},
		{"ack with rst", ackBody(t, flagRST, nil)},
		{"ack with ping", ackBody(t, flagPING, nil)},
		{"ack with pong", ackBody(t, flagPONG, nil)},
		{"ack flate", rawBody(t, func(h []byte) {
			h[1] = flagACK | CodecFlate
			setOrigLen(SACKRangeLen)(h)
		}, flateBytes(t, make([]byte, SACKRangeLen)))},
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
		{"ack with syn", &Frame{ACK: true, SYN: true}},
		{"ack with fin", &Frame{ACK: true, FIN: true, Off: 7}},
		{"ack with rst", &Frame{ACK: true, RST: true}},
		{"ack with ping", &Frame{ACK: true, PING: true}},
		{"ack with pong", &Frame{ACK: true, PONG: true}},
		{"ack flate", &Frame{ACK: true, Codec: CodecFlate, Off: 7}},
		{"ack payload not multiple of 12", &Frame{ACK: true, Off: 7, Payload: make([]byte, 13)}},
		{"ack with 17 ranges", &Frame{ACK: true, Off: 7, Payload: make([]byte, 17*SACKRangeLen)}},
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

func TestFrameACKRoundTrip(t *testing.T) {
	var connID [16]byte
	for i := range connID {
		connID[i] = byte(0x10 * (i + 1))
	}
	ack := &Frame{
		ACK: true, Dir: DirServerToClient, ConnID: connID, Off: 7,
		Payload: sackPayload([2]uint64{20, 100}, [2]uint64{200, 50}, [2]uint64{1000, 1460}),
	}
	check := func(t *testing.T, got *Frame) {
		t.Helper()
		if got.Codec != CodecRaw || got.Dir != DirServerToClient || got.ConnID != connID || got.Off != 7 {
			t.Fatalf("header mismatch: codec %d dir %d off %d", got.Codec, got.Dir, got.Off)
		}
		if !got.ACK || got.SYN || got.FIN || got.RST || got.PING || got.PONG {
			t.Fatalf("flags: ACK=%v SYN=%v FIN=%v RST=%v PING=%v PONG=%v, want ACK alone",
				got.ACK, got.SYN, got.FIN, got.RST, got.PING, got.PONG)
		}
		if got.OrigLen != 3*SACKRangeLen || !bytes.Equal(got.Payload, ack.Payload) {
			t.Fatalf("payload: origLen %d, %d bytes; want %d, %d bytes",
				got.OrigLen, len(got.Payload), 3*SACKRangeLen, len(ack.Payload))
		}
	}

	// Queue form: bit 7 now decodes, although a pair peer never sends it.
	body, err := Encode(ack)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	msg, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if msg[1] != flagACK {
		t.Fatalf("flags byte = %#x, want %#x (raw codec, ACK alone)", msg[1], flagACK)
	}
	got, err := Decode(body)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	check(t, got)

	// Stream form: how a server's ACKs reach the hybrid client.
	got, err = DecodeBinary(bytes.NewReader(mustEncodeBinary(t, ack)))
	if err != nil {
		t.Fatalf("DecodeBinary: %v", err)
	}
	check(t, got)

	// A cumulative ack without SACK ranges and one at the range ceiling both
	// round-trip (17 ranges is rejected in TestFrameEncodeRejections).
	ceiling := make([][2]uint64, MaxSACKRanges)
	for i := range ceiling {
		ceiling[i] = [2]uint64{uint64(i) * 1500, 1400}
	}
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"no ranges", nil},
		{"16 ranges", sackPayload(ceiling...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := &Frame{ACK: true, Dir: DirServerToClient, ConnID: connID, Off: 1 << 40, Payload: tc.payload}
			got, err := DecodeBinary(bytes.NewReader(mustEncodeBinary(t, want)))
			if err != nil {
				t.Fatalf("DecodeBinary: %v", err)
			}
			if !got.ACK || got.Off != want.Off || got.OrigLen != uint32(len(want.Payload)) || !bytes.Equal(got.Payload, want.Payload) {
				t.Fatalf("round trip: ACK=%v off=%d origLen=%d payload %d bytes; want off=%d origLen=%d payload %d bytes",
					got.ACK, got.Off, got.OrigLen, len(got.Payload), want.Off, len(want.Payload), len(want.Payload))
			}
		})
	}
}

func TestFrameBinaryRoundTrip(t *testing.T) {
	var connID [16]byte
	for i := range connID {
		connID[i] = byte(0xf0 + i)
	}
	// A full 192 KiB raw frame. The prefix counts header + payload, not
	// itself, and the encoder overrides whatever OrigLen the caller set.
	raw := &Frame{Dir: DirClientToServer, ConnID: connID, Off: 1 << 33, OrigLen: 1, Payload: randomPayload(t, MaxPayload)}
	wire, err := EncodeBinary(raw)
	if err != nil {
		t.Fatalf("EncodeBinary: %v", err)
	}
	if len(wire) != 4+HeaderLen+MaxPayload {
		t.Fatalf("encoded %d bytes, want the 4-byte prefix plus 192 KiB = %d", len(wire), 4+HeaderLen+MaxPayload)
	}
	if got := binary.BigEndian.Uint32(wire); got != HeaderLen+MaxPayload {
		t.Fatalf("prefix = %d, want %d", got, HeaderLen+MaxPayload)
	}
	got, err := DecodeBinary(bytes.NewReader(wire))
	if err != nil {
		t.Fatalf("DecodeBinary: %v", err)
	}
	if got.Codec != CodecRaw || got.OrigLen != MaxPayload || got.Off != raw.Off || got.Dir != raw.Dir || got.ConnID != connID ||
		got.SYN || got.FIN || got.RST || got.PING || got.PONG || got.ACK || !bytes.Equal(got.Payload, raw.Payload) {
		t.Fatalf("raw frame mismatch: codec %d origLen %d off %d dir %d payload %d bytes",
			got.Codec, got.OrigLen, got.Off, got.Dir, len(got.Payload))
	}

	// The same size, flate-coded.
	zeros := &Frame{Codec: CodecFlate, Dir: DirServerToClient, ConnID: connID, Off: 5, Payload: make([]byte, MaxPayload)}
	wire, err = EncodeBinary(zeros)
	if err != nil {
		t.Fatalf("EncodeBinary: %v", err)
	}
	if len(wire) >= 4+HeaderLen+MaxPayload*9/10 {
		t.Fatalf("192 KiB of zeros still take %d bytes", len(wire))
	}
	got, err = DecodeBinary(bytes.NewReader(wire))
	if err != nil {
		t.Fatalf("DecodeBinary: %v", err)
	}
	if got.Codec != CodecFlate || got.OrigLen != MaxPayload || got.Off != zeros.Off || !bytes.Equal(got.Payload, zeros.Payload) {
		t.Fatalf("flate frame mismatch: codec %d origLen %d off %d payload %d bytes",
			got.Codec, got.OrigLen, got.Off, len(got.Payload))
	}

	// Frames on one stream decode back to back, then the stream ends cleanly.
	frames := []*Frame{
		{SYN: true, Dir: DirServerToClient, ConnID: connID},
		{ACK: true, Dir: DirServerToClient, ConnID: connID, Off: 7, Payload: sackPayload([2]uint64{20, 100})},
		{FIN: true, Dir: DirServerToClient, ConnID: connID, Off: 7},
	}
	var stream []byte
	for _, f := range frames {
		stream = append(stream, mustEncodeBinary(t, f)...)
	}
	r := bytes.NewReader(stream)
	for i, want := range frames {
		got, err := DecodeBinary(r)
		if err != nil {
			t.Fatalf("DecodeBinary frame %d: %v", i, err)
		}
		if got.SYN != want.SYN || got.FIN != want.FIN || got.ACK != want.ACK || got.Off != want.Off ||
			got.OrigLen != uint32(len(want.Payload)) || !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("frame %d: SYN=%v FIN=%v ACK=%v off=%d origLen=%d payload %d bytes; want SYN=%v FIN=%v ACK=%v off=%d payload %d bytes",
				i, got.SYN, got.FIN, got.ACK, got.Off, got.OrigLen, len(got.Payload),
				want.SYN, want.FIN, want.ACK, want.Off, len(want.Payload))
		}
	}
	if _, err := DecodeBinary(r); !errors.Is(err, io.EOF) {
		t.Fatalf("clean stream end: err = %v, want io.EOF", err)
	}
}

func TestFrameBinaryTruncated(t *testing.T) {
	wire := mustEncodeBinary(t, &Frame{Dir: DirServerToClient, Off: 7, Payload: []byte("hello")})
	if len(wire) != 4+HeaderLen+5 {
		t.Fatalf("encoded %d bytes, want %d", len(wire), 4+HeaderLen+5)
	}
	badLen := func(n uint32) []byte {
		b := make([]byte, 4)
		binary.BigEndian.PutUint32(b, n)
		return b
	}
	cases := []struct {
		name  string
		input []byte
		want  error
	}{
		{"empty stream", nil, io.EOF},
		{"cut inside length prefix", wire[:2], io.ErrUnexpectedEOF},
		{"cut after length prefix", wire[:4], io.ErrUnexpectedEOF},
		{"cut inside header", wire[:4+HeaderLen/2], io.ErrUnexpectedEOF},
		{"cut inside payload", wire[:len(wire)-1], io.ErrUnexpectedEOF},
		{"length below header", badLen(HeaderLen - 1), ErrInvalidFrame},
		{"length above max", badLen(HeaderLen + MaxPayload + 1), ErrInvalidFrame},
		{"length 0xffffffff", badLen(math.MaxUint32), ErrInvalidFrame},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeBinary(bytes.NewReader(tc.input))
			if !errors.Is(err, tc.want) {
				t.Fatalf("DecodeBinary error = %v, want %v", err, tc.want)
			}
		})
	}

	// Every cut of a valid frame fails one of two ways; none panics.
	for cut := 0; cut < len(wire); cut++ {
		_, err := DecodeBinary(bytes.NewReader(wire[:cut]))
		want := io.ErrUnexpectedEOF
		if cut == 0 {
			want = io.EOF
		}
		if !errors.Is(err, want) {
			t.Fatalf("cut at %d of %d bytes: err = %v, want %v", cut, len(wire), err, want)
		}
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

	// The binary codec wraps the same bytes: u32 big-endian length, then the message.
	wire, err := EncodeBinary(&Frame{Dir: DirClientToServer, ConnID: connID, Off: 1, Payload: []byte("abc")})
	if err != nil {
		t.Fatalf("EncodeBinary: %v", err)
	}
	if len(wire) != 4+HeaderLen+3 || binary.BigEndian.Uint32(wire) != HeaderLen+3 ||
		base64.StdEncoding.EncodeToString(wire[4:]) != want {
		t.Fatalf("binary golden mismatch: %d bytes, prefix %d", len(wire), binary.BigEndian.Uint32(wire))
	}

	// Bit 7 is ACK: raw codec, server to client, off 7, SACK ranges
	// (20, 100), (200, 50), (1000, 1460).
	const ackWant = "AYABAAABAgMEBQYHCAkKCwwNDg8AAAAAAAAABwAAACQAAAAAAAAAFAAAAGQAAAAAAAAAyAAAADIAAAAAAAAD6AAABbQ="
	body, err = Encode(&Frame{
		ACK: true, Dir: DirServerToClient, ConnID: connID, Off: 7,
		Payload: sackPayload([2]uint64{20, 100}, [2]uint64{200, 50}, [2]uint64{1000, 1460}),
	})
	if err != nil {
		t.Fatalf("Encode ACK: %v", err)
	}
	if body != ackWant {
		t.Fatalf("ACK golden mismatch:\n got %s\nwant %s", body, ackWant)
	}
}
