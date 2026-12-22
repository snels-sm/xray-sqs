package ymq

import (
	"bytes"
	"compress/flate"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	MaxPayload = 196576
	HeaderLen  = 32
	Version    = 1
)

const (
	CodecRaw   byte = 0
	CodecFlate byte = 1
)

const (
	DirClientToServer byte = 0
	DirServerToClient byte = 1
)

const (
	flagCodecMask   = 0b00000011
	flagSYN         = 0b00000100
	flagFIN         = 0b00001000
	flagRST         = 0b00010000
	flagPING        = 0b00100000
	flagPONG        = 0b01000000
	flagReservedBit = 0b10000000
)

const flateMinPayload = 4096

// ErrInvalidFrame is the sentinel returned by Encode and Decode for every
// malformed frame; match with errors.Is and read the reason from the text.
var ErrInvalidFrame = errors.New("invalid ymq frame")

func invalidFrame(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidFrame, fmt.Sprintf(format, args...))
}

// Frame mirrors the 32-byte big-endian wire header: [0] version, [1] flags
// (bits 0-1 codec, bit 2 SYN, bit 3 FIN, bit 4 RST, bit 5 PING, bit 6 PONG,
// bit 7 reserved), [2] direction, [3] reserved zero, [4:20] ConnID,
// [20:28] Off, [28:32] OrigLen, followed by Payload. Off and OrigLen always
// refer to the uncompressed stream.
type Frame struct {
	Codec   byte
	SYN     bool
	FIN     bool
	RST     bool
	PING    bool
	PONG    bool
	Dir     byte
	ConnID  [16]byte
	Off     uint64
	OrigLen uint32
	Payload []byte
}

// Encode serializes f as header + payload and returns the base64 message body.
// f.Codec is honored only when flate can pay off: payload at least
// flateMinPayload bytes and compressed to at most 90% of the original;
// otherwise the frame goes out raw. OrigLen always carries the uncompressed
// length and does not need to be set by the caller.
func Encode(f *Frame) (string, error) {
	if f == nil {
		return "", invalidFrame("nil frame")
	}
	if len(f.Payload) > MaxPayload {
		return "", invalidFrame("payload of %d bytes exceeds MaxPayload %d", len(f.Payload), MaxPayload)
	}
	if f.Codec > CodecFlate {
		return "", invalidFrame("reserved codec %d", f.Codec)
	}
	if f.Dir > DirServerToClient {
		return "", invalidFrame("invalid direction %d", f.Dir)
	}
	if f.SYN && f.Off != 0 {
		return "", invalidFrame("SYN must carry offset 0, got %d", f.Off)
	}
	if (f.RST || f.PING || f.PONG) && len(f.Payload) != 0 {
		return "", invalidFrame("control frame RST/PING/PONG must have empty payload")
	}

	payload := f.Payload
	codec := CodecRaw
	origLen := len(f.Payload)
	if f.Codec == CodecFlate && origLen >= flateMinPayload {
		var buf bytes.Buffer
		w, err := flate.NewWriter(&buf, flate.BestSpeed)
		if err != nil {
			return "", err
		}
		_, _ = w.Write(f.Payload)
		_ = w.Close()
		if buf.Len()*10 <= origLen*9 {
			payload = buf.Bytes()
			codec = CodecFlate
		}
	}

	msg := make([]byte, HeaderLen+len(payload))
	msg[0] = Version
	var flags byte = codec
	if f.SYN {
		flags |= flagSYN
	}
	if f.FIN {
		flags |= flagFIN
	}
	if f.RST {
		flags |= flagRST
	}
	if f.PING {
		flags |= flagPING
	}
	if f.PONG {
		flags |= flagPONG
	}
	msg[1] = flags
	msg[2] = f.Dir
	copy(msg[4:20], f.ConnID[:])
	binary.BigEndian.PutUint64(msg[20:28], f.Off)
	binary.BigEndian.PutUint32(msg[28:32], uint32(origLen))
	copy(msg[HeaderLen:], payload)
	return base64.StdEncoding.EncodeToString(msg), nil
}

// Decode parses a base64 message body. Every structural check runs before any
// payload-sized allocation: the decompression target is bounded by the
// MaxPayload check on the header's OrigLen, so a hostile body cannot inflate
// memory. A flate stream must end exactly at OrigLen bytes.
func Decode(body string) (*Frame, error) {
	msg, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		return nil, invalidFrame("bad base64 body: %v", err)
	}
	if len(msg) < HeaderLen {
		return nil, invalidFrame("body of %d bytes is shorter than the %d-byte header", len(msg), HeaderLen)
	}
	if msg[0] != Version {
		return nil, invalidFrame("unsupported version %d", msg[0])
	}
	flags := msg[1]
	if flags&flagReservedBit != 0 {
		return nil, invalidFrame("reserved flag bit 7 is set")
	}
	codec := flags & flagCodecMask
	if codec > CodecFlate {
		return nil, invalidFrame("reserved codec %d", codec)
	}
	if msg[3] != 0 {
		return nil, invalidFrame("reserved header byte is %d, must be 0", msg[3])
	}
	origLen := binary.BigEndian.Uint32(msg[28:32])
	if origLen > MaxPayload {
		return nil, invalidFrame("origLen %d exceeds MaxPayload %d", origLen, MaxPayload)
	}
	wire := msg[HeaderLen:]

	var payload []byte
	switch codec {
	case CodecRaw:
		if uint32(len(wire)) != origLen {
			return nil, invalidFrame("raw payload is %d bytes, origLen says %d", len(wire), origLen)
		}
		payload = wire
	case CodecFlate:
		out := make([]byte, origLen)
		r := flate.NewReader(bytes.NewReader(wire))
		if _, err := io.ReadFull(r, out); err != nil {
			r.Close()
			return nil, invalidFrame("flate stream yields fewer than origLen %d bytes: %v", origLen, err)
		}
		var probe [1]byte
		n, err := r.Read(probe[:])
		r.Close()
		if n != 0 || err != io.EOF {
			return nil, invalidFrame("flate stream does not end at origLen %d", origLen)
		}
		payload = out
	}

	f := &Frame{
		Codec:   codec,
		SYN:     flags&flagSYN != 0,
		FIN:     flags&flagFIN != 0,
		RST:     flags&flagRST != 0,
		PING:    flags&flagPING != 0,
		PONG:    flags&flagPONG != 0,
		Dir:     msg[2],
		Off:     binary.BigEndian.Uint64(msg[20:28]),
		OrigLen: origLen,
		Payload: payload,
	}
	copy(f.ConnID[:], msg[4:20])
	if (f.RST || f.PING || f.PONG) && origLen != 0 {
		return nil, invalidFrame("control frame RST/PING/PONG must have empty payload")
	}
	return f, nil
}

// ValidateFor rejects frames sent by the receiver's own side: a server only
// accepts client-to-server frames and a client only server-to-client frames.
func (f *Frame) ValidateFor(receiverIsServer bool) error {
	if f == nil {
		return invalidFrame("nil frame")
	}
	want := DirServerToClient
	side := "client"
	if receiverIsServer {
		want = DirClientToServer
		side = "server"
	}
	if f.Dir != want {
		return invalidFrame("direction %d is not receivable by the %s side", f.Dir, side)
	}
	return nil
}
