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
	flagCodecMask = 0b00000011
	flagSYN       = 0b00000100
	flagFIN       = 0b00001000
	flagRST       = 0b00010000
	flagPING      = 0b00100000
	flagPONG      = 0b01000000
	flagACK       = 0b10000000
)

// MaxSACKRanges is the most received-but-unacknowledged ranges one ACK
// carries; each is SACKRangeLen bytes on the wire, so an ACK payload never
// exceeds 192 bytes.
const (
	MaxSACKRanges = 16
	SACKRangeLen  = 12 // u64 start offset + u32 length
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
// bit 7 ACK), [2] direction, [3] reserved zero, [4:20] ConnID,
// [20:28] Off, [28:32] OrigLen, followed by Payload. Off and OrigLen always
// refer to the uncompressed stream.
//
// An ACK tells the sender that everything before Off has been received and
// lists further received ranges in Payload, SACKRangeLen bytes each (u64
// start, u32 length), at most MaxSACKRanges of them. ACK is exclusive with
// the other flags and always travels raw. Only the hybrid mode sends ACKs,
// on its download stream; a pair-mode peer never does.
type Frame struct {
	Codec   byte
	SYN     bool
	FIN     bool
	RST     bool
	PING    bool
	PONG    bool
	ACK     bool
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
	msg, err := encodeWire(f)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(msg), nil
}

// EncodeBinary serializes f for the hybrid download stream: a u32 big-endian
// length of the header plus wire payload, followed by those bytes. Frames
// concatenated this way are read back one at a time by DecodeBinary.
func EncodeBinary(f *Frame) ([]byte, error) {
	wire, err := encodeWire(f)
	if err != nil {
		return nil, err
	}
	msg := make([]byte, 4+len(wire))
	binary.BigEndian.PutUint32(msg, uint32(len(wire)))
	copy(msg[4:], wire)
	return msg, nil
}

// encodeWire returns the wire form of f: the 32-byte header followed by the
// payload as it travels (compressed only when flate paid off).
func encodeWire(f *Frame) ([]byte, error) {
	if f == nil {
		return nil, invalidFrame("nil frame")
	}
	if len(f.Payload) > MaxPayload {
		return nil, invalidFrame("payload of %d bytes exceeds MaxPayload %d", len(f.Payload), MaxPayload)
	}
	if f.Codec > CodecFlate {
		return nil, invalidFrame("reserved codec %d", f.Codec)
	}
	if f.Dir > DirServerToClient {
		return nil, invalidFrame("invalid direction %d", f.Dir)
	}
	if f.SYN && f.Off != 0 {
		return nil, invalidFrame("SYN must carry offset 0, got %d", f.Off)
	}
	if (f.RST || f.PING || f.PONG) && len(f.Payload) != 0 {
		return nil, invalidFrame("control frame RST/PING/PONG must have empty payload")
	}
	if f.ACK {
		if err := checkACK(f.Codec, f.SYN || f.FIN || f.RST || f.PING || f.PONG, len(f.Payload)); err != nil {
			return nil, err
		}
	}

	payload := f.Payload
	codec := CodecRaw
	origLen := len(f.Payload)
	if f.Codec == CodecFlate && origLen >= flateMinPayload {
		var buf bytes.Buffer
		w, err := flate.NewWriter(&buf, flate.BestSpeed)
		if err != nil {
			return nil, err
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
	if f.ACK {
		flags |= flagACK
	}
	msg[1] = flags
	msg[2] = f.Dir
	copy(msg[4:20], f.ConnID[:])
	binary.BigEndian.PutUint64(msg[20:28], f.Off)
	binary.BigEndian.PutUint32(msg[28:32], uint32(origLen))
	copy(msg[HeaderLen:], payload)
	return msg, nil
}

// checkACK is the ACK rulebook shared by encodeWire and parseWire: the flag
// excludes every other flag, the codec is raw and wireLen payload bytes are
// a whole number of SACK ranges, none to MaxSACKRanges.
func checkACK(codec byte, otherFlags bool, wireLen int) error {
	if otherFlags {
		return invalidFrame("ACK is exclusive with SYN/FIN/RST/PING/PONG")
	}
	if codec != CodecRaw {
		return invalidFrame("ACK must use the raw codec, got codec %d", codec)
	}
	if wireLen%SACKRangeLen != 0 || wireLen/SACKRangeLen > MaxSACKRanges {
		return invalidFrame("ACK payload of %d bytes is not 0..%d SACK ranges of %d bytes",
			wireLen, MaxSACKRanges, SACKRangeLen)
	}
	return nil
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
	return parseWire(msg)
}

// DecodeBinary reads one EncodeBinary frame from r: the u32 big-endian
// length, then that many bytes, parsed like a queue body. A length outside
// HeaderLen..HeaderLen+MaxPayload is rejected before it is read. A stream
// that ends on a frame boundary returns io.EOF, one cut inside a frame
// io.ErrUnexpectedEOF; other reader errors pass through unchanged.
func DecodeBinary(r io.Reader) (*Frame, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(prefix[:])
	if n < HeaderLen || n > HeaderLen+MaxPayload {
		return nil, invalidFrame("frame length %d is outside %d..%d", n, HeaderLen, HeaderLen+MaxPayload)
	}
	msg := make([]byte, n)
	if _, err := io.ReadFull(r, msg); err != nil {
		if errors.Is(err, io.EOF) {
			// The prefix promised a frame: a stream that ends right after it
			// is cut inside the frame, not at a boundary.
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return parseWire(msg)
}

// parseWire validates a wire message (header plus payload as it travels) and
// returns the frame it carries. Every check that needs only the header runs
// before the payload is decompressed, so no allocation exceeds the OrigLen
// the MaxPayload check already bounded.
func parseWire(msg []byte) (*Frame, error) {
	if len(msg) < HeaderLen {
		return nil, invalidFrame("body of %d bytes is shorter than the %d-byte header", len(msg), HeaderLen)
	}
	if msg[0] != Version {
		return nil, invalidFrame("unsupported version %d", msg[0])
	}
	flags := msg[1]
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
	if flags&flagACK != 0 {
		if err := checkACK(codec, flags&(flagSYN|flagFIN|flagRST|flagPING|flagPONG) != 0, len(wire)); err != nil {
			return nil, err
		}
	}
	if flags&(flagRST|flagPING|flagPONG) != 0 && origLen != 0 {
		return nil, invalidFrame("control frame RST/PING/PONG must have empty payload")
	}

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
		ACK:     flags&flagACK != 0,
		Dir:     msg[2],
		Off:     binary.BigEndian.Uint64(msg[20:28]),
		OrigLen: origLen,
		Payload: payload,
	}
	copy(f.ConnID[:], msg[4:20])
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
