package ymq

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

// dlID is the conn id of the downlink tests.
var dlID = [16]byte{0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10}

// dlWriter is the streamWriter of the downlink tests: it records every
// Write and Flush, fails every Write with err once set and, while block is
// set, waits on it before recording — entered signals that a Write has
// started and is waiting.
type dlWriter struct {
	mu      sync.Mutex
	writes  [][]byte
	flushes int
	err     error
	block   chan struct{}
	entered chan struct{}
}

func newDlWriter() *dlWriter {
	return &dlWriter{entered: make(chan struct{}, 1)}
}

func (w *dlWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	err, block := w.err, w.block
	w.mu.Unlock()
	if block != nil {
		select {
		case w.entered <- struct{}{}:
		default:
		}
		<-block
	}
	if err != nil {
		return 0, err
	}
	w.mu.Lock()
	w.writes = append(w.writes, append([]byte(nil), p...))
	w.mu.Unlock()
	return len(p), nil
}

func (w *dlWriter) Flush() {
	w.mu.Lock()
	w.flushes++
	w.mu.Unlock()
}

func (w *dlWriter) setErr(err error) {
	w.mu.Lock()
	w.err = err
	w.mu.Unlock()
}

// blockWrites makes every Write wait until the returned channel is closed.
func (w *dlWriter) blockWrites() (release chan struct{}) {
	release = make(chan struct{})
	w.mu.Lock()
	w.block = release
	w.mu.Unlock()
	return release
}

func (w *dlWriter) snapshot() (writes [][]byte, flushes int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([][]byte(nil), w.writes...), w.flushes
}

// dlDeadLog records onDead calls; wait blocks until the first one.
type dlDeadLog struct {
	mu     sync.Mutex
	causes []error
	notify chan struct{}
}

func newDlDeadLog() *dlDeadLog {
	return &dlDeadLog{notify: make(chan struct{}, 1)}
}

func (l *dlDeadLog) call(err error) {
	l.mu.Lock()
	l.causes = append(l.causes, err)
	l.mu.Unlock()
	select {
	case l.notify <- struct{}{}:
	default:
	}
}

func (l *dlDeadLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.causes)
}

func (l *dlDeadLog) last() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.causes) == 0 {
		return nil
	}
	return l.causes[len(l.causes)-1]
}

func (l *dlDeadLog) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-l.notify:
		return l.last()
	case <-time.After(5 * time.Second):
		t.Fatal("onDead was not called")
		return nil
	}
}

// dlNew is a downlink with a fresh fake clock and the recording writer.
func dlNew(t *testing.T, cfg *Config) (dead *dlDeadLog, w *dlWriter, d *downlink) {
	t.Helper()
	dead = newDlDeadLog()
	w = newDlWriter()
	d = newDownlink(dlID, cfg, dead.call, context.Background())
	t.Cleanup(d.close)
	dlSetClock(d, newFakeClock())
	return dead, w, d
}

func dlSetClock(d *downlink, clk *fakeClock) {
	d.mu.Lock()
	d.now = clk.Now
	d.mu.Unlock()
}

func dlWaitEntered(t *testing.T, w *dlWriter) {
	t.Helper()
	select {
	case <-w.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no Write started")
	}
}

func dlWaitClosed(t *testing.T, d *downlink) {
	t.Helper()
	select {
	case <-d.closed():
	case <-time.After(5 * time.Second):
		t.Fatal("the downlink did not close")
	}
}

func dlAssertOpen(t *testing.T, d *downlink, when string) {
	t.Helper()
	select {
	case <-d.closed():
		t.Fatalf("the downlink is closed %s", when)
	default:
	}
}

// dlData is a server data frame of n bytes at off, each byte distinct.
func dlData(off uint64, n int) *Frame {
	payload := make([]byte, n)
	for i := range payload {
		payload[i] = byte(off) ^ byte(i)
	}
	return &Frame{Dir: DirServerToClient, ConnID: dlID, Off: off, OrigLen: uint32(n), Payload: payload}
}

// dlWireLen is the EncodeBinary size of a raw frame of n payload bytes.
func dlWireLen(n int) int {
	return 4 + HeaderLen + n
}

func dlEncode(t *testing.T, f *Frame) []byte {
	t.Helper()
	msg, err := EncodeBinary(f)
	if err != nil {
		t.Fatalf("EncodeBinary: %v", err)
	}
	return msg
}

// dlDecode decodes the recorded writes as one stream.
func dlDecode(t *testing.T, writes [][]byte) []*Frame {
	t.Helper()
	var stream bytes.Buffer
	for _, msg := range writes {
		stream.Write(msg)
	}
	var frames []*Frame
	for {
		f, err := DecodeBinary(&stream)
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("DecodeBinary of the written stream: %v", err)
		}
		frames = append(frames, f)
	}
}

func TestDownlinkHoldsBeforeBind(t *testing.T) {
	dead, w, d := dlNew(t, nil)

	// Every kind of frame the server sends is held, in call order.
	frames := []*Frame{
		{SYN: true, Dir: DirServerToClient, ConnID: dlID},
		dlData(0, 100),
		{ACK: true, Dir: DirServerToClient, ConnID: dlID, Off: 100},
		{PONG: true, Dir: DirServerToClient, ConnID: dlID},
		{PING: true, Dir: DirServerToClient, ConnID: dlID},
		dlData(100, 50),
		{FIN: true, Dir: DirServerToClient, ConnID: dlID, Off: 150},
		{RST: true, Dir: DirServerToClient, ConnID: dlID},
	}
	for i, f := range frames {
		if err := d.Send(context.Background(), []*Frame{f}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	if writes, flushes := w.snapshot(); len(writes) != 0 || flushes != 0 {
		t.Fatalf("before bind the writer saw %d write(s) and %d flush(es)", len(writes), flushes)
	}
	dlAssertOpen(t, d, "with held frames")
	if d.bound() {
		t.Error("bound() is true before bind")
	}

	d.mu.Lock()
	held, heldLen := append([][]byte(nil), d.held...), d.heldLen
	d.mu.Unlock()
	if len(held) != len(frames) {
		t.Fatalf("%d frames held, want %d", len(held), len(frames))
	}
	want := 0
	for i, f := range frames {
		msg := dlEncode(t, f)
		want += len(msg)
		if !bytes.Equal(held[i], msg) {
			t.Errorf("held[%d] is not EncodeBinary of the frame", i)
		}
	}
	if heldLen != want {
		t.Errorf("heldLen = %d, want %d", heldLen, want)
	}

	// Empty sends are no-ops; an unencodable frame fails its own call and
	// nothing else.
	if err := d.Send(context.Background(), nil); err != nil {
		t.Errorf("Send(nil) = %v", err)
	}
	if err := d.Send(context.Background(), []*Frame{}); err != nil {
		t.Errorf("Send(empty) = %v", err)
	}
	bad := &Frame{Dir: DirServerToClient, ConnID: dlID, Payload: make([]byte, MaxPayload+1)}
	if err := d.Send(context.Background(), []*Frame{bad}); !errors.Is(err, ErrInvalidFrame) {
		t.Errorf("Send(unencodable) = %v, want ErrInvalidFrame", err)
	}
	d.mu.Lock()
	heldLen = d.heldLen
	d.mu.Unlock()
	if heldLen != want {
		t.Errorf("heldLen after the failed Send = %d, want %d", heldLen, want)
	}
	if n := dead.count(); n != 0 {
		t.Errorf("onDead was called %d time(s) on a held downlink", n)
	}
	dlAssertOpen(t, d, "after the failed Send")
}

func TestDownlinkBindFlushesHeld(t *testing.T) {
	dead, w, d := dlNew(t, nil)
	frames := []*Frame{
		{SYN: true, Dir: DirServerToClient, ConnID: dlID},
		dlData(0, 300),
		dlData(300, 40),
	}
	for i, f := range frames {
		if err := d.Send(context.Background(), []*Frame{f}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	if err := d.bind(w); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if !d.bound() {
		t.Error("bound() is false after bind")
	}
	dlAssertOpen(t, d, "after bind")
	writes, flushes := w.snapshot()
	if len(writes) != len(frames) || flushes != len(frames) {
		t.Fatalf("after bind the writer saw %d write(s) and %d flush(es), want %d each", len(writes), flushes, len(frames))
	}
	for i, f := range frames {
		if !bytes.Equal(writes[i], dlEncode(t, f)) {
			t.Errorf("write %d is not EncodeBinary of held frame %d", i, i)
		}
	}
	d.mu.Lock()
	held, heldLen, heldSince := d.held, d.heldLen, d.heldSince
	d.mu.Unlock()
	if held != nil || heldLen != 0 || !heldSince.IsZero() {
		t.Errorf("held = %d frames, %d bytes since %v after bind; want none", len(held), heldLen, heldSince)
	}

	// Live frames go straight through, in order, each flushed.
	live := []*Frame{dlData(340, 10), {ACK: true, Dir: DirServerToClient, ConnID: dlID, Off: 350}}
	if err := d.Send(context.Background(), live); err != nil {
		t.Fatalf("Send live: %v", err)
	}
	writes, flushes = w.snapshot()
	if len(writes) != 5 || flushes != 5 {
		t.Fatalf("after the live Send the writer saw %d write(s) and %d flush(es), want 5 each", len(writes), flushes)
	}
	for i, f := range live {
		if !bytes.Equal(writes[3+i], dlEncode(t, f)) {
			t.Errorf("write %d is not EncodeBinary of live frame %d", 3+i, i)
		}
	}

	// A second bind is refused and changes nothing: the first writer stays.
	other := newDlWriter()
	if err := d.bind(other); !errors.Is(err, ErrAlreadyBound) {
		t.Errorf("second bind = %v, want ErrAlreadyBound", err)
	}
	if ow, _ := other.snapshot(); len(ow) != 0 {
		t.Errorf("the second writer saw %d write(s)", len(ow))
	}
	if err := d.Send(context.Background(), []*Frame{dlData(350, 1)}); err != nil {
		t.Fatalf("Send after the refused bind: %v", err)
	}
	if writes, _ := w.snapshot(); len(writes) != 6 {
		t.Errorf("the first writer saw %d write(s) after the refused bind, want 6", len(writes))
	}
	if !d.bound() {
		t.Error("bound() is false after the refused bind")
	}
	if n := dead.count(); n != 0 {
		t.Errorf("onDead was called %d time(s) on a bound downlink", n)
	}
}

func TestDownlinkBindTimeoutTeardown(t *testing.T) {
	dead, w, d := dlNew(t, nil)
	clk := newFakeClock()
	dlSetClock(d, clk)

	// Nothing held: the clock can run as long as it likes.
	clk.Advance(10 * bindTimeout)
	d.checkBindTimeout()
	dlAssertOpen(t, d, "with nothing held")

	// Held now: alive until bindTimeout has passed, dead from then on.
	if err := d.Send(context.Background(), []*Frame{dlData(0, 10)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	clk.Advance(bindTimeout - time.Nanosecond)
	d.checkBindTimeout()
	dlAssertOpen(t, d, "just before the bind timeout")
	if n := dead.count(); n != 0 {
		t.Fatalf("onDead was called %d time(s) before the bind timeout", n)
	}
	clk.Advance(time.Nanosecond)
	d.checkBindTimeout()
	if err := dead.wait(t); !errors.Is(err, ErrBindTimeout) {
		t.Errorf("onDead cause = %v, want ErrBindTimeout", err)
	}
	if n := dead.count(); n != 1 {
		t.Errorf("onDead was called %d time(s), want 1", n)
	}
	dlWaitClosed(t, d)
	if d.bound() {
		t.Error("bound() is true after the bind timeout")
	}
	d.mu.Lock()
	held, heldLen, heldSince := d.held, d.heldLen, d.heldSince
	d.mu.Unlock()
	if held != nil || heldLen != 0 || !heldSince.IsZero() {
		t.Errorf("held = %d frames, %d bytes after the timeout; want none", len(held), heldLen)
	}
	if writes, _ := w.snapshot(); len(writes) != 0 {
		t.Errorf("the writer saw %d write(s) on an unbound downlink", len(writes))
	}

	// Later checks, sends and binds report nothing more; the cause stays.
	d.checkBindTimeout()
	clk.Advance(bindTimeout)
	d.checkBindTimeout()
	if err := d.Send(context.Background(), []*Frame{dlData(10, 1)}); !errors.Is(err, ErrBindTimeout) {
		t.Errorf("Send after the timeout = %v, want ErrBindTimeout", err)
	}
	if err := d.bind(w); !errors.Is(err, ErrBindTimeout) {
		t.Errorf("bind after the timeout = %v, want ErrBindTimeout, not ErrAlreadyBound", err)
	}
	d.close()
	if err := d.Send(context.Background(), []*Frame{dlData(11, 1)}); !errors.Is(err, ErrBindTimeout) {
		t.Errorf("Send after close on a dead downlink = %v, want the kept cause ErrBindTimeout", err)
	}
	if n := dead.count(); n != 1 {
		t.Errorf("onDead was called %d time(s) in total, want 1", n)
	}
}

func TestDownlinkHoldOverflowTeardown(t *testing.T) {
	// A 1 KiB hold: seven 100-byte frames fit (136 bytes each on the wire),
	// a 36-byte frame fills it exactly, one more byte overflows.
	old := holdBytes
	holdBytes = 1024
	t.Cleanup(func() { holdBytes = old })
	dead, w, d := dlNew(t, nil)
	for i := 0; i < 7; i++ {
		if err := d.Send(context.Background(), []*Frame{dlData(uint64(i*100), 100)}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	if err := d.Send(context.Background(), []*Frame{dlData(700, 36)}); err != nil {
		t.Fatalf("Send up to the cap: %v", err)
	}
	d.mu.Lock()
	heldLen := d.heldLen
	d.mu.Unlock()
	if heldLen != 1024 {
		t.Fatalf("heldLen = %d, want 1024", heldLen)
	}
	err := d.Send(context.Background(), []*Frame{dlData(736, 1)})
	if !errors.Is(err, ErrHoldOverflow) {
		t.Errorf("Send over the cap = %v, want ErrHoldOverflow", err)
	}
	if err := dead.wait(t); !errors.Is(err, ErrHoldOverflow) {
		t.Errorf("onDead cause = %v, want ErrHoldOverflow", err)
	}
	if n := dead.count(); n != 1 {
		t.Errorf("onDead was called %d time(s), want 1", n)
	}
	dlWaitClosed(t, d)
	d.mu.Lock()
	held, heldLen := d.held, d.heldLen
	d.mu.Unlock()
	if held != nil || heldLen != 0 {
		t.Errorf("held = %d frames, %d bytes after the overflow; want none", len(held), heldLen)
	}
	if writes, _ := w.snapshot(); len(writes) != 0 {
		t.Errorf("the writer saw %d write(s) on an unbound downlink", len(writes))
	}
	if err := d.bind(w); !errors.Is(err, ErrHoldOverflow) {
		t.Errorf("bind after the overflow = %v, want ErrHoldOverflow", err)
	}

	// A single batch over the cap is refused whole: nothing of it is held.
	dead2, _, d2 := dlNew(t, nil)
	err = d2.Send(context.Background(), []*Frame{dlData(0, 1024), dlData(1024, 10)})
	if !errors.Is(err, ErrHoldOverflow) {
		t.Errorf("Send of a batch over the cap = %v, want ErrHoldOverflow", err)
	}
	if err := dead2.wait(t); !errors.Is(err, ErrHoldOverflow) {
		t.Errorf("onDead cause = %v, want ErrHoldOverflow", err)
	}
	d2.mu.Lock()
	heldLen = d2.heldLen
	d2.mu.Unlock()
	if heldLen != 0 {
		t.Errorf("heldLen = %d after the refused batch, want 0", heldLen)
	}
	dlWaitClosed(t, d2)

	// One frame filling the cap exactly is held.
	_, _, d3 := dlNew(t, nil)
	if err := d3.Send(context.Background(), []*Frame{dlData(0, 1024-dlWireLen(0))}); err != nil {
		t.Errorf("Send of a frame exactly the cap = %v", err)
	}
	dlAssertOpen(t, d3, "with a frame exactly the cap")
}

func TestDownlinkWriteErrorTeardown(t *testing.T) {
	errBoom := errors.New("boom")
	dead, w, d := dlNew(t, nil)
	if err := d.Send(context.Background(), []*Frame{dlData(0, 330)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := d.bind(w); err != nil {
		t.Fatalf("bind: %v", err)
	}
	w.setErr(errBoom)
	batch := []*Frame{dlData(330, 10), dlData(340, 10)}
	err := d.Send(context.Background(), batch)
	if !errors.Is(err, errBoom) {
		t.Errorf("Send = %v, want the write error", err)
	}
	if err := dead.wait(t); !errors.Is(err, errBoom) {
		t.Errorf("onDead cause = %v, want the write error", err)
	}
	if n := dead.count(); n != 1 {
		t.Errorf("onDead was called %d time(s), want 1", n)
	}
	dlWaitClosed(t, d)
	if d.bound() {
		t.Error("bound() is true after a write error")
	}
	if writes, flushes := w.snapshot(); len(writes) != 1 || flushes != 1 {
		t.Errorf("the writer saw %d write(s) and %d flush(es); want the one flush of bind", len(writes), flushes)
	}
	if err := d.Send(context.Background(), []*Frame{dlData(350, 1)}); !errors.Is(err, errBoom) {
		t.Errorf("Send after the write error = %v, want the write error", err)
	}
	if err := d.bind(w); !errors.Is(err, errBoom) {
		t.Errorf("bind after the write error = %v, want the write error, not ErrAlreadyBound", err)
	}
	d.close()
	if err := d.Send(context.Background(), []*Frame{dlData(351, 1)}); !errors.Is(err, errBoom) {
		t.Errorf("Send after close on a dead downlink = %v, want the kept write error", err)
	}
	if n := dead.count(); n != 1 {
		t.Errorf("onDead was called %d time(s) in total, want 1", n)
	}

	// A write error while flushing the held frames at bind kills the same way.
	dead2, w2, d2 := dlNew(t, nil)
	if err := d2.Send(context.Background(), []*Frame{dlData(0, 10)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	w2.setErr(errBoom)
	if err := d2.bind(w2); !errors.Is(err, errBoom) {
		t.Errorf("bind over a failing writer = %v, want the write error", err)
	}
	if err := dead2.wait(t); !errors.Is(err, errBoom) {
		t.Errorf("onDead cause = %v, want the write error", err)
	}
	dlWaitClosed(t, d2)
	if d2.bound() {
		t.Error("bound() is true after bind failed on a write error")
	}
	if n := dead2.count(); n != 1 {
		t.Errorf("onDead was called %d time(s), want 1", n)
	}
}

func TestDownlinkKeepalivePing(t *testing.T) {
	errBoom := errors.New("boom")
	cfg := &Config{StreamKeepaliveSecs: 2}
	ka := 2 * time.Second
	dead, w, d := dlNew(t, cfg)
	clk := newFakeClock()
	dlSetClock(d, clk)

	// Before bind the stream may sit idle as long as it likes: nothing, PING
	// included, goes out before bind.
	if err := d.Send(context.Background(), []*Frame{dlData(0, 10)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	clk.Advance(10 * ka)
	d.checkKeepalive()
	if writes, flushes := w.snapshot(); len(writes) != 0 || flushes != 0 {
		t.Fatalf("before bind the writer saw %d write(s) and %d flush(es)", len(writes), flushes)
	}

	// bind flushes the held frame and starts the idle clock.
	if err := d.bind(w); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if writes, _ := w.snapshot(); len(writes) != 1 {
		t.Fatalf("after bind the writer saw %d write(s), want 1", len(writes))
	}
	clk.Advance(ka - time.Nanosecond)
	d.checkKeepalive()
	if writes, _ := w.snapshot(); len(writes) != 1 {
		t.Fatalf("idle just under the interval: %d write(s), want 1", len(writes))
	}
	clk.Advance(time.Nanosecond)
	d.checkKeepalive()
	writes, flushes := w.snapshot()
	if len(writes) != 2 || flushes != 2 {
		t.Fatalf("idle for the interval: %d write(s) and %d flush(es), want 2 each", len(writes), flushes)
	}
	pings := dlDecode(t, writes[1:])
	if len(pings) != 1 || !pings[0].PING || pings[0].PONG || pings[0].Dir != DirServerToClient || pings[0].ConnID != dlID || pings[0].Off != 0 || len(pings[0].Payload) != 0 {
		t.Fatalf("the keepalive frame = %+v, want a PING of this conn, server to client", pings)
	}
	// The PING is a write: the idle clock restarts from it.
	clk.Advance(ka - time.Nanosecond)
	d.checkKeepalive()
	if writes, _ := w.snapshot(); len(writes) != 2 {
		t.Fatalf("idle just under the interval after a PING: %d write(s), want 2", len(writes))
	}
	clk.Advance(time.Nanosecond)
	d.checkKeepalive()
	if writes, _ := w.snapshot(); len(writes) != 3 {
		t.Fatalf("idle for the interval after a PING: %d write(s), want 3", len(writes))
	}

	// Traffic keeps the stream alive by itself: no PING while frames flow
	// within the interval.
	clk.Advance(ka / 2)
	if err := d.Send(context.Background(), []*Frame{dlData(10, 5)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	clk.Advance(ka / 2)
	d.checkKeepalive()
	if writes, _ := w.snapshot(); len(writes) != 4 {
		t.Fatalf("idle half the interval after data: %d write(s), want 4", len(writes))
	}
	clk.Advance(ka / 2)
	if err := d.Send(context.Background(), []*Frame{dlData(15, 5)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	clk.Advance(ka / 2)
	d.checkKeepalive()
	if writes, _ := w.snapshot(); len(writes) != 5 {
		t.Fatalf("idle half the interval after the second data frame: %d write(s), want 5", len(writes))
	}
	clk.Advance(ka / 2)
	d.checkKeepalive()
	if writes, flushes := w.snapshot(); len(writes) != 6 || flushes != 6 {
		t.Fatalf("idle for the interval after data: %d write(s) and %d flush(es), want 6 each", len(writes), flushes)
	}
	if n := dead.count(); n != 0 {
		t.Errorf("onDead was called %d time(s) on a live downlink", n)
	}

	// A PING that cannot be written kills the downlink like any write error.
	w.setErr(errBoom)
	clk.Advance(ka)
	d.checkKeepalive()
	if err := dead.wait(t); !errors.Is(err, errBoom) {
		t.Errorf("onDead cause = %v, want the write error", err)
	}
	if n := dead.count(); n != 1 {
		t.Errorf("onDead was called %d time(s), want 1", n)
	}
	dlWaitClosed(t, d)
	if writes, _ := w.snapshot(); len(writes) != 6 {
		t.Errorf("the writer saw %d write(s) after the failed PING, want 6", len(writes))
	}

	// Nothing is written after close.
	dead2, w2, d2 := dlNew(t, cfg)
	clk2 := newFakeClock()
	dlSetClock(d2, clk2)
	if err := d2.bind(w2); err != nil {
		t.Fatalf("bind: %v", err)
	}
	d2.close()
	clk2.Advance(10 * ka)
	d2.checkKeepalive()
	if writes, _ := w2.snapshot(); len(writes) != 0 {
		t.Errorf("the writer saw %d write(s) after close, want 0", len(writes))
	}
	if n := dead2.count(); n != 0 {
		t.Errorf("onDead was called %d time(s) after close, want 0", n)
	}
}

// fakeTimers is the downlink tests' timer source on the fake clock, where
// production has time.AfterFunc: AfterFunc registers f with a deadline on
// the clock, Reset moves the deadline, Stop clears it, and Advance moves
// the clock forward stopping at the deadline of every armed timer on the
// way to run its function there, synchronously — so a function that re-arms
// itself for a time still within the step runs again before Advance returns,
// as a stream's PINGs follow one another.
type fakeTimers struct {
	clk  *fakeClock
	mu   sync.Mutex
	next int
	all  map[int]*fakeTimer
}

type fakeTimer struct {
	src      *fakeTimers
	id       int
	deadline time.Time // on clk; zero while stopped, and after a fire until re-armed
	f        func()
}

func newFakeTimers() *fakeTimers {
	return &fakeTimers{clk: newFakeClock(), all: map[int]*fakeTimer{}}
}

func (s *fakeTimers) afterFunc(d time.Duration, f func()) afterFuncTimer {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	t := &fakeTimer{src: s, id: s.next, deadline: s.clk.Now().Add(d), f: f}
	s.all[t.id] = t
	return t
}

func (t *fakeTimer) Reset(d time.Duration) bool {
	t.src.mu.Lock()
	defer t.src.mu.Unlock()
	armed := !t.deadline.IsZero()
	t.deadline = t.src.clk.Now().Add(d)
	return armed
}

func (t *fakeTimer) Stop() bool {
	t.src.mu.Lock()
	defer t.src.mu.Unlock()
	armed := !t.deadline.IsZero()
	t.deadline = time.Time{}
	return armed
}

// Advance moves the clock to now + step, stopping at the deadline of each
// armed timer on the way to run its function there.
func (s *fakeTimers) Advance(step time.Duration) {
	target := s.clk.Now().Add(step)
	for {
		var due time.Time
		var f func()
		s.mu.Lock()
		var next *fakeTimer
		for _, t := range s.all {
			if !t.deadline.IsZero() && !t.deadline.After(target) && (next == nil || t.deadline.Before(next.deadline)) {
				next = t
			}
		}
		if next != nil {
			due, f = next.deadline, next.f
			next.deadline = time.Time{}
		}
		s.mu.Unlock()
		if f == nil {
			break
		}
		clkAdvanceTo(s.clk, due)
		f()
	}
	clkAdvanceTo(s.clk, target)
}

// clkAdvanceTo moves the fake clock to t when that is ahead of it.
func clkAdvanceTo(clk *fakeClock, t time.Time) {
	if d := t.Sub(clk.Now()); d > 0 {
		clk.Advance(d)
	}
}

// dlUseTimers gives d the clock and the timer source of src: a test that
// drives the keepalive timer on fake time sets both before bind.
func dlUseTimers(d *downlink, src *fakeTimers) {
	d.mu.Lock()
	d.now = src.clk.Now
	d.after = src.afterFunc
	d.mu.Unlock()
}

// dlTimedWriter is the streamWriter of the keepalive period test: it
// records the clock time of every Write and then moves the clock on by
// latency, as a real write and flush take time on the clock — the
// downlink records a PING at the end of its write, a hair after the moment
// its timer fired. Used from one goroutine, like the test that drives it.
type dlTimedWriter struct {
	clk     *fakeClock
	latency time.Duration
	times   []time.Time
	writes  [][]byte
}

func (w *dlTimedWriter) Write(p []byte) (int, error) {
	w.times = append(w.times, w.clk.Now())
	w.writes = append(w.writes, bytes.Clone(p))
	w.clk.Advance(w.latency)
	return len(p), nil
}

func (w *dlTimedWriter) Flush() {}

// pingsAfter returns the write times of the PING frames written after the
// moment from, as durations from it.
func (w *dlTimedWriter) pingsAfter(t *testing.T, from time.Time) []time.Duration {
	t.Helper()
	var pings []time.Duration
	for i, f := range dlDecode(t, w.writes) {
		if f.PING && w.times[i].After(from) {
			pings = append(pings, w.times[i].Sub(from))
		}
	}
	return pings
}

// dlAssertPingPeriod wants a PING at ka, 2ka, 3ka... after the write that
// started the idle period — n of them over the span — each within
// minTimerTick of its mark, none before ka and no two further apart than ka
// + minTimerTick.
func dlAssertPingPeriod(t *testing.T, pings []time.Duration, ka time.Duration, n int) {
	t.Helper()
	if len(pings) != n {
		t.Errorf("%d PING(s) %v, want %d at %v apart", len(pings), pings, n, ka)
	}
	for i, at := range pings {
		want := time.Duration(i+1) * ka
		if at < ka || at-want < -minTimerTick || at-want > minTimerTick {
			t.Errorf("PING %d came %v after the last write, want %v within %v", i+1, at, want, minTimerTick)
		}
		if i > 0 && at-pings[i-1] > ka+minTimerTick {
			t.Errorf("PING %d follows the previous one by %v, want at most %v", i+1, at-pings[i-1], ka+minTimerTick)
		}
	}
}

// TestDownlinkKeepalivePeriod drives the keepalive of an idle bound stream
// through the timer source for 110 s of fake time, a second at a time, and
// wants a PING at every keepalive after the last write: at 20, 40, 60, 80
// and 100 s, each within minTimerTick, and none two further apart than
// keepalive + minTimerTick — whatever the phase of anything: a ticker at
// half the interval skips the tick that lands keepalive minus a hair after
// a PING, since the PING is recorded at the end of its write, and locks the
// period at one and a half intervals. The stream here takes a millisecond
// per write on the clock, which is that hair.
func TestDownlinkKeepalivePeriod(t *testing.T) {
	ka := time.Duration(DefaultStreamKeepaliveSecs) * time.Second
	const span = 110
	pings := int(time.Duration(span) * time.Second / ka)

	// Idle from bind on.
	dead, _, d := dlNew(t, nil)
	src := newFakeTimers()
	w := &dlTimedWriter{clk: src.clk, latency: time.Millisecond}
	dlUseTimers(d, src)
	if err := d.bind(w); err != nil {
		t.Fatalf("bind: %v", err)
	}
	bind := src.clk.Now()
	for sec := 0; sec < span; sec++ {
		src.Advance(time.Second)
	}
	dlAssertPingPeriod(t, w.pingsAfter(t, bind), ka, pings)
	if n := dead.count(); n != 0 {
		t.Errorf("onDead was called %d time(s) on an idle live downlink, want 0", n)
	}

	// A late GET: the idle clock starts at bind, not at the SYN.
	_, _, d2 := dlNew(t, nil)
	src2 := newFakeTimers()
	w2 := &dlTimedWriter{clk: src2.clk, latency: time.Millisecond}
	dlUseTimers(d2, src2)
	src2.Advance(9*time.Second + 500*time.Millisecond)
	if err := d2.bind(w2); err != nil {
		t.Fatalf("bind: %v", err)
	}
	bind2 := src2.clk.Now()
	for sec := 0; sec < span; sec++ {
		src2.Advance(time.Second)
	}
	dlAssertPingPeriod(t, w2.pingsAfter(t, bind2), ka, pings)

	// A frame at 15 s is a write: the next PING is due at 35 s, not 20.
	_, _, d3 := dlNew(t, nil)
	src3 := newFakeTimers()
	w3 := &dlTimedWriter{clk: src3.clk, latency: time.Millisecond}
	dlUseTimers(d3, src3)
	if err := d3.bind(w3); err != nil {
		t.Fatalf("bind: %v", err)
	}
	for sec := 0; sec < 15; sec++ {
		src3.Advance(time.Second)
	}
	if pings := w3.pingsAfter(t, time.Time{}); len(pings) != 0 {
		t.Fatalf("%d PING(s) %v before the frame at 15 s, want none", len(pings), pings)
	}
	if err := d3.Send(context.Background(), []*Frame{dlData(0, 10)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	data := len(w3.writes) - 1
	if frames := dlDecode(t, w3.writes); frames[data].PING {
		t.Fatal("the frame at 15 s is a PING")
	}
	for sec := 0; sec < span; sec++ {
		src3.Advance(time.Second)
	}
	dlAssertPingPeriod(t, w3.pingsAfter(t, w3.times[data]), ka, pings)
}

func TestDownlinkCloseClosesChan(t *testing.T) {
	dead, w, d := dlNew(t, nil)
	dlAssertOpen(t, d, "new")
	if err := d.Send(context.Background(), []*Frame{dlData(0, 10)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	d.close()
	dlWaitClosed(t, d)
	d.mu.Lock()
	held, heldLen := d.held, d.heldLen
	d.mu.Unlock()
	if held != nil || heldLen != 0 {
		t.Errorf("held = %d frames, %d bytes after close; want none", len(held), heldLen)
	}
	if d.bound() {
		t.Error("bound() is true after close")
	}
	if err := d.Send(context.Background(), []*Frame{dlData(10, 1)}); !errors.Is(err, ErrClosed) {
		t.Errorf("Send after close = %v, want ErrClosed", err)
	}
	if err := d.bind(w); !errors.Is(err, ErrClosed) {
		t.Errorf("bind after close = %v, want ErrClosed, not ErrAlreadyBound", err)
	}
	if writes, _ := w.snapshot(); len(writes) != 0 {
		t.Errorf("the writer saw %d write(s), want 0", len(writes))
	}
	if n := dead.count(); n != 0 {
		t.Errorf("onDead was called %d time(s) on close, want 0", n)
	}

	// Idempotent; the timers' checks are no-ops afterwards.
	d.close()
	dlWaitClosed(t, d)
	d.checkBindTimeout()
	d.checkKeepalive()
	if writes, _ := w.snapshot(); len(writes) != 0 {
		t.Errorf("the writer saw %d write(s) after the checks, want 0", len(writes))
	}

	// A bound downlink closes the same way.
	_, w2, d2 := dlNew(t, nil)
	if err := d2.bind(w2); err != nil {
		t.Fatalf("bind: %v", err)
	}
	dlAssertOpen(t, d2, "after bind")
	d2.close()
	dlWaitClosed(t, d2)
	if d2.bound() {
		t.Error("bound() is true after close")
	}
	if err := d2.Send(context.Background(), []*Frame{dlData(0, 1)}); !errors.Is(err, ErrClosed) {
		t.Errorf("Send after close = %v, want ErrClosed", err)
	}
	if err := d2.bind(w2); !errors.Is(err, ErrClosed) {
		t.Errorf("bind after close = %v, want ErrClosed, not ErrAlreadyBound", err)
	}
}

// A write in progress cannot be cut short: a Send blocked in a write
// finishes when the stream takes the write, whatever its context did
// meanwhile, and a close racing a write waits for it.
func TestDownlinkBlockedWriteCancelAndClose(t *testing.T) {
	dead, w, d := dlNew(t, nil)
	release := w.blockWrites()
	if err := d.bind(w); err != nil {
		t.Fatalf("bind: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Send(ctx, []*Frame{dlData(0, 10)}) }()
	dlWaitEntered(t, w)
	cancel()
	closeDone := make(chan struct{})
	go func() {
		d.close()
		close(closeDone)
	}()
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Send blocked through a cancelled context = %v, want nil: the write completed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return")
	}
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("close did not return")
	}
	dlWaitClosed(t, d)
	if writes, _ := w.snapshot(); len(writes) != 1 {
		t.Errorf("the writer saw %d write(s), want the one that was in progress", len(writes))
	}
	if err := d.Send(context.Background(), []*Frame{dlData(10, 1)}); !errors.Is(err, ErrClosed) {
		t.Errorf("Send after close = %v, want ErrClosed", err)
	}
	if n := dead.count(); n != 0 {
		t.Errorf("onDead was called %d time(s), want 0", n)
	}

	// The same with a keepalive PING in progress.
	dead2, w2, d2 := dlNew(t, &Config{StreamKeepaliveSecs: 2})
	clk := newFakeClock()
	dlSetClock(d2, clk)
	if err := d2.bind(w2); err != nil {
		t.Fatalf("bind: %v", err)
	}
	clk.Advance(2 * time.Second)
	release2 := w2.blockWrites()
	kaDone := make(chan struct{})
	go func() {
		d2.checkKeepalive()
		close(kaDone)
	}()
	dlWaitEntered(t, w2)
	go d2.close()
	close(release2)
	select {
	case <-kaDone:
	case <-time.After(5 * time.Second):
		t.Fatal("checkKeepalive did not return")
	}
	dlWaitClosed(t, d2)
	if writes, _ := w2.snapshot(); len(writes) != 1 {
		t.Errorf("the writer saw %d write(s), want the PING that was in progress", len(writes))
	}
	if n := dead2.count(); n != 0 {
		t.Errorf("onDead was called %d time(s), want 0", n)
	}
}
