package ymq

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	mrand "math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is the conn's replaceable clock: tests advance it and call
// checkGap/checkIdle directly instead of sleeping.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Now()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func swapClock(c *Conn, clk *fakeClock) {
	c.nowMu.Lock()
	c.now = clk.Now
	c.nowMu.Unlock()
}

// sentLog is the SendFunc recorder: it keeps the bodies of every send call
// and signals each call on notify, so tests wait on a channel instead of
// sleeping. When fail is set every send fails without recording.
type sentLog struct {
	mu     sync.Mutex
	bodies []string
	notify chan struct{}
	fail   error
}

func newSentLog() *sentLog {
	return &sentLog{notify: make(chan struct{}, 256)}
}

func (s *sentLog) send(ctx context.Context, bodies []string) error {
	s.mu.Lock()
	fail := s.fail
	if fail == nil {
		s.bodies = append(s.bodies, bodies...)
	}
	s.mu.Unlock()
	if fail == nil {
		select {
		case s.notify <- struct{}{}:
		default:
		}
	}
	return fail
}

func (s *sentLog) sentFrames(t *testing.T) []*Frame {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	frames := make([]*Frame, 0, len(s.bodies))
	for _, body := range s.bodies {
		f, err := Decode(body)
		if err != nil {
			t.Fatalf("Decode of a sent body: %v", err)
		}
		frames = append(frames, f)
	}
	return frames
}

// waitForSends waits until at least total bodies have been recorded,
// bounded. Bodies are counted, not calls: a batch call records several.
func (s *sentLog) waitForSends(t *testing.T, total int, what string) {
	t.Helper()
	for {
		s.mu.Lock()
		have := len(s.bodies)
		s.mu.Unlock()
		if have >= total {
			return
		}
		select {
		case <-s.notify:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %d sent bodies (%s), have %d", total, what, have)
		}
	}
}

// waitUntil waits until cond holds, re-checking on a short tick, bounded.
// The condition must become true regardless of timing; the bound only turns
// a broken invariant into a loud failure instead of a hang.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for !cond() {
		select {
		case <-time.After(200 * time.Microsecond):
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func testID(seed byte) [16]byte {
	var id [16]byte
	for i := range id {
		id[i] = seed + byte(i)
	}
	return id
}

// connConfig builds a small config for the conn tests. FlushIntervalMs stays
// zero, which the getter maps to the 20ms default, so partial segments go
// out through the real flusher ticker and tests wait on send notifications.
func connConfig(seg, capBytes int32) *Config {
	return &Config{
		SegmentBytes:    seg,
		ReorderCapBytes: capBytes,
		SendConcurrency: 2,
		GapTimeoutMs:    200,
		IdleTimeoutSecs: 30,
	}
}

func newTestConn(t *testing.T, outDir byte, id [16]byte, cfg *Config, send SendFunc) (*Conn, *fakeClock) {
	t.Helper()
	c := NewConn(context.Background(), id, outDir, cfg, send, context.Background())
	t.Cleanup(func() { c.Close() })
	clk := newFakeClock()
	swapClock(c, clk)
	return c, clk
}

func dataFrame(id [16]byte, dir byte, off uint64, payload []byte) *Frame {
	return &Frame{
		Dir:     dir,
		ConnID:  id,
		Off:     off,
		OrigLen: uint32(len(payload)),
		Payload: payload,
	}
}

func finFrame(id [16]byte, dir byte, end uint64) *Frame {
	return &Frame{Dir: dir, ConnID: id, FIN: true, Off: end}
}

func payloadOf(t *testing.T, n int, fill byte) []byte {
	t.Helper()
	p := make([]byte, n)
	for i := range p {
		p[i] = fill + byte(i)
	}
	return p
}

// readN reads exactly n bytes, bounded.
func readN(t *testing.T, c *Conn, n int, d time.Duration) []byte {
	t.Helper()
	out := make([]byte, n)
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(c, out)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ReadFull of %d bytes: %v", n, err)
		}
	case <-time.After(d):
		t.Fatalf("timed out reading %d bytes", n)
	}
	return out
}

// readUntilEOF reads to io.EOF, bounded.
func readUntilEOF(t *testing.T, c *Conn, d time.Duration) []byte {
	t.Helper()
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(c)
		done <- result{data, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("ReadAll to EOF: %v", r.err)
		}
		return r.data
	case <-time.After(d):
		t.Fatalf("timed out reading to EOF")
		return nil
	}
}

// readError expects a Read to fail with errReset, bounded.
func readReset(t *testing.T, c *Conn, d time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 16)
		_, err := c.Read(buf)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errReset) {
			t.Fatalf("Read after teardown: got %v, want errReset", err)
		}
	case <-time.After(d):
		t.Fatalf("timed out waiting for the reader error")
	}
}

func TestConnContiguousDelivery(t *testing.T) {
	id := testID(1)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	const n = 20
	payloads := make([][]byte, n)
	for i := range payloads {
		payloads[i] = payloadOf(t, 64, byte(i))
	}
	order := mrand.New(mrand.NewSource(42)).Perm(n)
	for _, i := range order {
		c.enqueue(dataFrame(id, DirServerToClient, uint64(i)*64, payloads[i]))
	}

	got := readN(t, c, n*64, 2*time.Second)
	want := make([]byte, 0, n*64)
	for _, p := range payloads {
		want = append(want, p...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("shuffled delivery produced different bytes: got %d bytes, want %d", len(got), len(want))
	}
	st := c.Stats()
	if st.FramesIn != n || st.Dups != 0 || st.BytesIn != n*64 {
		t.Fatalf("stats after contiguous delivery: %+v, want FramesIn=%d Dups=0 BytesIn=%d", st, n, n*64)
	}
}

func TestConnDuplicateDrop(t *testing.T) {
	id := testID(2)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	payload := payloadOf(t, 64, 0xAA)
	c.enqueue(dataFrame(id, DirServerToClient, 0, payload))
	c.enqueue(dataFrame(id, DirServerToClient, 0, payload))

	got := readN(t, c, 64, 2*time.Second)
	if !bytes.Equal(got, payload) {
		t.Fatal("delivered bytes differ from the payload")
	}
	st := c.Stats()
	if st.Dups != 1 || st.BytesIn != 64 || st.FramesIn != 2 {
		t.Fatalf("stats after a duplicate: %+v, want Dups=1 BytesIn=64 FramesIn=2", st)
	}
}

func TestConnGapPauseReset(t *testing.T) {
	id := testID(3)
	sent := newSentLog()
	cfg := connConfig(64, 256)
	c, clk := newTestConn(t, DirClientToServer, id, cfg, sent.send)

	var pauseCalls, resumeCalls int32
	c.SetPauseCallbacks(
		func() { atomic.AddInt32(&pauseCalls, 1) },
		func() { atomic.AddInt32(&resumeCalls, 1) },
	)

	// Frames 0..3 deliver, nextOff becomes 256. Frame 9 (offset 576) is past
	// nextOff+cap (512): the poller pauses once and the frame stays pending.
	for i := 0; i < 4; i++ {
		c.enqueue(dataFrame(id, DirServerToClient, uint64(i)*64, payloadOf(t, 64, byte(i))))
	}
	c.enqueue(dataFrame(id, DirServerToClient, 576, payloadOf(t, 64, 0xEE)))
	if got := atomic.LoadInt32(&pauseCalls); got != 1 {
		t.Fatalf("onPause called %d times after the beyond-cap hole, want 1", got)
	}
	if got := atomic.LoadInt32(&resumeCalls); got != 0 {
		t.Fatalf("onResume called %d times before any delivery, want 0", got)
	}

	// The hole never fills; the pending frame ages past the gap timeout.
	clk.Advance(300 * time.Millisecond)
	c.checkGap()
	readReset(t, c, 2*time.Second)

	if got := atomic.LoadInt32(&resumeCalls); got != 0 {
		t.Fatalf("onResume called %d times across the reset, want 0", got)
	}
	// The writer side is torn down too: a blocked or fresh Write fails.
	done := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("x"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Write after reset succeeded, want an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out writing after the reset")
	}
}

func TestConnFinEOF(t *testing.T) {
	id := testID(4)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	p0 := payloadOf(t, 64, 0x01)
	p1 := payloadOf(t, 64, 0x02)

	// FIN at the end of a delivered stream: immediate drain-then-EOF.
	c.enqueue(dataFrame(id, DirServerToClient, 0, p0))
	c.enqueue(dataFrame(id, DirServerToClient, 64, p1))
	c.enqueue(finFrame(id, DirServerToClient, 128))
	got := readUntilEOF(t, c, 2*time.Second)
	if !bytes.Equal(got, append(append([]byte{}, p0...), p1...)) {
		t.Fatalf("FIN delivery produced %d bytes, want %d", len(got), 128)
	}
	// A retransmitted FIN after EOF is a duplicate.
	c.enqueue(finFrame(id, DirServerToClient, 128))
	if st := c.Stats(); st.Dups != 1 {
		t.Fatalf("Dups after a late FIN: %d, want 1", st.Dups)
	}

	// FIN arriving before the data: EOF still lands after the drain.
	c2, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)
	c2.enqueue(finFrame(id, DirServerToClient, 128))
	c2.enqueue(dataFrame(id, DirServerToClient, 64, p1))
	c2.enqueue(dataFrame(id, DirServerToClient, 0, p0))
	got = readUntilEOF(t, c2, 2*time.Second)
	if !bytes.Equal(got, append(append([]byte{}, p0...), p1...)) {
		t.Fatalf("late-FIN delivery produced %d bytes, want %d", len(got), 128)
	}
}

func TestConnCapPauseResume(t *testing.T) {
	id := testID(5)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 256), sent.send)

	var pauseCalls, resumeCalls int32
	c.SetPauseCallbacks(
		func() { atomic.AddInt32(&pauseCalls, 1) },
		func() { atomic.AddInt32(&resumeCalls, 1) },
	)

	// nextOff is 0; frames at 64..256 fill the reorder cap exactly (256
	// bytes). Frame 5 pushes pendingBytes to 320 over the cap: kept, and
	// the poller pauses (the cap is the pause threshold, not a drop
	// limit — a dropped frame is a permanent hole).
	for i := 1; i <= 4; i++ {
		c.enqueue(dataFrame(id, DirServerToClient, uint64(i)*64, payloadOf(t, 64, byte(i))))
	}
	if st := c.Stats(); st.Pending != 4 {
		t.Fatalf("Pending after 4 out-of-order frames: %d, want 4", st.Pending)
	}
	c.enqueue(dataFrame(id, DirServerToClient, 320, payloadOf(t, 64, 0x55)))
	if got := atomic.LoadInt32(&pauseCalls); got != 1 {
		t.Fatalf("onPause called %d times after the cap overflow, want 1", got)
	}
	if st := c.Stats(); st.Pending != 5 {
		t.Fatalf("Pending with the over-cap frame held: %d, want 5", st.Pending)
	}

	// The missing head arrives: full cascade — the over-cap frame included
	// — the buffer drains, resume.
	c.enqueue(dataFrame(id, DirServerToClient, 0, payloadOf(t, 64, 0x00)))
	if got := atomic.LoadInt32(&resumeCalls); got != 1 {
		t.Fatalf("onResume called %d times after the drain, want 1", got)
	}

	got := readN(t, c, 6*64, 2*time.Second)
	want := make([]byte, 0, 6*64)
	for i := 0; i <= 5; i++ {
		fill := byte(i)
		if i == 5 {
			fill = 0x55
		}
		want = append(want, payloadOf(t, 64, fill)...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("cascade delivery differs: got %d bytes", len(got))
	}
	if st := c.Stats(); st.Pending != 0 || st.Dups != 0 || st.BytesIn != 384 {
		t.Fatalf("stats after the drain: %+v, want Pending=0 Dups=0 BytesIn=384", st)
	}
}

// TestConnHoleAtStartOverCapCompletes is the over-cap recovery scenario:
// 3 MiB arrives with a hole at offset 0 and a 2 MiB reorder cap. Every
// fetched frame must be kept — the cap only pauses the poller, dropping a
// fetched frame is a permanent hole (the queue message is already deleted
// and there is no retransmission) — and when the missing head frame lands
// (still within the pause's in-flight window), the cascade delivers the
// whole stream and the conn resumes.
func TestConnHoleAtStartOverCapCompletes(t *testing.T) {
	id := testID(14)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64*1024, 2*1024*1024), sent.send)

	const (
		frameLen = 64 * 1024
		frames   = 48 // 48 x 64 KiB = 3 MiB over the 2 MiB cap
	)
	payloads := make([][]byte, frames)
	for i := range payloads {
		payloads[i] = payloadOf(t, frameLen, byte(i))
	}
	var pauseCalls, resumeCalls int32
	c.SetPauseCallbacks(
		func() { atomic.AddInt32(&pauseCalls, 1) },
		func() { atomic.AddInt32(&resumeCalls, 1) },
	)

	// The response minus its head frame, as a burst that runs the reorder
	// buffer over the 2 MiB cap.
	for i := 1; i < frames; i++ {
		c.enqueue(dataFrame(id, DirServerToClient, uint64(i)*frameLen, payloads[i]))
	}
	if got := atomic.LoadInt32(&pauseCalls); got != 1 {
		t.Fatalf("onPause called %d times once over the cap, want 1", got)
	}
	if st := c.Stats(); st.Pending != frames-1 {
		t.Fatalf("Pending after the over-cap burst: %d, want %d (every fetched frame kept)", st.Pending, frames-1)
	}

	// The reader starts before the head frame: the head's cascade fills the
	// conn's bounded read pipe and blocks until it drains, so the reads must
	// already run when it lands.
	readDone := make(chan []byte, 1)
	go func() {
		out := make([]byte, frames*frameLen)
		if _, err := io.ReadFull(c, out); err != nil {
			readDone <- nil
			return
		}
		readDone <- out
	}()

	// The head frame lands: full cascade, the buffer drains, resume.
	c.enqueue(dataFrame(id, DirServerToClient, 0, payloads[0]))
	if got := atomic.LoadInt32(&resumeCalls); got != 1 {
		t.Fatalf("onResume called %d times after the drain, want 1", got)
	}

	want := make([]byte, 0, frames*frameLen)
	for _, p := range payloads {
		want = append(want, p...)
	}
	var got []byte
	select {
	case r := <-readDone:
		got = r
	case <-time.After(3 * time.Second):
		t.Fatal("timed out reading the 3 MiB stream")
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("delivered bytes differ from the 3 MiB stream")
	}
	if st := c.Stats(); st.Dups != 0 || st.Pending != 0 || st.BytesIn != uint64(frames*frameLen) || st.FramesIn != frames {
		t.Fatalf("stats after the over-cap recovery: %+v, want Dups=0 Pending=0 BytesIn=%d FramesIn=%d", st, frames*frameLen, frames)
	}
}

// TestConnCancelPendingFrames tears down a conn with a non-empty reorder
// buffer via its owning context: the pending map empties and the reader
// errors, so a cancelled conn leaks neither bytes nor state.
func TestConnCancelPendingFrames(t *testing.T) {
	id := testID(15)
	sent := newSentLog()
	ctx, cancel := context.WithCancel(context.Background())
	c := NewConn(ctx, id, DirClientToServer, connConfig(64, 4096), sent.send, context.Background())
	t.Cleanup(func() { c.Close() })

	c.enqueue(dataFrame(id, DirServerToClient, 64, payloadOf(t, 64, 0x02)))
	if st := c.Stats(); st.Pending != 1 {
		t.Fatalf("Pending before the cancel: %d, want 1", st.Pending)
	}
	cancel()
	waitUntil(t, "the teardown to drop the pending frame", func() bool {
		return c.Stats().Pending == 0
	})
	readReset(t, c, 2*time.Second)
}

func TestConnInvalidFramesIgnored(t *testing.T) {
	id := testID(6)
	otherID := testID(7)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	// Own direction: a client conn only receives server-to-client frames.
	c.enqueue(dataFrame(id, DirClientToServer, 0, payloadOf(t, 64, 0x01)))
	// Someone else's stream.
	c.enqueue(dataFrame(otherID, DirServerToClient, 0, payloadOf(t, 64, 0x02)))
	// A body with the reserved flag bit set: Decode rejects it before the
	// conn ever sees a frame, exactly as the poller path does via accept.
	h := make([]byte, HeaderLen)
	h[0] = Version
	h[1] = flagReservedBit | CodecRaw
	h[2] = DirServerToClient
	binary.BigEndian.PutUint32(h[28:32], 64)
	body := base64.StdEncoding.EncodeToString(append(h, payloadOf(t, 64, 0x03)...))
	if _, err := Decode(body); err == nil {
		t.Fatal("Decode accepted a reserved-flag body")
	}
	if c.accept(body) {
		t.Fatal("accept consumed a reserved-flag body")
	}
	// Wrong conn id through the full poller entry.
	wrong, err := Encode(dataFrame(otherID, DirServerToClient, 0, payloadOf(t, 64, 0x04)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if c.accept(wrong) {
		t.Fatal("accept consumed another stream's body")
	}

	if st := c.Stats(); st.FramesIn != 0 || st.BytesIn != 0 || st.Pending != 0 {
		t.Fatalf("stats after invalid frames: %+v, want everything zero", st)
	}
	// The conn still works.
	c.enqueue(dataFrame(id, DirServerToClient, 0, payloadOf(t, 64, 0x05)))
	got := readN(t, c, 64, 2*time.Second)
	if !bytes.Equal(got, payloadOf(t, 64, 0x05)) {
		t.Fatal("valid frame after invalid ones was not delivered")
	}
}

func TestConnRSTTeardown(t *testing.T) {
	id := testID(8)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	// The reader parks in Read first; the RST below must wake it with
	// errReset and interrupt the writer side.
	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 16)
		_, err := c.Read(buf)
		readDone <- err
	}()
	c.enqueue(&Frame{RST: true, Dir: DirServerToClient, ConnID: id})

	select {
	case err := <-readDone:
		if !errors.Is(err, errReset) {
			t.Fatalf("Read after RST: got %v, want errReset", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the reader error after RST")
	}
	writeDone := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("x"))
		writeDone <- err
	}()
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("Write after RST succeeded, want an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out writing after RST")
	}
	if st := c.Stats(); st.Pending != 0 {
		t.Fatalf("pending not dropped by RST: %d", st.Pending)
	}
}

func TestConnPingPong(t *testing.T) {
	id := testID(9)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	c.enqueue(&Frame{PING: true, Dir: DirServerToClient, ConnID: id})
	sent.waitForSends(t, 1, "PONG")

	frames := sent.sentFrames(t)
	if len(frames) != 1 {
		t.Fatalf("sent %d frames for a PING, want 1 PONG", len(frames))
	}
	pong := frames[0]
	if !pong.PONG || pong.PING || pong.FIN || pong.RST {
		t.Fatalf("answer flags wrong: %+v", pong)
	}
	if pong.Dir != DirClientToServer || pong.ConnID != id || len(pong.Payload) != 0 {
		t.Fatalf("PONG header wrong: dir=%d payload=%d", pong.Dir, len(pong.Payload))
	}
}

func TestConnWriteSegmenting(t *testing.T) {
	id := testID(10)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	if _, err := c.Write([]byte("hello")); err != nil {
		t.Fatalf("Write hello: %v", err)
	}
	sent.waitForSends(t, 1, "hello segment")
	if _, err := c.Write([]byte("world")); err != nil {
		t.Fatalf("Write world: %v", err)
	}
	sent.waitForSends(t, 2, "world segment")

	// 3 full segments plus a remainder: exactly 4 frames with contiguous
	// offsets.
	big := payloadOf(t, 3*64+5, 0x30)
	if _, err := c.Write(big); err != nil {
		t.Fatalf("Write big: %v", err)
	}
	sent.waitForSends(t, 5, "full segments")
	sent.waitForSends(t, 6, "remainder segment")

	frames := sent.sentFrames(t)
	if len(frames) != 6 {
		t.Fatalf("sent %d frames, want 6", len(frames))
	}
	// The full-segment batch and the remainder go out on concurrent send
	// calls, so the queue may see them in either order; offsets decide.
	sort.Slice(frames, func(i, j int) bool { return frames[i].Off < frames[j].Off })
	wantLens := []int{5, 5, 64, 64, 64, 5}
	off := uint64(0)
	for i, f := range frames {
		if int(f.OrigLen) != wantLens[i] {
			t.Fatalf("frame %d len %d, want %d", i, f.OrigLen, wantLens[i])
		}
		if f.Off != off {
			t.Fatalf("frame %d off %d, want %d", i, f.Off, off)
		}
		if f.Dir != DirClientToServer || f.ConnID != id {
			t.Fatalf("frame %d header wrong: dir=%d connID=%v", i, f.Dir, f.ConnID)
		}
		off += uint64(f.OrigLen)
	}
	if off != 207 {
		t.Fatalf("frames cover %d bytes, want 207", off)
	}
	if st := c.Stats(); st.BytesOut != off {
		t.Fatalf("BytesOut %d, want %d", st.BytesOut, off)
	}
}

func TestConnWriteConcurrentOffsets(t *testing.T) {
	id := testID(11)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	const writers, perWriter, chunk = 8, 50, 10
	var wg sync.WaitGroup
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				if _, err := c.Write(payloadOf(t, chunk, byte(g*perWriter+j))); err != nil {
					t.Errorf("Write: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Every byte staged and dispatched, bounded by send notifications.
	const total = writers * perWriter * chunk
	// Every dispatched byte is counted before its send call is spawned, and
	// a send call records its bodies before releasing the semaphore, so a
	// fully-drained semaphore means every body is recorded.
	// A send call records its bodies before releasing the semaphore, so a
	// fully-drained semaphore (len 0) means every body is recorded.
	waitUntil(t, "the dispatch of all staged bytes",
		func() bool { return len(c.sendSem) == 0 && c.Stats().BytesOut == total })

	frames := sent.sentFrames(t)
	// Concurrent send calls may reach the queue in any order; the offsets
	// must still tile the stream without gaps or duplicates.
	sort.Slice(frames, func(i, j int) bool { return frames[i].Off < frames[j].Off })
	off := uint64(0)
	for i, f := range frames {
		if f.Off != off {
			t.Fatalf("frame %d off %d, want %d (a gap or a duplicate)", i, f.Off, off)
		}
		off += uint64(f.OrigLen)
	}
	if off != total {
		t.Fatalf("frames cover %d bytes, want %d", off, total)
	}
}

func TestConnSendFailure(t *testing.T) {
	id := testID(12)
	sent := newSentLog()
	sent.fail = errors.New("queue down")
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	writeDone := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("hello"))
		writeDone <- err
	}()
	// The failed send tears the conn down; the reader must see it, twice.
	readReset(t, c, 2*time.Second)
	readReset(t, c, 2*time.Second)
	select {
	case <-writeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the Write to return")
	}
}

func TestConnCloseFinOffset(t *testing.T) {
	id := testID(13)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	if _, err := c.Write(payloadOf(t, 100, 0x77)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	// 100 bytes over a 64-byte segment: the pump dispatches one full segment
	// at once, the flusher ticker sends the 36-byte remainder.
	sent.waitForSends(t, 2, "data segment and remainder")
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	sent.waitForSends(t, 3, "FIN")

	frames := sent.sentFrames(t)
	if len(frames) != 3 {
		t.Fatalf("sent %d frames, want full + remainder + FIN", len(frames))
	}
	sort.Slice(frames, func(i, j int) bool { return frames[i].Off < frames[j].Off })
	if frames[0].Off != 0 || frames[0].OrigLen != 64 || frames[1].Off != 64 || frames[1].OrigLen != 36 {
		t.Fatalf("data frames wrong: %d x %d and %d x %d", frames[0].Off, frames[0].OrigLen, frames[1].Off, frames[1].OrigLen)
	}
	fin := frames[2]
	if !fin.FIN {
		t.Fatal("the last frame is not a FIN")
	}
	if fin.Off != 100 {
		t.Fatalf("FIN off %d, want the stream length 100", fin.Off)
	}

	done := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("x"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Write after Close succeeded, want an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out writing after Close")
	}
}

// TestConnEndToEndOverFakeQueue pushes 1 MiB of crypto/rand bytes from a
// client conn to a server conn across a FakeQueue pair, pumping the queue
// manually the way the poller will: OnSend signals, ReceiveMessage, Decode,
// enqueue, DeleteMessageBatch.
func TestConnEndToEndOverFakeQueue(t *testing.T) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	up := NewFakeQueue()
	down := NewFakeQueue()

	connA, _ := newTestConn(t, DirClientToServer, id, connConfig(0, 0), func(ctx context.Context, bodies []string) error {
		return up.SendMessageBatch(ctx, "up", bodies)
	})
	connB, _ := newTestConn(t, DirServerToClient, id, connConfig(0, 0), func(ctx context.Context, bodies []string) error {
		return down.SendMessageBatch(ctx, "down", bodies)
	})

	// The pump for the up queue: every body A sends is decoded and fed to B,
	// then acknowledged with a delete.
	notify := make(chan string, 1024)
	up.OnSend = func(queueURL, body string) {
		if queueURL == "up" {
			select {
			case notify <- body:
			default:
			}
		}
	}
	pumpCtx, stopPump := context.WithCancel(context.Background())
	defer stopPump()
	go func() {
		drain := func() {
			for {
				msgs, err := up.ReceiveMessage(pumpCtx, "up", sqsBatchMaxEntries, 0, 30)
				if err != nil || len(msgs) == 0 {
					return
				}
				handles := make([]string, 0, len(msgs))
				for _, m := range msgs {
					connB.accept(m.Body)
					handles = append(handles, m.ReceiptHandle)
				}
				if err := up.DeleteMessageBatch(pumpCtx, "up", handles); err != nil {
					return
				}
				if len(msgs) < sqsBatchMaxEntries {
					return
				}
			}
		}
		for {
			select {
			case <-pumpCtx.Done():
				return
			case <-notify:
				drain()
			}
		}
	}()

	payload := make([]byte, 1<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	writeDone := make(chan error, 1)
	go func() {
		_, err := connA.Write(payload)
		writeDone <- err
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("Write of 1 MiB: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out writing 1 MiB (backpressure never released)")
	}
	if err := connA.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	hashB := sha256.New()
	copyDone := make(chan error, 1)
	go func() {
		n, err := io.Copy(hashB, connB)
		if err != nil {
			copyDone <- fmt.Errorf("Copy: %w", err)
			return
		}
		if n != int64(len(payload)) {
			copyDone <- fmt.Errorf("received %d bytes, want %d", n, len(payload))
			return
		}
		copyDone <- nil
	}()
	select {
	case err := <-copyDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out reading 1 MiB to EOF (FIN never arrived)")
	}

	inSum := sha256.Sum256(payload)
	outSum := hashB.Sum(nil)
	inHex, outHex := hex.EncodeToString(inSum[:]), hex.EncodeToString(outSum[:])
	if inHex != outHex {
		t.Fatalf("sha256 mismatch: input %s, received %s", inHex, outHex)
	}
	fmt.Printf("E2E-SHA256 round-trip over the fake queue pair: input sha256=%s received sha256=%s bytes=%d framesOut=%d\n",
		inHex, outHex, len(payload), connA.Stats().FramesOut)
}
