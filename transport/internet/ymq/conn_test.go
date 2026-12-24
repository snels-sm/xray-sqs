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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/log"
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

// sentLog is the SendFunc recorder: it keeps the frames of every send call
// and signals each call on notify, so tests wait on a channel instead of
// sleeping. When fail is set every send fails without recording; when hold
// is set a send blocks on it after recording, until released or the send's
// context ends.
type sentLog struct {
	mu     sync.Mutex
	frames []*Frame
	calls  int
	notify chan struct{}
	fail   error
	hold   chan struct{}
}

func newSentLog() *sentLog {
	return &sentLog{notify: make(chan struct{}, 256)}
}

func (s *sentLog) send(ctx context.Context, frames []*Frame) error {
	s.mu.Lock()
	fail := s.fail
	hold := s.hold
	if fail == nil {
		s.frames = append(s.frames, frames...)
		s.calls++
	}
	s.mu.Unlock()
	if fail != nil {
		return fail
	}
	select {
	case s.notify <- struct{}{}:
	default:
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// sentFrames returns every recorded frame in send order.
func (s *sentLog) sentFrames() []*Frame {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*Frame(nil), s.frames...)
}

// filter returns the recorded frames keep accepts, in send order.
func (s *sentLog) filter(keep func(*Frame) bool) []*Frame {
	var out []*Frame
	for _, f := range s.sentFrames() {
		if keep(f) {
			out = append(out, f)
		}
	}
	return out
}

func (s *sentLog) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames)
}

func (s *sentLog) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// coveredBytes returns the total OrigLen of every recorded frame: tests
// wait on the coverage reaching the written total instead of proxy signals
// like a drained send semaphore, which can be empty before dispatch has
// even begun.
func (s *sentLog) coveredBytes() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total uint64
	for _, f := range s.frames {
		total += uint64(f.OrigLen)
	}
	return total
}

// waitForSends waits until at least total frames have been recorded,
// bounded. Frames are counted, not calls: a batch call records several.
func (s *sentLog) waitForSends(t *testing.T, total int, what string) {
	t.Helper()
	for {
		have := s.count()
		if have >= total {
			return
		}
		select {
		case <-s.notify:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %d sent frames (%s), have %d", total, what, have)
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
	return newConnWith(t, outDir, id, cfg, send, false, false)
}

// newConnWith builds a conn with the hybrid flags: sendACKs is the hybrid
// server, trackSends the hybrid client.
func newConnWith(t *testing.T, outDir byte, id [16]byte, cfg *Config, send SendFunc, sendACKs, trackSends bool) (*Conn, *fakeClock) {
	t.Helper()
	c := NewConn(context.Background(), id, outDir, cfg, send, sendACKs, trackSends, context.Background())
	t.Cleanup(func() { c.Close() })
	clk := newFakeClock()
	swapClock(c, clk)
	return c, clk
}

// hybridConfig is connConfig with the hybrid reliability knobs: a 2 s ack
// timeout and an ACK window, on the fake clock.
func hybridConfig(seg, capBytes, windowBytes int32) *Config {
	cfg := connConfig(seg, capBytes)
	cfg.AckTimeoutMs = 2000
	cfg.AckWindowBytes = windowBytes
	return cfg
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
		c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(i)*64, payloads[i]))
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
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, payload))
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, payload))

	got := readN(t, c, 64, 2*time.Second)
	if !bytes.Equal(got, payload) {
		t.Fatal("delivered bytes differ from the payload")
	}
	st := c.Stats()
	if st.Dups != 1 || st.BytesIn != 64 || st.FramesIn != 2 {
		t.Fatalf("stats after a duplicate: %+v, want Dups=1 BytesIn=64 FramesIn=2", st)
	}
}

func TestConnGapReset(t *testing.T) {
	id := testID(3)
	sent := newSentLog()
	cfg := connConfig(64, 256)
	c, clk := newTestConn(t, DirClientToServer, id, cfg, sent.send)

	// Frames 0..3 deliver, nextOff becomes 256. Frame 9 (offset 576) sits
	// past nextOff+cap (512) and stays pending behind its hole.
	for i := 0; i < 4; i++ {
		c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(i)*64, payloadOf(t, 64, byte(i))))
	}
	c.enqueueFrame(dataFrame(id, DirServerToClient, 576, payloadOf(t, 64, 0xEE)))
	if st := c.Stats(); st.Pending != 1 {
		t.Fatalf("Pending after the beyond-cap hole: %d, want 1 (never drop)", st.Pending)
	}

	// The hole never fills; the pending frame ages past the gap timeout.
	clk.Advance(300 * time.Millisecond)
	c.checkGap()
	readReset(t, c, 2*time.Second)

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
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, p0))
	c.enqueueFrame(dataFrame(id, DirServerToClient, 64, p1))
	c.enqueueFrame(finFrame(id, DirServerToClient, 128))
	got := readUntilEOF(t, c, 2*time.Second)
	if !bytes.Equal(got, append(append([]byte{}, p0...), p1...)) {
		t.Fatalf("FIN delivery produced %d bytes, want %d", len(got), 128)
	}
	// A retransmitted FIN after EOF is a duplicate.
	c.enqueueFrame(finFrame(id, DirServerToClient, 128))
	if st := c.Stats(); st.Dups != 1 {
		t.Fatalf("Dups after a late FIN: %d, want 1", st.Dups)
	}

	// FIN arriving before the data: EOF still lands after the drain.
	c2, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)
	c2.enqueueFrame(finFrame(id, DirServerToClient, 128))
	c2.enqueueFrame(dataFrame(id, DirServerToClient, 64, p1))
	c2.enqueueFrame(dataFrame(id, DirServerToClient, 0, p0))
	got = readUntilEOF(t, c2, 2*time.Second)
	if !bytes.Equal(got, append(append([]byte{}, p0...), p1...)) {
		t.Fatalf("late-FIN delivery produced %d bytes, want %d", len(got), 128)
	}
}

// warningRecorder stands in for the package's test log handler for the
// duration of one test and keeps every logged line, so the test can count
// the warnings of one conn. The log handler is process-global, hence the
// restore at cleanup; no test of this package runs in parallel.
type warningRecorder struct {
	testLogHandler
	mu    sync.Mutex
	lines []string
}

func (h *warningRecorder) Handle(msg log.Message) {
	if gm, ok := msg.(*log.GeneralMessage); ok {
		h.mu.Lock()
		h.lines = append(h.lines, fmt.Sprint(gm.Content))
		h.mu.Unlock()
	}
	h.testLogHandler.Handle(msg)
}

// count returns how many logged lines contain s.
func (h *warningRecorder) count(s string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, line := range h.lines {
		if strings.Contains(line, s) {
			n++
		}
	}
	return n
}

// recordWarnings installs a warningRecorder and restores the package's
// plain test handler at cleanup.
func recordWarnings(t *testing.T) *warningRecorder {
	t.Helper()
	h := &warningRecorder{}
	log.RegisterHandler(h)
	t.Cleanup(func() { log.RegisterHandler(testLogHandler{}) })
	return h
}

// TestConnResetOverCap holds segments behind a hole past the hard reorder
// cap: every frame is kept up to the cap, and the one that crosses it
// resets the conn — one warning naming the pending bytes and the hole, one
// RST on the wire, errReset on the reader, the buffer dropped. Frames that
// land after it, over the cap again, are not buffered and change nothing:
// a reset is once per conn.
func TestConnResetOverCap(t *testing.T) {
	id := testID(5)
	sent := newSentLog()
	warns := recordWarnings(t)
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 128), sent.send)
	capBytes := c.capBytes // the explicit 128 is raised to ReorderCapFor

	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, payloadOf(t, 64, 0)))
	// 64-byte frames behind the hole at 64: kept one by one up to the cap.
	i := 1
	for ; uint64(i)*64 <= uint64(capBytes); i++ {
		c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(i+1)*64, payloadOf(t, 64, byte(i+1))))
		if st := c.Stats(); st.Pending != uint64(i) || c.isTorn() {
			t.Fatalf("frame %d under the cap: Pending=%d torn=%v, want %d kept and no reset", i+1, st.Pending, c.isTorn(), i)
		}
	}
	// The next frame crosses the cap: the reset.
	c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(i+1)*64, payloadOf(t, 64, 0xEE)))
	readReset(t, c, 2*time.Second)
	if !c.capExceeded {
		t.Fatal("the over-cap reset ran without capExceeded set")
	}
	rsts := sent.filter(func(f *Frame) bool { return f.RST })
	if len(rsts) != 1 {
		t.Fatalf("%d RST frame(s) on the wire, want exactly 1", len(rsts))
	}
	if rsts[0].Dir != DirClientToServer || rsts[0].ConnID != id {
		t.Fatalf("RST header wrong: dir=%d connID=%v", rsts[0].Dir, rsts[0].ConnID)
	}
	if n := warns.count("reorder buffer over the hard cap"); n != 1 {
		t.Fatalf("the over-cap warning fired %d times, want exactly 1", n)
	}
	if n := warns.count(fmt.Sprintf("%d bytes pending behind the hole at 64: resetting", i*64)); n != 1 {
		t.Fatalf("the over-cap warning names the pending bytes and the hole %d times, want exactly 1", n)
	}
	if st := c.Stats(); st.Pending != 0 {
		t.Fatalf("pending not dropped by the reset: %d", st.Pending)
	}

	// More frames behind the hole find a reset conn: nothing buffered, no
	// second RST, no second warning.
	for j := i + 2; j <= i+6; j++ {
		c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(j)*64, payloadOf(t, 64, byte(j))))
	}
	if st := c.Stats(); st.Pending != 0 {
		t.Fatalf("frames after the reset were buffered: Pending=%d", st.Pending)
	}
	if n := len(sent.filter(func(f *Frame) bool { return f.RST })); n != 1 {
		t.Fatalf("%d RST frames after more over-cap frames, want still 1", n)
	}
	if n := warns.count("reorder buffer over the hard cap"); n != 1 {
		t.Fatalf("%d over-cap warnings after more over-cap frames, want still 1", n)
	}
}

// TestConnHoleAtStartOverCapCompletes is the big-burst recovery scenario:
// 3 MiB arrives with a hole at offset 0 and a 4 MiB reorder cap. Every
// fetched frame must be kept — dropping a fetched frame is a permanent
// hole in the pair mode (the queue message is already deleted and nothing
// retransmits) — and the burst stays under the hard cap; when the missing
// head frame lands, the cascade delivers the whole stream.
func TestConnHoleAtStartOverCapCompletes(t *testing.T) {
	id := testID(14)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64*1024, 4*1024*1024), sent.send)

	const (
		frameLen = 64 * 1024
		frames   = 48 // 48 x 64 KiB = 3 MiB under the 4 MiB cap
	)
	payloads := make([][]byte, frames)
	for i := range payloads {
		payloads[i] = payloadOf(t, frameLen, byte(i))
	}

	// The response minus its head frame, as a burst that fills most of the
	// 4 MiB cap; every fetched frame is kept.
	for i := 1; i < frames; i++ {
		c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(i)*frameLen, payloads[i]))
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

	// The head frame lands: the full cascade drains the buffer.
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, payloads[0]))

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
	c := NewConn(ctx, id, DirClientToServer, connConfig(64, 4096), sent.send, false, false, context.Background())
	t.Cleanup(func() { c.Close() })

	c.enqueueFrame(dataFrame(id, DirServerToClient, 64, payloadOf(t, 64, 0x02)))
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
	c.enqueueFrame(dataFrame(id, DirClientToServer, 0, payloadOf(t, 64, 0x01)))
	// Someone else's stream.
	c.enqueueFrame(dataFrame(otherID, DirServerToClient, 0, payloadOf(t, 64, 0x02)))
	// An ACK whose payload is not a whole number of SACK ranges: Decode
	// rejects it before the conn ever sees a frame, exactly as the poller
	// path does via accept.
	h := make([]byte, HeaderLen)
	h[0] = Version
	h[1] = flagACK | CodecRaw
	h[2] = DirServerToClient
	binary.BigEndian.PutUint32(h[28:32], 1)
	body := base64.StdEncoding.EncodeToString(append(h, 0x03))
	if _, err := Decode(body); err == nil {
		t.Fatal("Decode accepted an ACK with a non-multiple-of-12 payload")
	}
	if c.accept(body) {
		t.Fatal("accept consumed an invalid ACK body")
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
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, payloadOf(t, 64, 0x05)))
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
	c.enqueueFrame(&Frame{RST: true, Dir: DirServerToClient, ConnID: id})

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

	c.enqueueFrame(&Frame{PING: true, Dir: DirServerToClient, ConnID: id})
	sent.waitForSends(t, 1, "PONG")

	frames := sent.sentFrames()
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

	frames := sent.sentFrames()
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

	const total = writers * perWriter * chunk
	// Wait on the recorded coverage itself: the semaphore can drain before
	// any dispatch, and BytesOut counts staged bytes, so neither proves the
	// send func has recorded every body.
	waitUntil(t, "the send func to record every staged byte",
		func() bool { return sent.coveredBytes() == uint64(total) })

	frames := sent.sentFrames()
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

	frames := sent.sentFrames()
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

	connA, _ := newTestConn(t, DirClientToServer, id, connConfig(0, 0), queueSender(up, "up"))
	connB, _ := newTestConn(t, DirServerToClient, id, connConfig(0, 0), queueSender(down, "down"))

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

// ---- hybrid mode: acknowledgement, retransmission, window ----

// hybridPair is a hybrid client conn (trackSends) wired to a hybrid server
// conn (sendACKs) of one stream id: the client's frames go to
// server.enqueueFrame and the server's ACKs to client.enqueueFrame,
// through hooks a test uses to lose frames. Both conns share one fake
// clock and one log of what each side handed its send func, lost or not.
type hybridPair struct {
	client     *Conn
	server     *Conn
	clk        *fakeClock
	fromClient *sentLog
	fromServer *sentLog
	// dropData sees every frame the client sends before the server does;
	// true loses it. dropACK is the same for the server's ACKs. holdACK,
	// when set, blocks the delivery of every ACK until it is closed.
	dropData func(*Frame) bool
	dropACK  func(*Frame) bool
	holdACK  chan struct{}
	// gateACK, when set, decides whether an ACK the server built is
	// recorded and delivered at all. It runs when the ACK is handed to the
	// send func, before the log: a frame it rejects never existed. A test
	// uses it to drop ACKs built from state it has not finished setting up.
	gateACK func(*Frame) bool
}

func newHybridPair(t *testing.T, id [16]byte, cfg *Config) *hybridPair {
	t.Helper()
	p := &hybridPair{clk: newFakeClock(), fromClient: newSentLog(), fromServer: newSentLog()}
	p.client, _ = newConnWith(t, DirClientToServer, id, cfg, func(ctx context.Context, frames []*Frame) error {
		if err := p.fromClient.send(ctx, frames); err != nil {
			return err
		}
		for _, f := range frames {
			if p.dropData == nil || !p.dropData(f) {
				p.server.enqueueFrame(f)
			}
		}
		return nil
	}, false, true)
	p.server, _ = newConnWith(t, DirServerToClient, id, cfg, func(ctx context.Context, frames []*Frame) error {
		var pass []*Frame
		for _, f := range frames {
			if p.gateACK != nil && !p.gateACK(f) {
				continue
			}
			pass = append(pass, f)
		}
		if err := p.fromServer.send(ctx, pass); err != nil {
			return err
		}
		if p.holdACK != nil {
			<-p.holdACK
		}
		for _, f := range pass {
			if p.dropACK == nil || !p.dropACK(f) {
				p.client.enqueueFrame(f)
			}
		}
		return nil
	}, true, false)
	swapClock(p.client, p.clk)
	swapClock(p.server, p.clk)
	return p
}

// acks returns the ACK frames the server handed its send func, lost or not.
func (p *hybridPair) acks() []*Frame {
	return p.fromServer.filter(func(f *Frame) bool { return f.ACK })
}

// ackFrame is the server's ACK of the client's conn: off is its read
// position, ranges what it holds beyond it.
func ackFrame(id [16]byte, off uint64, ranges ...sackRange) *Frame {
	return &Frame{ACK: true, Dir: DirServerToClient, ConnID: id, Off: off, Payload: encodeSACK(ranges)}
}

// TestConnAckRetransmit is the loss scenario of the hybrid mode. Segment 7
// is lost on the way up and the server's first ACK is lost on the way down,
// so nothing tells the client what happened: after ackTimeout its
// retransmit timer resends everything unacknowledged. The server drops the
// duplicates and re-ACKs — the duplicate case is what repairs a lost ACK —
// now with the read position past the resent segment, and the client's
// txQueue empties. Then, with every ACK lost, six expiries of the timer
// spend the retransmit budget: the sixth sends no more data, puts an RST on
// the wire and resets the conn.
func TestConnAckRetransmit(t *testing.T) {
	const seg, n = 64, 10
	cfg := hybridConfig(seg, 1<<20, 1<<20)
	ackTimeout := 2 * time.Second

	t.Run("lost segment and lost ACK recover", func(t *testing.T) {
		id := testID(0x50)
		p := newHybridPair(t, id, cfg)
		var lost7, passACKs atomic.Bool
		p.dropData = func(f *Frame) bool {
			if !isData(f) || f.Off != 7*seg {
				return false
			}
			if lost7.CompareAndSwap(false, true) {
				return true
			}
			// The resend of 7 is through: from here the ACKs pass too.
			passACKs.Store(true)
			return false
		}
		p.dropACK = func(*Frame) bool { return !passACKs.Load() }

		payload := payloadOf(t, n*seg, 0x60)
		if _, err := p.client.Write(payload); err != nil {
			t.Fatalf("Write: %v", err)
		}
		waitUntil(t, "the client's txQueue to hold every segment", func() bool { return p.client.Stats().Unacked == n })
		// The server acknowledges what landed — 0..6 in sequence, 8 and 9
		// pending — and that ACK is lost: nothing reaches the txQueue.
		waitUntil(t, "the server's first ACK", func() bool { return len(p.acks()) == 1 })
		if st := p.client.Stats(); st.AcksIn != 0 || st.Unacked != n {
			t.Fatalf("the lost ACK reached the client: AcksIn=%d Unacked=%d", st.AcksIn, st.Unacked)
		}
		if st := p.server.Stats(); st.Pending != 2 {
			t.Fatalf("server pending after the burst: %d, want the two segments past the hole", st.Pending)
		}

		// The timer: every segment is now older than ackTimeout.
		p.clk.Advance(ackTimeout)
		p.client.retransmitDue()
		waitUntil(t, "the server's re-ACK after the resend", func() bool { return len(p.acks()) == 2 })
		second := p.acks()[1]
		if second.Off != n*seg || len(second.Payload) != 0 {
			t.Fatalf("re-ACK: off=%d sack=%d bytes, want off=%d and no SACK", second.Off, len(second.Payload), n*seg)
		}
		waitUntil(t, "the client's txQueue to empty", func() bool { return p.client.Stats().Unacked == 0 })
		if st := p.client.Stats(); st.Retransmits != n || st.AcksIn != 1 {
			t.Fatalf("client after the re-ACK: Retransmits=%d AcksIn=%d, want %d and 1", st.Retransmits, st.AcksIn, n)
		}
		// sendACK counts the ACK only after the send func returns; the
		// len(p.acks()) sync above fires inside it.
		waitUntil(t, "the server's second ACK counted", func() bool { return p.server.Stats().AcksOut == 2 })
		if st := p.server.Stats(); st.AcksOut != 2 || st.Dups != n-1 {
			t.Fatalf("server after the resend: AcksOut=%d Dups=%d, want 2 and %d", st.AcksOut, st.Dups, n-1)
		}
		if got := readN(t, p.server, n*seg, 2*time.Second); !bytes.Equal(got, payload) {
			t.Fatal("the server's stream differs from what the client wrote")
		}
	})

	t.Run("six expiries reset the conn", func(t *testing.T) {
		id := testID(0x51)
		p := newHybridPair(t, id, cfg)
		p.dropACK = func(*Frame) bool { return true }

		if _, err := p.client.Write(payloadOf(t, n*seg, 0x61)); err != nil {
			t.Fatalf("Write: %v", err)
		}
		waitUntil(t, "the client's txQueue to hold every segment", func() bool { return p.client.Stats().Unacked == n })
		for i := 1; i <= MaxRetransmits; i++ {
			p.clk.Advance(ackTimeout)
			p.client.retransmitDue()
			want := uint64(n * i)
			waitUntil(t, fmt.Sprintf("resend %d of every segment", i), func() bool { return p.client.Stats().Retransmits == want })
			if p.client.isTorn() {
				t.Fatalf("the conn was reset after expiry %d, want the budget of %d resends first", i, MaxRetransmits)
			}
		}

		// The sixth expiry spends the budget: no resend, an RST on the wire,
		// the conn reset on both sides.
		p.clk.Advance(ackTimeout)
		p.client.retransmitDue()
		readReset(t, p.client, 2*time.Second)
		rsts := p.fromClient.filter(func(f *Frame) bool { return f.RST })
		if len(rsts) != 1 {
			t.Fatalf("%d RST frame(s) on the wire, want exactly 1", len(rsts))
		}
		if st := p.client.Stats(); st.Retransmits != uint64(n*MaxRetransmits) || st.Unacked != 0 {
			t.Fatalf("client after the budget: Retransmits=%d Unacked=%d, want %d and 0", st.Retransmits, st.Unacked, n*MaxRetransmits)
		}
		readReset(t, p.server, 2*time.Second)
	})
}

// TestConnFinRetransmit: the FIN of a hybrid client is tracked like data
// and acknowledged only by an ACK sent after the server received it. The
// ACK of the last data frame — held back here until the FIN is in the
// txQueue, the common ordering — arrives with the FIN's own offset and must
// leave it there. Lost on the way out, the FIN is resent after ackTimeout;
// the server closes the reader on it, and its ACK, one position past the
// FIN, takes it out of the txQueue.
func TestConnFinRetransmit(t *testing.T) {
	id := testID(0x52)
	p := newHybridPair(t, id, hybridConfig(64, 1<<20, 1<<20))
	var lostFin atomic.Bool
	p.dropData = func(f *Frame) bool {
		return f.FIN && lostFin.CompareAndSwap(false, true)
	}
	p.holdACK = make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(p.holdACK) }) }
	t.Cleanup(release)

	if _, err := p.client.Write(payloadOf(t, 64, 0x70)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "the data frame in the txQueue", func() bool { return p.client.Stats().Unacked == 1 })
	readDone := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(p.server)
		readDone <- err
	}()
	if err := p.client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitUntil(t, "the lost FIN in the txQueue next to the data", func() bool { return p.client.Stats().Unacked == 2 })

	// The server's ACK of the data frame arrives now, at the FIN's own
	// offset: the data frame goes, the FIN stays.
	release()
	waitUntil(t, "the data frame acknowledged and the FIN kept", func() bool { return p.client.Stats().Unacked == 1 })
	if acks := p.acks(); len(acks) != 1 || acks[0].Off != 64 {
		t.Fatalf("ACKs so far: %v, want the data ACK at the FIN's offset 64", acks)
	}

	// The lost FIN is resent after ackTimeout; the server drains to EOF and
	// its ACK, one past the FIN, takes the FIN out of the txQueue.
	p.clk.Advance(2 * time.Second)
	p.client.retransmitDue()
	waitUntil(t, "the FIN acknowledged", func() bool { return p.client.Stats().Unacked == 0 })
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("ReadAll on the server: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the server's EOF")
	}
	fins := p.fromClient.filter(func(f *Frame) bool { return f.FIN })
	if len(fins) != 2 || fins[0].Off != 64 || fins[1].Off != 64 {
		t.Fatalf("FIN transmissions: %v, want the lost one and its resend at offset 64", fins)
	}
	if acks := p.acks(); len(acks) != 2 || acks[1].Off != 65 {
		t.Fatalf("ACKs: %v, want the second one position past the FIN", acks)
	}
	if st := p.client.Stats(); st.Retransmits != 1 {
		t.Fatalf("Retransmits=%d, want 1 (the FIN)", st.Retransmits)
	}
	select {
	case <-p.client.unackedGone:
	default:
		t.Fatal("unackedGone still open with an empty txQueue")
	}

	// Nothing left to resend: another expiry changes nothing.
	p.clk.Advance(2 * time.Second)
	p.client.retransmitDue()
	if st := p.client.Stats(); st.Retransmits != 1 || p.client.isTorn() {
		t.Fatalf("after another expiry: Retransmits=%d torn=%v, want 1 and false", st.Retransmits, p.client.isTorn())
	}
}

// TestConnFinSackedBehindHole: a FIN that reached the server behind a hole
// is SACKed as one position and is never resent — only the hole is, by fast
// retransmit — and the ACK after the hole fills, one past the FIN, clears
// the txQueue. The ACKs are held until every frame reached the server so
// the first one carries the whole picture.
func TestConnFinSackedBehindHole(t *testing.T) {
	id := testID(0x5C)
	p := newHybridPair(t, id, hybridConfig(64, 1<<20, 1<<20))
	var lost1 atomic.Bool
	p.dropData = func(f *Frame) bool {
		return isData(f) && f.Off == 64 && lost1.CompareAndSwap(false, true)
	}
	p.holdACK = make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(p.holdACK) }) }
	t.Cleanup(release)

	// The FIN behind the hole is ack-due on its own now, but an ACK the
	// loop built from a wake that landed before the FIN arrived still
	// reports no hole at all. Gate those stale ACKs out: a SACK-less ACK
	// never passes, so the loop is guaranteed an ACK that carries the whole
	// picture. At most one SACK ACK passes; the closing ACK is past the
	// hole and always passes.
	var gateMu sync.Mutex
	sackPassed := false
	p.gateACK = func(f *Frame) bool {
		if f.Off > 64 {
			return true
		}
		if len(decodeSACK(f.Payload)) == 0 {
			return false
		}
		gateMu.Lock()
		defer gateMu.Unlock()
		if sackPassed {
			return false
		}
		sackPassed = true
		return true
	}

	payload := payloadOf(t, 2*64, 0xF0)
	if _, err := p.client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := p.client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	readDone := make(chan error, 1)
	go func() {
		got, err := io.ReadAll(p.server)
		if err == nil && !bytes.Equal(got, payload) {
			err = fmt.Errorf("the server got %d bytes, want the %d written", len(got), len(payload))
		}
		readDone <- err
	}()
	waitUntil(t, "both segments and the FIN in the txQueue", func() bool { return p.client.Stats().Unacked == 3 })
	p.server.enqueueFrame(finFrame(id, DirClientToServer, 2*64))

	// Cumulative position 0 or 64 — whichever of the segment at 0 and the
	// FIN landed first (the client's sends are concurrent) — and the FIN
	// sacked as one position at 128 either way: everything below the FIN
	// the server has not seen is the hole and goes out again at once; the
	// FIN is not resent.
	release()
	waitUntil(t, "the hole fast-retransmitted", func() bool { return p.client.Stats().Retransmits >= 1 })
	waitUntil(t, "the txQueue to empty", func() bool { return p.client.Stats().Unacked == 0 })
	if acks := p.acks(); len(acks) != 2 || (acks[0].Off != 0 && acks[0].Off != 64) || acks[1].Off != 129 {
		t.Fatalf("ACKs: %v, want the SACK ACK at 0 or 64 then 129 (one past the FIN)", acks)
	}
	if got := decodeSACK(p.acks()[0].Payload); len(got) != 1 || got[0] != (sackRange{128, 1}) {
		t.Fatalf("first ACK SACK %v, want the FIN as one position at 128", got)
	}
	if fins := p.fromClient.filter(func(f *Frame) bool { return f.FIN }); len(fins) != 1 {
		t.Fatalf("%d FIN transmissions, want exactly 1 (sacked, never resent)", len(fins))
	}
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the server's EOF")
	}
}

// TestConnAckOnHeldFin: a bare FIN that reaches the server behind a hole
// is ack-due on its own, like a stored segment. The first data segment is
// lost, so the FIN at 64 arrives behind the hole at 0; the server's next
// ACK — with no coalesce wait before it — carries the FIN as its only SACK
// range, and the client never resends the FIN. The cumulative position of
// that ACK depends on which landed first, the segment at 0 or the FIN: at
// 0 the hole is fast-retransmitted off the SACK alone, at 64 the
// cumulative position already covers the segment and nothing is resent.
// Either way the cascade delivers the stream, the reader closes and the
// closing ACK, one past the FIN, empties the txQueue.
func TestConnAckOnHeldFin(t *testing.T) {
	id := testID(0x5F)
	p := newHybridPair(t, id, hybridConfig(64, 1<<20, 1<<20))
	var lost0 atomic.Bool
	p.dropData = func(f *Frame) bool {
		return isData(f) && f.Off == 0 && lost0.CompareAndSwap(false, true)
	}
	// The ACK delivery is held until the txQueue holds both frames: the
	// pair delivers the server's ACK synchronously inside the client's
	// send, so without the hold the ACK can reach onACK before trackSent
	// has recorded the frames it talks about, and the SACK would find an
	// empty txQueue. On the wire the queue latency makes this impossible;
	// in the pair it is the normal case.
	p.holdACK = make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(p.holdACK) }) }
	t.Cleanup(release)

	payload := payloadOf(t, 64, 0xFA)
	if _, err := p.client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := p.client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	readDone := make(chan error, 1)
	go func() {
		got, err := io.ReadAll(p.server)
		if err == nil && !bytes.Equal(got, payload) {
			err = fmt.Errorf("the server got %d bytes, want the %d written", len(got), len(payload))
		}
		readDone <- err
	}()
	waitUntil(t, "the segment and the FIN in the txQueue", func() bool { return p.client.Stats().Unacked == 2 })
	release()

	// The FIN behind the hole woke the ACK loop on its own: the first ACK
	// carries the FIN as its only SACK range. Its cumulative position
	// depends on which landed first, the segment at 0 or the FIN.
	waitUntil(t, "the first ACK recorded", func() bool { return len(p.acks()) > 0 })
	acks := p.acks()
	if acks[0].Off != 0 && acks[0].Off != 64 {
		t.Fatalf("first ACK: %v, want the read position 0 or 64 with the FIN at 64 as the only SACK range", acks[0])
	}
	if got := decodeSACK(acks[0].Payload); len(got) != 1 || got[0] != (sackRange{64, 1}) {
		t.Fatalf("first ACK SACK %v, want the FIN as one position at 64", got)
	}

	// The hole ends repaired — by the fast retransmit, or by the ACK's
	// cumulative position when the segment landed first: the cascade
	// delivers the stream, the reader closes and the closing ACK, one past
	// the FIN, clears the txQueue. The FIN, sacked, was never resent.
	waitUntil(t, "the txQueue to empty", func() bool { return p.client.Stats().Unacked == 0 })
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the server's EOF")
	}
	acks = p.acks()
	if last := acks[len(acks)-1]; last.Off != 65 || len(last.Payload) != 0 {
		t.Fatalf("last ACK: off=%d sack=%d bytes, want off=65 and no SACK", last.Off, len(last.Payload))
	}
	if fins := p.fromClient.filter(func(f *Frame) bool { return f.FIN }); len(fins) != 1 {
		t.Fatalf("%d FIN transmissions, want exactly 1 (sacked, never resent)", len(fins))
	}
}

// TestConnAckCoalescing: ten frames in a burst draw at most two ACKs from
// the server — the first for whatever landed when the loop woke, the
// second, a coalesce interval later, for the rest — and the last one carries
// the full read position. The first send is held inside the send func until
// the whole burst is enqueued, so a mid-burst preemption cannot produce a
// stale wake and a third ACK: every wake-up has landed by the time the loop
// takes the one pending for the second ACK. The count is final once that
// ACK is on the wire.
func TestConnAckCoalescing(t *testing.T) {
	id := testID(0x53)
	sent := newSentLog()
	hold := make(chan struct{})
	sent.mu.Lock()
	sent.hold = hold
	sent.mu.Unlock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(hold) }) }
	t.Cleanup(release)
	srv, _ := newConnWith(t, DirServerToClient, id, connConfig(64, 4096), sent.send, true, false)
	for i := 0; i < 10; i++ {
		srv.enqueueFrame(dataFrame(id, DirClientToServer, uint64(i)*64, payloadOf(t, 64, byte(i))))
	}
	sent.waitForSends(t, 1, "the first ACK, held inside the send func")
	release()
	acks := func() []*Frame { return sent.filter(func(f *Frame) bool { return f.ACK }) }
	waitUntil(t, "the ACK covering the whole burst", func() bool {
		for _, a := range acks() {
			if a.Off == 10*64 {
				return true
			}
		}
		return false
	})
	got := acks()
	if len(got) < 1 || len(got) > 2 {
		t.Fatalf("%d ACKs for ten frames, want 1 or 2", len(got))
	}
	last := got[len(got)-1]
	if last.Dir != DirServerToClient || last.ConnID != id || len(last.Payload) != 0 {
		t.Fatalf("ACK header wrong: dir=%d connID=%v sack=%d bytes", last.Dir, last.ConnID, len(last.Payload))
	}
	readN(t, srv, 10*64, 2*time.Second)
}

// TestConnAckCoalesceOnBurst: ten frames stored behind a hole in a burst
// draw at most two ACKs from the server — the first for whatever landed
// when the loop woke, the second, a coalesce interval later, for the rest —
// and the two are at least AckCoalesceMs apart. The first send is held
// until the whole burst is enqueued, so every wake-up has landed by the
// time the loop takes the one pending for the second ACK: the count is
// final once the ACK carrying all ten SACK ranges is on the wire, whatever
// the scheduling. Filling the hole delivers the whole stream.
func TestConnAckCoalesceOnBurst(t *testing.T) {
	id := testID(0x5E)
	sent := newSentLog()
	hold := make(chan struct{})
	sent.mu.Lock()
	sent.hold = hold
	sent.mu.Unlock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(hold) }) }
	t.Cleanup(release)

	// ackAt stamps every ACK the server hands its send func: the loop
	// spaces its ACKs on the real clock, not on the conn's.
	var mu sync.Mutex
	var ackAt []time.Time
	srv, _ := newConnWith(t, DirServerToClient, id, connConfig(64, 4096), func(ctx context.Context, frames []*Frame) error {
		mu.Lock()
		for _, f := range frames {
			if f.ACK {
				ackAt = append(ackAt, time.Now())
			}
		}
		mu.Unlock()
		return sent.send(ctx, frames)
	}, true, false)

	// A hole at 0 and ten segments behind it: every one is ack-due.
	payloads := make([][]byte, 11)
	for i := range payloads {
		payloads[i] = payloadOf(t, 64, byte(i))
	}
	for i := 1; i <= 10; i++ {
		srv.enqueueFrame(dataFrame(id, DirClientToServer, uint64(i)*64, payloads[i]))
	}
	sent.waitForSends(t, 1, "the first ACK, held inside the send func")
	release()

	acks := func() []*Frame { return sent.filter(func(f *Frame) bool { return f.ACK }) }
	// full reports the ACK that saw the whole burst: the read position
	// still at the hole and all ten segments as SACK ranges.
	full := func(a *Frame) bool { return a.Off == 0 && len(decodeSACK(a.Payload)) == 10 }
	waitUntil(t, "the ACK carrying all ten SACK ranges", func() bool {
		for _, a := range acks() {
			if full(a) {
				return true
			}
		}
		return false
	})
	got := acks()
	if len(got) < 1 || len(got) > 2 {
		t.Fatalf("%d ACKs for ten frames, want 1 or 2", len(got))
	}
	if last := got[len(got)-1]; !full(last) {
		t.Fatalf("last ACK: off=%d sack=%v, want the read position 0 and all ten ranges", last.Off, decodeSACK(last.Payload))
	}
	if last := got[len(got)-1]; last.Dir != DirServerToClient || last.ConnID != id {
		t.Fatalf("ACK header wrong: dir=%d connID=%v", last.Dir, last.ConnID)
	}
	mu.Lock()
	stamps := append([]time.Time(nil), ackAt...)
	mu.Unlock()
	for i := 1; i < len(stamps); i++ {
		if gap := stamps[i].Sub(stamps[i-1]); gap < AckCoalesceMs*time.Millisecond {
			t.Fatalf("ACKs %d and %d are %v apart, under the coalesce interval %v", i-1, i, gap, AckCoalesceMs*time.Millisecond)
		}
	}

	// The hole fills: the cascade delivers everything, in order.
	srv.enqueueFrame(dataFrame(id, DirClientToServer, 0, payloads[0]))
	want := bytes.Join(payloads, nil)
	if got := readN(t, srv, len(want), 2*time.Second); !bytes.Equal(got, want) {
		t.Fatalf("the cascade delivered %d bytes that differ from the stream", len(got))
	}
}

// TestConnFastRetransmit: an ACK whose lowest SACK range starts past the
// cumulative position marks a hole; the frames inside it go out again at
// once, each at most once per FastRtxGap, and the retransmit timer resends
// the hole and nothing else — the sacked frames are the peer's to hold.
func TestConnFastRetransmit(t *testing.T) {
	id := testID(0x54)
	sent := newSentLog()
	c, clk := newConnWith(t, DirClientToServer, id, hybridConfig(64, 1<<20, 1<<20), sent.send, false, true)
	if _, err := c.Write(payloadOf(t, 10*64, 0x80)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "ten frames in the txQueue", func() bool { return c.Stats().Unacked == 10 })

	// 0..6 received, 8 and 9 sacked: 7 is the hole.
	report := func() { c.enqueueFrame(ackFrame(id, 7*64, sackRange{8 * 64, 64}, sackRange{9 * 64, 64})) }
	report()
	if st := c.Stats(); st.Retransmits != 1 || st.Unacked != 3 || st.AcksIn != 1 {
		t.Fatalf("after the SACK report: Retransmits=%d Unacked=%d AcksIn=%d, want 1, 3 and 1", st.Retransmits, st.Unacked, st.AcksIn)
	}
	if resent := sent.sentFrames()[10]; resent.Off != 7*64 {
		t.Fatalf("the fast retransmit resent offset %d, want the hole at %d", resent.Off, 7*64)
	}

	// Within FastRtxGap the same report resends nothing.
	report()
	if st := c.Stats(); st.Retransmits != 1 {
		t.Fatalf("%d resends within FastRtxGap, want 1", st.Retransmits)
	}
	clk.Advance(FastRtxGap)
	report()
	if st := c.Stats(); st.Retransmits != 2 {
		t.Fatalf("%d resends after FastRtxGap, want 2", st.Retransmits)
	}

	// The timer resends the hole after ackTimeout and leaves the sacked
	// frames alone.
	clk.Advance(2 * time.Second)
	c.retransmitDue()
	if st := c.Stats(); st.Retransmits != 3 {
		t.Fatalf("%d resends after the timer, want 3", st.Retransmits)
	}
	for _, f := range sent.sentFrames()[10:] {
		if f.Off != 7*64 {
			t.Fatalf("a resend carried offset %d, outside the hole at %d", f.Off, 7*64)
		}
	}

	// The hole fills: the read position covers everything.
	c.enqueueFrame(ackFrame(id, 10*64))
	if st := c.Stats(); st.Unacked != 0 {
		t.Fatalf("Unacked=%d after the full ACK, want 0", st.Unacked)
	}
	select {
	case <-c.unackedGone:
	default:
		t.Fatal("unackedGone still open with an empty txQueue")
	}
}

// TestConnAckOnOutOfOrder: a segment stored behind a hole is ack-due on
// its own. Segments 0 and 1 of the client are lost, so segment 2 is the
// first to reach the server and sits behind a hole at 0. The server's ACK
// — its first, with no coalesce wait before it — carries the read position
// 0 and segment 2 as its only SACK range, and nothing else woke the loop
// for it: the retransmissions below are that ACK's consequence, never its
// cause. The client reads the SACK and fast-retransmits both frames of the
// hole at once, on a fake clock that never moved: no retransmit timer is
// due, so the resend is the SACK's doing. The resent segments fill the
// hole, the cascade delivers the stream and the closing ACK clears the
// txQueue.
func TestConnAckOnOutOfOrder(t *testing.T) {
	id := testID(0x5D)
	p := newHybridPair(t, id, hybridConfig(64, 1<<20, 1<<20))
	var lost0, lost1 atomic.Bool
	p.dropData = func(f *Frame) bool {
		switch {
		case isData(f) && f.Off == 0:
			return lost0.CompareAndSwap(false, true)
		case isData(f) && f.Off == 64:
			return lost1.CompareAndSwap(false, true)
		}
		return false
	}

	payload := payloadOf(t, 3*64, 0xF8)
	if _, err := p.client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "the hole fast-retransmitted on the SACK alone", func() bool { return p.client.Stats().Retransmits == 2 })
	acks := p.acks()
	if len(acks) == 0 || acks[0].Off != 0 || len(decodeSACK(acks[0].Payload)) != 1 || decodeSACK(acks[0].Payload)[0] != (sackRange{2 * 64, 64}) {
		t.Fatalf("first ACK: %v, want the read position 0 with segment 2 as the only SACK range", acks)
	}
	data := p.fromClient.filter(isData)
	if len(data) != 5 || data[3].Off != 0 || data[4].Off != 64 {
		t.Fatalf("data frames on the wire: %v, want segments 0..2 then the hole's 0 and 64 resent once each", data)
	}

	// The resends landed inside the send func already: the hole filled, the
	// cascade delivered everything, and the closing ACK, with no SACK left,
	// clears the txQueue.
	waitUntil(t, "the txQueue to empty", func() bool { return p.client.Stats().Unacked == 0 })
	acks = p.acks()
	if last := acks[len(acks)-1]; last.Off != 3*64 || len(last.Payload) != 0 {
		t.Fatalf("last ACK: off=%d sack=%d bytes, want off=%d and no SACK", last.Off, len(last.Payload), 3*64)
	}
	if got := readN(t, p.server, len(payload), 2*time.Second); !bytes.Equal(got, payload) {
		t.Fatal("the server's stream differs from what the client wrote")
	}
	if st := p.client.Stats(); st.Retransmits != 2 || st.AcksIn < 2 {
		t.Fatalf("client at the end: Retransmits=%d AcksIn=%d, want 2 and at least 2", st.Retransmits, st.AcksIn)
	}
	if st := p.server.Stats(); st.Pending != 0 || st.BytesIn != uint64(len(payload)) || st.Dups != 0 || st.AcksOut < 2 {
		t.Fatalf("server at the end: %+v, want nothing pending, everything delivered, no duplicate, at least 2 ACKs", st)
	}
}

// TestConnWindowBlocks: two segments fill the ACK window of a hybrid client;
// the third waits for room before the send func sees it, and an ACK that
// covers the first segment lets it through. The block is proven by the
// frame's absence from the wire while the window is full — nothing can send
// it there, so a bounded wait is a sound proof, not a timing guess — and by
// its arrival once the ACK frees the window.
func TestConnWindowBlocks(t *testing.T) {
	id := testID(0x55)
	sent := newSentLog()
	thirdSent := make(chan struct{})
	var once sync.Once
	c, _ := newConnWith(t, DirClientToServer, id, hybridConfig(64, 1<<20, 128), func(ctx context.Context, frames []*Frame) error {
		if err := sent.send(ctx, frames); err != nil {
			return err
		}
		for _, f := range frames {
			if f.Off == 2*64 {
				once.Do(func() { close(thirdSent) })
			}
		}
		return nil
	}, false, true)

	if _, err := c.Write(payloadOf(t, 2*64, 0x90)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "two segments to fill the window", func() bool { return c.Stats().Unacked == 2 })
	go func() {
		if _, err := c.Write(payloadOf(t, 64, 0x91)); err != nil {
			t.Errorf("Write of the third segment: %v", err)
		}
	}()
	// The pump stages the third segment; its dispatch now waits on the
	// window.
	waitUntil(t, "the third segment staged", func() bool {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		return c.streamLen == 3*64
	})
	select {
	case <-thirdSent:
		t.Fatal("the third segment went out over the window")
	case <-time.After(100 * time.Millisecond):
	}

	// The ACK covers the first segment: 64 bytes of room, the third goes
	// out and takes them.
	c.enqueueFrame(ackFrame(id, 64))
	select {
	case <-thirdSent:
	case <-time.After(2 * time.Second):
		t.Fatal("the ACK did not free the window")
	}
	if st := c.Stats(); st.Unacked != 2 || st.AcksIn != 1 {
		t.Fatalf("after the ACK: Unacked=%d AcksIn=%d, want 2 (offsets 64 and 128) and 1", st.Unacked, st.AcksIn)
	}
}

// TestConnFinNotBlockedByWindow: with the window full, Close still sends the
// FIN at once — the window bounds data, not the end of the stream — while
// the partial tail waits for room like any data until an ACK lets it
// through; both are tracked.
func TestConnFinNotBlockedByWindow(t *testing.T) {
	id := testID(0x56)
	sent := newSentLog()
	c, _ := newConnWith(t, DirClientToServer, id, hybridConfig(64, 1<<20, 128), sent.send, false, true)
	const tail = 10
	if _, err := c.Write(payloadOf(t, 2*64+tail, 0xA0)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "two segments to fill the window", func() bool { return c.Stats().Unacked == 2 })
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fins := func() []*Frame {
		return sent.filter(func(f *Frame) bool { return f.FIN && f.Off == 2*64+tail })
	}
	tails := func() []*Frame {
		return sent.filter(func(f *Frame) bool { return isData(f) && f.Off == 2*64 })
	}
	waitUntil(t, "the FIN on the wire while the window is full", func() bool { return len(fins()) == 1 })
	if len(tails()) != 0 {
		t.Fatal("the tail went out over the window")
	}
	waitUntil(t, "the FIN in the txQueue", func() bool { return c.Stats().Unacked == 3 })

	// The ACK covers the first segment: the tail goes out.
	c.enqueueFrame(ackFrame(id, 64))
	waitUntil(t, "the tail after the ACK", func() bool { return len(tails()) == 1 })
	if got := tails()[0]; got.OrigLen != tail {
		t.Fatalf("tail length %d, want %d", got.OrigLen, tail)
	}
	if st := c.Stats(); st.Unacked != 3 {
		t.Fatalf("Unacked=%d after the tail, want 3 (segment, tail and FIN)", st.Unacked)
	}
	// A data ACK at the FIN's own offset takes out the tail and leaves the
	// FIN; one position past it takes the FIN.
	c.enqueueFrame(ackFrame(id, 2*64+tail))
	if st := c.Stats(); st.Unacked != 1 {
		t.Fatalf("Unacked=%d after the ACK at the FIN's offset, want the FIN alone", st.Unacked)
	}
	c.enqueueFrame(ackFrame(id, 2*64+tail+1))
	if st := c.Stats(); st.Unacked != 0 {
		t.Fatalf("Unacked=%d after the ACK past the FIN, want 0", st.Unacked)
	}
}

// TestConnPartialRetransmit: a retransmitted frame whose head was already
// delivered — off below the read position, end above it — has its head
// trimmed and the rest delivered; a frame entirely below the read position
// is a duplicate.
func TestConnPartialRetransmit(t *testing.T) {
	id := testID(0x57)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)

	whole := payloadOf(t, 128, 0xB0)
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, whole[:64]))
	if got := readN(t, c, 64, 2*time.Second); !bytes.Equal(got, whole[:64]) {
		t.Fatal("the first half differs")
	}
	// Off 0, 128 bytes: the first 64 are behind the read position, the
	// rest is new and delivered at once.
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, whole))
	if got := readN(t, c, 64, 2*time.Second); !bytes.Equal(got, whole[64:]) {
		t.Fatal("the trimmed retransmission delivered different bytes")
	}
	// Entirely below the read position: a duplicate.
	c.enqueueFrame(dataFrame(id, DirServerToClient, 0, whole[:64]))
	if st := c.Stats(); st.Dups != 1 || st.BytesIn != 128 || st.Pending != 0 || st.FramesIn != 3 {
		t.Fatalf("stats after the partial retransmission: %+v, want Dups=1 BytesIn=128 Pending=0 FramesIn=3", st)
	}
}

// TestConnIdleAfterHandshakeSurvives: a hybrid client never tracks a SYN or
// SYN-ACK — it carries offset 0 and would collide with the first segment,
// and its retransmission would reset a conn that is merely idle. Twelve
// seconds after the handshake, six ack timeouts, the conn is intact, and
// the first segment is tracked under its own key and acknowledged like any
// other.
func TestConnIdleAfterHandshakeSurvives(t *testing.T) {
	id := testID(0x58)
	sent := newSentLog()
	c, clk := newConnWith(t, DirClientToServer, id, hybridConfig(64, 1<<20, 1<<20), sent.send, false, true)

	// The handshake both ways: a SYN through the send path, the SYN-ACK in.
	if err := c.sendTracked(context.Background(), []*Frame{{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0}}); err != nil {
		t.Fatalf("sendTracked of the SYN: %v", err)
	}
	c.enqueueFrame(&Frame{SYN: true, Dir: DirServerToClient, ConnID: id, Off: 0})
	if st := c.Stats(); st.Unacked != 0 {
		t.Fatalf("Unacked=%d after the handshake, want 0: a SYN was tracked", st.Unacked)
	}

	for i := 0; i < 6; i++ {
		clk.Advance(2 * time.Second)
		c.retransmitDue()
	}
	if c.isTorn() || len(sent.filter(func(f *Frame) bool { return f.RST })) != 0 {
		t.Fatal("an idle conn was reset after the handshake")
	}

	if _, err := c.Write(payloadOf(t, 64, 0xC0)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "the first segment in the txQueue", func() bool { return c.Stats().Unacked == 1 })
	c.enqueueFrame(ackFrame(id, 64))
	if st := c.Stats(); st.Unacked != 0 || st.Retransmits != 0 {
		t.Fatalf("after the ACK: Unacked=%d Retransmits=%d, want 0 and 0", st.Unacked, st.Retransmits)
	}
}

// TestConnAckIgnoredInPairMode: a queue-pair conn neither sends ACKs for
// what it receives nor applies the ACKs it is sent — the pair's wire
// carries none — and its other behaviour is unchanged.
func TestConnAckIgnoredInPairMode(t *testing.T) {
	id := testID(0x59)
	sent := newSentLog()
	c, _ := newTestConn(t, DirClientToServer, id, connConfig(64, 4096), sent.send)
	for i := 0; i < 10; i++ {
		c.enqueueFrame(dataFrame(id, DirServerToClient, uint64(i)*64, payloadOf(t, 64, byte(i))))
	}
	readN(t, c, 10*64, 2*time.Second)

	// An ACK out of nowhere: counted as a frame, never applied.
	c.enqueueFrame(ackFrame(id, 10*64, sackRange{128, 64}))
	if st := c.Stats(); st.AcksIn != 0 || st.Unacked != 0 || st.FramesIn != 11 {
		t.Fatalf("stats after the ACK: %+v, want AcksIn=0 Unacked=0 FramesIn=11", st)
	}
	if c.isTorn() {
		t.Fatal("an ACK tore down a pair-mode conn")
	}

	// No ACK ever goes out; a PING still draws its PONG.
	c.enqueueFrame(&Frame{PING: true, Dir: DirServerToClient, ConnID: id})
	sent.waitForSends(t, 1, "PONG")
	if acks := sent.filter(func(f *Frame) bool { return f.ACK }); len(acks) != 0 {
		t.Fatalf("%d ACK frame(s) sent in pair mode, want 0", len(acks))
	}
}

// TestConnCancelWhileWindowBlocked cancels the owning context of a hybrid
// client whose dispatch waits on a full window: the wait ends, nothing goes
// out, and the conn tears down like any cancelled conn — the txQueue is
// dropped and unackedGone closes.
func TestConnCancelWhileWindowBlocked(t *testing.T) {
	id := testID(0x5A)
	sent := newSentLog()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := NewConn(ctx, id, DirClientToServer, hybridConfig(64, 1<<20, 64), sent.send, false, true, context.Background())
	t.Cleanup(func() { c.Close() })
	swapClock(c, newFakeClock())

	if _, err := c.Write(payloadOf(t, 64, 0xD0)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "the one-segment window full", func() bool { return c.Stats().Unacked == 1 })
	go func() {
		if _, err := c.Write(payloadOf(t, 64, 0xD1)); err != nil {
			t.Errorf("Write of the second segment: %v", err)
		}
	}()
	waitUntil(t, "the second segment staged", func() bool {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		return c.streamLen == 128
	})

	cancel()
	readReset(t, c, 2*time.Second)
	// teardown drops the txQueue (Unacked == 0) before it closes
	// unackedGone; both are only guaranteed together.
	waitUntil(t, "the txQueue dropped and unackedGone closed", func() bool {
		select {
		case <-c.unackedGone:
			return c.Stats().Unacked == 0
		default:
			return false
		}
	})
	if st := c.Stats(); st.Unacked != 0 || sent.count() != 1 {
		t.Fatalf("after the cancel: Unacked=%d sent=%d, want 0 and only the first segment", st.Unacked, sent.count())
	}
	select {
	case <-c.unackedGone:
	default:
		t.Fatal("unackedGone still open after the cancel")
	}
}

// TestConnCancelDuringRetransmit holds a resend inside the send func and
// cancels the owning context meanwhile: the send returns the context
// error, the resend is not counted, and the conn tears down.
func TestConnCancelDuringRetransmit(t *testing.T) {
	id := testID(0x5B)
	sent := newSentLog()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := NewConn(ctx, id, DirClientToServer, hybridConfig(64, 1<<20, 1<<20), sent.send, false, true, context.Background())
	t.Cleanup(func() { c.Close() })
	clk := newFakeClock()
	swapClock(c, clk)

	if _, err := c.Write(payloadOf(t, 64, 0xE0)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitUntil(t, "the segment in the txQueue", func() bool { return c.Stats().Unacked == 1 })
	// From here on every send blocks until released.
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	sent.mu.Lock()
	sent.hold = hold
	sent.mu.Unlock()

	clk.Advance(2 * time.Second)
	done := make(chan struct{})
	go func() {
		c.retransmitDue()
		close(done)
	}()
	waitUntil(t, "the resend inside the send func", func() bool { return sent.callCount() == 2 })
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the resend did not return after the cancel")
	}
	readReset(t, c, 2*time.Second)
	// The reader errors at the start of the teardown; the txQueue is dropped
	// a moment later, under its own lock.
	waitUntil(t, "the txQueue dropped by the teardown", func() bool { return c.Stats().Unacked == 0 })
	if st := c.Stats(); st.Retransmits != 0 {
		t.Fatalf("after the cancel: Retransmits=%d, want 0 (the held resend did not go out)", st.Retransmits)
	}
}
