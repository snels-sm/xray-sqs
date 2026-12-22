package ymq

// conn.go holds Conn, the stream side of the transport: one conn carries one
// direction of one stream over the queue pair. The dialer (client) and the
// listener (server) construct it with the same id and mirrored outDir values
// and feed inbound queue messages to accept/enqueue; everything below is the
// reorder-assembly read side and the segmenting write side.
//
// Offsets are the lesson of proxy/fedarisha/transport/conn.go: the write side
// assigns Off/OrigLen under the same mutex that drains the write pipe, so
// frame order always equals the order bytes were drained, and the read side
// reassembles strictly by offset, so the queue's delivery order does not
// matter.

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/pipe"
)

// SendFunc sends one batch of already-encoded frame bodies as one
// SendMessageBatch call. The dialer and the listener implement it on top of
// QueueClient.SendMessageBatch for the queue of the conn's outgoing
// direction, which is what NewConn's send parameter takes.
type SendFunc func(ctx context.Context, bodies []string) error

// errReset is what Read returns once the conn is torn down: the peer sent
// RST, a segment was lost past the gap timeout, the peer went idle, a send
// failed permanently, or the owning context was cancelled.
var errReset = errors.New("ymq: connection reset")

const (
	// connGrace is how long state survives after Close or teardown, so the
	// hub can still look at Stats and in-flight sends can finish; Done
	// closes when the grace ends.
	connGrace = 5 * time.Second
	// finSendBound bounds the final flush and the FIN send inside Close, so
	// Close never blocks on a stuck send.
	finSendBound = 2 * time.Second
	// minTimerTick floors the internal check timers.
	minTimerTick = 50 * time.Millisecond
)

// ConnStats is a snapshot of the conn counters, for tests and logs.
type ConnStats struct {
	// FramesIn counts frames that passed direction and conn id validation;
	// malformed frames are dropped before counting.
	FramesIn uint64
	// FramesOut counts frames handed to the send func, data frames as well
	// as PONG and FIN.
	FramesOut uint64
	// Dups counts frames dropped because their offset is behind the read
	// position, below an already-seen FIN, or already pending.
	Dups uint64
	// Pending is the number of frames sitting in the reorder buffer.
	Pending uint64
	// BytesIn counts delivered payload bytes, duplicates excluded.
	BytesIn uint64
	// BytesOut counts payload bytes handed to the send func.
	BytesOut uint64
}

// pauseHooks is the poller's pause/resume pair, set once via
// SetPauseCallbacks and swapped atomically.
type pauseHooks struct {
	onPause  func()
	onResume func()
}

// pendingSeg is one out-of-order frame's payload copied out of the queue
// message, waiting for its offset to become the read position.
type pendingSeg struct {
	data []byte
	at   time.Time
}

// Conn is a stream over a pair of queues. It implements net.Conn (hence
// stat.Connection). One Read goroutine and one Write-side caller may use it
// concurrently, like any Xray connection; enqueue and the pause/resume
// callbacks are for the poller goroutine.
type Conn struct {
	id     [16]byte
	outDir byte
	// wantDir is the only direction enqueue accepts: the opposite of outDir.
	wantDir byte
	send    SendFunc
	logCtx  context.Context

	ctx    context.Context
	cancel context.CancelFunc

	// readPipe carries inbound payload into the application: enqueue
	// delivers into its writer, Read drains its reader. A full pipe is the
	// read backpressure; enqueue then blocks and the poller stops polling.
	readPipeW *pipe.Writer
	readPipeR *pipe.Reader
	// writePipe carries application bytes to the pump: WriteMultiBuffer
	// writes into its writer, the pump drains its reader.
	writePipeW *pipe.Writer
	writePipeR *pipe.Reader

	readBuf []byte

	// recvMu guards the whole read side, including delivery into readPipeW,
	// so frame processing is strictly serial. Every teardown path
	// interrupts the pipes BEFORE taking recvMu, so a delivery blocked on a
	// full pipe always unblocks first and no teardown can deadlock.
	recvMu       sync.Mutex
	nextOff      uint64
	pending      map[uint64]*pendingSeg
	pendingBytes int
	capBytes     int
	finAt        *uint64
	finSetAt     time.Time
	finClosed    bool
	paused       bool
	lastActivity time.Time

	// writeMu guards the outbound staging buffer; it is held across the
	// pipe drain and the Off/OrigLen assignment (see pump and sliceStaging).
	writeMu       sync.Mutex
	staging       []byte
	streamLen     uint64
	segBytes      int
	flushInterval time.Duration
	codec         byte

	sendSem chan struct{}

	framesIn  uint64
	framesOut uint64
	dups      uint64
	bytesIn   uint64
	bytesOut  uint64

	// now is the clock for gap, idle and pending timestamps. It is a field
	// so tests can replace it with a fake clock; access goes through
	// currentTime under nowMu.
	now   func() time.Time
	nowMu sync.Mutex

	gapTimeout  time.Duration
	idleTimeout time.Duration

	cb atomic.Pointer[pauseHooks]

	tornFlag   int32
	closedFlag int32

	tearOnce  sync.Once
	closeOnce sync.Once
	graceOnce sync.Once
	doneOnce  sync.Once
	done      chan struct{}
}

// NewConn builds a stream conn for the stream id over one direction: a
// client conn passes DirClientToServer, a server conn DirServerToClient;
// inbound frames must carry the opposite direction and the same id.
//
// send is the outgoing SendMessageBatch, implemented by the dialer and the
// listener on top of QueueClient. NewConn sends nothing itself: the dialer
// sends SYN and SYN-ACK through the same send func, and an incoming SYN bit
// is simply ignored by the conn (a conn is open from birth).
//
// The pipe size limits come from pipe.OptionsFromContext(ctx), the policy
// buffer size: a slow reader slows enqueue, a slow writer slows Write. The
// conn owns no queue calls beyond send; polling and message deletion belong
// to the poller. logCtx carries the session for the conn's log lines.
func NewConn(ctx context.Context, id [16]byte, outDir byte, cfg *Config, send SendFunc, logCtx context.Context) *Conn {
	if ctx == nil {
		ctx = context.Background()
	}
	if logCtx == nil {
		logCtx = ctx
	}
	ctx, cancel := context.WithCancel(ctx)

	segBytes := int(cfg.GetSegmentBytesOrDefault())
	// The wire caps a frame payload at MaxPayload; a larger configured
	// segment could never be encoded.
	if segBytes > MaxPayload {
		segBytes = MaxPayload
	}
	concurrency := int(cfg.GetSendConcurrencyOrDefault())
	if concurrency < 1 {
		concurrency = 1
	}

	opts := pipe.OptionsFromContext(ctx)
	readR, readW := pipe.New(opts...)
	writeR, writeW := pipe.New(opts...)

	// A side never hears frames in its own direction: a client conn (outDir
	// c2s) receives s2c, a server conn receives c2s.
	wantDir := DirClientToServer
	if outDir == DirClientToServer {
		wantDir = DirServerToClient
	}

	c := &Conn{
		id:            id,
		outDir:        outDir,
		wantDir:       wantDir,
		send:          send,
		logCtx:        logCtx,
		ctx:           ctx,
		cancel:        cancel,
		readPipeW:     readW,
		readPipeR:     readR,
		writePipeW:    writeW,
		writePipeR:    writeR,
		pending:       make(map[uint64]*pendingSeg),
		capBytes:      int(cfg.GetReorderCapBytesOrDefault()),
		lastActivity:  time.Now(),
		segBytes:      segBytes,
		flushInterval: time.Duration(cfg.GetFlushIntervalMsOrDefault()) * time.Millisecond,
		codec:         CodecRaw,
		sendSem:       make(chan struct{}, concurrency),
		now:           time.Now,
		gapTimeout:    time.Duration(cfg.GetGapTimeoutMsOrDefault()) * time.Millisecond,
		idleTimeout:   time.Duration(cfg.GetIdleTimeoutSecsOrDefault()) * time.Second,
		done:          make(chan struct{}),
	}
	if cfg.GetCompressionOrDefault() == CompressionFlate {
		c.codec = CodecFlate
	}

	go c.pump()
	if c.flushInterval > 0 {
		go c.flusher()
	}
	go c.gapTimer()
	go c.idleTimer()
	go func() {
		<-c.ctx.Done()
		if atomic.LoadInt32(&c.closedFlag) == 0 {
			c.teardown(errors.New("ymq: the owning context is done").Base(c.ctx.Err()))
		}
	}()
	return c
}

// tag names the conn in log lines.
func (c *Conn) tag() string {
	return fmt.Sprintf("%x", c.id[:])
}

// currentTime reads the (replaceable) clock.
func (c *Conn) currentTime() time.Time {
	c.nowMu.Lock()
	defer c.nowMu.Unlock()
	return c.now()
}

// ---- inbound side ----

// accept is what the poller calls per received message body: it decodes,
// validates direction and conn id, and enqueues. It reports whether the body
// was consumed; a false return means the body was malformed or addressed
// elsewhere and the poller should drop (and may count or warn about) it.
func (c *Conn) accept(body string) bool {
	f, err := Decode(body)
	if err != nil {
		return false
	}
	if f.ConnID != c.id || f.Dir != c.wantDir {
		return false
	}
	c.enqueue(f)
	return true
}

// enqueue processes one decoded inbound frame. It is called by the poller
// goroutine and is safe against concurrent Write/Close/teardown on other
// goroutines. Frames that fail direction or conn id validation are ignored
// without counting; RST tears the conn down; PING is answered with a PONG;
// PONG only refreshes the idle clock; everything else goes through the
// offset state machine.
//
// Memory safety of the reorder buffer: an out-of-order frame is always
// kept. A dropped frame would be a permanent hole — its queue message is
// already deleted and the protocol has no retransmission — so capBytes is
// the poller's pause threshold, never a drop limit: once pendingBytes
// reaches the cap the poller stops calling ReceiveMessage, and while it is
// paused only the batches its receive loops already fetched (at most 2 ×
// 10 frames) can still arrive and be appended. Pending therefore stays
// bounded at cap + in-flight; a conn whose missing frames sit behind the
// pause point cannot recover and is torn down by the gap timer instead of
// hanging or growing without bound.
func (c *Conn) enqueue(f *Frame) {
	if f == nil {
		return
	}
	if f.ConnID != c.id || f.Dir != c.wantDir {
		return
	}
	atomic.AddUint64(&c.framesIn, 1)

	pong := false
	var fire []func()

	c.recvMu.Lock()
	c.lastActivity = c.currentTime()
	switch {
	case f.RST:
		c.recvMu.Unlock()
		c.teardown(errors.New("ymq: the peer reset the connection"))
		return
	case f.PING:
		pong = true
	case f.PONG:
		// liveness only; lastActivity is already refreshed
	default:
		fire = c.handleDataLocked(f)
	}
	c.recvMu.Unlock()

	for _, fn := range fire {
		fn()
	}
	if pong {
		c.sendPONG()
	}
}

// handleDataLocked runs the offset state machine for a data or FIN frame. It
// must be called with recvMu held; pause/resume transitions are returned to
// be fired after the lock is released.
func (c *Conn) handleDataLocked(f *Frame) (fire []func()) {
	if c.finClosed {
		// Anything after the delivered end of the stream is a retransmission
		// of the FIN region.
		c.dups++
		return nil
	}

	if f.FIN {
		end := f.Off + uint64(f.OrigLen)
		if end < c.nextOff || (c.finAt != nil && end <= *c.finAt) {
			c.dups++
			return nil
		}
		// The FIN must sit in sequence: remember where the stream ends and
		// close the reader once the cascade reaches it. A FIN whose end is
		// exactly the read position closes immediately below.
		finAt := end
		c.finAt = &finAt
		c.finSetAt = c.currentTime()
	}

	if _, dup := c.pending[f.Off]; dup {
		c.dups++
		return fire
	}

	off, payload := f.Off, f.Payload
	if len(payload) > 0 {
		if off+uint64(len(payload)) <= c.nextOff {
			if !f.FIN {
				c.dups++
			}
			return fire
		}
		if off < c.nextOff {
			// Partial retransmission: drop the already-delivered head.
			payload = payload[c.nextOff-off:]
			off = c.nextOff
		}
		if off == c.nextOff {
			c.deliverLocked(payload)
		} else {
			// Out of order. The frame is kept whatever the buffer holds: a
			// dropped frame is a permanent hole, the queue message is gone
			// and nothing retransmits. The cap only pauses the poller (see
			// enqueue for the bound that makes this safe).
			if off > c.nextOff+uint64(c.capBytes) {
				if fn := c.pauseLocked(); fn != nil {
					fire = append(fire, fn)
				}
			}
			if c.pendingBytes+len(payload) > c.capBytes {
				if fn := c.pauseLocked(); fn != nil {
					fire = append(fire, fn)
				}
			}
			// Copy before the poller deletes the queue message.
			data := make([]byte, len(payload))
			copy(data, payload)
			c.pending[off] = &pendingSeg{data: data, at: c.currentTime()}
			c.pendingBytes += len(data)
		}
	}

	if c.finAt != nil && *c.finAt <= c.nextOff && !c.finClosed {
		// The cascade reached the FIN: drain-then-EOF on the reader.
		c.readPipeW.Close()
		c.finClosed = true
	}
	if fn := c.maybeResumeLocked(); fn != nil {
		fire = append(fire, fn)
	}
	return fire
}

// deliverLocked delivers payload at the read position and then cascades over
// whatever the reorder buffer has in sequence. Called with recvMu held.
func (c *Conn) deliverLocked(payload []byte) {
	if len(payload) > 0 {
		if !c.deliverBytesLocked(payload) {
			return
		}
		c.nextOff += uint64(len(payload))
		atomic.AddUint64(&c.bytesIn, uint64(len(payload)))
	}
	for {
		seg, ok := c.pending[c.nextOff]
		if !ok {
			return
		}
		delete(c.pending, c.nextOff)
		c.pendingBytes -= len(seg.data)
		if len(seg.data) > 0 {
			if !c.deliverBytesLocked(seg.data) {
				return
			}
			atomic.AddUint64(&c.bytesIn, uint64(len(seg.data)))
		}
		c.nextOff += uint64(len(seg.data))
	}
}

// deliverBytesLocked pushes one payload into the reader pipe as a single
// buffer. Called with recvMu held; a failure means the conn is being torn
// down and delivery stops.
func (c *Conn) deliverBytesLocked(data []byte) bool {
	b := buf.NewWithSize(int32(len(data)))
	if _, err := b.Write(data); err != nil {
		return false
	}
	if err := c.readPipeW.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
		return false
	}
	return true
}

// pauseLocked enters the paused state once. Called with recvMu held.
func (c *Conn) pauseLocked() func() {
	if c.paused {
		return nil
	}
	c.paused = true
	if hooks := c.cb.Load(); hooks != nil && hooks.onPause != nil {
		return hooks.onPause
	}
	return nil
}

// maybeResumeLocked leaves the paused state when the reorder buffer dropped
// under half the cap and no hole past the cap remains. Called with recvMu
// held.
func (c *Conn) maybeResumeLocked() func() {
	if !c.paused {
		return nil
	}
	if 2*int64(c.pendingBytes) >= int64(c.capBytes) {
		return nil
	}
	for off := range c.pending {
		if off > c.nextOff+uint64(c.capBytes) {
			return nil
		}
	}
	c.paused = false
	if hooks := c.cb.Load(); hooks != nil && hooks.onResume != nil {
		return hooks.onResume
	}
	return nil
}

// SetPauseCallbacks installs the poller's hooks: onPause fires once when the
// reorder buffer overflows (the poller stops calling ReceiveMessage until
// onResume fires), onResume once the buffer drained under half the cap
// without a hole past the cap.
func (c *Conn) SetPauseCallbacks(onPause, onResume func()) {
	c.cb.Store(&pauseHooks{onPause: onPause, onResume: onResume})
}

// checkGap tears the conn down when the oldest waiting segment (or a not yet
// reachable FIN) has waited longer than the gap timeout: the segment below it
// never arrived and the stream cannot continue. Tests call it directly after
// moving the fake clock.
func (c *Conn) checkGap() {
	broken := false
	c.recvMu.Lock()
	if !c.finClosed {
		oldest := time.Time{}
		for _, seg := range c.pending {
			if oldest.IsZero() || seg.at.Before(oldest) {
				oldest = seg.at
			}
		}
		if !c.finSetAt.IsZero() && (oldest.IsZero() || c.finSetAt.Before(oldest)) {
			oldest = c.finSetAt
		}
		broken = !oldest.IsZero() && c.currentTime().Sub(oldest) >= c.gapTimeout
	}
	c.recvMu.Unlock()
	if broken {
		c.teardown(errors.New("ymq: a segment never arrived within the gap timeout"))
	}
}

// checkIdle tears the conn down when no valid frame has been enqueued for
// the idle timeout. Tests call it directly after moving the fake clock.
func (c *Conn) checkIdle() {
	dead := false
	c.recvMu.Lock()
	dead = !c.finClosed && c.currentTime().Sub(c.lastActivity) >= c.idleTimeout
	c.recvMu.Unlock()
	if dead {
		c.teardown(errors.New("ymq: no frame arrived within the idle timeout"))
	}
}

func (c *Conn) gapTimer() {
	tick := c.gapTimeout / 2
	if tick < minTimerTick {
		tick = minTimerTick
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.checkGap()
		}
	}
}

func (c *Conn) idleTimer() {
	tick := c.idleTimeout / 2
	if tick < minTimerTick {
		tick = minTimerTick
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.checkIdle()
		}
	}
}

// teardown kills both sides: the reader gets errReset, blocked writers are
// interrupted, the reorder buffer is dropped. The pipes are interrupted
// before recvMu is taken, so a delivery blocked on a full pipe cannot
// deadlock the teardown. Idempotent.
func (c *Conn) teardown(cause error) {
	c.tearOnce.Do(func() {
		atomic.StoreInt32(&c.tornFlag, 1)
		errors.LogWarningInner(c.logCtx, cause, "ymq: conn ", c.tag(), " is torn down")
		// The error goes into the pipe's one-slot error channel before the
		// interrupt, so a racing Read still sees errReset; teardown is the
		// only sender on that channel.
		c.readPipeR.ReturnAnError(errReset)
		c.readPipeW.Interrupt()
		c.writePipeW.Interrupt()
		c.recvMu.Lock()
		c.pending = make(map[uint64]*pendingSeg)
		c.pendingBytes = 0
		c.recvMu.Unlock()
		c.startGrace()
	})
}

func (c *Conn) isTorn() bool {
	return atomic.LoadInt32(&c.tornFlag) == 1
}

// startGrace frees the conn state connGrace after the first Close or
// teardown; Done closes then.
func (c *Conn) startGrace() {
	c.graceOnce.Do(func() {
		time.AfterFunc(connGrace, func() {
			c.cancel()
			c.doneOnce.Do(func() { close(c.done) })
		})
	})
}

// Done returns a channel that closes when the conn's grace period ends and
// its state is freed. The hub uses it to drop the conn from its table.
func (c *Conn) Done() <-chan struct{} {
	return c.done
}

// Stats returns a snapshot of the conn counters.
func (c *Conn) Stats() ConnStats {
	c.recvMu.Lock()
	pending := len(c.pending)
	c.recvMu.Unlock()
	return ConnStats{
		FramesIn:  atomic.LoadUint64(&c.framesIn),
		FramesOut: atomic.LoadUint64(&c.framesOut),
		Dups:      atomic.LoadUint64(&c.dups),
		Pending:   uint64(pending),
		BytesIn:   atomic.LoadUint64(&c.bytesIn),
		BytesOut:  atomic.LoadUint64(&c.bytesOut),
	}
}

// ---- outbound side ----

// WriteMultiBuffer pushes application bytes into the write pipe; the pump
// turns them into segments. The pipe's size limit is the backpressure.
func (c *Conn) WriteMultiBuffer(mb buf.MultiBuffer) error {
	return c.writePipeW.WriteMultiBuffer(mb)
}

// pump drains the write pipe and frames the bytes. The drain and the
// Off/OrigLen assignment happen under the same writeMu, so frame order
// always equals the byte order drained from the pipe — the lesson of
// proxy/fedarisha/transport/conn.go, where assigning sequence numbers
// outside the drain lock produced a permanent hole.
func (c *Conn) pump() {
	for {
		mb, err := c.writePipeR.ReadMultiBuffer()
		if err != nil {
			// io.EOF means Close() closed the pipe and everything drained:
			// flush the partial segment and send the FIN, bounded. An
			// interrupted pipe means teardown; no FIN goes out.
			if err == io.EOF && atomic.LoadInt32(&c.closedFlag) == 1 && !c.isTorn() {
				c.finalFlush()
			}
			return
		}
		c.dispatch(c.stage(mb))
		if c.flushInterval == 0 {
			// Immediate mode (tests, latency-first configs): the partial
			// segment goes out with every drain.
			c.writeMu.Lock()
			frames := c.takeStagingLocked()
			c.writeMu.Unlock()
			c.dispatch(frames)
		}
	}
}

// flusher flushes the partial segment every flush interval.
func (c *Conn) flusher() {
	t := time.NewTicker(c.flushInterval)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.writeMu.Lock()
			frames := c.takeStagingLocked()
			c.writeMu.Unlock()
			c.dispatch(frames)
		}
	}
}

// stage appends drained bytes to the staging buffer and emits every full
// segment. Called with writeMu held and after it released.
func (c *Conn) stage(mb buf.MultiBuffer) []*Frame {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for _, b := range mb {
		c.staging = append(c.staging, b.Bytes()...)
	}
	buf.ReleaseMulti(mb)
	return c.takeFullLocked()
}

// takeFullLocked emits full segments from the staging buffer, assigning
// contiguous offsets. MUST be called with writeMu held; this is the only
// place streamLen advances for data.
func (c *Conn) takeFullLocked() []*Frame {
	var frames []*Frame
	for len(c.staging) >= c.segBytes {
		frames = append(frames, &Frame{
			Dir:     c.outDir,
			ConnID:  c.id,
			Codec:   c.codec,
			Off:     c.streamLen,
			OrigLen: uint32(c.segBytes),
			Payload: c.staging[:c.segBytes],
		})
		c.streamLen += uint64(c.segBytes)
		c.staging = c.staging[c.segBytes:]
	}
	return frames
}

// takeStagingLocked emits whatever partial segment is staged (after the
// flush interval, or immediately in zero-interval mode, or by the final
// flush). MUST be called with writeMu held.
func (c *Conn) takeStagingLocked() []*Frame {
	if len(c.staging) == 0 {
		return nil
	}
	frames := []*Frame{{
		Dir:     c.outDir,
		ConnID:  c.id,
		Codec:   c.codec,
		Off:     c.streamLen,
		OrigLen: uint32(len(c.staging)),
		Payload: c.staging,
	}}
	c.streamLen += uint64(len(c.staging))
	c.staging = nil
	return frames
}

// dispatch encodes frames and hands the bodies to the send func, coalesced
// into batches of at most sqsBatchMaxEntries, at most sendConcurrency calls
// in flight. Queue delivery may scramble batch order; the peer's reorder
// buffer makes that harmless.
func (c *Conn) dispatch(frames []*Frame) {
	if len(frames) == 0 {
		return
	}
	bodies := make([]string, 0, len(frames))
	for _, f := range frames {
		body, err := Encode(f)
		if err != nil {
			// A frame we built ourselves is always encodable; treat a
			// violation as a bug and drop the frame.
			errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": dropping an unencodable frame")
			continue
		}
		bodies = append(bodies, body)
		atomic.AddUint64(&c.framesOut, 1)
		atomic.AddUint64(&c.bytesOut, uint64(f.OrigLen))
	}
	c.dispatchBodies(bodies)
}

// dispatchBodies sends bodies in batches bounded by the semaphore. A
// definitive send error tears the conn down: the reader errors instead of
// hanging.
func (c *Conn) dispatchBodies(bodies []string) {
	for len(bodies) > 0 {
		n := min(sqsBatchMaxEntries, len(bodies))
		batch := bodies[:n]
		select {
		case <-c.ctx.Done():
			return
		case c.sendSem <- struct{}{}:
		}
		go func(batch []string) {
			defer func() { <-c.sendSem }()
			if err := c.send(c.ctx, batch); err != nil {
				c.teardown(errors.New("ymq: failed to send frames").Base(err))
			}
		}(batch)
		bodies = bodies[n:]
	}
}

// sendPONG answers a PING. It bypasses the write pipe so a full pipe cannot
// delay the keepalive answer.
func (c *Conn) sendPONG() {
	body, err := Encode(&Frame{Dir: c.outDir, ConnID: c.id, PONG: true})
	if err != nil {
		errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": failed to encode PONG")
		return
	}
	atomic.AddUint64(&c.framesOut, 1)
	c.dispatchBodies([]string{body})
}

// finalFlush runs on the pump goroutine after Close: the staged partial
// segment goes out, then FIN with the offset of the end of the stream. The
// peer delivers its EOF after draining up to that offset. Both sends are
// bounded by finSendBound, so Close never hangs on a stuck send; if they do
// not make it, the peer's gap timer resets the stream instead.
func (c *Conn) finalFlush() {
	c.writeMu.Lock()
	frames := c.takeStagingLocked()
	finOff := c.streamLen
	c.writeMu.Unlock()

	bodies := make([]string, 0, len(frames)+1)
	for _, f := range frames {
		body, err := Encode(f)
		if err != nil {
			errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": dropping an unencodable frame")
			continue
		}
		bodies = append(bodies, body)
		atomic.AddUint64(&c.framesOut, 1)
		atomic.AddUint64(&c.bytesOut, uint64(f.OrigLen))
	}
	body, err := Encode(&Frame{Dir: c.outDir, ConnID: c.id, FIN: true, Off: finOff})
	if err != nil {
		errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": failed to encode FIN")
		return
	}
	bodies = append(bodies, body)
	atomic.AddUint64(&c.framesOut, 1)

	sendCtx, cancel := context.WithTimeout(c.ctx, finSendBound)
	defer cancel()
	for start := 0; start < len(bodies); start += sqsBatchMaxEntries {
		end := min(start+sqsBatchMaxEntries, len(bodies))
		if err := c.send(sendCtx, bodies[start:end]); err != nil {
			errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": the final flush did not go out")
			return
		}
	}
}

// Close stops accepting writes and sends the FIN through the pump's final
// flush; writes already in the pipe are flushed first. It never blocks on a
// stuck send (bounded by finSendBound) and is idempotent. The conn state
// survives for connGrace for the poller and Stats, then Done closes.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		atomic.StoreInt32(&c.closedFlag, 1)
		// The pump drains whatever is still in the pipe, then flushes the
		// partial segment and sends the FIN.
		c.writePipeW.Close()
		c.startGrace()
	})
	return nil
}

// ---- net.Conn surface ----

var placeholderAddr = &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0}

// Read serves bytes from an internal buffer fed by the reader pipe. After a
// peer FIN the reader drains and then returns io.EOF; after a teardown it
// returns errReset. Like other Xray transports, use one goroutine per side.
func (c *Conn) Read(b []byte) (int, error) {
	for {
		if len(c.readBuf) > 0 {
			n := copy(b, c.readBuf)
			c.readBuf = c.readBuf[n:]
			if len(c.readBuf) == 0 {
				c.readBuf = nil
			}
			return n, nil
		}
		mb, err := c.readPipeR.ReadMultiBuffer()
		if err != nil {
			if c.isTorn() && err != io.EOF {
				return 0, errReset
			}
			return 0, err
		}
		data := make([]byte, mb.Len())
		mb.Copy(data)
		buf.ReleaseMulti(mb)
		c.readBuf = data
	}
}

// Write copies b into the write pipe; it blocks while the pipe is full
// (backpressure) and fails once the conn is closed or torn down.
func (c *Conn) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	nb := buf.NewWithSize(int32(len(b)))
	if _, err := nb.Write(b); err != nil {
		return 0, err
	}
	if err := c.WriteMultiBuffer(buf.MultiBuffer{nb}); err != nil {
		return 0, err
	}
	return len(b), nil
}

// LocalAddr returns a placeholder address: a queue transport has no socket
// addresses (like the xdrive transport).
func (c *Conn) LocalAddr() net.Addr {
	return placeholderAddr
}

// RemoteAddr returns a placeholder address: a queue transport has no socket
// addresses.
func (c *Conn) RemoteAddr() net.Addr {
	return placeholderAddr
}

// SetDeadline is a no-op: a queue transport has no per-read/write socket
// deadlines (like the other Xray queue-ish transports).
func (c *Conn) SetDeadline(t time.Time) error {
	return nil
}

// SetReadDeadline is a no-op; see SetDeadline.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return nil
}

// SetWriteDeadline is a no-op; see SetDeadline.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return nil
}
