package ymq

// conn.go holds Conn, the stream side of the transport: one conn carries one
// direction of one stream over the queue pair (or, in the hybrid mode, over
// the client's up queue and the server's download stream). The dialer
// (client) and the listener (server) construct it with the same id and
// mirrored outDir values and feed inbound frames to accept/enqueueFrame;
// everything below is the reorder-assembly read side, the segmenting write
// side and, for the hybrid mode, the acknowledgement machinery between them:
// the server acknowledges what it received, the client resends what went
// unacknowledged and keeps its unacknowledged bytes inside a window.
//
// Offsets are the lesson of proxy/fedarisha/transport/conn.go: the write side
// assigns Off/OrigLen under the same mutex that drains the write pipe, so
// frame order always equals the order bytes were drained, and the read side
// reassembles strictly by offset, so the queue's delivery order does not
// matter.

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/pipe"
)

// SendFunc sends one batch of frames as queue messages, in order, through
// QueueClient.SendMessageBatch of the queue of the conn's outgoing
// direction; the pair dialer and listener implement it with queueSender and
// the hybrid sides with their stream senders. The conn hands it whole
// frames: encoding and the service's batch limits belong to the func.
type SendFunc func(ctx context.Context, frames []*Frame) error

// errReset is what Read returns once the conn is torn down: the peer sent
// RST, a segment was lost past the gap timeout, a frame stayed
// unacknowledged past the retransmit budget, the reorder buffer exceeded
// its cap, the peer went idle, a send failed permanently, or the owning
// context was cancelled.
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
	// FramesOut counts frames handed to the send func on their first
	// transmission: data as well as PONG, FIN, ACK and RST. Retransmissions
	// count in Retransmits only.
	FramesOut uint64
	// Dups counts frames dropped because their offset is behind the read
	// position, below an already-seen FIN, or already pending.
	Dups uint64
	// Pending is the number of frames sitting in the reorder buffer.
	Pending uint64
	// BytesIn counts delivered payload bytes, duplicates excluded.
	BytesIn uint64
	// BytesOut counts payload bytes handed to the send func, first
	// transmissions only.
	BytesOut uint64
	// AcksIn counts ACK frames a conn that tracks its sends applied.
	AcksIn uint64
	// AcksOut counts ACK frames a conn that acknowledges its receives sent.
	AcksOut uint64
	// Retransmits counts frames sent again: by the retransmit timer and by
	// a SACK report of a hole.
	Retransmits uint64
	// Unacked is the number of frames in the txQueue of a conn that tracks
	// its sends.
	Unacked uint64
}

// pendingSeg is one out-of-order frame's payload copied out of the queue
// message, waiting for its offset to become the read position.
type pendingSeg struct {
	data []byte
	at   time.Time
}

// unackedFrame is one sent frame of a conn that tracks its sends, waiting
// for the peer's acknowledgement.
type unackedFrame struct {
	frame *Frame
	// sentAt is when the frame last went out, on the conn's clock; the
	// retransmit timer resends whatever is older than ackTimeout.
	sentAt time.Time
	// attempts counts the retransmissions so far; past MaxRetransmits the
	// conn is reset as unacknowledged.
	attempts int
	// sacked marks a frame a SACK range reported received: the peer holds
	// it behind a hole, so it is not resent.
	sacked bool
}

// sackRange is one range of the ACK payload: the peer received
// [start, start+length).
type sackRange struct {
	start  uint64
	length uint32
}

// Conn is a stream over a pair of queues. It implements net.Conn (hence
// stat.Connection). One Read goroutine and one Write-side caller may use it
// concurrently, like any Xray connection; enqueueFrame is for the poller
// goroutine (or the stream reader of the hybrid client).
type Conn struct {
	id     [16]byte
	outDir byte
	// wantDir is the only direction enqueueFrame accepts: the opposite of
	// outDir.
	wantDir byte
	send    SendFunc
	logCtx  context.Context

	// sendACKs is the hybrid server: every advance of the read position,
	// dropped duplicate, segment stored behind a hole and FIN reaches the
	// peer as an ACK, sent by the ackLoop goroutine.
	sendACKs bool
	// trackSends is the hybrid client: data frames and the FIN stay in the
	// txQueue until the peer's ACK covers them; the retransmit timer and
	// SACK reports resend them; the unacknowledged bytes are bounded by the
	// ACK window. Both flags false is the queue pair.
	trackSends bool

	ctx    context.Context
	cancel context.CancelFunc

	// readPipe carries inbound payload into the application: enqueueFrame
	// delivers into its writer, Read drains its reader. A full pipe is the
	// read backpressure; enqueueFrame then blocks and the poller stops
	// polling.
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
	// capExceeded is set when the reorder buffer crossed the hard cap; the
	// reset that follows runs once per conn, however many frames land after
	// it.
	capExceeded  bool
	finAt        *uint64
	finSetAt     time.Time
	finClosed    bool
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

	// ackWake carries the ackLoop's wake-ups, one slot: every event since
	// the last ACK collapses into the next one. ackCoalesce is the least
	// interval between two ACKs. Both exist only for a conn with sendACKs.
	ackWake     chan struct{}
	ackCoalesce time.Duration

	// ackMu guards the txQueue of a conn with trackSends: the unacked
	// frames, the window counter and the hole bookkeeping. Lock order is
	// recvMu then ackMu, never the reverse. ackFreed (one slot) wakes a
	// sender blocked on the window; unackedGone closes once the queue has
	// emptied, by acknowledgement or by teardown.
	ackMu        sync.Mutex
	unacked      map[uint64]*unackedFrame
	unackedBytes int
	ackWindow    int
	ackTimeout   time.Duration
	ackFreed     chan struct{}
	unackedGone  chan struct{}
	goneOnce     sync.Once

	framesIn    uint64
	framesOut   uint64
	dups        uint64
	bytesIn     uint64
	bytesOut    uint64
	acksIn      uint64
	acksOut     uint64
	retransmits uint64

	// now is the clock for gap, idle and pending timestamps and for the
	// retransmit timer. It is a field so tests can replace it with a fake
	// clock; access goes through currentTime under nowMu.
	now   func() time.Time
	nowMu sync.Mutex

	gapTimeout  time.Duration
	idleTimeout time.Duration

	tornFlag   int32
	closedFlag int32

	tearOnce  sync.Once
	closeOnce sync.Once
	graceOnce sync.Once
	armOnce   sync.Once
	doneOnce  sync.Once
	done      chan struct{}
}

// NewConn builds a stream conn for the stream id over one direction: a
// client conn passes DirClientToServer, a server conn DirServerToClient;
// inbound frames must carry the opposite direction and the same id.
//
// send is the outgoing SendFunc, implemented by the dialer and the listener
// on top of QueueClient. NewConn sends nothing itself: the dialer sends SYN
// and SYN-ACK through the same send func, and an incoming SYN bit is simply
// ignored by the conn (a conn is open from birth).
//
// sendACKs makes the conn acknowledge its receives to the peer (the hybrid
// server); trackSends makes it retransmit what the peer did not acknowledge
// and bound its unacknowledged bytes by the ACK window (the hybrid client).
// A queue pair passes false for both: no ACK travels and a lost segment is
// the gap timer's business.
//
// The pipe size limits come from pipe.OptionsFromContext(ctx), the policy
// buffer size: a slow reader slows enqueueFrame, a slow writer slows Write.
// The conn owns no queue calls beyond send; polling and message deletion
// belong to the poller. logCtx carries the session for the conn's log lines.
func NewConn(ctx context.Context, id [16]byte, outDir byte, cfg *Config, send SendFunc, sendACKs bool, trackSends bool, logCtx context.Context) *Conn {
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
		sendACKs:      sendACKs,
		trackSends:    trackSends,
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
	if sendACKs {
		c.ackWake = make(chan struct{}, 1)
		c.ackCoalesce = AckCoalesceMs * time.Millisecond
	}
	if trackSends {
		c.unacked = make(map[uint64]*unackedFrame)
		c.ackWindow = int(cfg.GetAckWindowBytesOrDefault())
		c.ackTimeout = time.Duration(cfg.GetAckTimeoutMsOrDefault()) * time.Millisecond
	}
	c.ackFreed = make(chan struct{}, 1)
	c.unackedGone = make(chan struct{})

	go c.pump()
	if c.flushInterval > 0 {
		go c.flusher()
	}
	go c.gapTimer()
	go c.idleTimer()
	if sendACKs {
		go c.ackLoop()
	}
	if trackSends {
		go c.ackTimer()
	}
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
	c.enqueueFrame(f)
	return true
}

// enqueueFrame processes one decoded inbound frame. It is the receive entry
// of the poller sink and of the hybrid client's stream reader, called on
// their goroutines and safe against concurrent Write/Close/teardown on other
// goroutines. Frames that fail direction or conn id validation are ignored
// without counting; RST tears the conn down; PING is answered with a PONG;
// PONG only refreshes the idle clock; an ACK advances the txQueue of a conn
// that tracks its sends (a pair-mode conn has none and ignores it);
// everything else goes through the offset state machine, and a conn that
// acknowledges its receives is woken for an ACK when the read position
// advanced, a duplicate was dropped, the FIN closed the reader or a new
// segment was stored behind a hole — the duplicate case is what repairs a
// lost ACK, the stored case is what tells the peer which hole to fast
// retransmit.
//
// Memory safety of the reorder buffer: an out-of-order frame is kept, since
// the queue message is already deleted, until pendingBytes crosses
// capBytes — the hard reorder cap, in the pair and in the hybrid mode
// alike. Past it the conn is reset: a hole that deep means the peer is
// sending far past what the conn can hold, and buffering it unbounded
// would trade a reset for memory exhaustion. A hole within the cap is the
// gap timer's business; in the hybrid mode the peer's retransmission fills
// it before that, because the server's ACK tells the client what is
// missing. The reset runs after recvMu is released, so the RST send never
// happens under the read lock. A torn conn buffers nothing: its reader is
// gone, and what the peer still sends after the RST must not refill the
// buffer the reset or the teardown just dropped.
func (c *Conn) enqueueFrame(f *Frame) {
	if f == nil {
		return
	}
	if f.ConnID != c.id || f.Dir != c.wantDir {
		return
	}
	atomic.AddUint64(&c.framesIn, 1)
	if c.isTorn() {
		return
	}

	pong := false
	ackDue := false
	overCap := false
	var ack *Frame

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
	case f.ACK:
		// Applied below, outside recvMu: onACK may resend.
		ack = f
	default:
		ackDue, overCap = c.handleDataLocked(f)
	}
	c.recvMu.Unlock()

	if pong {
		c.sendPONG()
	}
	if overCap {
		c.resetOverCap()
		return
	}
	if ack != nil {
		if c.trackSends {
			c.onACK(ack.Off, decodeSACK(ack.Payload))
		}
		return
	}
	if ackDue && c.sendACKs {
		c.wakeACK()
	}
}

// handleDataLocked runs the offset state machine for a data or FIN frame.
// It reports whether the frame owes the peer an ACK and whether it pushed
// the reorder buffer over the hard cap. It must be called with recvMu held.
// A frame owes an ACK when the read position advanced, a duplicate was
// dropped, the FIN closed the reader or a new segment was stored behind a
// hole: the ACK of a stored segment carries its SACK range, which is what
// makes the peer fast-retransmit the hole instead of waiting out its
// ackTimeout, so the stored case must not wait for another event to wake
// the loop. A FIN remembered behind a hole owes the same ACK, with the FIN
// as one SACK position. A duplicate of a pending segment owes one too, as
// every duplicate does.
func (c *Conn) handleDataLocked(f *Frame) (ackDue, overCap bool) {
	dupsBefore, offBefore, closedBefore := c.dups, c.nextOff, c.finClosed
	finHeld := false

	if c.finClosed {
		// Anything after the delivered end of the stream is a retransmission
		// of the FIN region.
		c.dups++
		return true, false
	}

	if f.FIN {
		end := f.Off + uint64(f.OrigLen)
		if end < c.nextOff || (c.finAt != nil && end <= *c.finAt) {
			c.dups++
			return true, false
		}
		// The FIN must sit in sequence: remember where the stream ends and
		// close the reader once the cascade reaches it. A FIN whose end is
		// exactly the read position closes immediately below. A FIN held
		// behind a hole owes its own ACK, like a stored segment: it is one
		// SACK position the peer must not resend while the hole is open.
		finAt := end
		c.finAt = &finAt
		c.finSetAt = c.currentTime()
		finHeld = finAt > c.nextOff
	}

	if _, dup := c.pending[f.Off]; dup {
		c.dups++
		return true, false
	}

	off, payload, stored := f.Off, f.Payload, false
	if len(payload) > 0 {
		if off+uint64(len(payload)) <= c.nextOff {
			if !f.FIN {
				c.dups++
				return true, false
			}
			return false, false
		}
		if off < c.nextOff {
			// Partial retransmission: drop the already-delivered head.
			payload = payload[c.nextOff-off:]
			off = c.nextOff
		}
		if off == c.nextOff {
			c.deliverLocked(payload)
		} else {
			// Out of order: the frame is kept for when the hole below it
			// fills — the queue message is gone, so dropping it would be a
			// permanent hole. In the pair mode only the gap timer ends the
			// wait; in the hybrid mode the peer resends the hole once this
			// side's ACK reports it, and this frame is what wakes the loop for
			// that ACK. The buffer is bounded by the hard cap below, not by
			// the cap times the gap timeout.
			// Copy before the poller deletes the queue message.
			data := make([]byte, len(payload))
			copy(data, payload)
			c.pending[off] = &pendingSeg{data: data, at: c.currentTime()}
			c.pendingBytes += len(data)
			stored = true
			if c.pendingBytes > c.capBytes && !c.capExceeded {
				c.capExceeded = true
				overCap = true
			}
		}
	}

	if c.finAt != nil && *c.finAt <= c.nextOff && !c.finClosed {
		// The cascade reached the FIN: drain-then-EOF on the reader.
		c.readPipeW.Close()
		c.finClosed = true
	}
	return stored || finHeld || c.dups != dupsBefore || c.nextOff != offBefore || c.finClosed != closedBefore, overCap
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

// resetOverCap resets a conn whose reorder buffer crossed the hard cap:
// one warning with the pending bytes and the hole, an RST to the peer and
// the teardown. It runs once per conn; frames that land after it find a
// torn conn and a cleared buffer.
func (c *Conn) resetOverCap() {
	c.recvMu.Lock()
	if !c.capExceeded {
		c.recvMu.Unlock()
		return
	}
	pending, hole := c.pendingBytes, c.nextOff
	c.recvMu.Unlock()
	errors.LogWarning(c.logCtx, "ymq: conn ", c.tag(), ": reorder buffer over the hard cap (",
		c.capBytes, " bytes), ", pending, " bytes pending behind the hole at ", hole, ": resetting")
	c.sendRST()
	c.teardown(errors.New("ymq: the reorder buffer exceeded reorderCapBytes"))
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

// ---- acknowledgements (hybrid mode) ----

// wakeACK signals the ackLoop that the peer is owed an ACK.
func (c *Conn) wakeACK() {
	select {
	case c.ackWake <- struct{}{}:
	default:
	}
}

// ackLoop sends the ACKs of a conn that acknowledges its receives: one
// goroutine, so at most one ACK is in flight, woken by wakeACK. Two ACKs
// are at least ackCoalesce apart; whatever happens meanwhile rides on the
// next one.
func (c *Conn) ackLoop() {
	var lastSent time.Time
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.ackWake:
		}
		if wait := c.ackCoalesce - time.Since(lastSent); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-c.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		c.sendACK()
		lastSent = time.Now()
	}
}

// sendACK builds the ACK of the current read state — the cumulative
// position and the SACK ranges of the pending segments, the oldest first
// and at most MaxSACKRanges of them — and hands it to the send func. A
// FIN is one sequence position of its own: a FIN held behind a hole is a
// SACK range of length one, and once it closed the reader the cumulative
// position is past it, so only an ACK sent after the FIN was received can
// acknowledge it — the ACK of the last data frame, which carries the
// FIN's own offset, must not. An ACK that does not go out is repaired by
// the next one: the peer resends what it holds unacknowledged and every
// duplicate of it is re-ACKed.
func (c *Conn) sendACK() {
	type pendingAt struct {
		off uint64
		at  time.Time
		n   uint32
	}
	c.recvMu.Lock()
	off := c.nextOff
	segs := make([]pendingAt, 0, len(c.pending)+1)
	for at, seg := range c.pending {
		segs = append(segs, pendingAt{off: at, at: seg.at, n: uint32(len(seg.data))})
	}
	if c.finAt != nil {
		if c.finClosed {
			off++
		} else {
			segs = append(segs, pendingAt{off: *c.finAt, at: c.finSetAt, n: 1})
		}
	}
	c.recvMu.Unlock()
	sort.Slice(segs, func(i, j int) bool { return segs[i].at.Before(segs[j].at) })
	if len(segs) > MaxSACKRanges {
		segs = segs[:MaxSACKRanges]
	}
	ranges := make([]sackRange, len(segs))
	for i, s := range segs {
		ranges[i] = sackRange{start: s.off, length: s.n}
	}
	ack := &Frame{ACK: true, Dir: c.outDir, ConnID: c.id, Off: off, Payload: encodeSACK(ranges)}
	c.countOut([]*Frame{ack})
	if err := c.send(c.ctx, []*Frame{ack}); err != nil {
		errors.LogDebug(c.logCtx, "ymq: conn ", c.tag(), ": an ACK did not go out: ", err)
		return
	}
	atomic.AddUint64(&c.acksOut, 1)
}

// encodeSACK serializes ranges as the ACK payload: u64 start and u32 length
// per range, big-endian.
func encodeSACK(ranges []sackRange) []byte {
	payload := make([]byte, SACKRangeLen*len(ranges))
	for i, r := range ranges {
		binary.BigEndian.PutUint64(payload[SACKRangeLen*i:], r.start)
		binary.BigEndian.PutUint32(payload[SACKRangeLen*i+8:], r.length)
	}
	return payload
}

// decodeSACK parses an ACK payload; Decode already saw to it being whole
// SACK ranges within MaxSACKRanges.
func decodeSACK(payload []byte) []sackRange {
	ranges := make([]sackRange, len(payload)/SACKRangeLen)
	for i := range ranges {
		at := SACKRangeLen * i
		ranges[i] = sackRange{
			start:  binary.BigEndian.Uint64(payload[at:]),
			length: binary.BigEndian.Uint32(payload[at+8:]),
		}
	}
	return ranges
}

// onACK applies an inbound ACK: off is the peer's cumulative position and
// ranges its SACK ranges. Frames the position covers leave the txQueue and
// free the window; a frame a SACK range covers is marked sacked and is not
// resent, since the peer holds it behind a hole. unackedGone closes once the
// queue is empty. A SACK range starting past the cumulative position marks
// a hole: its frames go out again at once, each at most once per FastRtxGap,
// until the frame spends its retransmit budget.
func (c *Conn) onACK(off uint64, ranges []sackRange) {
	now := c.currentTime()
	minStart := uint64(0)
	for i, r := range ranges {
		if i == 0 || r.start < minStart {
			minStart = r.start
		}
	}
	var hole []*Frame
	c.ackMu.Lock()
	atomic.AddUint64(&c.acksIn, 1)
	for key, u := range c.unacked {
		if frameEnd(u.frame) <= off {
			delete(c.unacked, key)
			c.unackedBytes -= int(u.frame.OrigLen)
			continue
		}
		if !u.sacked {
			for _, r := range ranges {
				if r.start <= u.frame.Off && frameEnd(u.frame) <= r.start+uint64(r.length) {
					u.sacked = true
					break
				}
			}
		}
		if !u.sacked && len(ranges) > 0 && u.frame.Off >= off && u.frame.Off < minStart &&
			u.attempts < MaxRetransmits && (u.attempts == 0 || now.Sub(u.sentAt) >= FastRtxGap) {
			u.attempts++
			u.sentAt = now
			hole = append(hole, u.frame)
		}
	}
	empty := len(c.unacked) == 0
	c.ackMu.Unlock()
	if empty {
		c.closeUnackedGone()
	}
	c.notifyWindowFreed()
	if len(hole) > 0 {
		sort.Slice(hole, func(i, j int) bool { return hole[i].Off < hole[j].Off })
		c.sendRetransmits(hole)
	}
}

// closeUnackedGone closes unackedGone, once.
func (c *Conn) closeUnackedGone() {
	c.goneOnce.Do(func() { close(c.unackedGone) })
}

// notifyWindowFreed wakes a sender blocked on the ACK window.
func (c *Conn) notifyWindowFreed() {
	select {
	case c.ackFreed <- struct{}{}:
	default:
	}
}

// frameEnd is the stream offset past a frame: Off plus its payload; the
// FIN carries none but occupies one position, so that the ACK of the last
// data frame — at the FIN's own offset — leaves it in the txQueue.
func frameEnd(f *Frame) uint64 {
	if f.FIN {
		return f.Off + 1
	}
	return f.Off + uint64(f.OrigLen)
}

// isData reports whether f carries stream bytes: no control flag at all.
func isData(f *Frame) bool {
	return !f.SYN && !f.FIN && !f.RST && !f.PING && !f.PONG && !f.ACK
}

// waitForWindow blocks while the unacknowledged bytes fill the ACK window
// and reports whether the frames may go out: false once the conn is torn
// down or its context is done. Only data counts against the window; the
// FIN, retransmissions and control frames never wait. The wait is the write
// backpressure of the hybrid client: it runs on the pump's goroutine, so a
// full window stops the drain and the write pipe fills.
func (c *Conn) waitForWindow(frames []*Frame) bool {
	if !c.trackSends {
		return !c.isTorn()
	}
	data := false
	for _, f := range frames {
		if isData(f) {
			data = true
			break
		}
	}
	if !data {
		return !c.isTorn()
	}
	for {
		c.ackMu.Lock()
		full := c.unackedBytes >= c.ackWindow
		c.ackMu.Unlock()
		if !full {
			break
		}
		select {
		case <-c.ackFreed:
		case <-c.ctx.Done():
			return false
		}
	}
	return !c.isTorn()
}

// trackSent puts the data frames and the FIN of a batch that went out into
// the txQueue, keyed by offset, stamped now. Control frames are never
// tracked: a SYN-ACK carries offset 0 and would collide with the first
// segment, and an ACK or PING has nothing to retransmit.
func (c *Conn) trackSent(frames []*Frame) {
	if !c.trackSends {
		return
	}
	now := c.currentTime()
	c.ackMu.Lock()
	for _, f := range frames {
		if !isData(f) && !f.FIN {
			continue
		}
		c.unacked[f.Off] = &unackedFrame{frame: f, sentAt: now}
		c.unackedBytes += int(f.OrigLen)
	}
	c.ackMu.Unlock()
}

// ackTimer resends what the peer has not acknowledged in time.
func (c *Conn) ackTimer() {
	tick := c.ackTimeout / 2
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
			c.retransmitDue()
		}
	}
}

// retransmitDue resends every unsacked frame whose last transmission is
// older than ackTimeout, re-arming its timer first so a concurrent tick
// cannot resend it twice; each resend spends one of the frame's
// MaxRetransmits attempts, and a frame past them resets the conn as
// unacknowledged. Tests call it directly after moving the fake clock.
func (c *Conn) retransmitDue() {
	now := c.currentTime()
	var resend, dead []*Frame
	c.ackMu.Lock()
	for _, u := range c.unacked {
		if u.sacked || now.Sub(u.sentAt) < c.ackTimeout {
			continue
		}
		u.attempts++
		if u.attempts > MaxRetransmits {
			dead = append(dead, u.frame)
			continue
		}
		u.sentAt = now
		resend = append(resend, u.frame)
	}
	c.ackMu.Unlock()
	if len(dead) > 0 {
		sort.Slice(dead, func(i, j int) bool { return dead[i].Off < dead[j].Off })
		errors.LogWarning(c.logCtx, "ymq: conn ", c.tag(), ": ", len(dead),
			" frame(s) stayed unacknowledged after ", MaxRetransmits, " retransmits, the first at offset ", dead[0].Off)
		c.sendRST()
		c.teardown(errors.New("ymq: a frame stayed unacknowledged after ", MaxRetransmits, " retransmits"))
		return
	}
	sort.Slice(resend, func(i, j int) bool { return resend[i].Off < resend[j].Off })
	c.sendRetransmits(resend)
}

// sendRetransmits hands resent frames straight to the send func, outside
// the send semaphore and the window: they are already in flight as far as
// the window is concerned.
func (c *Conn) sendRetransmits(frames []*Frame) {
	if len(frames) == 0 {
		return
	}
	if err := c.send(c.ctx, frames); err != nil {
		errors.LogDebug(c.logCtx, "ymq: conn ", c.tag(), ": a retransmission did not go out: ", err)
		return
	}
	atomic.AddUint64(&c.retransmits, uint64(len(frames)))
}

// sendRST tells the peer the conn is gone, best-effort and bounded.
func (c *Conn) sendRST() {
	rst := &Frame{RST: true, Dir: c.outDir, ConnID: c.id}
	c.countOut([]*Frame{rst})
	rstCtx, cancel := context.WithTimeout(c.ctx, finSendBound)
	defer cancel()
	if err := c.send(rstCtx, []*Frame{rst}); err != nil {
		errors.LogDebug(c.logCtx, "ymq: conn ", c.tag(), ": an RST did not go out: ", err)
	}
}

// teardown kills both sides: the reader gets errReset, blocked writers are
// interrupted, the reorder buffer and the txQueue are dropped. The pipes
// are interrupted before recvMu is taken, so a delivery blocked on a full
// pipe cannot deadlock the teardown. Idempotent.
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
		c.ackMu.Lock()
		c.unacked = make(map[uint64]*unackedFrame)
		c.unackedBytes = 0
		c.ackMu.Unlock()
		c.closeUnackedGone()
		c.notifyWindowFreed()
		c.startGrace()
	})
}

func (c *Conn) isTorn() bool {
	return atomic.LoadInt32(&c.tornFlag) == 1
}

// startGrace frees the conn state connGrace after the first Close or
// teardown; Done closes then. A conn that tracks its sends keeps its
// retransmit machinery until the peer acknowledged everything it sent, so a
// FIN or a tail lost on the way out is still resent after Close; that wait
// is bounded by the retransmit budget, past which the conn is torn down as
// unacknowledged anyway.
func (c *Conn) startGrace() {
	c.graceOnce.Do(func() {
		if !c.trackSends {
			c.armGrace()
			return
		}
		go func() {
			bound := time.Duration(MaxRetransmits+1)*c.ackTimeout + finSendBound
			timer := time.NewTimer(bound)
			defer timer.Stop()
			select {
			case <-c.unackedGone:
			case <-timer.C:
			}
			c.armGrace()
		}()
	})
}

// armGrace ends the conn state connGrace from now, once.
func (c *Conn) armGrace() {
	c.armOnce.Do(func() {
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
	c.ackMu.Lock()
	unacked := len(c.unacked)
	c.ackMu.Unlock()
	return ConnStats{
		FramesIn:    atomic.LoadUint64(&c.framesIn),
		FramesOut:   atomic.LoadUint64(&c.framesOut),
		Dups:        atomic.LoadUint64(&c.dups),
		Pending:     uint64(pending),
		BytesIn:     atomic.LoadUint64(&c.bytesIn),
		BytesOut:    atomic.LoadUint64(&c.bytesOut),
		AcksIn:      atomic.LoadUint64(&c.acksIn),
		AcksOut:     atomic.LoadUint64(&c.acksOut),
		Retransmits: atomic.LoadUint64(&c.retransmits),
		Unacked:     uint64(unacked),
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

// countOut counts frames handed to the send func on their first
// transmission.
func (c *Conn) countOut(frames []*Frame) {
	for _, f := range frames {
		atomic.AddUint64(&c.framesOut, 1)
		atomic.AddUint64(&c.bytesOut, uint64(f.OrigLen))
	}
}

// dispatch hands data frames to the send func through dispatchFrames.
func (c *Conn) dispatch(frames []*Frame) {
	if len(frames) == 0 {
		return
	}
	c.countOut(frames)
	c.dispatchFrames(frames)
}

// dispatchFrames sends frames through the send func, at most
// sendConcurrency calls in flight; data of a conn that tracks its sends
// waits for ACK window room first, on the caller's goroutine, so control
// frames and the slots of sends already in flight are never held behind the
// window. Queue delivery may scramble call order; the peer's reorder buffer
// makes that harmless. A definitive send error tears the conn down: the
// reader errors instead of hanging.
func (c *Conn) dispatchFrames(frames []*Frame) {
	if len(frames) == 0 || !c.waitForWindow(frames) {
		return
	}
	select {
	case <-c.ctx.Done():
		return
	case c.sendSem <- struct{}{}:
	}
	go func() {
		defer func() { <-c.sendSem }()
		if err := c.sendTracked(c.ctx, frames); err != nil {
			c.teardown(errors.New("ymq: failed to send frames").Base(err))
		}
	}()
}

// sendTracked sends frames through the send func and, once they are out,
// puts their data frames and FIN into the txQueue.
func (c *Conn) sendTracked(ctx context.Context, frames []*Frame) error {
	if c.isTorn() {
		return errReset
	}
	if err := c.send(ctx, frames); err != nil {
		return err
	}
	c.trackSent(frames)
	return nil
}

// sendPONG answers a PING. It bypasses the write pipe so a full pipe cannot
// delay the keepalive answer.
func (c *Conn) sendPONG() {
	pong := &Frame{Dir: c.outDir, ConnID: c.id, PONG: true}
	c.countOut([]*Frame{pong})
	c.dispatchFrames([]*Frame{pong})
}

// finalFlush runs on the pump goroutine after Close: the staged partial
// segment goes out, then FIN with the offset of the end of the stream. The
// peer delivers its EOF after draining up to that offset. The sends are
// bounded by finSendBound, so Close never hangs on a stuck send; if they do
// not make it, the peer's gap timer resets the stream instead.
//
// A conn that tracks its sends sends the FIN first, never waiting for
// window room — the window bounds the data in flight, not the end of the
// stream — and then queues the tail behind the window like any data; that
// wait blocks this goroutine, the pump's, which is the write backpressure
// as always. Both are tracked once sent, so a lost FIN or tail is
// retransmitted until the peer acknowledges it.
func (c *Conn) finalFlush() {
	c.writeMu.Lock()
	frames := c.takeStagingLocked()
	finOff := c.streamLen
	c.writeMu.Unlock()
	fin := &Frame{Dir: c.outDir, ConnID: c.id, FIN: true, Off: finOff}

	if c.trackSends {
		c.countOut([]*Frame{fin})
		sendCtx, cancel := context.WithTimeout(c.ctx, finSendBound)
		defer cancel()
		if err := c.sendTracked(sendCtx, []*Frame{fin}); err != nil {
			errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": the FIN did not go out")
			return
		}
		c.dispatch(frames)
		return
	}
	frames = append(frames, fin)
	c.countOut(frames)
	sendCtx, cancel := context.WithTimeout(c.ctx, finSendBound)
	defer cancel()
	if err := c.send(sendCtx, frames); err != nil {
		errors.LogWarningInner(c.logCtx, err, "ymq: conn ", c.tag(), ": the final flush did not go out")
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
