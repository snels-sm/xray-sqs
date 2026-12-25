// downlink.go is the hybrid server's download stream as a SendFunc: the one
// HTTP response body that carries the server-to-client frames of one conn.
// The stream is opened by the client's GET, which may arrive before or
// after the server has frames to send — the SYN-ACK goes out the moment the
// SYN opened the conn, the GET proving the key lands a moment later — so the
// downlink holds what it is handed until bind, in order and bounded, and
// writes through from then on. Like XHTTP, a dead stream is the end of that
// conn: the mux re-dials, nothing is replayed and nothing binds twice.

package ymq

import (
	"context"
	goerrors "errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

// bindTimeout bounds how long the first held frame of a downlink waits for
// the client's GET: a client that never opened its download stream will not
// read anything sent later, so past it the conn is torn down. A var, a
// mirror of synAckTimeout, so tests run it on a fake clock.
var bindTimeout = 15 * time.Second

// holdBytes bounds the encoded frames one downlink holds before bind: a
// client whose GET is late must not cost the server unbounded memory. Past
// the cap the downlink is dead and the conn is torn down.
var holdBytes = 256 << 10

// The downlink's states, matched with errors.Is. A dead downlink keeps its
// cause and returns it from Send and bind.
var (
	// ErrClosed: the stream's handler returned and the downlink was closed.
	ErrClosed = goerrors.New("ymq: the download stream is closed")
	// ErrBindTimeout: no bind came within bindTimeout of the first held frame.
	ErrBindTimeout = goerrors.New("ymq: the download stream was not bound in time")
	// ErrHoldOverflow: the held frames exceeded holdBytes before bind.
	ErrHoldOverflow = goerrors.New("ymq: the download stream's pre-bind hold is full")
	// ErrAlreadyBound: a second bind of a live downlink.
	ErrAlreadyBound = goerrors.New("ymq: the download stream is already bound")
	// ErrClientGone: the client's stream ended — its GET was cancelled — so
	// nothing more can reach the client; the hub tears the conn down on it.
	ErrClientGone = goerrors.New("ymq: the client's download stream ended")
)

// streamWriter is the bound end of the download stream: an HTTP response
// writer that flushes after every frame, so each frame reaches the client
// as soon as it is written. The hub wraps http.ResponseWriter in one.
type streamWriter interface {
	io.Writer
	Flush()
}

// afterFuncTimer is the handle of the keepalive timer: Reset reschedules
// its function, Stop cancels it. time.AfterFunc returns one.
type afterFuncTimer interface {
	Reset(time.Duration) bool
	Stop() bool
}

// afterFunc schedules f to run after d: time.AfterFunc in production, a
// test clock's — which runs f when advanced past the deadline — in tests.
type afterFunc func(d time.Duration, f func()) afterFuncTimer

// realAfterFunc is time.AfterFunc behind the downlink's timer seam.
var realAfterFunc afterFunc = func(d time.Duration, f func()) afterFuncTimer { return time.AfterFunc(d, f) }

// downlink is the download stream of one hybrid server conn, and the conn's
// SendFunc. Frames handed to Send before bind are encoded and held in
// order, within holdCap and for at most bindBy; bind attaches the client's
// stream once and the held frames go out first, then every frame is written
// through under mu and flushed. A write error kills the stream and, through
// onDead, the conn. While live the keepalive timer writes a PING straight
// to the stream one keepalive after the last write: the client sees that
// the stream is alive and its conn answers a PONG, which keeps the server
// conn's idle timer from closing the conn.
type downlink struct {
	id     [16]byte
	onDead func(error)
	logCtx context.Context

	bindBy    time.Duration // bindTimeout as it was at construction
	holdCap   int           // holdBytes as it was at construction
	keepalive time.Duration

	closedCh chan struct{}

	// mu guards everything below, including the writer: one write at a
	// time, in frame order, whichever goroutine sends.
	mu     sync.Mutex
	now    func() time.Time // the clock, read and replaced under mu
	after  afterFunc        // the keepalive timer's source, replaced under mu by tests
	writer streamWriter     // set at bind
	// kaTimer is the keepalive timer while bound and alive: armed for
	// lastWrite + keepalive, re-armed by every write and every PING, stopped
	// at death. nil before bind.
	kaTimer   afterFuncTimer
	live      atomic.Bool // bound and not dead; written under mu, read by bound() without it
	dead      bool
	deadErr   error
	held      [][]byte // encoded frames in arrival order, before bind
	heldLen   int
	heldSince time.Time // the first held frame's arrival; zero while nothing is held
	lastWrite time.Time // the last write on the stream, on the clock
}

// newDownlink returns the download stream of the conn id. keepalive comes
// from the config (GetStreamKeepaliveSecsOrDefault). onDead receives the
// cause — ErrBindTimeout, ErrHoldOverflow or a write error — exactly once
// when the downlink dies, never under the downlink's mutex; the hub tears
// the conn down in it. The hub binds the client's stream with bind and
// closes the downlink when the stream's handler returns.
func newDownlink(id [16]byte, cfg *Config, onDead func(error), logCtx context.Context) *downlink {
	d := &downlink{
		id:        id,
		onDead:    onDead,
		logCtx:    logCtx,
		bindBy:    bindTimeout,
		holdCap:   holdBytes,
		keepalive: time.Duration(cfg.GetStreamKeepaliveSecsOrDefault()) * time.Second,
		closedCh:  make(chan struct{}),
		now:       time.Now,
		after:     realAfterFunc,
	}
	go d.timers()
	return d
}

// Send is the conn's SendFunc. Before bind the frames are encoded and held
// in order; the hold overflowing its cap kills the downlink. After bind
// every frame is written to the stream and flushed under the mutex, and a
// write error kills the downlink and is returned. A frame that cannot be
// encoded fails the call without affecting the stream — the conn tears
// itself down over it. ctx is not consulted: a write in progress cannot be
// cut short, and the conn's teardown follows the stream's death anyway.
func (d *downlink) Send(ctx context.Context, frames []*Frame) error {
	msgs, err := encodeForStream(frames)
	if err != nil || len(msgs) == 0 {
		return err
	}
	d.mu.Lock()
	if d.dead {
		err := d.deadErr
		d.mu.Unlock()
		return err
	}
	if d.live.Load() {
		err = d.writeLocked(msgs)
	} else {
		err = d.holdLocked(msgs)
	}
	d.mu.Unlock()
	if err != nil {
		// The locked helpers die before they return an error, so this runs
		// once per death.
		d.onDead(err)
	}
	return err
}

// bind attaches the client's stream to the downlink, once: the held frames
// go out first, in order, then the downlink is live and writes through. A
// dead downlink returns its cause, a second bind ErrAlreadyBound. A write
// error while flushing kills the downlink and is returned.
func (d *downlink) bind(w streamWriter) error {
	d.mu.Lock()
	if d.dead {
		err := d.deadErr
		d.mu.Unlock()
		return err
	}
	if d.live.Load() {
		d.mu.Unlock()
		return ErrAlreadyBound
	}
	held := d.held
	d.held, d.heldLen, d.heldSince = nil, 0, time.Time{}
	d.writer = w
	d.live.Store(true)
	d.lastWrite = d.now()
	err := d.writeLocked(held)
	d.mu.Unlock()
	if err != nil {
		d.onDead(err)
	}
	return err
}

// close ends the downlink when the stream's handler returns: the held
// frames are dropped and later sends fail with ErrClosed. Idempotent; a
// dead downlink keeps its cause.
func (d *downlink) close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dead {
		return
	}
	d.dieLocked(ErrClosed)
}

// die ends the downlink with cause the way a write error does — dead, its
// held frames dropped, closedCh closed — and runs onDead, so the conn tears
// down at once. The stream's handler calls it when the client went away,
// for whom the conn can deliver nothing more: without it the conn would
// live on until its next failed send or its idle timeout. Idempotent; a
// dead downlink keeps its cause.
func (d *downlink) die(cause error) {
	d.mu.Lock()
	if d.dead {
		d.mu.Unlock()
		return
	}
	d.dieLocked(cause)
	d.mu.Unlock()
	d.onDead(cause)
}

// closed reports that the downlink is over — closed by its handler or dead
// — by closing; the handler returns on it.
func (d *downlink) closed() <-chan struct{} {
	return d.closedCh
}

// bound reports whether the stream is bound and alive. It takes no lock:
// Send holds the mutex across a network write, and the listener's unbound
// scan reads this from the SYN path, where one stalled client must not
// hold up every queue's admission.
func (d *downlink) bound() bool {
	return d.live.Load()
}

// timers runs the bind timeout, checked at half its interval, until the
// downlink is over. The keepalive is not ticked here: its timer is armed
// for lastWrite + keepalive by the writes themselves, so a PING lands one
// keepalive after the last frame whatever the phase.
func (d *downlink) timers() {
	holdTick := d.bindBy / 2
	if holdTick < minTimerTick {
		holdTick = minTimerTick
	}
	hold := time.NewTicker(holdTick)
	defer hold.Stop()
	for {
		select {
		case <-d.closedCh:
			return
		case <-hold.C:
			d.checkBindTimeout()
		}
	}
}

// checkBindTimeout kills the downlink when its first held frame has waited
// bindBy without a bind. Nothing is held, nothing times out. Tests call it
// directly after moving the fake clock.
func (d *downlink) checkBindTimeout() {
	d.mu.Lock()
	if d.dead || d.live.Load() || d.heldSince.IsZero() || d.now().Sub(d.heldSince) < d.bindBy {
		d.mu.Unlock()
		return
	}
	err := fmt.Errorf("%w: no bind within %v of the first held frame", ErrBindTimeout, d.bindBy)
	d.dieLocked(err)
	d.mu.Unlock()
	d.onDead(err)
}

// checkKeepalive is what the keepalive timer runs: a PING goes to the
// stream when it has been live and idle for keepalive — straight to the
// writer, never into the hold, so nothing is sent before bind. Every run
// ends with the timer re-armed for lastWrite + keepalive, after the PING's
// own write or as is when the stream was not idle for keepalive yet. Tests
// call it directly after moving the fake clock.
func (d *downlink) checkKeepalive() {
	d.mu.Lock()
	if !d.live.Load() {
		d.mu.Unlock()
		return
	}
	var err error
	if d.now().Sub(d.lastWrite) >= d.keepalive {
		ping, encErr := EncodeBinary(&Frame{PING: true, Dir: DirServerToClient, ConnID: d.id})
		if encErr != nil {
			// Unreachable for an empty control frame; try again after an interval.
			errors.LogDebug(d.logCtx, "ymq: failed to encode a keepalive PING: ", encErr)
			d.kaTimer.Reset(d.keepalive)
		} else {
			err = d.writeLocked([][]byte{ping})
		}
	} else {
		d.armKeepaliveLocked()
	}
	d.mu.Unlock()
	if err != nil {
		d.onDead(err)
	}
}

// armKeepaliveLocked arms the keepalive timer for lastWrite + keepalive:
// the PING is due exactly then, whatever wrote last. The first arm is
// bind's; every write and every PING re-arms it. Called with mu held, only
// while bound and alive.
func (d *downlink) armKeepaliveLocked() {
	delay := d.lastWrite.Add(d.keepalive).Sub(d.now())
	if d.kaTimer == nil {
		d.kaTimer = d.after(delay, d.checkKeepalive)
		return
	}
	d.kaTimer.Reset(delay)
}

// holdLocked keeps encoded frames in order before bind. Over the cap the
// downlink dies and the overflow error is returned; the frames are dropped
// with the hold. Called with mu held.
func (d *downlink) holdLocked(msgs [][]byte) error {
	size := 0
	for _, msg := range msgs {
		size += len(msg)
	}
	if d.heldLen+size > d.holdCap {
		err := fmt.Errorf("%w: %d bytes held, %d more, cap %d", ErrHoldOverflow, d.heldLen, size, d.holdCap)
		d.dieLocked(err)
		return err
	}
	if d.heldSince.IsZero() {
		d.heldSince = d.now()
	}
	d.held = append(d.held, msgs...)
	d.heldLen += size
	return nil
}

// writeLocked writes every encoded frame to the stream and flushes after
// each, so the client reads frames as soon as they are there. A write error
// kills the downlink and is returned. Called with mu held, only once bound.
func (d *downlink) writeLocked(msgs [][]byte) error {
	for _, msg := range msgs {
		if _, err := d.writer.Write(msg); err != nil {
			err = fmt.Errorf("ymq: download stream write: %w", err)
			d.dieLocked(err)
			return err
		}
		d.writer.Flush()
	}
	d.lastWrite = d.now()
	d.armKeepaliveLocked()
	return nil
}

// dieLocked marks the downlink dead with cause, drops the held frames and
// closes closedCh; the timers goroutine and the stream's handler end on it.
// Only called on a live or unbound downlink, so a downlink dies once and
// onDead runs once. Called with mu held.
func (d *downlink) dieLocked(cause error) {
	d.dead = true
	d.live.Store(false)
	d.deadErr = cause
	d.held, d.heldLen, d.heldSince = nil, 0, time.Time{}
	if d.kaTimer != nil {
		d.kaTimer.Stop()
	}
	errors.LogDebug(d.logCtx, "ymq: download stream of conn ", connIDTag(d.id), " died: ", cause)
	close(d.closedCh)
}

// encodeForStream encodes frames for the stream and returns them with nil
// when there is nothing to send.
func encodeForStream(frames []*Frame) ([][]byte, error) {
	if len(frames) == 0 {
		return nil, nil
	}
	msgs := make([][]byte, len(frames))
	for i, f := range frames {
		msg, err := EncodeBinary(f)
		if err != nil {
			return nil, err
		}
		msgs[i] = msg
	}
	return msgs, nil
}
