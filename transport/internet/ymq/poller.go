// The poller side of the transport: pollerLoops concurrent ReceiveMessage
// loops per inbound queue per process, shared by every conn of that queue
// through a registry with refcounting. The client polls its DOWN queue
// (server-to-client frames), the server polls its UP queue
// (client-to-server frames); every loop decodes each message, routes it to
// the sink registered for its conn id, and deletes the message only after
// the sink accepted it, so a crash between receive and handoff redelivers
// the frame instead of losing it. The visibility timeout keeps two loops
// from ever seeing the same message, and a loop blocked in a long poll
// cannot blind the others.
package ymq

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

// frameSink consumes one queue message body on behalf of one conn. It
// reports whether the body was consumed; the poller deletes consumed
// bodies and drops unconsumed ones.
type frameSink interface {
	accept(body string) bool
}

// connSink is the frameSink of one Conn, shared by the dialer and the
// listener. It reports the arrival of a SYN (the SYN-ACK signal of the
// dialer) through syn, and turns the conn's reorder-cap pause and resume
// into the poller's pause refcount, so a stalled conn stops the loop from
// receiving while its peers keep going.
type connSink struct {
	p    *poller
	conn *Conn
	// syn carries one token per arrived SYN frame; nil on the server side,
	// where a SYN is ordinary conn input.
	syn chan struct{}

	// paused reports whether this sink currently holds one of the poller's
	// pause refs. Guarded by p.mu.
	paused bool
}

func (s *connSink) accept(body string) bool {
	f, err := Decode(body)
	if err != nil {
		return false
	}
	if f.ConnID != s.conn.id || f.Dir != s.conn.wantDir {
		return false
	}
	if f.SYN && s.syn != nil {
		select {
		case s.syn <- struct{}{}:
		default:
		}
	}
	s.conn.enqueue(f)
	return true
}

func (s *connSink) onPause() {
	s.p.mu.Lock()
	if !s.paused {
		s.paused = true
		s.p.pauseRefs++
	}
	s.p.mu.Unlock()
}

func (s *connSink) onResume() {
	s.p.releasePause(s)
}

// releasePause drops the sink's pause ref, if it holds one.
func (p *poller) releasePause(s *connSink) {
	p.mu.Lock()
	p.dropPauseLocked(s)
	p.mu.Unlock()
}

func (p *poller) dropPauseLocked(s *connSink) {
	if !s.paused {
		return
	}
	s.paused = false
	p.pauseRefs--
	if p.pauseRefs <= 0 {
		// Broadcast: close the current resume channel and replace it, so
		// every loop parked on the pause gate wakes and re-checks the
		// refcount. A single send would wake one loop and leave the others
		// parked forever with no pause left to wait for.
		close(p.resume)
		p.resume = make(chan struct{})
	}
}

// pollerKey identifies one inbound queue of one process: the same endpoint,
// region and access key with the same queue URL is one poller, whatever
// number of conns uses it.
type pollerKey struct {
	endpoint  string
	region    string
	accessKey string
	queueURL  string
}

// pollerRegistry holds the pollers of the process. One queue, one loop:
// two pollers on one queue would race for messages and double-delete.
var pollerRegistry struct {
	mu sync.Mutex
	m  map[pollerKey]*poller
}

func init() {
	pollerRegistry.m = make(map[pollerKey]*poller)
}

const (
	// pollerMaxMessages is the SQS batch size of one receive.
	pollerMaxMessages = 10
	// pollerWaitSeconds is the long poll; the queue is provisioned with the
	// same ReceiveMessageWaitTimeSeconds.
	pollerWaitSeconds = 20
	// pollerVisibilitySecs is how long a received message stays invisible;
	// the queue is provisioned with the same visibility.
	pollerVisibilitySecs = 30
	// pollerEmptyWait paces the loop when the service returned an empty
	// batch much sooner than the requested long poll; zero in tests, where
	// the fake returns at once and the loop may spin.
	pollerEmptyWait = 20 * time.Millisecond
	// pollerBackoffBase and pollerBackoffMax bound the exponential backoff
	// after a failed receive: 1s doubling to 10s. The cap stays low because
	// the queue is the transport link: a poller that backs off for a minute
	// is an outage of every conn behind it, not a courtesy to the service.
	pollerBackoffBase = time.Second
	pollerBackoffMax  = 10 * time.Second
	// pollerLoops is the number of concurrent long polls per poller and
	// pollerStagger the phase shift between their first polls. A single long
	// poll can miss a frame that arrives right after the request was issued:
	// the service holds the request until the wait expires and the frame
	// sits unseen for up to the whole 20s wait. Two loops, staggered by half
	// the wait, keep a fresh poll issuing about every 10s, so a waiting
	// frame is picked up within half the wait in the worst case. This is
	// still one poller per queue per process: both loops route through the
	// same sink registry and share the pause refcount.
	pollerLoops   = 2
	pollerStagger = pollerWaitSeconds * time.Second / 2
	// warnReceiveCount is the ApproximateReceiveCount at which a message is
	// reported as coming back too often.
	warnReceiveCount = 5
)

// poller is the receive loop of one inbound queue.
type poller struct {
	key      pollerKey
	client   QueueClient
	queueURL string
	// inDir is the only direction the queue carries: the poller deletes a
	// frame of the other direction without consulting a sink, so a frame
	// that landed in the wrong queue cannot reach a conn.
	inDir byte
	// unrouted claims frames no sink wanted: the listener's SYN handler.
	// A frame it does not claim is dropped and deleted.
	unrouted func(f *Frame, body string) bool
	logCtx   context.Context

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	// loopsAlive is the number of receive loops still running; the last one
	// to leave closes done, so release waits for every loop. It is set
	// before the loops start and never changes after.
	loopsAlive int

	// Test tunables: the long poll, the visibility, the empty-batch pace,
	// the backoff curve and the stagger between the loops. Set right after
	// getPoller returns.
	waitSeconds    int32
	visibilitySecs int32
	emptyWait      time.Duration
	backoffBase    time.Duration
	backoffMax     time.Duration
	staggerStep    time.Duration

	mu        sync.Mutex
	refs      int
	sinks     map[[16]byte]frameSink
	pauseRefs int
	resume    chan struct{}

	receiveCalls atomic.Int64
	deleteCalls  atomic.Int64
	backoffN     int
}

// getPoller returns the poller of the key, starting it on first use: the
// existing poller's refcount is incremented, a new one gets a context of
// its own derived from context.Background(), so it outlives any conn or
// dial context, and its loop goroutine starts before the call returns.
// cfg is the transport config the caller came from; the poller's own
// timings are fixed, it is carried for the seam's completeness.
// Every caller must eventually release.
func getPoller(key pollerKey, client QueueClient, queueURL string, cfg *Config, inDir byte, unrouted func(f *Frame, body string) bool, logCtx context.Context) *poller {
	pollerRegistry.mu.Lock()
	defer pollerRegistry.mu.Unlock()
	if p, ok := pollerRegistry.m[key]; ok {
		p.mu.Lock()
		p.refs++
		p.mu.Unlock()
		return p
	}
	if logCtx == nil {
		logCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &poller{
		key:            key,
		client:         client,
		queueURL:       queueURL,
		inDir:          inDir,
		unrouted:       unrouted,
		logCtx:         logCtx,
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
		sinks:          make(map[[16]byte]frameSink),
		resume:         make(chan struct{}),
		refs:           1,
		waitSeconds:    pollerWaitSeconds,
		visibilitySecs: pollerVisibilitySecs,
		emptyWait:      pollerEmptyWait,
		backoffBase:    pollerBackoffBase,
		backoffMax:     pollerBackoffMax,
		staggerStep:    pollerStagger,
		loopsAlive:     pollerLoops,
	}
	pollerRegistry.m[key] = p
	for i := range pollerLoops {
		go p.loop(i)
	}
	return p
}

// release drops one reference. At zero the poller is removed from the
// registry, its context is cancelled and the loop goroutine is waited for,
// so after release returns the queue receives no more.
func (p *poller) release() {
	pollerRegistry.mu.Lock()
	p.mu.Lock()
	p.refs--
	last := p.refs <= 0
	if last {
		delete(pollerRegistry.m, p.key)
	}
	p.mu.Unlock()
	pollerRegistry.mu.Unlock()
	if !last {
		return
	}
	p.cancel()
	<-p.done
}

// register installs the sink of a conn id. It fails when the id is live
// already, so a duplicated SYN cannot steal an open conn.
func (p *poller) register(id [16]byte, sink frameSink) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.sinks[id]; ok {
		return false
	}
	p.sinks[id] = sink
	return true
}

// unregister removes a conn's sink and any pause ref it holds, so a conn
// that died paused cannot leave the poller parked forever.
func (p *poller) unregister(id [16]byte) {
	p.mu.Lock()
	sink, ok := p.sinks[id]
	if ok {
		delete(p.sinks, id)
		if cs, isConn := sink.(*connSink); isConn {
			p.dropPauseLocked(cs)
		}
	}
	p.mu.Unlock()
}

func (p *poller) lookup(id [16]byte) frameSink {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sinks[id]
}

// backoffCount is the number of receive errors since the last success, for
// tests.
func (p *poller) backoffCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.backoffN
}

func connIDTag(id [16]byte) string {
	return fmt.Sprintf("%x", id[:])
}

// loopDone is the last act of one receive loop: the last loop to leave
// closes done, so release waits for every loop.
func (p *poller) loopDone() {
	p.mu.Lock()
	p.loopsAlive--
	last := p.loopsAlive <= 0
	p.mu.Unlock()
	if last {
		close(p.done)
	}
}

// deferredStart holds loop i back by i stagger steps, so the loops' long
// polls run out of phase: loops that issue at the same moments would all
// miss a frame that arrives between two issues, and the frame would wait a
// full wait on every loop. A true return means the poller was cancelled
// during the hold.
func (p *poller) deferredStart(i int) bool {
	if i <= 0 {
		return false
	}
	d := time.Duration(i) * p.staggerStep
	if d <= 0 {
		return false
	}
	errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i,
		" starts ", d, " late to keep its long polls out of phase with loop 0")
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-p.ctx.Done():
		return true
	case <-t.C:
		return false
	}
}

// loop receives until the poller's context is cancelled: long poll, decode,
// route, delete after handoff, exponential backoff on errors, pause while
// any conn asks for it. pollerLoops copies of it run per poller, each with
// its own backoff curve; they share the sinks, the pause refcount and the
// resume broadcast.
func (p *poller) loop(i int) {
	defer p.loopDone()
	if p.deferredStart(i) {
		return
	}
	errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i, " started")
	defer errors.LogDebug(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i, " stopped")

	backoff := p.backoffBase
	pauseLogged := false
	for {
		p.mu.Lock()
		paused := p.pauseRefs > 0
		ch := p.resume
		p.mu.Unlock()
		if paused {
			if !pauseLogged {
				pauseLogged = true
				errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": paused, a conn is over its reorder cap")
			}
			select {
			case <-p.ctx.Done():
				return
			case <-ch:
			}
			continue
		}
		pauseLogged = false

		start := time.Now()
		msgs, err := p.client.ReceiveMessage(p.ctx, p.queueURL, pollerMaxMessages, p.waitSeconds, p.visibilitySecs)
		dur := time.Since(start)
		p.receiveCalls.Add(1)
		if err != nil {
			if p.ctx.Err() != nil {
				return
			}
			p.mu.Lock()
			p.backoffN++
			streak := p.backoffN
			p.mu.Unlock()
			errors.LogWarningInner(p.logCtx, err, "ymq: poller of ", p.queueURL, ": receive failed after ", dur,
				", backing off ", backoff, " (error streak ", streak, ")")
			t := time.NewTimer(backoff)
			select {
			case <-p.ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			backoff = min(backoff*2, p.backoffMax)
			continue
		}
		backoff = p.backoffBase
		p.mu.Lock()
		p.backoffN = 0
		p.mu.Unlock()

		// The receive cadence line at info: with the duration it shows when
		// the request was issued and how long the service held it, which is
		// exactly the window a frame can sit unseen in.
		errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": receive returned ", len(msgs),
			" message(s) in ", dur.Milliseconds(), " ms")

		if len(msgs) == 0 {
			// The service answered much sooner than the long poll it was
			// asked for: pace the loop instead of spinning.
			if p.emptyWait > 0 && time.Since(start) < time.Duration(p.waitSeconds)*time.Second/4 {
				t := time.NewTimer(p.emptyWait)
				select {
				case <-p.ctx.Done():
					t.Stop()
					return
				case <-t.C:
				}
			}
			continue
		}

		var handles []string
		for i := range msgs {
			m := msgs[i]
			f, derr := Decode(m.Body)
			if derr != nil {
				errors.LogWarningInner(p.logCtx, derr, "ymq: poller of ", p.queueURL, ": dropped an undecodable message")
				handles = append(handles, m.ReceiptHandle)
				continue
			}
			if f.Dir != p.inDir {
				errors.LogDebug(p.logCtx, "ymq: poller of ", p.queueURL, ": dropped a frame of the wrong direction for conn ", connIDTag(f.ConnID))
				handles = append(handles, m.ReceiptHandle)
				continue
			}
			if m.ReceiveCount > warnReceiveCount {
				errors.LogWarning(p.logCtx, "ymq: poller of ", p.queueURL, ": a message for conn ", connIDTag(f.ConnID),
					" has been received ", m.ReceiveCount, " times without being deleted")
			}
			if sink := p.lookup(f.ConnID); sink != nil && sink.accept(m.Body) {
				handles = append(handles, m.ReceiptHandle)
				continue
			}
			if p.unrouted != nil && p.unrouted(f, m.Body) {
				handles = append(handles, m.ReceiptHandle)
				continue
			}
			errors.LogDebug(p.logCtx, "ymq: poller of ", p.queueURL, ": dropped a frame for unknown conn ", connIDTag(f.ConnID))
			handles = append(handles, m.ReceiptHandle)
		}
		if len(handles) > 0 {
			p.deleteCalls.Add(1)
			if err := p.client.DeleteMessageBatch(p.ctx, p.queueURL, handles); err != nil {
				// The messages stay in the queue and come back after the
				// visibility timeout; the stale handles are dropped, the
				// fresh ones of the redelivery will be used then.
				errors.LogWarningInner(p.logCtx, err, "ymq: poller of ", p.queueURL, ": failed to delete consumed messages")
			}
		}
	}
}
