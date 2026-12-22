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
// listener. It reports the arrival of a SYN through syn: on the client side
// a SYN is the SYN-ACK of the dialer, on the server side it is ordinary
// conn input.
type connSink struct {
	conn *Conn
	// syn carries one token per arrived SYN frame; nil on the server side,
	// where a SYN is ordinary conn input.
	syn chan struct{}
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
	// same sink registry.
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
	// started records whether start launched the loops. release reads it
	// under mu: a poller released before start has no loops to wait for.
	started bool
	// doneClosed guards the single close of done: release closes it
	// directly for a poller never started, and the loops a later start
	// launched still arrive at loopDone.
	doneClosed bool

	// Test tunables: the long poll, the visibility, the empty-batch pace,
	// the backoff curve and the stagger between the loops. Set right after
	// getPoller returns.
	waitSeconds    int32
	visibilitySecs int32
	emptyWait      time.Duration
	backoffBase    time.Duration
	backoffMax     time.Duration
	staggerStep    time.Duration

	mu    sync.Mutex
	refs  int
	sinks map[[16]byte]frameSink

	receiveCalls atomic.Int64
	deleteCalls  atomic.Int64
	backoffN     int
}

// testAfterLoopsStart, set by tests only, runs synchronously inside
// getPoller's new-poller path right before the poller is returned: a test
// parks the caller there to hold the poller back from its start, which is
// where the receive loops are launched. Nil in production.
var testAfterLoopsStart func(*poller)

// getPoller returns the poller of the key, creating it on first use: the
// existing poller's refcount is incremented, a new one gets a context of
// its own derived from context.Background(), so it outlives any conn or
// dial context. No receive loop runs yet: the caller wires itself first
// (the listener's unrouted hook and poller field, the dialer's sinks) and
// then calls start; starting earlier let a loop route a SYN into a half
// built listener. cfg is the transport config the caller came from; the
// poller's own timings are fixed, it is carried for the seam's
// completeness. Every caller must eventually release.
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
	if testAfterLoopsStart != nil {
		testAfterLoopsStart(p)
	}
	return p
}

// start launches the receive loops. It is idempotent: only the first
// call launches, so two callers that shared the fresh poller through the
// registry (two dials whose getPoller calls straddled the insert) do not
// double the long polls. The caller calls it after it has wired itself to
// the poller: a loop must never route a frame through a hook or sink that
// is not installed yet. A poller released before start is closed down by
// release, and loops started after such a release still leave through
// loopDone without touching the closed done again.
func (p *poller) start() {
	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return
	}
	p.started = true
	p.mu.Unlock()
	for i := range pollerLoops {
		go p.loop(i)
	}
}

// release drops one reference. At zero the poller is removed from the
// registry, its context is cancelled and the loop goroutine is waited
// for, so after release returns the queue receives no more. A poller
// never started has no loops to wait for; release closes done itself,
// and a start racing in afterwards still leaves through loopDone, which
// sees doneClosed and does not close it a second time.
func (p *poller) release() {
	pollerRegistry.mu.Lock()
	p.mu.Lock()
	p.refs--
	last := p.refs <= 0
	started := p.started
	if last {
		delete(pollerRegistry.m, p.key)
		if !started {
			p.doneClosed = true
		}
	}
	p.mu.Unlock()
	pollerRegistry.mu.Unlock()
	if !last {
		return
	}
	p.cancel()
	if !started {
		close(p.done)
		return
	}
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

// unregister removes a conn's sink, so frames for a dead conn are dropped
// as unrouted instead of reaching it.
func (p *poller) unregister(id [16]byte) {
	p.mu.Lock()
	delete(p.sinks, id)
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
	last := p.loopsAlive <= 0 && !p.doneClosed
	if p.loopsAlive <= 0 {
		p.doneClosed = true
	}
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
// route, delete after handoff, exponential backoff on errors. pollerLoops
// copies of it run per poller, each with its own backoff curve; they share
// the sinks.
func (p *poller) loop(i int) {
	defer p.loopDone()
	if p.deferredStart(i) {
		return
	}
	errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i, " started")
	defer errors.LogDebug(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i, " stopped")

	backoff := p.backoffBase
	for {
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
