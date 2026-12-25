// The poller side of the transport: a config-specified number of
// concurrent ReceiveMessage loops per inbound queue per process, shared by
// every conn of that queue through a registry with refcounting. The
// client polls its DOWN queue (server-to-client frames), the server polls
// its UP queue (client-to-server frames); every loop decodes each message,
// routes it to the sink registered for its conn id, and deletes the
// message only after the sink accepted it, so a crash between receive and
// handoff redelivers the frame instead of losing it. The visibility
// timeout keeps two loops from ever seeing the same message, and a loop
// blocked in a long poll cannot blind the others. Each loop issues its
// next long poll before it handles the batch it just got, so a poll is in
// flight while frames are routed and deleted, and a frame that lands
// meanwhile is picked up at once instead of after the handling.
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
	s.conn.enqueueFrame(f)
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

// pollerRegistry holds the pollers of the process. One queue, one poller:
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
	// pollerEmptyWait paces a loop whose poll came back empty much sooner
	// than the requested long poll, while another loop's poll is in
	// flight; zero in tests, where the fake returns at once and the loop
	// may spin.
	pollerEmptyWait = 20 * time.Millisecond
	// pollerBackoffBase and pollerBackoffMax bound the exponential backoff
	// after a failed receive: 1s doubling to 10s while another loop's poll
	// keeps the queue watched; a loop failing alone retries at the base
	// pace only, since nothing else covers the queue. The cap stays low
	// because the queue is the transport link: a poller that backs off for
	// a minute is an outage of every conn behind it, not a courtesy to the
	// service.
	pollerBackoffBase = time.Second
	pollerBackoffMax  = 10 * time.Second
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
	// loops is the number of receive loops still to leave: start launches
	// that many (the config's poller count) and the last one to leave
	// closes done, so release waits for every loop. The per-loop slices
	// below are indexed by loop and sized to it.
	loops int
	// staggerStep is the phase shift between the loops' polls: the long
	// poll spread over the loops, pollerWaitSeconds/loops. A single long
	// poll can miss a frame that arrives right after the request was
	// issued: the service holds the request until the wait expires and the
	// frame sits unseen for up to the whole 20s wait. Loops kept a step
	// apart issue a fresh poll about every step, so a waiting frame is
	// picked up within a step in the worst case. This is still one poller
	// per queue per process: all loops route through the same sink
	// registry.
	staggerStep time.Duration
	// started records whether start launched the loops. release reads it
	// under mu: a poller released before start has no loops to wait for.
	started bool
	// doneClosed guards the single close of done: release closes it
	// directly for a poller never started, and the loops a later start
	// launched still arrive at loopDone.
	doneClosed bool

	// Test tunables: the long poll, the visibility, the empty-batch pace
	// and the backoff curve. Set right after the poller is built, before
	// its loops start.
	waitSeconds    int32
	visibilitySecs int32
	emptyWait      time.Duration
	backoffBase    time.Duration
	backoffMax     time.Duration

	// woke is signalled by every returning poll; a loop held in waitTurn
	// wakes on it and re-evaluates its hold. Capacity one: a held loop
	// needs to know that something changed, not how many times.
	woke chan struct{}

	mu    sync.Mutex
	refs  int
	sinks map[[16]byte]frameSink
	// inFlight is the number of polls issued and not yet returned across
	// the loops; lastIssue[i] is when loop i issued its last poll;
	// earlyEmpty[i] whether that poll came back empty much sooner than the
	// long poll asked for.
	inFlight   int
	lastIssue  []time.Time
	earlyEmpty []bool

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
// built listener. cfg is the transport config the caller came from and
// gives the loop count. Every caller must eventually release.
func getPoller(key pollerKey, client QueueClient, queueURL string, cfg *Config, inDir byte, unrouted func(f *Frame, body string) bool, logCtx context.Context) *poller {
	pollerRegistry.mu.Lock()
	defer pollerRegistry.mu.Unlock()
	if p, ok := pollerRegistry.m[key]; ok {
		p.mu.Lock()
		p.refs++
		p.mu.Unlock()
		return p
	}
	p := newPoller(key, client, queueURL, int(cfg.GetPollersOrDefault()), inDir, unrouted, logCtx)
	pollerRegistry.m[key] = p
	if testAfterLoopsStart != nil {
		testAfterLoopsStart(p)
	}
	return p
}

// newPoller builds a poller of loops receive loops with the production
// timings, outside the registry: getPoller registers what it builds here,
// the tests start the loops of theirs by hand. No loop runs yet.
func newPoller(key pollerKey, client QueueClient, queueURL string, loops int, inDir byte, unrouted func(f *Frame, body string) bool, logCtx context.Context) *poller {
	if logCtx == nil {
		logCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &poller{
		key:            key,
		client:         client,
		queueURL:       queueURL,
		inDir:          inDir,
		unrouted:       unrouted,
		logCtx:         logCtx,
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
		loops:          loops,
		staggerStep:    pollerWaitSeconds * time.Second / time.Duration(loops),
		waitSeconds:    pollerWaitSeconds,
		visibilitySecs: pollerVisibilitySecs,
		emptyWait:      pollerEmptyWait,
		backoffBase:    pollerBackoffBase,
		backoffMax:     pollerBackoffMax,
		woke:           make(chan struct{}, 1),
		sinks:          make(map[[16]byte]frameSink),
		lastIssue:      make([]time.Time, loops),
		earlyEmpty:     make([]bool, loops),
		refs:           1,
	}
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
	loops := p.loops
	p.mu.Unlock()
	for i := range loops {
		go p.loop(i)
	}
}

// release drops one reference. At zero the poller is removed from the
// registry, its context is cancelled and the loop goroutines are waited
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
	p.loops--
	last := p.loops <= 0 && !p.doneClosed
	if p.loops <= 0 {
		p.doneClosed = true
	}
	p.mu.Unlock()
	if last {
		close(p.done)
	}
}

// hold sleeps d or until the poller is cancelled; false on cancel.
func (p *poller) hold(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-p.ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// waitTurn holds loop i back until it may issue its long poll. The first
// poll of loop i comes i stagger steps after loop 0's, so the loops' long
// polls run out of phase: polls issued at the same moments would all miss
// a frame that arrives between two issues, and the frame would wait a
// full wait on every loop. Every later poll is held while another loop's
// poll is in flight, until a stagger step after the latest of their
// issues, so the phase holds for the poller's life and not only at its
// start; a loop whose last poll came back empty much too soon waits
// emptyWait instead, so a service that answers early is not spun on while
// the queue is covered. A held loop wakes when another poll returns and
// re-evaluates: an uncovered queue is issued at once. False when the
// poller was cancelled during the hold.
func (p *poller) waitTurn(i int, first bool) bool {
	if first && i > 0 {
		if d := time.Duration(i) * p.staggerStep; d > 0 {
			errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i,
				" starts ", d, " late to keep its long polls out of phase with loop 0")
			if !p.hold(d) {
				return false
			}
		}
	}
	for {
		p.mu.Lock()
		var d time.Duration
		switch {
		case p.earlyEmpty[i] && p.emptyWait > 0 && p.inFlight > 0:
			d = p.emptyWait
		case p.inFlight > 0:
			var latest time.Time
			for j, at := range p.lastIssue {
				if j != i && at.After(latest) {
					latest = at
				}
			}
			d = time.Until(latest.Add(p.staggerStep))
		}
		p.mu.Unlock()
		if d <= 0 {
			return true
		}
		t := time.NewTimer(d)
		select {
		case <-p.ctx.Done():
			t.Stop()
			return false
		case <-p.woke:
			t.Stop()
		case <-t.C:
			return true
		}
	}
}

// receiveResult is the outcome of one long poll.
type receiveResult struct {
	msgs []Message
	err  error
	// dur is how long the service held the poll.
	dur time.Duration
}

// receive runs one long poll for loop i and reports it on res. It waits
// for the loop's turn, then issues under mu so that the other loops see
// the poll in flight, and marks an empty answer that came much sooner
// than the long poll, so the loop's next issue is paced. Every returning
// poll wakes the loops held in waitTurn.
func (p *poller) receive(i int, first bool, res chan<- receiveResult) {
	if !p.waitTurn(i, first) {
		return
	}
	p.mu.Lock()
	now := time.Now()
	p.inFlight++
	p.lastIssue[i] = now
	p.mu.Unlock()
	msgs, err := p.client.ReceiveMessage(p.ctx, p.queueURL, pollerMaxMessages, p.waitSeconds, p.visibilitySecs)
	dur := time.Since(now)
	p.receiveCalls.Add(1)
	p.mu.Lock()
	p.inFlight--
	p.earlyEmpty[i] = err == nil && len(msgs) == 0 && dur < time.Duration(p.waitSeconds)*time.Second/4
	p.mu.Unlock()
	select {
	case p.woke <- struct{}{}:
	default:
	}
	res <- receiveResult{msgs: msgs, err: err, dur: dur}
}

// loop receives until the poller's context is cancelled. Each round reads
// the outcome of its poll, puts the next long poll in flight and only
// then handles the batch: decode, route, delete after handoff. Handling
// runs with a poll already out, so a frame that lands meanwhile is
// picked up at once instead of after the handling (I1), and the loop's
// polls are kept out of phase with the other loops' (I2). Receive errors
// back off: along the doubling curve while another loop's poll covers the
// queue, at the base pace when the loop is the queue's only watch. loops
// copies of it run per poller, each with its own backoff curve; they
// share the sinks.
func (p *poller) loop(i int) {
	defer p.loopDone()
	errors.LogInfo(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i, " started")
	defer errors.LogDebug(p.logCtx, "ymq: poller of ", p.queueURL, ": receive loop ", i, " stopped")

	res := make(chan receiveResult, 1)
	go p.receive(i, true, res)
	backoff := p.backoffBase
	for {
		var r receiveResult
		select {
		case r = <-res:
		case <-p.ctx.Done():
			return
		}
		if r.err != nil {
			if p.ctx.Err() != nil {
				return
			}
			p.mu.Lock()
			p.backoffN++
			streak := p.backoffN
			covered := p.inFlight > 0
			p.mu.Unlock()
			pause := p.backoffBase
			if covered {
				pause = backoff
				backoff = min(backoff*2, p.backoffMax)
			}
			errors.LogWarningInner(p.logCtx, r.err, "ymq: poller of ", p.queueURL, ": receive failed after ", r.dur,
				", backing off ", pause, " (error streak ", streak, ")")
			if !p.hold(pause) {
				return
			}
			go p.receive(i, false, res)
			continue
		}
		backoff = p.backoffBase
		p.mu.Lock()
		p.backoffN = 0
		p.mu.Unlock()

		// The receive cadence line at debug: with the duration it shows
		// when the request was issued and how long the service held it.
		errors.LogDebug(p.logCtx, "ymq: poller of ", p.queueURL, ": receive returned ", len(r.msgs),
			" message(s) in ", r.dur.Milliseconds(), " ms")

		// The next long poll goes out before the batch is handled; the
		// poll is in flight while the frames are routed and deleted.
		go p.receive(i, false, res)
		p.handle(r.msgs)
	}
}

// handle routes one received batch: every message is decoded, a frame of
// the queue's direction goes to the sink of its conn id or to the
// unrouted hook, and the consumed messages are deleted after the handoff,
// in one batch. Frames no sink wanted are dropped and deleted too.
func (p *poller) handle(msgs []Message) {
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
