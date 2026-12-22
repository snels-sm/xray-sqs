// The poller side of the transport: one ReceiveMessage loop per inbound
// queue per process, shared by every conn of that queue through a registry
// with refcounting. The client polls its DOWN queue (server-to-client
// frames), the server polls its UP queue (client-to-server frames); the
// loop decodes every message, routes it to the sink registered for its
// conn id, and deletes the message only after the sink accepted it, so a
// crash between receive and handoff redelivers the frame instead of
// losing it.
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
		select {
		case p.resume <- struct{}{}:
		default:
		}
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
	// after a failed receive: 1s doubling to 60s.
	pollerBackoffBase = time.Second
	pollerBackoffMax  = 60 * time.Second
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

	// Test tunables: the long poll, the visibility, the empty-batch pace
	// and the backoff curve. Set right after getPoller returns.
	waitSeconds    int32
	visibilitySecs int32
	emptyWait      time.Duration
	backoffBase    time.Duration
	backoffMax     time.Duration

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
		resume:         make(chan struct{}, 1),
		refs:           1,
		waitSeconds:    pollerWaitSeconds,
		visibilitySecs: pollerVisibilitySecs,
		emptyWait:      pollerEmptyWait,
		backoffBase:    pollerBackoffBase,
		backoffMax:     pollerBackoffMax,
	}
	pollerRegistry.m[key] = p
	go p.loop()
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

// loop receives until the poller's context is cancelled: long poll, decode,
// route, delete after handoff, exponential backoff on errors, pause while
// any conn asks for it.
func (p *poller) loop() {
	defer close(p.done)
	backoff := p.backoffBase
	for {
		p.mu.Lock()
		paused := p.pauseRefs > 0
		p.mu.Unlock()
		if paused {
			select {
			case <-p.ctx.Done():
				return
			case <-p.resume:
			}
			continue
		}

		start := time.Now()
		msgs, err := p.client.ReceiveMessage(p.ctx, p.queueURL, pollerMaxMessages, p.waitSeconds, p.visibilitySecs)
		p.receiveCalls.Add(1)
		if err != nil {
			if p.ctx.Err() != nil {
				return
			}
			p.mu.Lock()
			p.backoffN++
			p.mu.Unlock()
			errors.LogWarningInner(p.logCtx, err, "ymq: poller of ", p.queueURL, ": receive failed, backing off")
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
