package ymq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
)

// testLogHandler keeps warnings and errors visible and drops the receive
// cadence lines: the poller tests drive the loop through thousands of
// instant fake receives, and each one logs at info.
type testLogHandler struct{}

func (testLogHandler) Severity() log.Severity { return log.Severity_Warning }

func (testLogHandler) Handle(msg log.Message) {
	if gm, ok := msg.(*log.GeneralMessage); ok && gm.Severity > log.Severity_Warning {
		return
	}
	fmt.Println(time.Now().Format("2006/01/02 15:04:05.000000"), msg.String())
}

func TestMain(m *testing.M) {
	log.RegisterHandler(testLogHandler{})
	os.Exit(m.Run())
}

// failStampClient fails the first failN receives and stamps the time of
// every ReceiveMessage call, so a test can measure the backoff sleeps as
// the intervals between consecutive calls.
type failStampClient struct {
	QueueClient
	mu     sync.Mutex
	stamps []time.Time
	failN  int
}

func (c *failStampClient) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	c.mu.Lock()
	i := len(c.stamps)
	c.stamps = append(c.stamps, time.Now())
	fail := i < c.failN
	c.mu.Unlock()
	if fail {
		return nil, xerrors.New("receive broken on purpose")
	}
	return c.QueueClient.ReceiveMessage(ctx, queueURL, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout)
}

func (c *failStampClient) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.stamps)
}

// gap returns the interval between receive calls at and at+1.
func (c *failStampClient) gap(at int) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stamps[at+1].Sub(c.stamps[at])
}

// restingClient lets the first rest receives through and parks every later
// one on the poller's context, like a service holding its long poll, so the
// loop under test comes to rest after its curve instead of spinning on the
// instant fake — a spin never lets a synctest bubble's clock run.
type restingClient struct {
	QueueClient
	seen atomic.Int64
	rest int64
}

func (c *restingClient) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	if c.seen.Add(1) > c.rest {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.QueueClient.ReceiveMessage(ctx, queueURL, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout)
}

// TestPollerBackoffCap drives a loop through consecutive receive errors
// while another loop's poll is in flight — the regime of the full curve —
// and asserts the backoff sleeps double into the configured cap and never
// exceed it: the queue is the transport link, so the shipped backoff
// ceiling must stay low and must really be the ceiling. The loops run on
// the synctest clock, so every sleep is exact and the gaps are the curve
// itself — not a real-time measurement a loaded runner could stretch.
func TestPollerBackoffCap(t *testing.T) {
	if pollerBackoffMax > 10*time.Second {
		t.Fatalf("pollerBackoffMax is %v, the shipped cap must stay <= 10s", pollerBackoffMax)
	}
	synctest.Test(t, func(t *testing.T) {
		fake := NewFakeQueue()
		// Loop 0 parks in its first long poll for the whole test; loop 1 is
		// the loop under test, so every stamp is one of its calls. Its
		// receives past the curve — six failures and a success — park like
		// a held long poll, and the loop rests there.
		cc := &failStampClient{QueueClient: fake, failN: 6}
		rest := &restingClient{QueueClient: cc, rest: 7}
		gate := newGatedClient(rest)
		p := newTestPollerLoops(gate, "fake://cap", DirServerToClient, 2)
		p.backoffBase = 20 * time.Millisecond
		p.backoffMax = 60 * time.Millisecond
		t.Cleanup(p.release)
		go p.loop(0)
		synctest.Wait()
		if !gate.entered.Load() {
			t.Fatal("loop 0 did not park in its long poll")
		}
		go p.loop(1)
		// The curve takes 20+40+60+60+60 ms of the clock; well past it the
		// loop rests on the parked receive.
		time.Sleep(p.backoffMax * 10)
		synctest.Wait()

		if got := cc.count(); got != 7 {
			t.Fatalf("%d receive attempts before the loop rested, want the 6 failures and 1 success", got)
		}
		// Attempts 0..5 fail; the interval to the next call is the backoff
		// sleep: 20ms doubling into the 60ms cap, never past it.
		for i, want := range []time.Duration{20, 40, 60, 60, 60, 60} {
			want *= time.Millisecond
			if g := cc.gap(i); g != want {
				t.Errorf("backoff sleep %d lasted %v, want %v: the doubling curve into the cap of %v", i, g, want, p.backoffMax)
			}
		}
		if got := p.backoffCount(); got != 0 {
			t.Fatalf("the error streak is %d after successes, want 0", got)
		}
	})
}

// gatedClient holds its first receive on a gate, standing in for the service
// holding a 20s long poll, and tracks the polls: when each was issued and
// how many were in flight.
type gatedClient struct {
	QueueClient
	gate        chan struct{}
	entered     atomic.Bool
	exited      atomic.Bool
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	// minInFlight is the lowest in-flight count seen since the gate was
	// entered; the queue loses its cover when it drops to zero.
	minInFlight atomic.Int64

	mu     sync.Mutex
	stamps []time.Time
}

func newGatedClient(client QueueClient) *gatedClient {
	c := &gatedClient{QueueClient: client, gate: make(chan struct{})}
	c.minInFlight.Store(math.MaxInt64)
	return c
}

func (c *gatedClient) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	c.mu.Lock()
	c.stamps = append(c.stamps, time.Now())
	c.mu.Unlock()
	n := c.inFlight.Add(1)
	for {
		m := c.maxInFlight.Load()
		if n <= m || c.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	defer func() {
		if c.entered.Load() {
			c.trackMin(c.inFlight.Add(-1))
		} else {
			c.inFlight.Add(-1)
		}
	}()
	if c.entered.CompareAndSwap(false, true) {
		c.trackMin(n)
		select {
		case <-c.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		c.exited.Store(true)
	}
	return c.QueueClient.ReceiveMessage(ctx, queueURL, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout)
}

func (c *gatedClient) trackMin(n int64) {
	for {
		m := c.minInFlight.Load()
		if n >= m || c.minInFlight.CompareAndSwap(m, n) {
			return
		}
	}
}

// issues returns the issue times of every poll so far, in order.
func (c *gatedClient) issues() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.stamps...)
}

// collectingSink remembers every body it accepted.
type collectingSink struct {
	mu     sync.Mutex
	bodies []string
}

func (s *collectingSink) accept(body string) bool {
	s.mu.Lock()
	s.bodies = append(s.bodies, body)
	s.mu.Unlock()
	return true
}

func (s *collectingSink) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.bodies...)
}

// TestPollerParallelReceive holds the first loop inside its long poll and
// expects the second loop to keep receiving and routing meanwhile: the
// frames reach the sink registered for their conn id, each exactly once,
// and release returns only after both loops have left.
func TestPollerParallelReceive(t *testing.T) {
	fake := NewFakeQueue()
	gate := newGatedClient(fake)
	p := newTestPollerLoops(gate, "fake://par", DirServerToClient, 2)
	t.Cleanup(p.release)

	idA, idB := testID(0xA), testID(0xB)
	sinkA, sinkB := &collectingSink{}, &collectingSink{}
	if !p.register(idA, sinkA) || !p.register(idB, sinkB) {
		t.Fatal("register failed")
	}
	bodyA, err := Encode(dataFrame(idA, DirServerToClient, 0, payloadOf(t, 32, 1)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	bodyB, err := Encode(dataFrame(idB, DirServerToClient, 0, payloadOf(t, 32, 2)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	go p.loop(0)
	go p.loop(1)

	// Loop 0 parks inside its first long poll; loop 1 must be receiving
	// next to it.
	waitUntil(t, "the gated receive to be entered", func() bool { return gate.entered.Load() })
	waitUntil(t, "two receives in flight", func() bool { return gate.maxInFlight.Load() >= 2 })

	// A frame lands while loop 0 is still held: loop 1 delivers it.
	if err := fake.SendMessage(context.Background(), "fake://par", bodyA); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	waitUntil(t, "A's frame to be delivered", func() bool { return len(sinkA.got()) == 1 })
	if got := sinkA.got(); got[0] != bodyA {
		t.Fatalf("A's sink got %q, want %q", got[0], bodyA)
	}
	if n := len(sinkB.got()); n != 0 {
		t.Fatalf("B's sink got %d frames before any B frame was sent", n)
	}

	// A second frame for the other conn id: routed by id, delivered once,
	// and the queue drains behind it.
	if err := fake.SendMessage(context.Background(), "fake://par", bodyB); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	waitUntil(t, "B's frame to be delivered", func() bool { return len(sinkB.got()) == 1 })
	waitUntil(t, "the queue to drain", func() bool { return len(fake.Bodies("fake://par")) == 0 })

	// Loop 0 finally returns from its long poll into a drained queue; it
	// must not deliver anything again.
	close(gate.gate)
	waitUntil(t, "loop 0 to leave the gate", func() bool { return gate.exited.Load() })
	if n := len(sinkA.got()); n != 1 {
		t.Fatalf("A's sink got %d frames after the gate opened, want exactly 1", n)
	}

	// release cancels the context and waits on done, which only the last
	// loop to leave can close: when it returns, both loops have unwound,
	// including one parked inside a long poll.
	p.release()
	p.mu.Lock()
	alive := p.loops
	p.mu.Unlock()
	if alive != 0 {
		t.Fatalf("release returned with %d loops alive", alive)
	}
}

// holdingSink accepts every body but returns from each accept only once
// released, so a test can look at the poller while a batch is being
// handled.
type holdingSink struct {
	entered     chan struct{}
	proceed     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
	mu          sync.Mutex
	bodies      int
}

func newHoldingSink() *holdingSink {
	return &holdingSink{entered: make(chan struct{}), proceed: make(chan struct{})}
}

func (s *holdingSink) accept(body string) bool {
	s.mu.Lock()
	s.bodies++
	s.mu.Unlock()
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.proceed
	return true
}

// release lets the held accepts return; safe to call more than once.
func (s *holdingSink) release() {
	s.releaseOnce.Do(func() { close(s.proceed) })
}

func (s *holdingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bodies
}

// TestPollerStaysInFlightAfterBatch pins the pre-issue: loop 0 is parked
// inside its long poll (the gate), loop 1 receives a batch and its sink
// holds the accept — the handling — and meanwhile loop 1's next long poll
// is already in flight, so the queue keeps its cover throughout the
// handling (I1). Loop 1's polls come a stagger step after loop 0's issue,
// the first one and the pre-issued one alike (I2).
func TestPollerStaysInFlightAfterBatch(t *testing.T) {
	fake := NewFakeQueue()
	gate := newGatedClient(fake)
	const stagger = 20 * time.Millisecond
	p := newTestPollerLoops(gate, "fake://pre", DirServerToClient, 2)
	p.staggerStep = stagger
	t.Cleanup(p.release)

	id := testID(0x31)
	sink := newHoldingSink()
	t.Cleanup(sink.release)
	if !p.register(id, sink) {
		t.Fatal("register failed")
	}
	body, err := Encode(dataFrame(id, DirServerToClient, 0, payloadOf(t, 32, 7)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	go p.loop(0)
	waitUntil(t, "loop 0 to park in its long poll", func() bool { return gate.entered.Load() })
	go p.loop(1)
	waitUntil(t, "loop 1's first poll", func() bool { return len(gate.issues()) >= 2 })

	// Loop 0 issued at issues[0]; loop 1 waited its stagger step behind it.
	issues := gate.issues()
	if d := issues[1].Sub(issues[0]); d < stagger {
		t.Fatalf("loop 1 issued its first poll %v after loop 0, want >= stagger step %v", d, stagger)
	}

	// The frame lands and loop 1 hands it to the sink, which holds the
	// accept: the handling is in progress from here on.
	if err := fake.SendMessage(context.Background(), "fake://pre", body); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	select {
	case <-sink.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the frame never reached the sink")
	}

	// The accept has not returned, and loop 1's next poll is already out
	// next to loop 0's: the cover never dropped below one while the batch
	// was handled, and the frame is still in the queue until the handoff.
	waitUntil(t, "loop 1's next poll to be issued during the handling", func() bool {
		return len(gate.issues()) >= 3
	})
	if got := gate.minInFlight.Load(); got < 1 {
		t.Fatalf("the queue lost its cover during the handling: in flight dropped to %d", got)
	}
	if n := len(fake.Bodies("fake://pre")); n != 1 {
		t.Fatalf("%d frame(s) in the queue while the accept is held, want the 1 undeleted", n)
	}
	// The pre-issued poll, too, came a stagger step after loop 0's issue.
	issues = gate.issues()
	if d := issues[2].Sub(issues[0]); d < stagger {
		t.Fatalf("loop 1 issued its next poll %v after loop 0's issue, want >= stagger step %v", d, stagger)
	}

	// The accept returns; the frame is deleted after the handoff and the
	// queue drains.
	sink.release()
	waitUntil(t, "the handed-off frame to be deleted", func() bool { return len(fake.Bodies("fake://pre")) == 0 })
	if got := sink.count(); got != 1 {
		t.Fatalf("the sink accepted %d frames, want exactly 1", got)
	}

	close(gate.gate)
	p.release()
	p.mu.Lock()
	alive := p.loops
	p.mu.Unlock()
	if alive != 0 {
		t.Fatalf("release returned with %d loops alive", alive)
	}
}

// TestPollerKeepsReceivingOverCap drives 1 MiB through the real poller to
// a conn whose head segment is withheld until last. Under the hard cap the
// reorder buffer holds the whole burst and the poller must keep receiving
// anyway — pausing at the cap deadlocks the conn, because only a fresh
// receive can deliver the missing head — and the head completes the
// stream. Over the cap the conn resets, RST on the wire and errReset on the
// reader, and the poller keeps receiving through that too: the queue
// drains instead of stranding frames nobody will read.
func TestPollerKeepsReceivingOverCap(t *testing.T) {
	const (
		frameLen = 64 * 1024
		frames   = 16 // 16 x 64 KiB = 1 MiB
	)
	id := testID(0x20)
	payloads := make([][]byte, frames)
	bodies := make([]string, frames)
	for i := range payloads {
		payloads[i] = payloadOf(t, frameLen, byte(i))
		b, err := Encode(dataFrame(id, DirServerToClient, uint64(i)*frameLen, payloads[i]))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		bodies[i] = b
	}
	want := make([]byte, 0, frames*frameLen)
	for _, payload := range payloads {
		want = append(want, payload...)
	}

	// start drives the stream minus its head through one poller loop into
	// a conn of the given config, with the reader already parked on the
	// conn: the head's cascade fills the bounded read pipe and blocks until
	// it drains, so the reads must run when the head lands. It returns the
	// queue, the conn, the conn's send log, the reader's buffer and the
	// reader's result channel.
	start := func(t *testing.T, cfg *Config) (*FakeQueue, *Conn, *sentLog, []byte, chan error) {
		t.Helper()
		fake := NewFakeQueue()
		p := newTestPoller(fake, "fake://cap", DirServerToClient)
		t.Cleanup(p.release)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		sent := newSentLog()
		conn := NewConn(ctx, id, DirClientToServer, cfg, sent.send, false, false, context.Background())
		t.Cleanup(func() { conn.Close() })
		sink := &connSink{conn: conn}
		if !p.register(id, sink) {
			t.Fatal("register failed")
		}
		go p.loop(0)

		got := make([]byte, frames*frameLen)
		readDone := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(conn, got)
			readDone <- err
		}()

		// The stream minus its head segment, delivered in order.
		for i := 1; i < frames; i++ {
			if err := fake.SendMessage(context.Background(), "fake://cap", bodies[i]); err != nil {
				t.Fatalf("SendMessage %d: %v", i, err)
			}
		}
		return fake, conn, sent, got, readDone
	}

	t.Run("under the cap the head completes the stream", func(t *testing.T) {
		fake, conn, _, got, readDone := start(t, &Config{
			SegmentBytes:    frameLen,
			ReorderCapBytes: 2 * frames * frameLen, // 2 MiB holds the whole burst
			SendConcurrency: 2,
			GapTimeoutMs:    30000,
			IdleTimeoutSecs: 300,
		})

		// The buffer holds the whole tail behind the hole; the poller must
		// still drain the queue. Code that pauses the poller at the cap parks
		// the loop here: the tail frames stay unreceived and the wait times
		// out.
		waitUntil(t, "the tail to be received and deleted", func() bool {
			return len(fake.Bodies("fake://cap")) == 0 && conn.Stats().Pending == frames-1
		})

		// Receiving continues: the receive counter grows after the whole
		// tail has been consumed.
		at := fake.ReceiveCalls()
		waitUntil(t, "the poller to keep receiving", func() bool {
			return fake.ReceiveCalls() > at
		})

		// The withheld head arrives last: it fills the hole and the whole
		// 1 MiB cascades out byte-identical.
		if err := fake.SendMessage(context.Background(), "fake://cap", bodies[0]); err != nil {
			t.Fatalf("SendMessage head: %v", err)
		}
		select {
		case err := <-readDone:
			if err != nil {
				t.Fatalf("ReadFull of %d bytes: %v", len(want), err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out reading %d bytes: the poller stopped receiving at the cap", len(want))
		}
		if !bytes.Equal(got, want) {
			t.Fatal("delivered bytes differ from the 1 MiB stream")
		}
		if st := conn.Stats(); st.Dups != 0 || st.Pending != 0 || st.FramesIn != frames || st.BytesIn != frames*frameLen {
			t.Fatalf("stats after the head: %+v, want Dups=0 Pending=0 FramesIn=%d BytesIn=%d", st, frames, frames*frameLen)
		}
		if left := len(fake.Bodies("fake://cap")); left != 0 {
			t.Fatalf("%d frame(s) left in the queue", left)
		}
	})

	t.Run("over the cap the conn resets and the poller keeps receiving", func(t *testing.T) {
		// A 64 KiB cap over a small segment: ReorderCapFor stays below the
		// explicit cap, and the second pending frame crosses it.
		fake, conn, sent, _, readDone := start(t, &Config{
			SegmentBytes:    1024,
			ReorderCapBytes: frameLen,
			SendConcurrency: 1,
			AckTimeoutMs:    500,
			GapTimeoutMs:    30000,
			IdleTimeoutSecs: 300,
		})

		// The reset: errReset on the reader, one RST on the wire, nothing
		// left in the buffer.
		select {
		case err := <-readDone:
			if !errors.Is(err, errReset) {
				t.Fatalf("ReadFull after the over-cap reset: got %v, want errReset", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the over-cap reset")
		}
		rsts := sent.filter(func(f *Frame) bool { return f.RST })
		if len(rsts) != 1 {
			t.Fatalf("%d RST frame(s) on the wire, want exactly 1", len(rsts))
		}
		// teardown releases the reader (errReset) before it clears the
		// reorder buffer under recvMu; Pending hits 0 strictly after.
		waitUntil(t, "the reorder buffer cleared by the reset", func() bool { return conn.Stats().Pending == 0 })
		if st := conn.Stats(); st.Pending != 0 {
			t.Fatalf("pending after the reset: %d, want 0", st.Pending)
		}

		// The poller keeps receiving through the reset: the frames nobody
		// reads are consumed and deleted, and the loop keeps polling.
		waitUntil(t, "the queue to drain through the reset", func() bool {
			return len(fake.Bodies("fake://cap")) == 0
		})
		at := fake.ReceiveCalls()
		waitUntil(t, "the poller to keep receiving after the reset", func() bool {
			return fake.ReceiveCalls() > at
		})
		if err := fake.SendMessage(context.Background(), "fake://cap", bodies[0]); err != nil {
			t.Fatalf("SendMessage head: %v", err)
		}
		waitUntil(t, "the head to be consumed and deleted too", func() bool {
			return len(fake.Bodies("fake://cap")) == 0 && conn.Stats().FramesIn == frames
		})
		if n := len(sent.filter(func(f *Frame) bool { return f.RST })); n != 1 {
			t.Fatalf("%d RST frames after the head, want still 1", n)
		}
		if st := conn.Stats(); st.Pending != 0 {
			t.Fatalf("frames after the reset were buffered: Pending=%d", st.Pending)
		}
	})
}
