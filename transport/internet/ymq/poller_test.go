package ymq

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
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

// TestPollerBackoffCap drives the loop through consecutive receive errors
// and asserts the backoff sleeps never exceed the configured cap while the
// curve still engages: the queue is the transport link, so the shipped
// backoff ceiling must stay low and must really be the ceiling.
func TestPollerBackoffCap(t *testing.T) {
	if pollerBackoffMax > 10*time.Second {
		t.Fatalf("pollerBackoffMax is %v, the shipped cap must stay <= 10s", pollerBackoffMax)
	}
	fake := NewFakeQueue()
	cc := &failStampClient{QueueClient: fake, failN: 6}
	p := newTestPoller(cc, "fake://cap", DirServerToClient)
	p.backoffBase = 20 * time.Millisecond
	p.backoffMax = 60 * time.Millisecond
	t.Cleanup(p.release)
	go p.loop(0)

	waitUntil(t, "12 receive attempts", func() bool { return cc.count() >= 12 })

	// Attempts 0..5 fail; the interval to the next call is the backoff
	// sleep: 20ms doubling into the 60ms cap, never past it.
	for i, want := range []time.Duration{20, 40, 60, 60, 60, 60} {
		g := cc.gap(i)
		if g > p.backoffMax+50*time.Millisecond {
			t.Fatalf("backoff sleep %d lasted %v, cap is %v", i, g, p.backoffMax)
		}
		if g < want/2 {
			t.Fatalf("backoff sleep %d lasted %v, the doubling curve did not engage (want >= %v)", i, g, want/2)
		}
	}
	if got := p.backoffCount(); got != 0 {
		t.Fatalf("the error streak is %d after successes, want 0", got)
	}
}

// gatedClient holds its first receive on a gate, standing in for the service
// holding a 20s long poll, and tracks how many receives were in flight.
type gatedClient struct {
	QueueClient
	gate        chan struct{}
	entered     atomic.Bool
	exited      atomic.Bool
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (c *gatedClient) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	n := c.inFlight.Add(1)
	for {
		m := c.maxInFlight.Load()
		if n <= m || c.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	defer c.inFlight.Add(-1)
	if c.entered.CompareAndSwap(false, true) {
		select {
		case <-c.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		c.exited.Store(true)
	}
	return c.QueueClient.ReceiveMessage(ctx, queueURL, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout)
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
	gate := &gatedClient{QueueClient: fake, gate: make(chan struct{})}
	p := newTestPoller(gate, "fake://par", DirServerToClient)
	p.loopsAlive = 2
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
	alive := p.loopsAlive
	p.mu.Unlock()
	if alive != 0 {
		t.Fatalf("release returned with %d loops alive", alive)
	}
}

// TestPollerKeepsReceivingOverCap drives 1 MiB through the real poller to a
// conn whose reorder cap is 64 KiB with the head segment withheld until
// last: the reorder buffer runs far over the cap behind the hole, and the
// poller must keep receiving anyway — pausing at the cap deadlocks the
// conn, because only a fresh receive can deliver the missing head and
// unblock the reorder assembly.
func TestPollerKeepsReceivingOverCap(t *testing.T) {
	fake := NewFakeQueue()
	p := newTestPoller(fake, "fake://cap", DirServerToClient)
	t.Cleanup(p.release)

	const (
		frameLen = 64 * 1024
		frames   = 16 // 16 x 64 KiB = 1 MiB
	)
	cfg := &Config{
		SegmentBytes:    frameLen,
		ReorderCapBytes: frameLen,
		SendConcurrency: 2,
		GapTimeoutMs:    30000,
		IdleTimeoutSecs: 300,
	}
	id := testID(0x20)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	conn := NewConn(ctx, id, DirClientToServer, cfg, func(context.Context, []string) error { return nil }, context.Background())
	t.Cleanup(func() { conn.Close() })
	sink := &connSink{conn: conn}
	if !p.register(id, sink) {
		t.Fatal("register failed")
	}
	go p.loop(0)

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

	// The reader starts before the head lands: the head's cascade fills the
	// conn's bounded read pipe and blocks until the reader drains it.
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

	// The buffer is now far over the cap behind the hole; the poller must
	// still drain the queue. Code that pauses the poller at the cap parks
	// the loop here: the tail frames stay unreceived and the wait times out.
	waitUntil(t, "the over-cap tail to be received and deleted", func() bool {
		return len(fake.Bodies("fake://cap")) == 0 && conn.Stats().Pending == frames-1
	})

	// Receiving continues past the cap point: the receive counter grows
	// after the whole over-cap tail has been consumed.
	at := fake.ReceiveCalls()
	waitUntil(t, "the poller to keep receiving past the cap", func() bool {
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
			t.Fatalf("ReadFull of %d bytes: %v", len(got), err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out reading %d bytes: the poller stopped receiving at the cap", len(got))
	}

	want := make([]byte, 0, frames*frameLen)
	for _, payload := range payloads {
		want = append(want, payload...)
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
}
