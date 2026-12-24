package ymq

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// stubAdmin stands in for the admin client: the tests resolve queue pairs
// by URL with provision off, so no admin call ever happens.
type stubAdmin struct{}

func (stubAdmin) GetQueueUrl(context.Context, string) (string, error) {
	return "", xerrors.New("stubAdmin: GetQueueUrl is not expected")
}

func (stubAdmin) GetQueueAttributes(context.Context, string, []string) (map[string]string, error) {
	return map[string]string{attrRetention: "86400", attrVisibility: "30"}, nil
}

func (stubAdmin) CreateQueue(context.Context, string, map[string]string) (string, error) {
	return "", xerrors.New("stubAdmin: CreateQueue is not expected")
}

func (stubAdmin) SetQueueAttributes(context.Context, string, map[string]string) error {
	return nil
}

// swapSeams points the client and admin seams at the fake queue for the
// length of the test.
func swapSeams(t *testing.T, client QueueClient) {
	t.Helper()
	oldClient, oldAdmin := newQueueClientFn, newAdminClientFn
	newQueueClientFn = func(ctx context.Context, cfg ClientConfig, ss *internet.MemoryStreamConfig) (QueueClient, error) {
		return client, nil
	}
	newAdminClientFn = func(ctx context.Context, cfg ClientConfig, ss *internet.MemoryStreamConfig) (AdminClient, error) {
		return stubAdmin{}, nil
	}
	t.Cleanup(func() { newQueueClientFn, newAdminClientFn = oldClient, oldAdmin })
}

func transportConfig() *Config {
	return &Config{
		Up:              "fake://up",
		Down:            "fake://down",
		Provision:       ProvisionOff,
		SegmentBytes:    4096,
		ReorderCapBytes: 65536,
		SendConcurrency: 4,
		GapTimeoutMs:    10000,
		IdleTimeoutSecs: 60,
	}
}

func streamSettingsOf(cfg *Config) *internet.MemoryStreamConfig {
	return &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: cfg}
}

func registryLen() int {
	pollerRegistry.mu.Lock()
	defer pollerRegistry.mu.Unlock()
	return len(pollerRegistry.m)
}

// registeredPoller returns the poller of a queue URL, or nil.
func registeredPoller(queueURL string) *poller {
	pollerRegistry.mu.Lock()
	defer pollerRegistry.mu.Unlock()
	for key, p := range pollerRegistry.m {
		if key.queueURL == queueURL {
			return p
		}
	}
	return nil
}

// newTestPoller builds a one-loop poller outside the registry with fast
// tunables. The caller configures sinks and hooks first and then starts
// the loop with `go p.loop(0)`. started is set up front: the test owns
// the loop launches, so release must wait for them like on a production
// poller. newTestPollerLoops sizes the poller for more loops, which the
// test launches as `go p.loop(i)`.
func newTestPoller(client QueueClient, queueURL string, inDir byte) *poller {
	return newTestPollerLoops(client, queueURL, inDir, 1)
}

func newTestPollerLoops(client QueueClient, queueURL string, inDir byte, loops int) *poller {
	p := newPoller(pollerKey{}, client, queueURL, loops, inDir, nil, context.Background())
	p.backoffBase = 5 * time.Millisecond
	p.backoffMax = 20 * time.Millisecond
	p.emptyWait = 0
	p.staggerStep = 0
	p.started = true
	return p
}

// countingClient counts receives and deletes, so tests wait on counts
// instead of sleeping.
type countingClient struct {
	QueueClient
	receives atomic.Int64
	deletes  atomic.Int64

	// order, when non-nil, records the accept and delete sequence numbers
	// of every body seen through this client, so a test can prove each
	// handed-off frame is deleted only after its own handoff, whatever
	// the goroutine interleaving.
	order *deleteOrder
}

// deleteOrder is a sequence log shared by the receive, handoff and delete
// paths. Each accept and each delete batch takes the next sequence number
// under one mutex; violations reports bodies that were handed off and
// later deleted by a call whose sequence number predates their accept.
type deleteOrder struct {
	mu      sync.Mutex
	seq     int
	handles map[string]string
	accept  map[string]int
	deletes []deleteRecord
}

type deleteRecord struct {
	body string
	seq  int
}

func newDeleteOrder() *deleteOrder {
	return &deleteOrder{
		handles: make(map[string]string),
		accept:  make(map[string]int),
	}
}

// sawHandle maps a receipt handle to its body at receive time, so a later
// delete batch can be attributed to bodies.
func (o *deleteOrder) sawHandle(handle, body string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.handles[handle] = body
}

// accepted records that body was handed off to a sink.
func (o *deleteOrder) accepted(body string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seq++
	o.accept[body] = o.seq
}

// deleting records one delete batch call and the bodies it targets.
func (o *deleteOrder) deleting(receiptHandles []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seq++
	for _, h := range receiptHandles {
		if body, ok := o.handles[h]; ok {
			o.deletes = append(o.deletes, deleteRecord{body: body, seq: o.seq})
		}
	}
}

// violations returns the bodies deleted by a call that ran before their
// own accept. Bodies never handed off (undecodable, wrong direction) are
// legal to delete at any time and never appear.
func (o *deleteOrder) violations() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var bad []string
	for _, d := range o.deletes {
		if at, ok := o.accept[d.body]; ok && d.seq < at {
			bad = append(bad, d.body)
		}
	}
	return bad
}

func (c *countingClient) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	c.receives.Add(1)
	msgs, err := c.QueueClient.ReceiveMessage(ctx, queueURL, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout)
	if c.order != nil {
		for _, m := range msgs {
			c.order.sawHandle(m.ReceiptHandle, m.Body)
		}
	}
	return msgs, err
}

func (c *countingClient) DeleteMessageBatch(ctx context.Context, queueURL string, receiptHandles []string) error {
	if c.order != nil {
		c.order.deleting(receiptHandles)
	}
	c.deletes.Add(1)
	return c.QueueClient.DeleteMessageBatch(ctx, queueURL, receiptHandles)
}

// recordingSink consumes every body and reports how many frames the
// poller handed off to it.
type recordingSink struct {
	mu       sync.Mutex
	client   *countingClient
	accepted int
}

func (s *recordingSink) accept(body string) bool {
	s.mu.Lock()
	s.accepted++
	s.mu.Unlock()
	if s.client.order != nil {
		s.client.order.accepted(body)
	}
	return true
}

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted
}

func captureConns(ch chan stat.Connection) internet.ConnHandler {
	return func(c stat.Connection) { ch <- c }
}

// drainToReset reads a conn until it errors and expects errReset: a torn
// conn may still hold payload bytes that were buffered before the tear.
func drainToReset(t *testing.T, c *Conn, d time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		b := make([]byte, 64)
		for {
			if _, err := c.Read(b); err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case err := <-done:
		if err != errReset {
			t.Fatalf("Read after teardown: got %v, want errReset", err)
		}
	case <-time.After(d):
		t.Fatal("timed out waiting for the reader error")
	}
}

func waitConn(t *testing.T, ch chan stat.Connection) stat.Connection {
	t.Helper()
	select {
	case c := <-ch:
		return c
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a server conn")
		return nil
	}
}

// TestDialServeRoundTrip is the acceptance scenario of the todo: listener
// and dialer through the public registries, a 64 KiB echo round trip in
// 4 KiB writes, both sides' frames counted, the queues drained of every
// frame the round trip produced.
func TestDialServeRoundTrip(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	ss := streamSettingsOf(cfg)

	serverConns := make(chan stat.Connection, 16)
	listener, err := internet.ListenTCP(context.Background(), net.LocalHostIP, 443, ss, func(c stat.Connection) {
		serverConns <- c
		go func(c stat.Connection) {
			defer c.Close()
			echo := make([]byte, 65536)
			n, err := io.ReadFull(c, echo)
			if err != nil {
				return
			}
			c.Write(echo[:n])
		}(c)
	})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	conn, err := internet.Dial(context.Background(), net.TCPDestination(net.LocalHostIP, 443), ss)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}

	expected := make([]byte, 65536)
	for i := range expected {
		expected[i] = byte(i%251 + 1)
	}
	for start := 0; start < len(expected); start += 4096 {
		if _, err := conn.Write(expected[start : start+4096]); err != nil {
			t.Fatalf("Write at %d: %v", start, err)
		}
	}

	got := make([]byte, len(expected))
	readDone := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(conn, got)
		readDone <- err
	}()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("ReadFull of the echo: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out reading the echo")
	}
	if !bytes.Equal(got, expected) {
		t.Fatal("the echo differs from what was sent")
	}

	sconn := waitConn(t, serverConns).(*Conn)
	if sconn.Stats().FramesOut == 0 {
		t.Fatal("the server conn sent no frames")
	}
	dc := conn.(*dialConn)
	if dc.Stats().FramesOut == 0 {
		t.Fatal("the client conn sent no frames")
	}

	// The server's FIN ends the client's reader without the client
	// closing first, so the down queue is fully drained while the client
	// poller is still alive.
	if trailing := readUntilEOF(t, conn.(*dialConn).Conn, 5*time.Second); len(trailing) != 0 {
		t.Fatalf("%d trailing bytes after the echo", len(trailing))
	}

	waitUntil(t, "both queues drained", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0 && len(fake.Bodies(cfg.Down)) == 0
	})

	conn.Close()
	// Close's final flush runs on the pump goroutine: wait for the server
	// conn to have consumed the FIN (SYN + 16 data + FIN) before judging
	// the queue empty.
	waitUntil(t, "the server conn to count the client FIN", func() bool {
		return sconn.Stats().FramesIn >= 18
	})
	waitUntil(t, "up queue drained of the client FIN", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0
	})

	listener.Close()
	// The client poller is gone, so the RSTs of the listener's shutdown
	// are the only frames left anywhere; everything else was consumed and
	// deleted.
	if left := len(fake.Bodies(cfg.Up)); left != 0 {
		t.Fatalf("the up queue holds %d frames after close", left)
	}
	for _, body := range fake.Bodies(cfg.Down) {
		f, err := Decode(body)
		if err != nil {
			t.Fatalf("Decode of a leftover frame: %v", err)
		}
		if !f.RST {
			t.Fatalf("the down queue holds a non-RST frame: %+v", f)
		}
	}
	if registryLen() != 0 {
		t.Fatalf("poller registry holds %d pollers after close", registryLen())
	}
}

// TestDialNoServer dials with nobody serving the pair: the handshake fails
// within the (shortened) SYN-ACK timeout, the SYN and the RST are on the
// up queue, and the failed dial leaves no poller behind.
func TestDialNoServer(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	oldTimeout := synAckTimeout
	synAckTimeout = 50 * time.Millisecond
	t.Cleanup(func() { synAckTimeout = oldTimeout })

	cfg := transportConfig()
	conn, err := Dial(context.Background(), net.TCPDestination(net.LocalHostIP, 443), streamSettingsOf(cfg))
	if err == nil || !strings.Contains(err.Error(), "no SYN-ACK from server within") {
		t.Fatalf("Dial without a server: got %v, want the SYN-ACK timeout error", err)
	}
	if conn != nil {
		t.Fatal("Dial returned a conn on failure")
	}

	var sawSyn, sawRST bool
	for _, body := range fake.Bodies(cfg.Up) {
		f, err := Decode(body)
		if err != nil {
			t.Fatalf("Decode of an up-queue body: %v", err)
		}
		if f.SYN && f.Dir == DirClientToServer {
			sawSyn = true
		}
		if f.RST {
			sawRST = true
		}
	}
	if !sawSyn || !sawRST {
		t.Fatalf("the up queue holds syn=%v rst=%v, want both", sawSyn, sawRST)
	}
	if registryLen() != 0 {
		t.Fatalf("the failed dial left %d pollers registered", registryLen())
	}
}

// TestDialNoServerCancel cancels the dial context during the SYN wait.
func TestDialNoServerCancel(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	oldTimeout := synAckTimeout
	synAckTimeout = 10 * time.Second
	t.Cleanup(func() { synAckTimeout = oldTimeout })

	cfg := transportConfig()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := Dial(ctx, net.TCPDestination(net.LocalHostIP, 443), streamSettingsOf(cfg))
		done <- err
	}()
	waitUntil(t, "the dial to reach the handshake", func() bool { return registryLen() == 1 })
	cancel()
	select {
	case err := <-done:
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled dial: got %v, want an error wrapping context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the cancelled dial did not return")
	}
	waitUntil(t, "registry empty after the cancelled dial", func() bool {
		return registryLen() == 0
	})
}

// TestServeUnknownNonSynDropped posts a data frame and a garbage body for
// conns nobody opened: no conn may be created and both messages must be
// deleted.
func TestServeUnknownNonSynDropped(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	stray, err := Encode(dataFrame(testID(9), DirClientToServer, 0, []byte("stray")))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if err := fake.SendMessage(context.Background(), cfg.Up, stray); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if err := fake.SendMessage(context.Background(), cfg.Up, "not a frame at all"); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	waitUntil(t, "both stray messages deleted", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0
	})
	select {
	case c := <-serverConns:
		t.Fatalf("a stray frame opened a conn: %v", c)
	default:
	}
	listener.Close()
}

// TestServeSynPayloadDelivered opens a server conn with a SYN that carries
// the stream's first payload and expects those bytes to be the first read.
func TestServeSynPayloadDelivered(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 1)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	payload := []byte("hello over a ymq syn")
	id := testID(4)
	syn, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0, Payload: payload})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if err := fake.SendMessage(context.Background(), cfg.Up, syn); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	sconn := waitConn(t, serverConns).(*Conn)
	if got := readN(t, sconn, len(payload), 2*time.Second); !bytes.Equal(got, payload) {
		t.Fatalf("the SYN payload arrived as %q, want %q", got, payload)
	}
	waitUntil(t, "SYN-ACK on the down queue", func() bool {
		for _, body := range fake.Bodies(cfg.Down) {
			f, err := Decode(body)
			if err == nil && f.SYN && f.Dir == DirServerToClient && f.ConnID == id {
				return true
			}
		}
		return false
	})
	listener.Close()
}

// TestServeDataBeforeSyn is the pre-SYN race scenario: the client's first
// data frames travel as their own queue messages and the queue delivers
// them to the hub before the SYN of the same conn (the client conn here
// writes the payload before the SYN is sent, which is exactly the message
// order a scrambled queue can produce). The hub must hold the pre-SYN
// frames and feed them to the conn the SYN opens: dropping them loses the
// stream's head forever — for a proxied connection that is the TLS
// ClientHello — and the conn dies on the gap timer.
func TestServeDataBeforeSyn(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	id := testID(21)
	payload := payloadOf(t, 3*4096, 0x5A)
	conn := NewConn(context.Background(), id, DirClientToServer, cfg, queueSender(fake, cfg.Up), false, false, context.Background())
	t.Cleanup(func() { conn.Close() })

	// The payload goes out first and the SYN only once every data frame was
	// sent, so the poller sees them ahead of it, whether it takes them
	// before the SYN or in one batch with it. The sends are counted, not
	// the queue: the poller drains the queue as fast as the frames land, so
	// the queue's length is never a stable condition.
	sent := make(chan struct{}, 16)
	fake.OnSend = func(queueURL, _ string) {
		if queueURL == cfg.Up {
			sent <- struct{}{}
		}
	}
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	for range 3 {
		select {
		case <-sent:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the three data frames to be sent")
		}
	}
	if err := sendSYN(context.Background(), fake, cfg.Up, id); err != nil {
		t.Fatalf("sendSYN: %v", err)
	}
	waitUntil(t, "the poller to take the data frames and the SYN", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0
	})

	sconn := waitConn(t, serverConns).(*Conn)
	got := readN(t, sconn, len(payload), 3*time.Second)
	if !bytes.Equal(got, payload) {
		t.Fatalf("the conn's first bytes differ from the held payload: got %d bytes", len(got))
	}
	waitUntil(t, "SYN-ACK on the down queue", func() bool {
		for _, body := range fake.Bodies(cfg.Down) {
			f, err := Decode(body)
			if err == nil && f.SYN && f.Dir == DirServerToClient && f.ConnID == id {
				return true
			}
		}
		return false
	})
}

// TestPollerBackoff fails a receive through the fake's hook and expects
// the backoff count to grow and then reset after the error is cleared,
// and pins the two backoff regimes through the intervals between
// consecutive receive calls: a loop failing alone — no other poll in
// flight, the queue unwatched — retries at the base pace only, never the
// curve, while a loop failing with another loop's poll in flight backs
// off along the doubling curve.
func TestPollerBackoff(t *testing.T) {
	t.Run("reset after a success", func(t *testing.T) {
		fake := NewFakeQueue()
		cc := &countingClient{QueueClient: fake}
		p := newTestPoller(cc, "fake://up", DirClientToServer)
		defer p.release()

		fake.SetFailNextReceive(xerrors.New("receive broken"))
		go p.loop(0)
		waitUntil(t, "backoff count to grow", func() bool { return p.backoffCount() == 1 })

		fake.SetFailNextReceive(nil)
		waitUntil(t, "backoff to reset after a success", func() bool {
			return p.backoffCount() == 0 && p.receiveCalls.Load() >= 2
		})
	})

	// Wide tunables, so a loaded machine cannot blur the two regimes: the
	// curve's third step is four times the base.
	const (
		base = 20 * time.Millisecond
		max  = 200 * time.Millisecond
	)
	t.Run("alone is the base pace", func(t *testing.T) {
		fake := NewFakeQueue()
		cc := &failStampClient{QueueClient: fake, failN: 6}
		p := newTestPoller(cc, "fake://alone", DirClientToServer)
		p.backoffBase = base
		p.backoffMax = max
		defer p.release()
		go p.loop(0)

		waitUntil(t, "8 receive attempts", func() bool { return cc.count() >= 8 })

		// Attempts 0..5 fail; every sleep is the base pace: the curve
		// would reach 160ms and 200ms by attempts 3 and 4.
		for i := 0; i < 6; i++ {
			g := cc.gap(i)
			if g < base/2 {
				t.Fatalf("retry %d came %v after the failure, want the base pace >= %v", i, g, base/2)
			}
			if g > max/2 {
				t.Fatalf("retry %d came %v after the failure: the curve engaged on an unwatched queue (want < %v)", i, g, max/2)
			}
		}
	})

	t.Run("curve with another poll in flight", func(t *testing.T) {
		fake := NewFakeQueue()
		// Loop 0 parks in its first long poll; loop 1 fails under its cover.
		cc := &failStampClient{QueueClient: fake, failN: 6}
		gate := newGatedClient(cc)
		p := newTestPollerLoops(gate, "fake://covered", DirClientToServer, 2)
		p.backoffBase = base
		p.backoffMax = max
		defer p.release()
		go p.loop(0)
		waitUntil(t, "loop 0 to park in its long poll", func() bool { return gate.entered.Load() })
		go p.loop(1)

		waitUntil(t, "8 receive attempts", func() bool { return cc.count() >= 8 })

		// Attempts 0..5 fail: base, double, doubled again, then the cap.
		for i, want := range []time.Duration{base, 2 * base, 4 * base, max, max, max} {
			g := cc.gap(i)
			if g < want/2 {
				t.Fatalf("backoff sleep %d lasted %v, the curve did not engage under another poll's cover (want >= %v)", i, g, want/2)
			}
			if g > max+100*time.Millisecond {
				t.Fatalf("backoff sleep %d lasted %v, cap is %v", i, g, max)
			}
		}
	})
}

// TestListenerClose closes a listener with two live server conns: they are
// torn down, RSTs go out, the poller is released and a second Close is a
// no-op.
func TestListenerClose(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}

	payload := payloadOf(t, 8, 3)
	for _, seed := range []byte{1, 2} {
		id := testID(seed)
		syn, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0, Payload: payload})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if err := fake.SendMessage(context.Background(), cfg.Up, syn); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
	}
	a := waitConn(t, serverConns).(*Conn)
	b := waitConn(t, serverConns).(*Conn)

	if err := listener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	drainToReset(t, a, 2*time.Second)
	drainToReset(t, b, 2*time.Second)

	rsts := 0
	for _, body := range fake.Bodies(cfg.Down) {
		f, err := Decode(body)
		if err != nil {
			t.Fatalf("Decode of a down-queue body: %v", err)
		}
		if f.RST {
			rsts++
		}
	}
	if rsts != 2 {
		t.Fatalf("the down queue holds %d RSTs, want 2", rsts)
	}
	if registryLen() != 0 {
		t.Fatalf("the closed listener left %d pollers registered", registryLen())
	}
	l := listener.(*Listener)
	for i, p := range l.pollers {
		select {
		case <-p.done:
		default:
			t.Fatalf("released poller %d's loop is still running", i)
		}
	}

	// The hybrid listener closes the same way, and its download stream
	// listener and the conns' downlinks with it: a conn whose stream is
	// bound and one that waits for its GET both end, the stream listener's
	// closer runs once, and no table keeps an entry.
	t.Run("hybrid", func(t *testing.T) {
		cfg := hybridServerConfig(btKeys[0], btKeys[1])
		fake := NewFakeQueue()
		swapSeams(t, fake)
		http := swapOpenHTTP(t)
		serverConns := make(chan stat.Connection, 4)
		hybrid, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
		l := hybrid.(*Listener)
		a, b := testID(0x70), testID(0x71)
		// A's GET is held before its SYN, so the SYN hands its handler the
		// conn; B's never comes.
		if _, _, refused := l.holdGet(a, 0, mustToken(t, btKeys[0], a)); refused != holdOK {
			t.Fatalf("holdGet refused a GET with room: %v", refused)
		}
		sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, ""))
		sendFrame(t, fake, hybridQueueURL(1), clientSyn(b, ""))
		conns := waitServerConns(t, serverConns, 2)
		ca, cb := conns[a], conns[b]
		da, db := l.entry(a).downlink, l.entry(b).downlink

		if err := hybrid.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := hybrid.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}

		drainToReset(t, ca, 2*time.Second)
		drainToReset(t, cb, 2*time.Second)
		dlWaitClosed(t, da)
		dlWaitClosed(t, db)
		if got := http.closes.Load(); got != 1 {
			t.Fatalf("the download stream listener's closer ran %d time(s), want 1", got)
		}
		if registryLen() != 0 {
			t.Fatalf("the closed listener left %d pollers registered", registryLen())
		}
		for i, p := range l.pollers {
			select {
			case <-p.done:
			default:
				t.Fatalf("released poller %d's loop is still running", i)
			}
		}
		if got := snapshotCounts(l); got != (listenerCounts{}) {
			t.Fatalf("tables left after Close: %+v", got)
		}
	})
}

// TestListenerImmediateSYN serves a listener whose UP queue already holds
// a SYN: the frame is in the queue before Serve even resolves the poller,
// so the first receive loop to run hands it straight to the listener's
// unrouted hook. On the unfixed code the loops ran inside getPoller and
// the hook fired while the listener's poller field was still nil (the
// recorded RED: a nil poller.register panic in openSyn, forced
// deterministically by parking getPoller after the loop launch);
// testAfterLoopsStart asserts the hook still runs on the new-poller path.
// On the fixed code the loops start only after Serve wired the listener,
// the conn must be established, and Close must return the goroutine count
// to the baseline.
func TestListenerImmediateSYN(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	id := testID(9)
	syn, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if err := fake.SendMessage(context.Background(), cfg.Up, syn); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	baseline := runtime.NumGoroutine()
	serverConns := make(chan stat.Connection, 1)
	entered := make(chan struct{})
	testAfterLoopsStart = func(*poller) {
		close(entered)
	}
	t.Cleanup(func() { testAfterLoopsStart = nil })

	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	select {
	case <-entered:
	default:
		t.Fatal("getPoller never took the new-poller path the test covers")
	}
	_ = waitConn(t, serverConns).(*Conn)

	if err := listener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The watcher openSyn leaves behind lives until the torn conn's grace
	// (connGrace) ends; once it has exited, no goroutine of the listener or
	// its conns remains.
	deadline := time.After(connGrace + 2*time.Second)
	for runtime.NumGoroutine() > baseline {
		select {
		case <-deadline:
			t.Fatalf("the goroutine count never returned to the baseline: %d > %d", runtime.NumGoroutine(), baseline)
		case <-time.After(100 * time.Microsecond):
		}
	}
}

// barrierClient parks every receive until the poller context is
// cancelled, standing in for the service holding a long poll, and counts
// concurrent receives: the design launches exactly the poller's loops, so
// an entry beyond loops proves an over-launch.
type barrierClient struct {
	QueueClient
	loops   int
	mu      sync.Mutex
	inPoll  int
	seen    int
	over    chan struct{}
	overAll int
}

func newBarrierClient(loops int) *barrierClient {
	return &barrierClient{loops: loops, over: make(chan struct{})}
}

func (b *barrierClient) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.inPoll++
	b.seen++
	if b.inPoll > b.loops && b.overAll < b.inPoll {
		b.overAll = b.inPoll
		select {
		case <-b.over:
		default:
			close(b.over)
		}
	}
	b.mu.Unlock()
	<-ctx.Done()
	b.mu.Lock()
	b.inPoll--
	b.mu.Unlock()
	return nil, ctx.Err()
}

// TestPollerStartIdempotent drives two getPoller calls onto the same
// fresh poller key — two dials sharing a queue, the second landing in the
// insert-to-start window — and starts the poller from both. Only the
// first start may launch the loops: exactly the config's loops may ever
// run, or the queue gets double long polls for the poller's lifetime.
// The barrier client holds every loop inside its long poll, so each
// running loop sits in a concurrent receive; one receive beyond the
// loops means a loop was launched twice.
func TestPollerStartIdempotent(t *testing.T) {
	cfg := transportConfig()
	bc := newBarrierClient(int(cfg.GetPollersOrDefault()))
	key := pollerKey{queueURL: "fake://idem"}
	p1 := getPoller(key, bc, "fake://idem", cfg, DirServerToClient, nil, context.Background())
	p2 := getPoller(key, bc, "fake://idem", cfg, DirServerToClient, nil, context.Background())
	if p1 != p2 {
		t.Fatal("two getPoller calls on one key returned different pollers")
	}
	// Every loop must reach its long poll at once, so an over-launch shows
	// up as a third concurrent receive instead of hiding behind the
	// production stagger.
	p1.staggerStep = 0
	defer p1.release()
	defer p2.release()

	var wg sync.WaitGroup
	for _, p := range []*poller{p1, p2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.start()
		}()
	}
	wg.Wait()

	// Both design loops are now parked inside their long poll.
	waitUntil(t, "every loop's receive to be in flight", func() bool {
		bc.mu.Lock()
		defer bc.mu.Unlock()
		return bc.inPoll >= bc.loops
	})

	// A loop from the second start would enter its long poll right behind
	// them; bound the wait for it and fail if it shows up.
	select {
	case <-bc.over:
		bc.mu.Lock()
		over := bc.overAll
		bc.mu.Unlock()
		t.Fatalf("over-launch: %d concurrent receives from two start() calls, want loops=%d", over, bc.loops)
	case <-time.After(500 * time.Millisecond):
	}
}

// TestClosePropagation walks the close matrix over live pairs: a client
// close ends the server reader, a server close ends the client reader, and
// the listener's shutdown RST errors the client.
func TestClosePropagation(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	dial := func() (*dialConn, *Conn) {
		t.Helper()
		conn, err := Dial(context.Background(), net.TCPDestination(net.LocalHostIP, 443), streamSettingsOf(cfg))
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		return conn.(*dialConn), waitConn(t, serverConns).(*Conn)
	}

	// Client close: the server reader drains to EOF.
	c1, s1 := dial()
	c1.Close()
	readUntilEOF(t, s1, 2*time.Second)

	// Server close: the client reader drains to EOF.
	c2, s2 := dial()
	s2.Close()
	readUntilEOF(t, c2.Conn, 2*time.Second)

	// Listener shutdown: the RST errors the client reader.
	c3, _ := dial()
	listener.Close()
	readReset(t, c3.Conn, 2*time.Second)

	c1.Close()
	c2.Close()
	c3.Close()
	if p := registeredPoller("fake://down"); p != nil {
		t.Fatal("a client poller survived its conns")
	}
}

// TestDuplicateSynOnLiveConn posts a second SYN for a conn the listener
// already opened: it is forwarded to the live conn, not a second conn.
func TestDuplicateSynOnLiveConn(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	id := testID(3)
	first, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	second, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0, Payload: []byte("dup")})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if err := fake.SendMessage(context.Background(), cfg.Up, first); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	sconn := waitConn(t, serverConns).(*Conn)
	if err := fake.SendMessage(context.Background(), cfg.Up, second); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	if got := readN(t, sconn, 3, 2*time.Second); string(got) != "dup" {
		t.Fatalf("the duplicate SYN's payload arrived as %q, want %q", got, "dup")
	}
	waitUntil(t, "the duplicate SYN to be deleted", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0
	})
	select {
	case c := <-serverConns:
		t.Fatalf("the duplicate SYN opened a second conn: %v", c)
	default:
	}
	listener.Close()
}

// TestRegistryRefcount dials twice and expects one shared poller with two
// references, which stops and leaves the registry once both conns close.
func TestRegistryRefcount(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	ss := streamSettingsOf(cfg)
	serverConns := make(chan stat.Connection, 4)
	listener, err := internet.ListenTCP(context.Background(), net.LocalHostIP, 443, ss, captureConns(serverConns))
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	type dialResult struct {
		conn *dialConn
		err  error
	}
	dials := make(chan dialResult, 2)
	for range 2 {
		go func() {
			conn, err := Dial(context.Background(), net.TCPDestination(net.LocalHostIP, 443), ss)
			if err != nil {
				dials <- dialResult{err: err}
				return
			}
			dials <- dialResult{conn: conn.(*dialConn)}
		}()
	}
	var conns [2]*dialConn
	for i := range conns {
		select {
		case r := <-dials:
			if r.err != nil {
				t.Fatalf("Dial: %v", r.err)
			}
			conns[i] = r.conn
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for a dial")
		}
	}
	waitConn(t, serverConns)
	waitConn(t, serverConns)

	p := registeredPoller("fake://down")
	if p == nil {
		t.Fatal("no client poller registered")
	}
	p.mu.Lock()
	refs := p.refs
	p.mu.Unlock()
	if refs != 2 {
		t.Fatalf("the client poller has %d references, want 2", refs)
	}

	conns[0].Close()
	p.mu.Lock()
	refs = p.refs
	p.mu.Unlock()
	if refs != 1 {
		t.Fatalf("one close left %d references, want 1", refs)
	}
	conns[1].Close()

	waitUntil(t, "the client poller to leave the registry", func() bool {
		return registeredPoller("fake://down") == nil
	})
	select {
	case <-p.done:
	default:
		t.Fatal("the removed poller's loop is still running")
	}
	listener.Close()
	if registryLen() != 0 {
		t.Fatalf("the registry holds %d pollers after everything closed", registryLen())
	}
}

// TestDeleteAfterHandoff expects the delete calls to come after the sinks
// accepted, one batch at a time, with undecodable and wrong-direction
// frames deleted without reaching a sink.
func TestDeleteAfterHandoff(t *testing.T) {
	fake := NewFakeQueue()
	cc := &countingClient{QueueClient: fake}
	p := newTestPoller(cc, "fake://up", DirClientToServer)
	defer p.release()

	sink := &recordingSink{client: cc}
	// The sequence log proves the poller's own guarantee per frame: a
	// handed-off body is only ever deleted by a call that ran after its
	// accept, whatever the interleaving.
	cc.order = newDeleteOrder()
	id := testID(5)
	if !p.register(id, sink) {
		t.Fatal("register of a fresh id failed")
	}
	go p.loop(0)

	good1, err := Encode(dataFrame(id, DirClientToServer, 0, payloadOf(t, 16, 1)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	good2, err := Encode(dataFrame(id, DirClientToServer, 16, payloadOf(t, 16, 2)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	backwards, err := Encode(dataFrame(id, DirServerToClient, 32, payloadOf(t, 16, 3)))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	for _, body := range []string{good1, good2, "not a frame", backwards} {
		if err := fake.SendMessage(context.Background(), "fake://up", body); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
	}

	waitUntil(t, "both good frames to be accepted", func() bool {
		return sink.count() == 2
	})
	waitUntil(t, "the deletes to happen", func() bool {
		return cc.deletes.Load() >= 1
	})
	if bad := cc.order.violations(); len(bad) > 0 {
		t.Fatalf("a delete call started before its sink accepted the frame(s): %v", bad)
	}
	waitUntil(t, "all four messages to be deleted", func() bool {
		return len(fake.Bodies("fake://up")) == 0
	})
}

// TestRegistration checks that the transport resolves in the internet
// registries: the config creator produces the ymq config, and the dialer
// and listener are dispatchable, so the failure of a served-less dial is
// the handshake and not a missing registration.
func TestRegistration(t *testing.T) {
	v, err := internet.CreateTransportConfig(protocolName)
	if err != nil {
		t.Fatalf("CreateTransportConfig: %v", err)
	}
	if _, ok := v.(*Config); !ok {
		t.Fatalf("the config creator produced %T, want *Config", v)
	}

	fake := NewFakeQueue()
	swapSeams(t, fake)
	oldTimeout := synAckTimeout
	synAckTimeout = 30 * time.Millisecond
	t.Cleanup(func() { synAckTimeout = oldTimeout })

	cfg := transportConfig()
	ss := streamSettingsOf(cfg)
	_, err = internet.Dial(context.Background(), net.TCPDestination(net.LocalHostIP, 443), ss)
	if err == nil || !strings.Contains(err.Error(), "no SYN-ACK") {
		t.Fatalf("internet.Dial with ymq settings: got %v, want the handshake failure", err)
	}

	listener, err := internet.ListenTCP(context.Background(), net.LocalHostIP, 443, ss, func(stat.Connection) {})
	if err != nil {
		t.Fatalf("internet.ListenTCP with ymq settings: %v", err)
	}
	listener.Close()
	if registryLen() != 0 {
		t.Fatalf("the registry holds %d pollers after close", registryLen())
	}
}

// pendingIDs counts the listener's pre-SYN holds.
func pendingIDs(l *Listener) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.pending)
}

// pendingSnapshot copies one conn id's held frames and byte count, so the
// test reads a consistent snapshot while the poller keeps appending.
func pendingSnapshot(l *Listener, id [16]byte) ([]*Frame, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	buf := l.pending[id]
	if buf == nil {
		return nil, 0
	}
	return append([]*Frame(nil), buf.frames...), buf.bytes
}

// TestServePreSynDeliveredInOffsetOrder holds frames that reach the hub in
// decreasing offset order and expects the conn the SYN opens to deliver
// them in stream order, byte-identical.
func TestServePreSynDeliveredInOffsetOrder(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	id := testID(23)
	payloads := [][]byte{payloadOf(t, 4096, 0x01), payloadOf(t, 4096, 0x02), payloadOf(t, 4096, 0x03)}
	// Offsets 8192, 4096, 0: the reverse of stream order.
	for i := 2; i >= 0; i-- {
		body, err := Encode(dataFrame(id, DirClientToServer, uint64(i)*4096, payloads[i]))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if err := fake.SendMessage(context.Background(), cfg.Up, body); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
	}
	l := listener.(*Listener)
	waitUntil(t, "the three frames to be held", func() bool {
		frames, _ := pendingSnapshot(l, id)
		return len(frames) == 3
	})

	syn, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if err := fake.SendMessage(context.Background(), cfg.Up, syn); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	sconn := waitConn(t, serverConns).(*Conn)
	want := append(append(append([]byte{}, payloads[0]...), payloads[1]...), payloads[2]...)
	if got := readN(t, sconn, len(want), 3*time.Second); !bytes.Equal(got, want) {
		t.Fatalf("the held frames arrived out of stream order")
	}
	waitUntil(t, "the pending entry consumed by the SYN", func() bool { return pendingIDs(l) == 0 })
}

// TestServePreSynGraceExpires holds frames whose SYN never arrives: after
// the grace the hold empties, no conn is opened, and the listener closes
// without leaking a goroutine.
func TestServePreSynGraceExpires(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	baseline := runtime.NumGoroutine()
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	l := listener.(*Listener)
	oldGrace := synGraceTimeout
	synGraceTimeout = 50 * time.Millisecond
	t.Cleanup(func() { synGraceTimeout = oldGrace; listener.Close() })

	id := testID(24)
	for i := range 2 {
		body, err := Encode(dataFrame(id, DirClientToServer, uint64(i)*4096, payloadOf(t, 4096, byte(i))))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if err := fake.SendMessage(context.Background(), cfg.Up, body); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
	}
	waitUntil(t, "the frames to be held", func() bool {
		frames, _ := pendingSnapshot(l, id)
		return len(frames) == 2
	})
	waitUntil(t, "the grace to expire and the hold to empty", func() bool {
		return pendingIDs(l) == 0
	})
	select {
	case c := <-serverConns:
		t.Fatalf("a conn was opened without a SYN: %v", c)
	default:
	}
	waitUntil(t, "the queue drained of the claimed frames", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0
	})

	listener.Close()
	waitUntil(t, "the goroutines to settle after close", func() bool {
		return runtime.NumGoroutine() <= baseline+1
	})
}

// TestServePreSynBoundKeepsHeldDropsNew fills the grace buffer to the
// conn's reorder cap and expects the next frame to be dropped with the
// held ones untouched, and listener.Close to empty the hold.
func TestServePreSynBoundKeepsHeldDropsNew(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	cfg.SendConcurrency = 1 // floor ReorderCapFor = 10*4096 < the explicit 64 KiB cap
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	l := listener.(*Listener)
	oldGrace := synGraceTimeout
	synGraceTimeout = 5 * time.Second
	t.Cleanup(func() { synGraceTimeout = oldGrace; listener.Close() })

	id := testID(25)
	// 17 frames of 4 KiB: 16 fill the 64 KiB cap exactly, the 17th is over.
	for i := range 17 {
		body, err := Encode(dataFrame(id, DirClientToServer, uint64(i)*4096, payloadOf(t, 4096, byte(i))))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if err := fake.SendMessage(context.Background(), cfg.Up, body); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
	}
	waitUntil(t, "all seventeen frames claimed", func() bool {
		return len(fake.Bodies(cfg.Up)) == 0
	})
	frames, bytes := pendingSnapshot(l, id)
	if len(frames) != 16 || bytes != 16*4096 {
		t.Fatalf("grace buffer holds %d frames / %d bytes, want 16 / %d", len(frames), bytes, 16*4096)
	}
	select {
	case c := <-serverConns:
		t.Fatalf("a conn was opened without a SYN: %v", c)
	default:
	}

	if err := listener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitUntil(t, "the hold to empty on close", func() bool { return pendingIDs(l) == 0 })
}

// TestServePreSynSynAndExpiryRace fires the SYN path and the grace expiry
// at the same conn id concurrently: whichever side wins, the hold must end
// up empty and the SYN open exactly one conn, without a data race (run
// under -race).
func TestServePreSynSynAndExpiryRace(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := transportConfig()
	serverConns := make(chan stat.Connection, 64)
	listener, err := Serve(context.Background(), net.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	l := listener.(*Listener)
	oldGrace := synGraceTimeout
	synGraceTimeout = 100 * time.Millisecond
	t.Cleanup(func() { synGraceTimeout = oldGrace; listener.Close() })

	for i := range 24 {
		id := testID(byte(40 + i))
		body, err := Encode(dataFrame(id, DirClientToServer, 0, payloadOf(t, 16, 1)))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if err := fake.SendMessage(context.Background(), cfg.Up, body); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
		waitUntil(t, "the frame to be held", func() bool {
			frames, _ := pendingSnapshot(l, id)
			return len(frames) == 1
		})
		syn, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		synFrame, err := Decode(syn)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			l.expirePreSyn(id)
		}()
		go func() {
			defer wg.Done()
			l.openSyn(synFrame)
		}()
		wg.Wait()
		if left := pendingIDs(l); left != 0 {
			t.Fatalf("pending entry survived the SYN/expiry race: %d", left)
		}
		select {
		case c := <-serverConns:
			c.Close()
		default:
			t.Fatalf("iteration %d: the SYN did not open a conn", i)
		}
	}
}
